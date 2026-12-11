"""Screen a UTC day's MCAPs for RPM loss and save candidate plots beside them."""

from __future__ import annotations

import argparse
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timezone
import json
from math import ceil, sqrt
from operator import attrgetter
from pathlib import Path
import re
import sys
from tempfile import NamedTemporaryFile

from mcap.reader import make_reader


MIN_RPM = 10_000
MIN_COMMAND = 0.80
MAX_RPM_RATIO = 0.55
MAX_ESC_INTERVAL_NS = 25_000_000
MAX_COMMAND_AGE_NS = 30_000_000
RECORDING_DATE = re.compile(r"(?:^|_)(\d{4}-\d{2}-\d{2})T")
TOPIC_NAMES = {
    "esc": re.compile(r"esc_status(?:_v\d+)?$"),
    "command": re.compile(r"actuator_motors(?:_v\d+)?$"),
}


@dataclass(frozen=True)
class EscSample:
    time: int
    rpm: int
    failures: int | None
    errors: int | None


def find_recordings(root: Path, day: date) -> list[Path]:
    recordings = []
    for path in root.rglob("*.mcap"):
        match = RECORDING_DATE.search(path.name)
        if path.is_file() and match and match[1] == day.isoformat():
            recordings.append(path)
    return sorted(recordings)


def select_recordings(root: Path, day: date, requested_file: Path | None) -> list[Path]:
    recordings = find_recordings(root, day)
    if not recordings:
        raise ValueError(f"No MCAP recordings found for {day} UTC under {root}.")
    if requested_file is None:
        return recordings

    requested_path = (root / requested_file).resolve()
    matches = [path for path in recordings if path == requested_path or path.name == str(requested_file)]
    if len(matches) != 1:
        raise ValueError("--file must identify one recording on the selected UTC date under --root.")
    return matches


def field(payload, name: str, default=None):
    if isinstance(payload, dict):
        return payload.get(name, default)
    return getattr(payload, name, default)


def select_topics(reader) -> dict[str, str]:
    summary = reader.get_summary()
    records = (
        ((summary.schemas.get(channel.schema_id), channel) for channel in summary.channels.values())
        if summary and summary.channels
        else ((schema, channel) for schema, channel, _ in reader.iter_messages(log_time_order=False))
    )
    supported = {
        channel.topic for schema, channel in records
        if channel.message_encoding == "json"
        or (channel.message_encoding == "cdr" and schema and schema.encoding == "ros2msg")
    }
    selected = {}
    for kind, pattern in TOPIC_NAMES.items():
        matches = sorted(topic for topic in supported if pattern.fullmatch(topic.rsplit("/", 1)[-1]))
        if not matches:
            raise ValueError(f"No supported {kind} telemetry topic found in the MCAP.")
        selected[kind] = min(matches, key=lambda topic: (
            not topic.startswith("/px4/"),
            topic.rsplit("/", 1)[-1] not in ("esc_status", "actuator_motors"),
            topic,
        ))
    return selected


def read_recording(path: Path):
    esc_samples = defaultdict(list)
    command_times = []
    commands = []
    decoders = {}
    ros_decoder = None
    with path.open("rb") as stream:
        reader = make_reader(stream, validate_crcs=True)
        topics = select_topics(reader)
        for schema, channel, message in reader.iter_messages(topics=topics.values()):
            if channel.id not in decoders:
                if channel.message_encoding == "json":
                    decoders[channel.id] = json.loads
                else:
                    if ros_decoder is None:
                        from mcap_ros2.decoder import DecoderFactory

                        ros_decoder = DecoderFactory()
                    decoder = ros_decoder.decoder_for(channel.message_encoding, schema)
                    if decoder is None:
                        raise ValueError(f"Cannot decode {channel.topic} as ROS 2 CDR.")
                    decoders[channel.id] = decoder
            payload = decoders[channel.id](message.data)
            if channel.topic == topics["command"]:
                command_times.append(message.log_time)
                commands.append(field(payload, "control") or [])
                continue

            reports = field(payload, "esc") or []
            for report in reports[:field(payload, "esc_count", len(reports))]:
                function = field(report, "actuator_function")
                rpm = field(report, "esc_rpm")
                if isinstance(function, int) and 101 <= function <= 112 and isinstance(rpm, int):
                    esc_samples[function - 100].append(EscSample(
                        message.log_time, rpm, field(report, "failures"), field(report, "esc_errorcount"),
                    ))

    if not esc_samples or not command_times:
        raise ValueError("Incomplete telemetry. ESC reports must identify PX4 motor functions 101–112, and motor commands must be present.")
    return topics, esc_samples, command_times, commands


def screen_recording(esc_samples, command_times, commands):
    candidates = []
    eligible_counts = {}
    for motor, samples in sorted(esc_samples.items()):
        eligible_counts[motor] = 0
        for before, after in zip(samples, samples[1:]):
            interval = after.time - before.time
            if before.rpm < MIN_RPM or not 0 < interval <= MAX_ESC_INTERVAL_NS:
                continue
            first = bisect_right(command_times, before.time) - 1
            last = bisect_right(command_times, after.time) - 1
            if first < 0 or after.time - command_times[last] > MAX_COMMAND_AGE_NS:
                continue
            if any(b - a > MAX_COMMAND_AGE_NS for a, b in zip(
                command_times[first:last], command_times[first + 1:last + 1],
            )):
                continue
            values = [control[motor - 1] if len(control) >= motor else None
                      for control in commands[first:last + 1]]
            if not all(isinstance(value, (int, float)) and MIN_COMMAND <= value <= 1.0 for value in values):
                continue
            eligible_counts[motor] += 1
            if after.rpm <= MAX_RPM_RATIO * before.rpm:
                candidates.append((after.time, motor, before.rpm, after, interval, min(values)))
    return sorted(candidates), eligible_counts


def utc_time(stamp: int) -> str:
    seconds, nanos = divmod(stamp, 1_000_000_000)
    return f"{datetime.fromtimestamp(seconds, timezone.utc):%Y-%m-%d %H:%M:%S}.{nanos // 1_000_000:03d}Z"


def save_event_plot(path: Path, events, samples, command_times, commands) -> Path:
    try:
        from matplotlib.backends.backend_agg import FigureCanvasAgg
        from matplotlib.figure import Figure
        from matplotlib.ticker import StrMethodFormatter
    except ImportError as exc:
        raise RuntimeError("Install matplotlib in this Python environment to save PNG plots.") from exc

    columns = ceil(sqrt(len(events) / 5))
    rows = ceil(len(events) / columns)
    figure = Figure(figsize=(8.5 * columns, 2.35 * rows + 0.7), layout="constrained")
    FigureCanvasAgg(figure)
    figure.suptitle(f"{path.stem}\n{len(events)} desync candidates", fontsize=13)
    figure.supxlabel("Time from flagged RPM sample (ms)")
    axes = figure.subplots(rows, columns, squeeze=False).flat

    rpm_color = "#1167A2"
    command_color = "#B75012"
    timestamp = attrgetter("time")
    for (stamp, motor, _, after, _, _), axis in zip(events, axes):
        start = stamp - 65_000_000
        end = stamp + 95_000_000
        motor_samples = samples[motor]
        rpm_window = motor_samples[bisect_left(motor_samples, start, key=timestamp):
                                   bisect_right(motor_samples, end, key=timestamp)]
        first_cmd = max(0, bisect_right(command_times, start) - 1)
        last_cmd = bisect_right(command_times, end)
        command_x = [(time - stamp) / 1e6 for time in command_times[first_cmd:last_cmd]]
        command_y = [control[motor - 1] if len(control) >= motor else None
                     for control in commands[first_cmd:last_cmd]]

        axis.plot([(sample.time - stamp) / 1e6 for sample in rpm_window],
                  [sample.rpm for sample in rpm_window], color=rpm_color, marker=".", linewidth=1.5)
        axis.axvline(0, color="#606C7B", linestyle=":", linewidth=1)
        axis.scatter(0, after.rpm, color=rpm_color, edgecolor="white", zorder=3)
        axis.set(title=f"Motor {motor} | {utc_time(stamp)}", xlim=(-65, 95))
        axis.set_ylabel("Reported RPM", color=rpm_color)
        axis.set_ylim(bottom=min(0, min(sample.rpm for sample in rpm_window)))
        axis.yaxis.set_major_formatter(StrMethodFormatter("{x:,.0f}"))
        axis.tick_params(axis="y", labelcolor=rpm_color)
        axis.grid(color="#E0E6ED", linewidth=0.65)

        command_axis = axis.twinx()
        command_axis.step(command_x, command_y, where="post", color=command_color, linewidth=1.5)
        command_axis.set_ylabel("Motor command", color=command_color)
        command_axis.set_ylim(min(-0.04, min(value for value in command_y if value is not None)), 1.05)
        command_axis.tick_params(axis="y", labelcolor=command_color)

    for axis in axes:
        axis.set_visible(False)

    destination = path.with_suffix(".png")
    with NamedTemporaryFile(dir=destination.parent, suffix=".png", delete=False) as stream:
        temporary = Path(stream.name)
    try:
        figure.savefig(temporary, dpi=130, format="png")
        temporary.replace(destination)
    finally:
        temporary.unlink(missing_ok=True)
    return destination


def analyze_recording(path: Path) -> str:
    topics, samples, times, commands = read_recording(path)
    candidates, counts = screen_recording(samples, times, commands)

    print(f"Telemetry: {topics['esc']} and {topics['command']}")
    print("Eligible high-command intervals: " + ", ".join(f"M{motor}={count:,}" for motor, count in counts.items()))
    if not sum(counts.values()):
        print("Inconclusive. No high-speed samples were paired with sustained high motor commands.")
        return "inconclusive"
    if not candidates:
        print("No RPM drop met the desync screening rule.")
        return "no candidates"

    print(f"{len(candidates)} candidate RPM drops. ESC telemetry alone cannot confirm commutation loss.")
    for stamp, motor, before, sample, interval, command in candidates:
        print(f"  {utc_time(stamp)}  Motor {motor:2}  {before:>6,} -> {sample.rpm:>6,} rpm"
              f"  in {interval / 1e6:4.1f} ms  min command {command:.3f}"
              f"  ESC failures={sample.failures} errors={sample.errors}")
    print(f"Saved plot: {save_event_plot(path, candidates, samples, times, commands)}")
    return "plotted"


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Screen all MCAPs for the selected UTC filename date and plot recordings with candidates.",
        epilog=f"Flags a drop of at least {1 - MAX_RPM_RATIO:.0%} from at least {MIN_RPM:,} RPM within "
               f"{MAX_ESC_INTERVAL_NS / 1e6:g} ms while the command stays at or above {MIN_COMMAND:.2f}.",
    )
    parser.add_argument("day", type=date.fromisoformat, metavar="YYYY-MM-DD", help="Recording date in UTC")
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parent,
                        help="Directory containing the recordings (defaults to the script directory)")
    parser.add_argument("--file", type=Path, help="Analyze just this filename, relative path, or absolute path")
    args = parser.parse_args()
    root = args.root.resolve()
    try:
        recordings = select_recordings(root, args.day, args.file)
    except (OSError, ValueError) as exc:
        parser.exit(2, f"{parser.prog}: {exc}\n")

    print(f"Analyzing {len(recordings)} recording(s) for {args.day} UTC", flush=True)
    totals = Counter()
    for index, path in enumerate(recordings, start=1):
        print(f"\n[{index}/{len(recordings)}] {path.relative_to(root)}", flush=True)
        try:
            totals[analyze_recording(path)] += 1
        except Exception as exc:
            # A damaged or unreadable MCAP must not stop analysis of the other recordings.
            totals["failed"] += 1
            print(f"Error ({type(exc).__name__}): {exc}", file=sys.stderr, flush=True)

    print("\nSummary: " + ", ".join(f"{totals[status]} {status}" for status in
                                  ("plotted", "no candidates", "inconclusive", "failed")))
    return 1 if totals["failed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
