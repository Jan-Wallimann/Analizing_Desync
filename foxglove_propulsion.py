"""Export and trim Foxglove MCAP recordings for propulsion analysis."""

from __future__ import annotations

import argparse
from array import array
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
import http.client
from itertools import chain
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import sys
from tempfile import TemporaryDirectory
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen

from mcap.exceptions import McapError
from mcap.reader import make_reader
from mcap.writer import CompressionType, Writer


API_ROOT = "https://api.foxglove.dev/v1"
ESC_WORDS = {"esc", "escs"}
PROPULSION_WORDS = ESC_WORDS | {
    "battery", "batteries", "bms", "motor", "motors", "dshot", "propulsion", "powertrain",
}
NON_TELEMETRY_WORDS = {
    "arm", "arming", "cmd", "cmds", "command", "commands", "config", "configuration",
    "control", "controls", "request", "setpoint", "setpoints", "settings",
    "target", "targets",
}


def topic_words(topic: str) -> set[str]:
    separated = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1 \2", topic)
    separated = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", separated)
    return set(re.findall(r"[a-z]+", separated.lower()))


def is_esc_telemetry(topic: str) -> bool:
    words = topic_words(topic)
    return bool(words & ESC_WORDS) and not bool(words & NON_TELEMETRY_WORDS)


def is_flight_state(topic: str) -> bool:
    return topic.endswith(("/cdds/state_transitions", "/px4_state/flight_mode"))


def keep_topic(topic: str, esc_topics: set[str], keep_topics: set[str]) -> bool:
    if topic in esc_topics or (not esc_topics and is_esc_telemetry(topic)):
        return True
    if keep_topics:
        return topic in keep_topics
    return is_flight_state(topic) or bool(topic_words(topic) & PROPULSION_WORDS)


def utc_timestamp(log_time: int) -> str:
    seconds, nanos = divmod(log_time, 1_000_000_000)
    return f"{datetime.fromtimestamp(seconds, timezone.utc):%Y-%m-%dT%H:%M:%S}.{nanos:09d}Z"


def parse_utc(value: str) -> str:
    match = re.fullmatch(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?Z", value)
    if match:
        seconds, fraction = match.groups()
        try:
            datetime.fromisoformat(seconds)
        except ValueError:
            pass
        else:
            return f"{seconds}.{(fraction or '').ljust(9, '0')}Z"
    raise argparse.ArgumentTypeError("use a UTC timestamp such as 2026-12-09T10:00:00Z")


def api_json(path: str, token: str, payload: dict[str, object] | None = None):
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    body = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(payload).encode("utf-8")
    with urlopen(Request(f"{API_ROOT}{path}", data=body, headers=headers), timeout=60) as response:
        return json.load(response)


def cloud_topics(source: dict[str, str], token: str) -> set[str]:
    topics = set()
    page_size = 1000
    offset = 0
    while True:
        query = urlencode({**source, "limit": page_size, "offset": offset})
        try:
            page = api_json(f"/data/topics?{query}", token)
        except HTTPError as error:
            if error.code not in {403, 404}:
                raise
            print("Foxglove topic lookup is unavailable. Downloading the requested source.",
                  file=sys.stderr)
            return set()
        topics.update(item["topic"] for item in page)
        if len(page) < page_size:
            return topics
        offset += page_size


def download_mcap(source: dict[str, str], destination: Path, token: str,
                  esc_topics: set[str], keep_topics: set[str]) -> None:
    if esc_topics and keep_topics:
        selected = esc_topics | keep_topics
    else:
        available = cloud_topics(source, token)
        selected = {topic for topic in available if keep_topic(topic, esc_topics, keep_topics)}
        # A catalog without the timing topics may be incomplete. Let the MCAP scan decide.
        timing_topics = esc_topics or {topic for topic in available if is_esc_telemetry(topic)}
        if not timing_topics <= available or not timing_topics:
            selected = set()

    payload = {**source, "outputFormat": "mcap", "compressionFormat": "zstd"}
    if selected:
        payload["topics"] = sorted(selected)
        print(f"Downloading {len(selected)} selected topics from Foxglove.", flush=True)
    else:
        print("Downloading the requested MCAP from Foxglove.", flush=True)

    link = api_json("/data/stream", token, payload)["link"]
    if urlsplit(link).scheme != "https":
        raise ValueError("Foxglove returned an invalid download URL.")
    # The signed download URL has its own credentials. Keep it out of error messages.
    try:
        with urlopen(link, timeout=120) as response, destination.open("wb") as output:
            size = response.headers.get("Content-Length")
            shutil.copyfileobj(response, output, length=1024 * 1024)
            if size is not None and output.tell() != int(size):
                raise ValueError("Foxglove returned an incomplete MCAP download.")
    except HTTPError as error:
        raise ValueError(f"Foxglove download failed (HTTP {error.code}).") from None
    except (URLError, http.client.HTTPException, TimeoutError):
        raise ValueError("The Foxglove download was interrupted.") from None


def find_esc_windows(source: Path, esc_topics: set[str],
                     gap_ns: int | None = None) -> list[tuple[int, int]]:
    with source.open("rb") as stream:
        reader = make_reader(stream)
        summary = reader.get_summary()
        candidates = esc_topics or None
        if not esc_topics and summary and summary.channels:
            candidates = {
                channel.topic for channel in summary.channels.values()
                if is_esc_telemetry(channel.topic)
            }
        start = end = None
        timestamps = array("Q")
        for _, channel, message in reader.iter_messages(topics=candidates, log_time_order=False):
            if candidates is None and not is_esc_telemetry(channel.topic):
                continue
            timestamp = message.log_time
            start = timestamp if start is None else min(start, timestamp)
            end = timestamp if end is None else max(end, timestamp)
            if gap_ns is not None:
                timestamps.append(timestamp)

    if start is None or end is None:
        return []
    if gap_ns is None:
        return [(start, end)]

    windows = []
    previous = start
    for stamp in sorted(timestamps):
        if stamp - previous >= gap_ns:
            windows.append((start, previous))
            start = stamp
        previous = stamp
    windows.append((start, previous))
    return windows


def write_trimmed(source: Path, destination: Path, start: int, end: int,
                  esc_topics: set[str], keep_topics: set[str]) -> Counter[str]:
    counts: Counter[str] = Counter()
    schema_ids: dict[int, int] = {}
    channel_ids: dict[int, int] = {}
    with source.open("rb") as stream, destination.open("wb") as output:
        reader = make_reader(stream)
        summary = reader.get_summary()
        selected = (esc_topics | keep_topics) if keep_topics and esc_topics else None
        if selected is None and summary and summary.channels:
            selected = {
                channel.topic for channel in summary.channels.values()
                if keep_topic(channel.topic, esc_topics, keep_topics)
            }

        # Keep the most recent state snapshot so the plot knows the state at ESC start.
        state_topics = None if selected is None else {topic for topic in selected if is_flight_state(topic)}
        initial_states = {}
        if state_topics is None or state_topics:
            previous = reader.iter_messages(topics=state_topics, ending_before=start, log_time_order=False)
            for schema, channel, message in previous:
                if not is_flight_state(channel.topic) or not keep_topic(channel.topic, esc_topics, keep_topics):
                    continue
                current = initial_states.get(channel.topic)
                if current is None or current[2].log_time <= message.log_time:
                    initial_states[channel.topic] = (schema, channel, message)

        writer = Writer(output, compression=CompressionType.ZSTD)
        writer.start(profile=reader.get_header().profile)
        messages = reader.iter_messages(
            topics=selected, starting_at=start, ending_at=end, log_time_order=False,
        )
        for schema, channel, message in chain(initial_states.values(), messages):
            if selected is None and not keep_topic(channel.topic, esc_topics, keep_topics):
                continue
            if channel.id not in channel_ids:
                schema_id = 0
                if schema is not None:
                    if schema.id not in schema_ids:
                        schema_ids[schema.id] = writer.register_schema(
                            schema.name, schema.encoding, schema.data,
                        )
                    schema_id = schema_ids[schema.id]
                channel_ids[channel.id] = writer.register_channel(
                    channel.topic, channel.message_encoding, schema_id, channel.metadata,
                )
            writer.add_message(
                channel_ids[channel.id], message.log_time, message.data,
                message.publish_time, message.sequence,
            )
            counts[channel.topic] += 1
        writer.finish()
    return counts


def missing_flight_data(counts: Counter[str]) -> list[str]:
    topics = tuple(counts)
    signals = {
        "flight state": any(map(is_flight_state, topics)),
        "ESC telemetry": any(map(is_esc_telemetry, topics)),
        "battery telemetry": any(topic_words(topic) & {"battery", "batteries", "bms"}
                                 for topic in topics),
        "motor data": any(topic_words(topic) & {"motor", "motors", "dshot"} for topic in topics),
    }
    return [signal for signal, present in signals.items() if not present]


def export_index(output_dir: Path) -> sqlite3.Connection:
    output_dir.mkdir(parents=True, exist_ok=True)
    index = sqlite3.connect(output_dir / ".foxglove-export-index.sqlite3", timeout=120)
    index.execute(
        "CREATE TABLE IF NOT EXISTS completed_ranges (range_key TEXT PRIMARY KEY, outputs TEXT NOT NULL)"
    )
    return index


def range_key(source: dict[str, str], esc_gap_seconds: int) -> str:
    return json.dumps([source, esc_gap_seconds], sort_keys=True, separators=(",", ":"))


def indexed_files(index: sqlite3.Connection, key: str, output_dir: Path) -> list[Path]:
    entry = index.execute(
        "SELECT outputs FROM completed_ranges WHERE range_key = ?", (key,),
    ).fetchone()
    if entry is None:
        return []
    files = []
    for relative, size in json.loads(entry[0]):
        path = output_dir / relative
        try:
            if path.stat().st_size != size or not path.is_file():
                return []
        except FileNotFoundError:
            return []
        files.append(path)
    return files


def index_range(index: sqlite3.Connection, key: str, output_dir: Path, paths: list[Path]) -> None:
    files = [(path.relative_to(output_dir).as_posix(), path.stat().st_size) for path in paths]
    index.execute(
        "INSERT OR REPLACE INTO completed_ranges (range_key, outputs) VALUES (?, ?)",
        (key, json.dumps(files)),
    )


def existing_export_matches(path: Path, begin: int, finish: int) -> bool:
    with path.open("rb") as file:
        summary = make_reader(file).get_summary()
        if not summary or not summary.statistics:
            return False
        counts = Counter({
            summary.channels[channel_id].topic: messages
            for channel_id, messages in summary.statistics.channel_message_counts.items()
            if messages
        })
    if missing_flight_data(counts):
        return False
    return find_esc_windows(path, set()) == [(begin, finish)]


def timeline_batch(args: argparse.Namespace, token: str) -> int:
    with closing(export_index(args.output_dir)) as index:
        return export_timeline(args, token, index)


def export_timeline(args: argparse.Namespace, token: str, index: sqlite3.Connection) -> int:
    query = {"start": args.start, "end": args.end, "tolerance": 14}
    if args.project_id:
        query["projectId"] = args.project_id
    coverage = api_json("/data/coverage?" + urlencode(query), token)
    print(f"Foxglove Timeline returned {len(coverage)} imported coverage ranges.", flush=True)
    completed = existing = cached_ranges = skipped = failures = 0
    gap_ns = args.esc_gap_seconds * 1_000_000_000
    for position, span in enumerate(coverage, start=1):
        device = span.get("device") or {}
        device_id = span.get("deviceId") or device.get("id")
        name = device.get("name") or device_id
        if not device_id:
            print(f"[{position}/{len(coverage)}] Skipped coverage with no device ID.", flush=True)
            skipped += 1
            continue
        if re.search(r"(?:^|[-_ ])ground[-_ ]?station(?:$|[-_ ])", name, re.IGNORECASE):
            print(f"[{position}/{len(coverage)}] Skipped ground-station coverage: {name}.", flush=True)
            continue
        start = max(args.start, parse_utc(span["start"]))
        end = min(args.end, parse_utc(span["end"]))
        if start >= end:
            continue
        source = {"deviceId": device_id, "start": start, "end": end}
        if args.project_id:
            source["projectId"] = args.project_id
        print(f"[{position}/{len(coverage)}] {name} {start} to {end}", flush=True)
        try:
            with index:
                # Serialize publish and index updates for simultaneous runs in the same folder.
                index.execute("BEGIN IMMEDIATE")
                key = range_key(source, args.esc_gap_seconds)
                cached = indexed_files(index, key, args.output_dir)
                if cached:
                    cached_ranges += 1
                    existing += len(cached)
                    print(f"  Skipped download. {len(cached)} indexed file(s) already present.", flush=True)
                    continue

                available = cloud_topics(source, token)
                if not available:
                    print("  Could not verify the source topic list.", flush=True)
                    failures += 1
                    continue
                selected = {t for t in available if keep_topic(t, set(), set())}
                timing = {t for t in selected if is_esc_telemetry(t)}
                missing = missing_flight_data(Counter(selected))
                if missing:
                    print(f"  Skipped. Missing {', '.join(missing)}.", flush=True)
                    skipped += 1
                    continue
                with TemporaryDirectory(prefix=".foxglove-", dir=args.output_dir) as scratch:
                    scratch = Path(scratch)
                    original = scratch / "download.mcap"
                    download_mcap(source, original, token, timing, selected)
                    windows = find_esc_windows(original, timing, gap_ns)
                    if not windows:
                        print("  Skipped. No ESC messages in this coverage range.", flush=True)
                        skipped += 1
                    paths = []
                    for begin, finish in windows:
                        stamp = utc_timestamp(begin).replace(":", "-")
                        device_label = re.sub(r"[^A-Za-z0-9._-]", "-", name)
                        parent = args.output_dir / f"device-{device_label}"
                        stem = f"device-{device_label}_{stamp}"
                        output = parent / f"{stem}.propulsion.mcap"
                        if output.is_file() and not existing_export_matches(output, begin, finish):
                            # A wider requested range can share its start with a shorter prior export.
                            end_stamp = utc_timestamp(finish).replace(":", "-")
                            output = parent / f"{stem}_to_{end_stamp}.propulsion.mcap"
                        if output.exists():
                            if existing_export_matches(output, begin, finish):
                                print(f"  Already present: {output.name}", flush=True)
                                paths.append(output)
                                existing += 1
                            else:
                                print(f"  Existing file differs from the requested window: {output.name}",
                                      flush=True)
                                failures += 1
                            continue
                        staged = scratch / "trimmed.mcap"
                        counts = write_trimmed(original, staged, begin, finish, timing, selected)
                        missing = missing_flight_data(counts)
                        if missing:
                            print(f"  Skipped {stamp}. Missing {', '.join(missing)}.", flush=True)
                            skipped += 1
                            continue
                        output.parent.mkdir(parents=True, exist_ok=True)
                        os.link(staged, output)
                        staged.unlink()
                        paths.append(output)
                        print(f"  Saved {output.name} ({sum(counts.values()):,} messages).", flush=True)
                        completed += 1
                    if paths and len(paths) == len(windows):
                        index_range(index, key, args.output_dir, paths)
        except (OSError, ValueError, McapError, http.client.HTTPException) as error:
            print(f"  Export error: {error}", file=sys.stderr, flush=True)
            failures += 1

    print(f"Batch result: {completed} saved, {existing} already present "
          f"({cached_ranges} ranges skipped before download), "
          f"{skipped} skipped for missing data, {failures} errors.", flush=True)
    return int(failures > 0)


def mcap_path(value: str) -> Path:
    path = Path(value)
    if path.suffix.lower() != ".mcap":
        raise argparse.ArgumentTypeError("expected a path ending in .mcap")
    return path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)

    download = modes.add_parser("download", help="Export an MCAP from Foxglove and trim it.")
    selector = download.add_mutually_exclusive_group(required=True)
    selector.add_argument("--recording-id", help="Foxglove recording ID.")
    selector.add_argument("--device-name", help="Exact Foxglove device name.")
    selector.add_argument("--device-id", help="Foxglove device ID.")
    download.add_argument("--start", type=parse_utc, help="Inclusive start in UTC.")
    download.add_argument("--end", type=parse_utc, help="Inclusive end in UTC.")
    download.add_argument("--project-id", help="Foxglove project ID.")

    batch = modes.add_parser("batch", help="Export complete propulsion files from Foxglove Timeline coverage.")
    batch.add_argument("--start", required=True, type=parse_utc, help="Inclusive start in UTC.")
    batch.add_argument("--end", type=parse_utc, default=utc_timestamp(
        int(datetime.now(timezone.utc).timestamp()) * 1_000_000_000
    ), help="Inclusive end in UTC (default: now).")
    batch.add_argument("--project-id", help="Foxglove project ID.")
    batch.add_argument("--output-dir", type=Path, default=Path("."),
                       help="Directory for device folders and the export index (default: current directory).")
    batch.add_argument("--esc-gap-seconds", type=int, default=14,
                       help="Split ESC windows separated by at least this many seconds (default: 14).")

    trim = modes.add_parser("trim", help="Trim an existing local MCAP.")
    trim.add_argument("input", type=mcap_path)
    for mode in (download, trim):
        mode.add_argument("--output", required=True, type=mcap_path)
        mode.add_argument("--esc-topic", action="append", default=[],
                          help="Exact telemetry topic used to set the time bounds. Repeat as needed.")
        mode.add_argument("--keep-topic", action="append", default=[],
                          help="Exact topic to keep in addition to the timing topics. Repeat as needed.")

    args = parser.parse_args()
    if args.mode == "download":
        if bool(args.start) != bool(args.end) or (not args.recording_id and not args.start):
            download.error("provide both --start and --end when setting a time range")
        if args.start and args.start > args.end:
            download.error("--start must be at or before --end")
    if args.mode == "batch" and (args.start >= args.end or args.esc_gap_seconds < 1):
        batch.error("provide an increasing time range and a positive ESC gap")
    return args


def main() -> int:
    args = parse_args()
    try:
        if args.mode == "batch":
            token = os.environ.get("FOXGLOVE_API_KEY", "").strip()
            if not token:
                raise ValueError("Set FOXGLOVE_API_KEY for Foxglove Timeline and download access.")
            return timeline_batch(args, token)

        output = args.output
        esc_topics = set(args.esc_topic)
        keep_topics = set(args.keep_topic)
        if output.exists():
            raise FileExistsError(f"Output already exists: {output}")
        if args.mode == "download":
            token = os.environ.get("FOXGLOVE_API_KEY", "").strip()
            if not token:
                raise ValueError("Set FOXGLOVE_API_KEY to a Foxglove API key with data.stream access.")
            source = {key: value for key, value in (
                ("recordingId", args.recording_id), ("deviceName", args.device_name),
                ("deviceId", args.device_id), ("projectId", args.project_id),
                ("start", args.start), ("end", args.end),
            ) if value is not None}

        output.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(prefix=".foxglove-", dir=output.parent) as work:
            work = Path(work)
            if args.mode == "download":
                input_path = work / "download.mcap"
                download_mcap(source, input_path, token, esc_topics, keep_topics)
            else:
                input_path = args.input

            windows = find_esc_windows(input_path, esc_topics)
            if not windows:
                raise ValueError("No ESC telemetry messages found. Use --esc-topic with the exact topic name.")
            start, end = windows[0]
            staged = work / "trimmed.mcap"
            counts = write_trimmed(input_path, staged, start, end, esc_topics, keep_topics)
            # Publish the completed file without replacing an existing destination.
            os.link(staged, output)

        print(f"ESC log-time window: {utc_timestamp(start)} to {utc_timestamp(end)}")
        print(f"Wrote {sum(counts.values()):,} messages to {output}")
        for topic, count in sorted(counts.items()):
            print(f"  {topic}  {count:,}")
        return 0
    except HTTPError as error:
        print(f"Foxglove API request failed (HTTP {error.code}: {error.reason}).", file=sys.stderr)
    except (OSError, ValueError, McapError, sqlite3.Error, http.client.HTTPException) as error:
        print(f"Error: {error}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
