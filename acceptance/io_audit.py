"""Verify aligned SSD actions and match each selected read source to its physical job."""
import csv
from collections import Counter


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def check_io_audit(path, file_bytes, alignment, expect_no_actions=False):
    identity = ("session", "job_slot", "job", "action", "region", "extent",
                "generation", "offset", "expected_bytes")
    pending, completed = {}, set()
    events = Counter()
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream, delimiter="\t")
        columns = set(identity) | {"wall_ns", "event", "actual_bytes", "status", "system_error"}
        require(columns.issubset(reader.fieldnames or []), f"missing I/O audit columns: {path}")
        for row in reader:
            event = row["event"]
            require(event and None not in row and all(row[k] is not None for k in columns),
                    f"incomplete audit record at {path}:{reader.line_num}")
            events[event] += 1
            if event not in ("submit", "complete"):
                continue
            key = tuple(row[field] for field in identity)
            offset, length, actual = map(int, (row["offset"], row["expected_bytes"], row["actual_bytes"]))
            require(row["action"] in ("read", "write") and length == 4096 and 0 <= actual <= length
                    and 0 <= offset <= file_bytes - length and offset % alignment == 0,
                    f"invalid native submission/completion at {path}:{reader.line_num}")
            timestamp = int(row["wall_ns"])
            if event == "submit":
                require(key not in pending and key not in completed and actual == 0,
                        f"duplicate or malformed native submission at {path}:{reader.line_num}")
                pending[key] = timestamp
            else:
                require(key in pending and timestamp >= pending.pop(key),
                        f"unmatched or reordered native completion at {path}:{reader.line_num}")
                require(row["status"] != "Ok" or (actual == length and int(row["system_error"]) == 0),
                        f"native completion marked a partial transfer successful at {path}:{reader.line_num}")
                completed.add(key)
    if expect_no_actions:
        require(not events, f"closed, never-submitted Pending page issued an action: {path}")
    else:
        require(events, f"missing I/O records in {path}")
    require(not pending and events["submit"] == events["complete"] == len(completed),
            f"missing or unpaired I/O records in {path}")
    return {"events": dict(events), "matched_native_transfers": len(completed)}


def check_read_sources(file):
    def rows(suffix):
        with file.with_suffix(suffix).open(encoding="utf-8", newline="") as stream:
            return list(csv.DictReader(stream, delimiter="\t"))

    native = {}
    for row in rows(".bin.io.tsv"):
        identity = tuple(row[key] for key in ("job", "action", "region", "extent", "generation", "offset"))
        native.setdefault(identity, set()).add(row["event"])
    locations = {"pending": "Pending", "cache": "Cache", "nand": "Nand", "erased-nand": "Nand"}
    regions = ["InputRetention", "Pending", "Nand", "Cache", "Temporary"]
    counts = Counter()
    checked = set()
    for row in rows(".bin.read.tsv"):
        event = row["event"]
        if event not in ("source-read", "cache-write", "erased-template-write"):
            continue
        region = regions[int(row["region"])]
        expected = locations[row["source"]] if event == "source-read" else (
            "Cache" if event == "cache-write" else "Nand")
        require(region == expected, f"read selected {expected} but dispatched to {region}: {file}")
        action = "read" if event == "source-read" else "write"
        key = (row["job"], action, region, row["extent"], row["allocation_generation"], row["file_offset"])
        events = native.get(key, set())
        require(key not in checked and ({"submit", "complete"} <= events or "cancelled_queued" in events),
                f"read handoff has no distinct matching physical action or queued cancellation: {key}, {file}")
        checked.add(key)
        counts[(event, region, "executed" if "complete" in events else "cancelled_queued")] += 1
    return [{"event": op, "region": region, "outcome": result, "count": n}
            for (op, region, result), n in sorted(counts.items())]
