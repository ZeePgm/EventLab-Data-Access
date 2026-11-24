"""Verify the published historical evidence using only the Python standard library."""

import csv
import hashlib
import json
import math
from pathlib import Path


HERE = Path(__file__).resolve().parent


def rows(name):
    with (HERE / name).open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream, delimiter="\t"))


def require(condition, where):
    if not condition:
        raise ValueError(f"evidence mismatch in {where}")


def check_manifest():
    digests = {}
    for line in (HERE / "SHA256SUMS").read_text(encoding="utf-8").splitlines():
        expected, name = line.split("  ", 1)
        require(name not in digests and Path(name).name == name, name)
        actual = hashlib.sha256((HERE / name).read_bytes()).hexdigest()
        require(expected == actual, name)
        digests[name] = actual
    source = json.loads((HERE / "provenance.json").read_text(encoding="utf-8"))
    for name, original in source["byte_preserved_files"].items():
        require(digests[name] == source["archive_sha256"][original], name)
    return len(digests)


def check_pairs():
    runs = {row["run"]: row for row in rows("runs.tsv")}
    require(len(runs) == 42 and sum(int(row["requests"]) for row in runs.values()) == 2352, "runs.tsv")
    seen = set()
    for pair in rows("paired.tsv"):
        normal, delayed = runs[pair["normal"]], runs[pair["delayed"]]
        require(normal["delay_us"] == "0" and delayed["delay_us"] == "2000", pair)
        for key in ("chains", "rep"):
            require(normal[key] == delayed[key] == pair[key], pair)
        require(normal["requests"] == delayed["requests"] == str(8 * int(pair["chains"])), pair)
        delta = float(delayed["wall_ms"]) - float(normal["wall_ms"])
        require(delta > 0 and math.isclose(delta, float(pair["delta_wall_ms"]), abs_tol=1e-5), pair)
        require(pair["normal"] not in seen and pair["delayed"] not in seen, pair)
        seen.update([pair["normal"], pair["delayed"]])
    require(seen == set(runs), "paired.tsv coverage")
    arrivals = rows("arrival-and-io.tsv")
    require(len(arrivals) == len(runs) and {row["run"] for row in arrivals} == set(runs), "arrival-and-io.tsv")
    for row in arrivals:
        require(row["backing_io_peak"] == "1", row)
    windows = rows("wait-window.tsv")
    require(len(windows) == 7 and sum(int(row["positive_prefix"]) for row in windows) == 853, "wait-window.tsv")
    for row in windows:
        total = float(row["mean_prefix_ms"])
        for left, right in [("mean_other_io_ms", "mean_uncovered_ms"),
                            ("mean_before_source_read_marker_ms", "mean_marker_to_first_submit_ms")]:
            require(math.isclose(float(row[left]) + float(row[right]), total, abs_tol=1e-8), row)


def check_counterfactual():
    visits = rows("counterfactual.tsv")
    require(len(visits) == 16, "counterfactual.tsv")
    for label, expected_final in [("normal", (368, 1030128283)), ("changed-next", (464, 1950933559))]:
        index, acc = 0, 2166136261
        steps = [row for row in visits if row["input"] == label]
        require(len(steps) == 8, label)
        for step, row in enumerate(steps):
            require((int(row["step"]), int(row["requested_record"])) == (step, index), row)
            index = int(row["returned_next"])
            acc = ((acc ^ int(row["returned_value"])) * 16777619 + index) & 0xffffffff
            require(acc == int(row["gpu_accumulator"]), row)
        require((index, acc) == expected_final, label)


if __name__ == "__main__":
    count = check_manifest()
    check_pairs()
    check_counterfactual()
    print(f"Verified {count} published file hashes, 21 timing pairs, 7 wait decompositions and 16 counterfactual/reference steps.")
