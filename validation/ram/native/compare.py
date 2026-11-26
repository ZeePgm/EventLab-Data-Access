"""Audit concrete-SSD versus ByteStore-SSD from both immutable R1 runs."""
import argparse
import json
from pathlib import Path

from verify import require, tsv, verify


def evidence(directory, fixtures):
    result = verify(directory, fixtures, None)
    frozen = json.loads((directory/"freeze.json").read_bytes())
    commands = [json.loads(line) for line in (directory/"commands.jsonl").read_text().splitlines()]
    by_label = {Path(r["log"]["path"]).stem: r for r in commands}
    for case in frozen["cases"] + ["configure", "build", "verify"]:
        rec = by_label[case]
        require(rec["exit_code"] == 0 and not rec["termination_reason"], "missing successful terminal")
    reasons = {"short-page":"length disagreement", "wrong-generation":"byte mismatch at offset",
               "early-reuse":"action/release/reuse order", "model-error":"wrong error class/terminal",
               "shadow":"physical evidence missing"}
    for mutation, message in reasons.items():
        rec = by_label["reject-" + mutation]
        tail = (directory / Path(rec["log"]["path"]).name).read_text().splitlines()[-1]
        require(rec["exit_code"] == 1 and not rec["termination_reason"] and
                tail.startswith("ValueError: " + message), f"unexpected negative outcome: {mutation}")
    # Deterministic single-worker, sequential submissions. Sessions/generations
    # in this component witness start fresh in every process with identical input.
    trace = {}
    for path in sorted(directory.glob("*/backing.bin.io.tsv")):
        rows = tsv(path)
        trace[path.parent.name] = [{k:v for k,v in row.items() if k != "wall_ns"} for row in rows]
    return frozen, result, trace


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("fixture_bytes", type=Path)
    args = parser.parse_args()
    old, old_result, old_trace = evidence(args.before, args.fixture_bytes)
    new, new_result, new_trace = evidence(args.after, args.fixture_bytes)
    require(old["before_abstraction"] and not new["before_abstraction"], "missing interface transition")
    for k in ("cases", "negative", "fixtures", "sources", "volume_guid", "mode", "limits"):
        require(old[k] == new[k], f"changed witness {k}")
    require(old_result == new_result, "independent bytes or operation counts differ")
    require(old_trace == new_trace, "pre/post native action, extent, generation, size or status mismatch")
    print(json.dumps({"concrete_run": str(args.before), "port_run": str(args.after),
        "frozen_protocol_match": True, "native_trace_rows_compared": {k:len(v) for k,v in old_trace.items()},
        "byte_and_operation_review": old_result}, indent=2))
