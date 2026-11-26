"""Reproduce the distinction between worker issue and a native operation in cpu-002."""
import csv
import hashlib
import json
from pathlib import Path
import sys


here = Path(__file__).resolve().parent
repo = here.parents[2]
stage = repo.parent / "experiments/ram-plan/r3"
run = stage / "cancel/runs/cpu-002"
inputs = {}


def read(path):
    data = path.read_bytes()
    inputs[str(path)] = hashlib.sha256(data).hexdigest()
    return data


def rows(path):
    return list(csv.DictReader(read(path).decode("utf-8-sig").splitlines(), delimiter="\t"))


def one(records, **conditions):
    [r] = [r for r in records if all(r[k] == v for k, v in conditions.items())]
    return r


binding = json.loads(read(run / "binding.json"))
report = {
    "stage": "GR3", "status": "NOT_ACCEPTED", "item": "RAM22",
    "scope": "cpu-002 worker-issued ownership passed; cancellation during a started physical transfer unobserved",
    "candidate": binding["build_head"], "native_control": {},
    "R0_worker_issue_definition": json.loads(read(repo / "validation/ram-r0/fixtures/design.json"))["F-LATE"]["issued"]
        if "F-LATE" in json.loads(read(repo / "validation/ram-r0/fixtures/design.json")) else
        next(s.strip() for s in read(repo / "validation/ram-r0/fixtures/design.json").decode().splitlines() if '"ssd_gate"' in s and '"issued"' in s),
    "R0_native_clock": json.loads(read(repo/"validation/ram-r0/clock-schema.json"))["overlap"],
    "plan_reference": "EventLab_SSD_Access_RAM_Backend_Experiment_Plan.md, RAM22, operation and negative",
    "next": "Preserve the worker-issued trial. Add actual RAM-transfer and native SSD-operation holdings, cancel while held, demonstrate definitive completion and retain the original owners through last use.",
    "others": "RAM19–21, RAM23–24 are not adjudicated by this finding.",
}
for medium in ("host-ram", "physical-ssd"):
    name = medium + "-issued"
    directory = Path(binding["raw"][name])
    owner = rows(directory / "backing.read.tsv")
    client = rows(directory / "client.tsv")
    physical = rows(directory / "backing.io.tsv")
    source = one(owner, parent="2", event="source-read")
    cancel_ns = int(one(owner, parent="2", event="cancel-accepted")["wall_ns"])
    held = one(client, read_id="2", event="issued-still-owned")
    submit = one(physical, job=source["job"], event="submit", action="read")
    complete = one(physical, job=source["job"], event="complete", action="read")
    release_ns = int(one(client, read_id="2", event="release-worker")["wall_ns"])
    assert int(held["read_jobs"]) == int(held["parent_slots"]) == 1
    assert cancel_ns <= int(held["wall_ns"]) <= release_ns < int(submit["wall_ns"]) <= int(complete["wall_ns"])
    report["native_control"][medium] = {
        "source_job": source["job"], "source_slot": submit["extent"], "source_generation": submit["generation"],
        "cancel_ns": cancel_ns, "release_worker_ns": release_ns, "native_submit_ns": int(submit["wall_ns"]),
        "native_complete_ns": int(complete["wall_ns"]), "cancel_before_native_submission_ns": int(submit["wall_ns"])-cancel_ns,
        "actual_bytes": int(complete["actual_bytes"]), "request_slots_held": int(held["parent_slots"]),
        "command": json.loads(read(run / f"execute-{name}.json"))["argv"],
    }
report["raw_sha256"] = inputs
report["invocation"] = [sys.executable, "-B", str(Path(__file__).resolve()), *sys.argv[1:]]
with Path(sys.argv[1]).open("x", encoding="utf-8") as dest:
    json.dump(report, dest, ensure_ascii=False, indent=2)
    dest.write("\n")
print(report["status"], report["item"])
