"""Re-run the four frozen cases and check raw stock CLI events, golden trace and byte oracle."""
import argparse
import gzip
import hashlib
import json
from pathlib import Path
import subprocess

HERE = Path(__file__).resolve().parent
CASES = json.loads((HERE / "cases.json").read_text(encoding="utf-8"))


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def expected_page(page, generation):
    # Test-side coordinates only. Seed, page, generation and fragment are unambiguous.
    return b"".join(hashlib.shake_256(
        f"EventLab/P0/{CASES['seed']}/{page}/{generation}/{fragment}".encode("ascii")
    ).digest(64) for fragment in range(64))


def jsonl(records):
    # Only JSON syntax changes; file order, numbers, nullable fields and every key survive.
    return b"".join((json.dumps(r, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
                    for r in records)


def read_jsonl(path):
    return [json.loads(line) for line in path.read_bytes().splitlines()]


def check_business(name, case, records):
    by_type = {}
    for r in records:
        by_type.setdefault(r["type"], []).append(r)
    result, = by_type["Result"]
    end, = by_type["StreamEnd"]
    require(end["stop_reason"] == "Completed" and result["host_drained"] and result["device_drained"], name)
    require(result["success"] == (case["exit"] == 0), f"{name}: workload result")
    require(result["replay_passes"] == result["recovery_tasks"] == case["replays"], f"{name}: replay count")
    programs = [[e["physical"][4], e["outcome"]] for e in by_type.get("ProgramOutcome", [])]
    require(programs == case["programs"], f"{name}: program order/outcome {programs}")
    globals_ = {str(e["id"]): e["success"] for e in by_type["GlobalFinished"]}
    require(globals_ == case["globals"], f"{name}: global outcomes {globals_}")
    replay = [e for e in by_type["AttemptLinked"] if e["replay"]]
    require(len(replay) == result["replay_commands"] and bool(replay) == bool(case["replays"]), name)
    if name == "recovery":
        require([e["content"] for e in replay] == [17, 17], "replay must retain both pages")
    if "write_failure" in case:
        require(any(e["op"] == 1 and e["status"] == case["write_failure"]
                    for e in by_type["AttemptDelivered"]), f"{name}: write error")
    if name == "timeout":
        retired, = [e for e in by_type["DluObserved"] if e["change"] == 3]
        require(retired["received_fragments"] == 1 and retired["status"] == 5
                and retired["at"] == retired["deadline"], "timeout deadline/coverage")
    attempts = {r["id"]: r for r in by_type["AttemptStarted"]}
    links = {r["id"]: r for r in by_type["AttemptLinked"]}
    parents = {r["id"]: r["parent"] for r in by_type["WorkDefined"]}
    served = {r["id"]: ["cache", "sense"][r["kind"]] for r in by_type.get("ReadServed", [])}
    devices = by_type["DeviceTrace"]
    fills = {}
    for r in devices:
        if r["action"] == "sense-finish":
            fills[tuple(r["physical"][:5])] = (r["erase_epoch"], r["identity"])
        if r["action"] == "cache-hit":
            fill = fills.get(tuple(r["physical"][:5]))
            require(fill is not None and fill[0] == r["erase_epoch"],
                    f"{name}: cache source has no completed same-epoch fill")
        if r["action"] == "erase-finish":
            fills = {key: fill for key, fill in fills.items() if key[:4] != tuple(r["physical"][:4])}
        if r["action"] == "program-finish":
            fills.pop(tuple(r["physical"][:5]), None)
        if "immediate_source" in r:
            require(r["identity"] not in served and "pending_generation" in r, "ambiguous Pending source")
            served[r["identity"]] = r["immediate_source"]
    seen = set()
    for r in devices:
        if "read_status" not in r:
            continue
        attempt = r["identity"]
        work, = links[attempt]["work"]
        global_id = str(parents[work])
        source, status, page, generation, fragment = case["reads"][global_id]
        require(global_id not in seen, "duplicate read response")
        seen.add(global_id)
        require(served[attempt] == source and r["read_status"] == status, f"{name}: source/status G{global_id}")
        if status:
            require(r["token"] is None, "failed read carried data")
        else:
            require(r["logical"] == [0,0,0,0,page,fragment*64], f"{name}: logical read mapping")
            require(attempts[attempt]["local_byte"] == page*4096 + fragment*64, f"{name}: fixture offset")
            # Baseline token is an additional model invariant, not a byte oracle.
            token = (generation * 0x9e3779b97f4a7c15 & ((1 << 64)-1)) ^ (page*64 + fragment)
            require(r["token"] == token, f"{name}: wrong model token G{global_id}")
    require(seen == case["reads"].keys(), f"{name}: incomplete reads")


def run(command, expected, folder, role):
    result = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
    (folder / (role + ".stdout.txt")).write_bytes(result.stdout)
    (folder / (role + ".stderr.txt")).write_bytes(result.stderr)
    record = {"argv": list(map(str, command)), "exit_code": result.returncode, "expected_exit": expected}
    (folder / (role + ".command.json")).write_text(json.dumps(record, indent=2), encoding="utf-8")
    require(result.returncode == expected, f"{role} exited {result.returncode}, expected {expected}. See {folder}")
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--observer", type=Path, required=True)
    parser.add_argument("--cli", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True, help="new output directory")
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    sums = json.loads((HERE / "golden" / "sha256.json").read_text())
    for name, value in sums["inputs"].items():
        require(digest((HERE / name).read_bytes()) == value, f"frozen input changed: {name}")
    pages = {}
    for page, version in CASES["oracle_pages"]:
        blob = (HERE / "oracle" / f"page-{page}-v{version}.bin").read_bytes()
        require(blob == expected_page(page, version), f"independent oracle mismatch P{page} v{version}")
        pages[f"{page}:{version}"] = digest(blob)
    require(pages == sums["oracle"], "frozen byte vectors changed")
    summary = {"byte_oracle_sha256": pages, "observer_sha256": digest(args.observer.read_bytes()),
               "cli_sha256": digest(args.cli.read_bytes()), "cases": {}}
    for name, case in CASES["cases"].items():
        golden = gzip.decompress((HERE / "golden" / (name + ".jsonl.gz")).read_bytes())
        require(digest(golden) == sums["traces"][name], f"{name}: damaged golden")
        case_dir = out / name
        case_dir.mkdir()
        cli_trace = case_dir / "cli.events.jsonl"
        workload, config = HERE / (name + ".txt"), HERE / "small.ini"
        overrides = [v for opt in case["overrides"] for v in ("--set", opt)]
        cli = run([args.cli.resolve(), workload, "--config", config, *overrides, "--stats-events", cli_trace],
                  case["exit"], case_dir, "cli")
        official = read_jsonl(cli_trace)
        require([e["sequence"] for e in official] == list(range(1,len(official)+1)), "stock event sequence")
        runs = []
        for iteration in (1, 2):
            folder = case_dir / f"run-{iteration}"
            folder.mkdir()
            raw, effective = folder / "model-trace.jsonl", folder / "effective.ini"
            command = run([args.observer.resolve(), config, workload, raw, effective, *case["overrides"]],
                          case["exit"], folder, "observer")
            require(effective.read_bytes() == (HERE / "golden" / (name+".ini")).read_bytes(),
                    f"{name}: effective configuration changed")
            records = read_jsonl(raw)
            require([r for r in records if "schema_version" in r] == official, f"{name}: stock model divergence")
            check_business(name, case, records)
            normalized = jsonl(records)
            require(normalized == golden, f"{name}: normalized trace differs from golden: {folder}")
            runs.append(dict(command, records=len(records), normalized_sha256=digest(normalized)))
        summary["cases"][name] = {"cli": cli, "stock_events": len(official), "runs": runs}
    summary["status"] = "PASS"
    (out / "result.json").write_text(json.dumps(summary, indent=2)+"\n", encoding="utf-8")
    print("PASS: 4 fixtures, 8 independent observer processes, 4 stock CLI controls, 3 independent byte vectors")


if __name__ == "__main__":
    main()
