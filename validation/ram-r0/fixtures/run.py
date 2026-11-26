"""Run fixture preflight; each invocation requires a fresh receipt directory."""
import argparse
import hashlib
import json
import re
import subprocess
import sys
import time
from pathlib import Path


HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]


def dump(path, value):
    path.write_bytes((json.dumps(value, indent=2) + "\n").encode())


def run(out, label, argv, expected):
    log = out / (label + ".log")
    start = time.monotonic_ns()
    with log.open("xb") as stream:
        proc = subprocess.Popen(argv, cwd=REPO, stdout=stream, stderr=subprocess.STDOUT)
        terminal = "exit"
        try:
            proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            terminal = "timeout-killed-and-waited"
    record = {"cwd": str(REPO), "argv": list(map(str, argv)), "env_overrides": {},
              "pid": proc.pid, "timeout_s": 30, "elapsed_ns": time.monotonic_ns()-start,
              "clock": "host monotonic", "terminal": terminal, "exit_code": proc.returncode,
              "expected_exit": expected, "log": log.name, "log_sha256": hashlib.sha256(log.read_bytes()).hexdigest()}
    dump(out / (label + ".command.json"), record)
    if proc.returncode != expected or terminal != "exit":
        raise ValueError(f"{label}: expected {expected}, got {proc.returncode} ({terminal}); see {log}")
    return log.read_text(encoding="utf-8", errors="replace")


def vectors(out):
    path = out / "payloads"
    run(out, "generate", [sys.executable, "-B", HERE / "generate.py", path], 0)
    argv = [sys.executable, "-B", HERE / "verify.py", path]
    run(out, "verify", argv, 0)
    for name, diagnostic in (("byte", "byte 17,"), ("next", "next 81 != 80"),
                             ("oracle-input", "F-BYTES/cross-page: byte"), ("fallback", "F-GPU/B parent 0 lane 0")):
        output = run(out, "reject-" + name, [*argv, "--inject", name], 1)
        if diagnostic not in output:
            raise ValueError(f"wrong rejection reason for {name}: {output}")


def check_model(case, events, stdout):
    expected = case["expected"]
    outcomes = {row["id"]: row for row in events if row["type"] == "GlobalFinished"}
    required = {int(line.split()[1]): True for line in case["workload"]}
    for request, kind, *_ in expected.get("reads", []):
        required[request] = kind != "PendingWriteMissing"
    if "terminal_failure" in expected:
        request, reason = expected["terminal_failure"]
        required[request] = False
        if outcomes[request]["reason"] != reason:
            raise ValueError(f"{case['name']}: wrong recovery failure {outcomes[request]}")
    if ({i: row["success"] for i, row in outcomes.items()} != required
            or len(outcomes) != sum(e["type"] == "GlobalFinished" for e in events)):
        raise ValueError(f"{case['name']}: incorrect or duplicated logical completions {outcomes}")
    served = {e["id"]: e["kind"] for e in events if e["type"] == "ReadServed"}
    work_parent = {e["id"]: e["parent"] for e in events if e["type"] == "WorkDefined"}
    links = {e["id"]: e["work"] for e in events if e["type"] == "AttemptLinked"}
    reads = {}
    for event in events:
        if event["type"] == "AttemptDelivered" and event["op"] == 0:
            identity = event["id"]
            parent = work_parent[links[identity][0]]
            if parent in reads:
                raise ValueError(f"{case['name']}: duplicate read {parent}")
            reads[parent] = (served.get(identity), event["status"])
    # Pending reads bypass ReadServed; the fixed received fragment, missing status and
    # absence of cache/sense are independent witnesses in this stock CLI stream.
    kinds = {"Nand": (1, 0), "Cache": (0, 0), "Pending": (None, 0), "PendingWriteMissing": (None, 10)}
    if reads != {row[0]: kinds[row[1]] for row in expected.get("reads", [])}:
        raise ValueError(f"{case['name']}: cold/hit/forwarding events differ {reads}")
    if case["name"] == "pending":
        first_arrival = [e["at"] for e in events if e["type"] == "DluObserved" and e["received_fragments"] == 1]
        if not first_arrival or min(first_arrival) >= 100000:
            raise ValueError("pending fixture never observed the first fragment before the read")
    count = int(re.search(r" replay_passes=(\d+)", stdout).group(1))
    if count != expected.get("replay_passes", 0):
        raise ValueError(f"{case['name']}: replay passes {count}")
    if "STOP Completed " not in stdout or "host_drained=1 device_drained=1" not in stdout:
        raise ValueError(f"{case['name']}: missing terminal/drain")
    return {"globals": required, "read_service_kind_and_status": reads, "replay_passes": count}


def models(out, path, cli):
    cases = json.loads((path / "design.json").read_bytes())["F-MODEL"]["cases"]
    results = []
    for case in cases:
        directory = out / case["name"]
        directory.mkdir()
        source = path / "F-MODEL"
        events = directory / "events.jsonl"
        argv = [cli, source / (case["name"] + ".txt"), "--config", source / "small.ini"]
        for override in case["overrides"]:
            argv.extend(["--set", override])
        argv.extend(["--stats-events", events, "--dump-config", directory / "effective.ini"])
        expected_exit = 2 if case["name"] in ("pending", "recovery-missing") else 0
        try:
            log = run(directory, "cli", argv, expected_exit)
            rows = [json.loads(line) for line in events.read_bytes().splitlines()]
            results.append({"case": case["name"], "checks": check_model(case, rows, log)})
        except (ValueError, KeyError, OSError) as error:
            results.append({"case": case["name"], "error": str(error)})
    dump(out / "model-checks.json", results)
    errors = [row for row in results if "error" in row]
    if errors:
        raise ValueError(str(errors))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["vectors", "models"])
    parser.add_argument("receipt", type=Path)
    parser.add_argument("--payloads", type=Path)
    parser.add_argument("--cli", type=Path)
    args = parser.parse_args()
    out = args.receipt.resolve()
    out.mkdir(parents=True, exist_ok=False)
    files = [HERE / name for name in ("design.json", "generate.py", "verify.py", "run.py", "manifest.json")]
    if args.action == "models":
        if not args.cli or not args.payloads:
            parser.error("models requires --cli and --payloads")
        files.append(args.cli.resolve(strict=True))
    dump(out / "inputs.json", {"argv": [sys.executable, *sys.orig_argv[1:]], "cwd": str(Path.cwd()),
                               "python_version": sys.version,
                               "files": [{"path": str(p), "size": p.stat().st_size,
                                          "sha256": hashlib.sha256(p.read_bytes()).hexdigest()} for p in files]})
    if args.action == "vectors":
        vectors(out)
    else:
        models(out, args.payloads.resolve(), args.cli.resolve())
    print(f"{args.action}: all fixture checks completed; receipts {out}")


if __name__ == "__main__":
    main()
