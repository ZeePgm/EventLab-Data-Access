"""Run the same existing SSD clients against independent R0 bytes in fresh directories."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time


HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]
SCENARIOS = {
    "sense_cache_origin": "read_data", "parent_read_aggregate": "read_data",
    "pending_missing_read": "read_data", "read_version_invalidation": "read_data",
    "retention_prefix_replay": "recovery_data", "retention_eviction": "recovery_data",
    "backend_error_completion": "recovery_data", "late_io_generation": "recovery_data",
    "write_admission_trace": "write", "program_snapshot_error": "write",
}


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def save(path, obj):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(obj, stream, indent=2)
        stream.write("\n")


def command(out, label, argv, deadline=120):
    log = out/(label+".log")
    begin = time.monotonic_ns()
    with log.open("xb") as f:
        proc = subprocess.Popen(list(map(str, argv)), cwd=REPO, stdout=f, stderr=subprocess.STDOUT)
        timed_out = False
        try:
            proc.wait(deadline)
        except subprocess.TimeoutExpired:
            timed_out = True
            subprocess.run(["taskkill", "/PID", str(proc.pid), "/T", "/F"], check=False, timeout=30,
                           stdout=f, stderr=subprocess.STDOUT)
            proc.wait(timeout=30)
    save(out/(label+".command.json"), dict(cwd=str(REPO), argv=list(map(str,argv)), pid=proc.pid,
         timeout_seconds=deadline, timed_out=timed_out, host_elapsed_ns=time.monotonic_ns()-begin,
         exit_code=proc.returncode, terminal="wait returned", log=log.name, log_sha256=digest(log)))
    if proc.returncode or timed_out or log.stat().st_size > 16*1024**2:
        raise RuntimeError(f"{label}: see {log}")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bin", type=Path, required=True)
    p.add_argument("--fixtures", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    if shutil.disk_usage(out).free < 8 * 1024**3:
        raise RuntimeError("SSD free space below source baseline")
    bin_dir = args.bin.resolve(strict=True)
    fixture = args.fixtures.resolve(strict=True)
    oracle = out/"oracle"
    oracle.mkdir()
    manifest = {r["path"]:r["sha256"] for r in json.loads((REPO/"validation/ram-r0/fixtures/manifest.json").read_bytes())}
    pages = []
    for ver, page in [(17,0),(17,1),(18,0)]:
        name = f"F-BYTES/object-1-v{ver}.bin"
        src = fixture/name
        if digest(src) != manifest[name]:
            raise ValueError("unbound fixture input "+name)
        dst = oracle/f"page-{page}-v{ver}.bin"
        dst.write_bytes(src.read_bytes()[4096*page:4096*(page+1)])
        pages.append(dict(input=str(src),input_sha256=digest(src),page=page,
                          output=dst.name,output_sha256=digest(dst)))
    executables = {s:bin_dir/f"hbf_eventlab_{family}_tests.exe" for s,family in SCENARIOS.items()}
    save(out/"freeze.json", dict(cases=list(SCENARIOS),binary={s:dict(path=str(x),sha256=digest(x))
         for s,x in executables.items()}, fixture=pages, storage="each client CREATE_NEW in dedicated physical subdir",
         deadline_sec=120,log_limit_bytes=16*1024**2,min_free_bytes=8*1024**3,
         comparison="core model events, ticks, source, versions, logical terminals and full expected pages; native timing and number of asynchronous Pending snapshots may vary"))
    powershell = Path(os.environ["SystemRoot"])/"System32/WindowsPowerShell/v1.0/powershell.exe"
    command(out, "volume", [powershell,"-NoProfile","-File", REPO/"acceptance/ssd_volume.ps1","-Directory", out], 30)
    volume = json.loads((out/"volume.log").read_text(encoding="utf-8-sig"))
    if volume["media"] != "SSD" or volume["volume_guid_path"].lower() != "\\\\?\\volume{dd9de56f-973a-448d-8500-984a57ecf416}\\":
        raise RuntimeError("wrong physical volume")
    for scenario, exe in executables.items():
        folder = out/scenario
        folder.mkdir()
        command(folder, "client", [exe, scenario, folder, oracle])
    print(f"{len(executables)} native client runs completed under {out}")


if __name__ == "__main__":
    main()
