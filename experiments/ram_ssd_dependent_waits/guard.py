"""Single hardware window with driver, process and registered-run observations on Windows."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import msvcrt
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import xml.etree.ElementTree as ET

import psutil


HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
WORK = REPO.parent
RUNS = WORK / "GPU_RA-local-data/runs"
OLD_BUILD = "v3-ssd-selected-weight-001/j1-build-002"
DESKTOP_BASELINE = "ffb741ec07be2b14ed8443e5f39b7248c5c4c63981e9f4a0b4570fcb11f11f87"
OLD_HASHES = {
    "run.json": "11ba286ba7e99c6afac5c3a1f6536d4e2dca556ae499722b29137ec1ecf513ee",
    "launch.lock": "ab6d4214a993aab80be7dd8d1c24fc78737300c2fb4505991639d1ffd1f821e9",
    "stdout.log": "5c90204a46eabd992729281e432c83f2e984bb5d46707ce00c256c5cdd5d98ee",
}


def sha(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def save(path, data):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(data, stream, indent=2)


def append(path, data):
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(data) + "\n")


@contextmanager
def hardware_window(stage):
    # The kernel releases this byte-range lock if its owner exits.
    with (stage / "hardware-lease.lock").open("a+b") as stream:
        stream.seek(0)
        msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        try:
            yield
        finally:
            stream.seek(0)
            msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)


def leases():
    seen = []
    conflicts = []
    if not RUNS.is_dir():
        raise ValueError("GPU_RA run registry unavailable")
    for identity in sorted(RUNS.glob("*/*/run.json")):
        record = json.loads(identity.read_bytes())
        folder = identity.parent
        lock = folder / "launch.lock"
        name = folder.relative_to(RUNS).as_posix()
        state = record["status"]
        item = dict(id=name, state=state, has_launch_receipt=lock.exists())
        if state == "running" or (lock.exists() and state == "registered"):
            item["command"] = record["command"]
            if name == OLD_BUILD and all((folder/p).is_file() and sha(folder/p)==s for p,s in OLD_HASHES.items()):
                item.update(kind="historical-build-marker", hashes=OLD_HASHES,
                            limitation="Final build output retained. No historical controller drain receipt. Current activity assessed by process, compiler and driver probes.")
            else:
                conflicts.append(name)
        seen.append(item)
    if not seen:
        raise ValueError("GPU_RA run registry empty")
    return dict(records=seen, conflicts=conflicts)


def relevant(name, path, command):
    name = name.lower()
    path = (path or "").replace("\\", "/").lower()
    cmd = (command or "").replace("\\", "/").lower()
    if name in {"cl.exe", "nvcc.exe", "ninja.exe", "ctest.exe"} or name.startswith(("realgpu", "hbflab_gpu", "hbf_gpu")):
        return True
    if path.startswith(WORK.as_posix().lower() + "/") and name.endswith(".exe"):
        return True
    launchers = {"python.exe","pythonw.exe","pwsh.exe","powershell.exe","cmd.exe","cmake.exe"}
    if name not in launchers:
        return False
    markers = ("gpu_ra", "gpu_acess", "gpu_access", "realgpuacess", "v3-ssd-selected-weight-001", "realgpu_llama")
    return any(marker in path or marker in cmd for marker in markers)


def cim_processes():
    # Keep unrelated users' command lines out of persistent evidence.
    script = ("$ErrorActionPreference='Stop';$self=$PID;$rows=@(Get-CimInstance Win32_Process | "
              "Where-Object {$_.ProcessId -ne $self} | Select-Object Name,ProcessId,ExecutablePath,CommandLine);"
              "ConvertTo-Json -Depth 2 -Compress -InputObject $rows")
    argv = ["powershell.exe", "-NoProfile", "-Command", script]
    result = subprocess.run(argv, capture_output=True, timeout=30)
    if result.returncode:
        raise RuntimeError("CIM process inventory failed: " + result.stderr.decode(errors="replace")[:500])
    rows = json.loads(result.stdout)
    if not any(r["ProcessId"] == 4 and r["Name"].lower() == "system" for r in rows):
        raise RuntimeError("CIM process inventory incomplete")
    return dict(argv=argv, exit_code=result.returncode, count=len(rows),
                relevant=[r for r in rows if relevant(r["Name"], r["ExecutablePath"], r["CommandLine"])])


def driver(stage):
    normal = json.loads((stage / "protocol.json").read_bytes())["normal"]
    def query(fields):
        argv = [shutil.which("nvidia-smi"), "-i", normal["gpu"], fields, "--format=csv,noheader,nounits"]
        result = subprocess.run(argv, capture_output=True, text=True, timeout=20, check=True)
        return dict(argv=argv, exit_code=result.returncode, rows=result.stdout.splitlines())
    gpu = query("--query-gpu=uuid,driver_version,driver_model.current,name,compute_cap,utilization.gpu,memory.free")
    apps = query("--query-compute-apps=pid,process_name,used_gpu_memory")
    baseline = stage/"guard-preflight-001.jsonl"
    if sha(baseline) != DESKTOP_BASELINE:
        raise ValueError("WDDM desktop enrollment changed")
    enrolled = {tuple(r.split(", ",2)[:2]) for r in json.loads(baseline.read_bytes())["driver"]["apps"]["rows"]}
    xml_argv = [shutil.which("nvidia-smi"),"-q","-x","-i",normal["gpu"]]
    raw = subprocess.run(xml_argv,capture_output=True,timeout=20,check=True)
    root = ET.fromstring(raw.stdout)
    typed = [{"pid":p.findtext("pid"),"path":p.findtext("process_name"),"type":p.findtext("type")}
             for p in root.findall(".//gpu/processes/process_info")]
    by_key = {(p["pid"],p["path"]):p["type"] for p in typed}
    current = {tuple(r.split(", ",2)[:2]) for r in apps["rows"]} | set(by_key)
    conflicts = sorted(key for key in current if key not in enrolled or by_key.get(key)!="C+G")
    uuid, version, model, name, cc, usage, free = [s.strip() for s in gpu["rows"][0].split(",")]
    disk = shutil.disk_usage(stage).free
    host = psutil.virtual_memory().available
    if ((uuid,version,model,cc)!=(normal["gpu"],normal["driver"],"WDDM",normal["compute_capability"])
            or "RTX 5070" not in name or int(free)<normal["minimums"]["gpu_free_mib"]
            or disk<normal["minimums"]["disk_bytes"] or host<normal["minimums"]["host_bytes"]):
        raise RuntimeError("hardware admission or headroom changed")
    return dict(gpu=gpu, apps=apps, types=typed, types_argv=xml_argv, types_exit=raw.returncode,
                baseline_sha256=DESKTOP_BASELINE, conflicts=conflicts, disk_free=disk, host_free=host)


def snapshot(stage, log, phase):
    began = time.time_ns()
    registry, cim, hardware = leases(), cim_processes(), driver(stage)
    result = dict(phase=phase,began_unix_ns=began,ended_unix_ns=time.time_ns(),leases=registry,
                  process=cim,driver=hardware)
    append(log,result)
    if registry["conflicts"] or cim["relevant"] or hardware["conflicts"]:
        raise RuntimeError("occupied hardware window, see " + str(log))


def poll_competitors(owner, known):
    # Avoid querying CUDA or using CIM in the measured interval.
    if owner.is_running():
        try:
            known.update(owner.children(recursive=True))
        except psutil.NoSuchProcess:
            pass
    allowed = {p.pid for p in known if p.is_running()} | {owner.pid}
    conflicts = []
    for proc in psutil.process_iter(["pid","name","exe"]):
        a = proc.info
        if a["pid"] in allowed or not a["name"]:
            continue
        cmd = ""
        try:
            if a["name"].lower() in {"pwsh.exe","powershell.exe","python.exe","pythonw.exe","cmd.exe","cmake.exe"}:
                cmd = subprocess.list2cmdline(proc.cmdline())
        except (psutil.AccessDenied, psutil.NoSuchProcess):
            pass
        if relevant(a["name"],a["exe"],cmd):
            conflicts.append(dict(pid=a["pid"],name=a["name"],exe=a["exe"],command=cmd))
    return dict(unix_ns=time.time_ns(),count=len(psutil.pids()),allowed=sorted(allowed),conflicts=conflicts)


def run_process(output, name, argv, timeout, env=None, guarded_stage=None):
    log = output / (name + ".log")
    audit = output / (name + ".guard.jsonl")
    if guarded_stage:
        snapshot(guarded_stage, audit, "before")
    known = set()
    reason = ""
    observations = []
    with log.open("xb") as stream:
        utc = time.time_ns()
        qpc = time.perf_counter_ns()
        proc = subprocess.Popen(argv,cwd=REPO,env=env,stdout=stream,stderr=subprocess.STDOUT)
        try:
            owner = psutil.Process(proc.pid) if guarded_stage else None
        except psutil.NoSuchProcess:
            owner = None
        try:
            if guarded_stage and owner:
                while proc.poll() is None:
                    obs = poll_competitors(owner, known)
                    observations.append(obs)
                    if obs["conflicts"]:
                        reason="competing process"
                        break
                    remaining = timeout - (time.perf_counter_ns()-qpc)/1e9
                    if remaining <= 0:
                        reason="deadline"
                        break
                    try:
                        proc.wait(timeout=min(1.0,remaining))
                    except subprocess.TimeoutExpired:
                        continue
            else:
                proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            reason="deadline"
        except Exception as exc:
            reason=repr(exc)
        if reason:
            if owner and owner.is_running():
                known.update(owner.children(recursive=True))
            for child in known:
                if child.is_running():
                    child.kill()
            if proc.poll() is None:
                proc.kill()
        rc=proc.wait(timeout=30)
        end=time.perf_counter_ns()
        done=time.time_ns()
    if known:
        _,alive=psutil.wait_procs(known,timeout=30)
        if alive:
            reason=reason or ("surviving owned children " + str([c.pid for c in alive]))
    record=dict(id=name,argv=argv,cwd=str(REPO),pid=proc.pid,exit_code=rc,timeout=reason=="deadline",reason=reason,
                timeout_s=timeout,clock="time.perf_counter_ns/Windows QPC",start_qpc_ns=qpc,end_qpc_ns=end,
                elapsed_ns=end-qpc,started_unix_ns=utc,ended_unix_ns=done,log=str(log),log_sha256=sha(log))
    append(output/"commands.jsonl",record)
    if guarded_stage:
        append(audit,dict(phase="active",samples=observations))
        snapshot(guarded_stage,audit,"after")
    if reason or rc or end<=qpc:
        raise RuntimeError(f"{name} exit {rc}, reason {reason}")
    return record


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage",type=Path)
    parser.add_argument("output",type=Path)
    parser.add_argument("--timeout",type=int,default=1200)
    parser.add_argument("argv",nargs=argparse.REMAINDER)
    args=parser.parse_args()
    argv=args.argv[1:] if args.argv[:1]==["--"] else args.argv
    if not argv or not 0<args.timeout<=1200:
        parser.error("provide a bounded command after --")
    args.output.mkdir(parents=True,exist_ok=False)
    with hardware_window(args.stage):
        run_process(args.output,"guarded",argv,args.timeout,guarded_stage=args.stage)
