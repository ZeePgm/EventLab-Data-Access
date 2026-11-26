"""Run in a fresh admitted SSD directory. Keep inputs, commands, failures and raw outputs."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import zipfile

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]
VS = Path("C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools")
CMAKE = VS/"Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin/cmake.exe"
BASE = "ada0d24642afb6703f7097808d19401f0ca1970a"
CASES = ["bytes", "locked-read", "short-read", "short-write", "error"]
MUTATIONS = ["short-page", "wrong-generation", "early-reuse", "model-error", "shadow"]


def identity(p):
    with p.open("rb") as stream:
        return dict(path=str(p), bytes=p.stat().st_size, sha256=hashlib.file_digest(stream,"sha256").hexdigest())


def save(p, value):
    with p.open("x",encoding="utf-8") as f:
        json.dump(value,f,indent=2)
        f.write("\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("new_run",type=Path)
    parser.add_argument("--libraries",type=Path,required=True)
    parser.add_argument("--fixtures",type=Path,required=True,help="R0.4 fixture root")
    parser.add_argument("--baseline",action="store_true")
    args = parser.parse_args()
    out = args.new_run.resolve()
    libs = args.libraries.resolve(strict=True)
    fixtures = args.fixtures.resolve(strict=True)
    out.mkdir(parents=True,exist_ok=False)
    env = os.environ.copy()
    env.update(PYTHONDONTWRITEBYTECODE="1",MSBUILDDISABLENODEREUSE="1",VSLANG="1033")
    def execute(label, cmd, timeout, expected=0):
        argv = list(map(str,cmd))
        log = out/(label+".log")
        start = time.monotonic_ns()
        with log.open("xb") as stream:
            proc = subprocess.Popen(argv,env=env,cwd=REPO,stdout=stream,stderr=subprocess.STDOUT)
            reason = ""
            while proc.poll() is None:
                if (time.monotonic_ns()-start > timeout*10**9 or log.stat().st_size > 16*1024**2):
                    reason = "timeout/log cap"
                    subprocess.run(["taskkill","/PID",str(proc.pid),"/T","/F"], capture_output=True, timeout=30)
                    break
                time.sleep(.1)
            proc.wait(timeout=30)
        rec = dict(argv=argv,cwd=str(REPO),pid=proc.pid,timeout_s=timeout,host_elapsed_ns=time.monotonic_ns()-start,
                   exit_code=proc.returncode,expected_exit=expected,termination_reason=reason,log=identity(log))
        with (out/"commands.jsonl").open("a",encoding="utf8") as f:
            f.write(json.dumps(rec)+"\n")
        print(label,proc.returncode,flush=True)
        if proc.returncode != expected or reason:
            raise RuntimeError(f"{label} failed; raw at {log}")
        return log
    if shutil.disk_usage(out).free < 8*1024**3:
        raise ValueError("insufficient disk space")
    fixture_manifest = fixtures/"manifest.json"
    if fixture_manifest.read_bytes() != (REPO/"validation/ram-r0/fixtures/manifest.json").read_bytes():
        raise ValueError("unbound fixture manifest")
    for record in json.loads(fixture_manifest.read_bytes()):
        if record["path"].startswith("F-BYTES/") and identity(fixtures/record["path"])["sha256"] != record["sha256"]:
            raise ValueError("fixture input differs from frozen hash")
    headers = REPO/"include"
    if args.baseline:
        execute("git-archive", ["git","archive","--format=zip","-o",out/"headers.zip",BASE,"include"], 60)
        with zipfile.ZipFile(out/"headers.zip") as z:
            z.extractall(out/"baseline")
        headers = out/"baseline/include"
    git = execute("head", ["git","rev-parse","HEAD","HEAD^{tree}"],30)
    profile = dict(before_abstraction=args.baseline,git=git.read_text().splitlines(),cases=CASES,negative=MUTATIONS,
        core_source=BASE if args.baseline else str(REPO),fixtures=identity(fixture_manifest),
        headers=[identity(p) for p in sorted((headers/"hbf_eventlab/data").glob("*.hpp"))],
        libraries=[identity(libs/n) for n in ("hbf_eventlab_data.lib","hbf_eventlab.lib")],
        sources=[identity(HERE/n) for n in ("witness.cpp","CMakeLists.txt","verify.py","run.py")],
        volume_guid="\\\\?\\Volume{dd9de56f-973a-448d-8500-984a57ecf416}\\",
        mode="exclusive new, physical SSD, 4096 B logical data page, NO_BUFFERING|OVERLAPPED; no explicit file flush",
        limits={"configure_s":120,"build_s":240,"case_s":30,"verifier_s":30,"disk_floor_bytes":8*1024**3,
                "log_max_bytes":16*1024**2,"round_trip_pages":9,"round_trip_jobs_buffers_work_pages":2},
        env_overrides={k:env[k] for k in ("PYTHONDONTWRITEBYTECODE","MSBUILDDISABLENODEREUSE","VSLANG")})
    save(out/"freeze.json",profile)
    execute("volume",["powershell.exe","-NoProfile","-File",REPO/"acceptance/ssd_volume.ps1","-Directory",out],30)
    volume = json.loads((out/"volume.log").read_bytes().decode("utf-8-sig"))
    if volume["media"] != "SSD" or volume["volume_guid_path"].lower() != profile["volume_guid"].lower():
        raise ValueError("wrong SSD")
    build = out/"build"
    execute("configure",[CMAKE,"-S",HERE,"-B",build,"-G","Visual Studio 17 2022","-A","x64",
        "-DCMAKE_GENERATOR_INSTANCE="+str(VS),"-DEVENTLAB_HEADERS="+headers.as_posix(),
        "-DEVENTLAB_LIBS="+libs.as_posix(),"-DR0_CONCRETE_BASELINE="+("ON" if args.baseline else "OFF")],120)
    execute("build",[CMAKE,"--build",build,"--config","Release","--parallel","2"],240)
    exe = build/"Release/ram_native_witness.exe"
    save(out/"binary.json",identity(exe))
    for case in CASES:
        execute(case,[exe,case,out/case,fixtures/"F-BYTES"],30)
    check = [sys.executable,"-B",HERE/"verify.py",out,fixtures/"F-BYTES"]
    execute("verify",check,30)
    for mutation in MUTATIONS:
        execute("reject-"+mutation,[*check,"--mutate",mutation],30,1)


if __name__ == "__main__":
    main()
