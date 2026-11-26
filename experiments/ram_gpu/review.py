"""Replay each fresh process against its accepted stream and run the R5 raw verifier."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import time

from run import exclusive_json, fingerprint


parser=argparse.ArgumentParser()
for arg in ("raw","build","fixtures","profile","output"):
    parser.add_argument("--"+arg,type=Path,required=True)
parser.add_argument("--partial-ram-error",action="store_true")
args=parser.parse_args()
out=args.output.resolve()
out.mkdir(parents=False,exist_ok=False)
raw=args.raw.resolve(strict=True)
entries=[json.loads(line) for line in (raw/"commands.jsonl").read_text().splitlines()]
count=1 if args.partial_ram_error else 18
if len(entries)!=count or len({r["id"] for r in entries})!=count or any(r["exit_code"]!=0 or r["timeout"] for r in entries):
    raise ValueError("original run terminals missing")
exe=args.build.resolve(strict=True)/"hbflab_dependent_replay.exe"
source=Path(__file__).resolve().parent
frozen=json.loads((raw/"freeze.json").read_bytes())
if fingerprint(exe) not in frozen["binary"]:
    raise ValueError("replay executable changed since matrix freeze")
def invoke(label,argv):
    cmd=[str(a) for a in argv]
    start=time.perf_counter_ns()
    started_unix_ns=time.time_ns()
    timed_out=False
    with (out/(label+".log")).open("xb") as log:
        process=subprocess.Popen(cmd,cwd=source,stdout=log,stderr=subprocess.STDOUT)
        try:exit_code=process.wait(timeout=120)
        except subprocess.TimeoutExpired:
            timed_out=True
            process.kill()
            exit_code=process.wait(timeout=30)
    ended_unix_ns=time.time_ns()
    with (out/"commands.jsonl").open("a",encoding="utf8") as log:
        log.write(json.dumps(dict(label=label,argv=cmd,cwd=str(source),pid=process.pid,exit_code=exit_code,timeout=timed_out,
                                  started_unix_ns=started_unix_ns,ended_unix_ns=ended_unix_ns,
                                  duration_ns=time.perf_counter_ns()-start,clock="perf_counter_ns",log=fingerprint(out/(label+".log"))))+"\n")
    if timed_out:raise subprocess.TimeoutExpired(cmd,120)
    if exit_code:raise subprocess.CalledProcessError(exit_code,cmd)
for record in entries:
    name=record["id"]
    invoke(name,[exe,"--registered",raw/name,out/name])
invoke("verify",[sys.executable,"-B",source/"verify.py","--raw",raw,"--replay",out,
                 "--fixtures",args.fixtures.resolve(),"--profile",args.profile.resolve()] +
                 (["--partial-ram-error"] if args.partial_ram_error else []))
