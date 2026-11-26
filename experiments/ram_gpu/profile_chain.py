"""Freeze and collect independent 16 x 8 W-CHAIN timing processes."""
import argparse
import csv
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

import psutil
from run import exclusive_json, fingerprint


parser=argparse.ArgumentParser()
for name in ("build","input","profile","volume","output"):
    parser.add_argument("--"+name,type=Path,required=True)
parser.add_argument("--formal-protocol",type=Path)
args=parser.parse_args()
source=Path(__file__).resolve().parents[2]
directory=args.output.resolve()
build=args.build.resolve(strict=True)
exe=build/"hbflab_gpu_dependent_access.exe"
profile=json.loads(args.profile.read_text(encoding="utf-8-sig"))
volume=json.loads(args.volume.read_text(encoding="utf-8-sig"))
if volume["media"]!="SSD" or not directory.is_relative_to(Path(volume["root"]).resolve(strict=True)):
    raise ValueError("run outside physical acceptance directory")
fixture=args.input.resolve(strict=True)
official=json.loads((source/"validation/ram-r0/fixtures/manifest.json").read_bytes())
expected=next(v for v in official if v["path"]=="F-CHAIN/base.bin")
if fingerprint(fixture)["sha256"]!=expected["sha256"]:raise ValueError("W-CHAIN input differs from frozen F-CHAIN")
directory.mkdir(exist_ok=False)
mapping={"ram":"host-ram","ssd":"physical-ssd"}
if args.formal_protocol:
    protocol=json.loads(args.formal_protocol.read_bytes())
    if protocol["state"]!="frozen":raise ValueError("unfrozen measurement protocol")
    schedule=[(m,int(i)) for m,w,i in protocol["schedule"] if w=="W-CHAIN"]
    if sorted(schedule)!=[(m,i) for m in ("ram","ssd") for i in (1,2,3)]:raise ValueError("bad W-CHAIN formal schedule")
else:schedule=[("ram",1),("ssd",1)]
conditions=[]
for m,i in schedule:
    label=f"{m}-W-CHAIN-{i}"
    cmd=[str(exe),str(fixture),str(directory/label),"16","8","0",mapping[m],"--profile"]
    conditions.append((label,cmd))
freeze=dict(stage="formal" if args.formal_protocol else "pilot",argv=[cmd for _,cmd in conditions],
            source=subprocess.check_output(["git","rev-parse","HEAD","HEAD^{tree}"],cwd=source,text=True).splitlines(),
            cwd=str(source),exe=fingerprint(exe),profile=fingerprint(args.profile),fixture=fingerprint(fixture),
            volume=fingerprint(args.volume),schedule=schedule,initialization_outside_interval=True,warmups=0,
            process_repeats=1,kernel_launches=1,steps=8,chains=16,delay_ns=0,pool_slots=16,
            read_model_cache="fresh session after eight real program initializations",correctness_only_full_step_copies=0,
            clocks={"host":"steady_ns","device":"gpu_ns","model":"ps"},
            host_window="before launch_live -> live_idle observed; initialization/drain cleanup/verification outside",
            metadata_caps={"worker_records":8192,"copy_eligibility_records":2048,"grant_records":128,"reclaim_records":128,"service_records":128,
                           "admitted_records":128,"model_registration_records":1024,"model_end_records":1024})
if args.formal_protocol:freeze["formal_protocol"]=fingerprint(args.formal_protocol)
exclusive_json(directory/"freeze.json",freeze)
env=dict(os.environ,CUDA_VISIBLE_DEVICES=profile["gpu"],CUDA_DEVICE_ORDER="PCI_BUS_ID")
env["PATH"]=os.pathsep.join([str(Path(profile["cuda"])/"bin/x64"),str(Path(profile["cuda"])/"bin"),env["PATH"]])
for label,cmd in conditions:
    folder=directory/label
    folder.mkdir()
    guard=["nvidia-smi","--query-gpu=uuid,compute_cap,memory.free","--format=csv,noheader,nounits"]
    q=subprocess.run(guard,capture_output=True,text=True,check=True,timeout=15)
    gpu=[r for r in csv.reader(q.stdout.splitlines(),skipinitialspace=True) if r[0]==profile["gpu"]]
    host=psutil.virtual_memory().available;disk=shutil.disk_usage(folder).free
    if (len(gpu)!=1 or gpu[0][1]!="12.0" or int(gpu[0][2])<profile["min_vram_free_mib"] or
        host<profile["min_host_free_bytes"] or disk<profile["min_disk_free_bytes"]):raise RuntimeError("headroom guard")
    log=directory/(label+".log")
    start=time.monotonic_ns()
    started_unix_ns=time.time_ns()
    with log.open("xb") as output:
        # This native client has no subprocesses. GPU kernel polling also has a
        # bounded timeout and synchronizes the recorded CUDA event before return.
        proc=subprocess.Popen(cmd,env=env,cwd=source,stdout=output,stderr=subprocess.STDOUT)
        timeout=False
        try:code=proc.wait(timeout=profile["test_timeout_s"])
        except subprocess.TimeoutExpired:
            timeout=True;proc.kill();code=proc.wait(timeout=profile["child_exit_timeout_s"])
    ended_unix_ns=time.time_ns()
    receipt=dict(id=label,argv=cmd,cwd=str(source),pid=proc.pid,exit_code=code,timeout=timeout,
                 started_unix_ns=started_unix_ns,ended_unix_ns=ended_unix_ns,
                 elapsed_ns=time.monotonic_ns()-start,device=gpu[0],guard_argv=guard,
                 guard_exit=q.returncode,disk_free=disk,host_free=host,log=fingerprint(log))
    with (directory/"commands.jsonl").open("a",encoding="utf8") as f:f.write(json.dumps(receipt)+"\n")
    print(label,code,flush=True)
    if code or timeout:raise RuntimeError(f"failed {label}")
