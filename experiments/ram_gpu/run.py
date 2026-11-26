"""Freeze and execute the real-GPU R5 matrix in new, exclusive directories."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

import psutil


def fingerprint(path):
    with path.open("rb") as f:
        return {"path":str(path),"bytes":path.stat().st_size,"sha256":hashlib.file_digest(f,"sha256").hexdigest()}


def exclusive_json(path, value):
    with path.open("x",encoding="utf8") as f:
        json.dump(value,f,indent=2)


def run(args):
    base=args.output.resolve()
    root=Path(__file__).resolve().parents[2]
    build=args.build.resolve(strict=True)
    fixtures=args.fixtures.resolve(strict=True)
    manifest=root/"validation/ram-r0/fixtures/manifest.json"
    if manifest.read_bytes()!=(fixtures/"manifest.json").read_bytes():
        raise ValueError("fixture manifest differs from the frozen R0 source")
    for item in json.loads(manifest.read_bytes()):
        if item["path"].startswith(("F-GPU/","F-CHAIN/")):
            real=fingerprint(fixtures/item["path"])
            if real["sha256"]!=item["sha256"] or real["bytes"]!=item["size"]:
                raise ValueError("fixture payload drift: "+item["path"])
    p=json.loads(args.profile.read_text(encoding="utf-8-sig"))
    volume=json.loads(args.volume.read_text(encoding="utf-8-sig"))
    if volume["media"]!="SSD" or not base.is_relative_to(Path(volume["root"]).resolve(strict=True)):
        raise ValueError("run root outside bound physical SSD")
    if not p["gpu"].startswith("GPU-") or p["test_timeout_s"]<=0:
        raise ValueError("invalid profile")
    base.mkdir(parents=False,exist_ok=False)
    env=dict(os.environ,CUDA_VISIBLE_DEVICES=p["gpu"], CUDA_DEVICE_ORDER="PCI_BUS_ID")
    env["PATH"]=os.pathsep.join([str(Path(p["cuda"])/"bin/x64"),str(Path(p["cuda"])/"bin"),env["PATH"]])
    a=fixtures/"F-GPU/A.bin"
    conditions=[]
    for medium in ("host-ram","physical-ssd"):
        for mode,which in (("content","A"),("content","B"),("slot","B"),("cancel","B"),("error","B"),("progress","B")):
            folder=base/f"{medium}-{mode}-{which}"
            conditions.append((folder,[build/"hbflab_gpu_ram_client.exe",mode,medium,a,fixtures/f"F-GPU/{which}.bin",folder]))
        for image,chains in (("base",1),("base",16),("alternate",1)):
            folder=base/f"{medium}-chain-{image}-{chains}"
            conditions.append((folder,[build/"hbflab_gpu_dependent_access.exe",fixtures/f"F-CHAIN/{image}.bin",folder,chains,8,0,medium]))
    if args.partial_ram_error:
        conditions=[(base/"host-ram-error-B",[build/"hbflab_gpu_ram_client.exe","partial-error","host-ram",a,
                     fixtures/"F-GPU/B.bin",base/"host-ram-error-B"])]
    cmds=[(f,[str(x) for x in cmd]) for f,cmd in conditions]
    receipts=base/"commands.jsonl"
    sources=[root/"experiments/ram_gpu/client.cu",root/"experiments/gpu_dependent_access/workload.cu",
             root/"integrations/real_gpu/include/hbflab/async_device.cuh",root/"integrations/real_gpu/src/async_runtime.cu",
             root/"integrations/real_gpu/src/backend.cpp",root/"integrations/real_gpu/tests/gpu_run_trace.hpp",
             root/"integrations/real_gpu/tests/gpu_byte_store.hpp"]
    if args.partial_ram_error:
        sources += [root/"src/data/ram_store.cpp",root/"include/hbf_eventlab/data/read_transfer_probe.hpp"]
    exclusive_json(base/"freeze.json",dict(command_argv=[c for _,c in cmds],cwd=str(root),
               source_commit_tree=subprocess.check_output(["git","rev-parse","HEAD","HEAD^{tree}"],cwd=root,text=True).splitlines(),
               gpu=env["CUDA_VISIBLE_DEVICES"],profile=fingerprint(args.profile),
               volume=fingerprint(args.volume),fixtures=fingerprint(fixtures/"manifest.json"),
               sources=[fingerprint(s) for s in sources],
               binary=[fingerprint(build/n) for n in ("hbflab_gpu_ram_client.exe","hbflab_gpu_dependent_access.exe",
                                                       "hbflab_dependent_replay.exe")]))
    failed=[]
    for folder,cmd in cmds:
        folder.mkdir()
        check=["nvidia-smi","--query-gpu=uuid,compute_cap,memory.free","--format=csv,noheader,nounits"]
        gpu=subprocess.run(check,capture_output=True,check=True,text=True,timeout=15)
        device=[r for r in csv.reader(gpu.stdout.splitlines(),skipinitialspace=True) if r[0]==p["gpu"]]
        headroom=dict(host=psutil.virtual_memory().available,disk=shutil.disk_usage(folder).free,device=device,
                      gpu_query=check,gpu_query_exit=gpu.returncode)
        if (len(device)!=1 or device[0][1]!="12.0" or int(device[0][2])<p["min_vram_free_mib"]
            or headroom["host"]<p["min_host_free_bytes"] or headroom["disk"]<p["min_disk_free_bytes"]):
            raise RuntimeError(f"resource admission rejected: {headroom}")
        log=base/(folder.name+".log")
        t0=time.monotonic_ns()
        rss=commit=0
        with log.open("xb") as f:
            proc=subprocess.Popen(cmd,cwd=root,env=env,stdout=f,stderr=subprocess.STDOUT)
            watched=psutil.Process(proc.pid)
            timeout=False
            while proc.poll() is None:
                if time.monotonic_ns()-t0>p["test_timeout_s"]*10**9 or f.tell()>p["raw_log_cap_bytes"]:
                    timeout=True
                    children=watched.children(recursive=True)
                    for child in children: child.kill()
                    proc.kill()
                    proc.wait(timeout=p["child_exit_timeout_s"])
                    _,alive=psutil.wait_procs(children,timeout=p["child_exit_timeout_s"])
                    if alive: raise RuntimeError("child process still alive")
                    break
                try:
                    mem=watched.memory_info()
                    rss=max(rss,mem.peak_wset)
                    commit=max(commit,mem.peak_pagefile)
                except psutil.NoSuchProcess:
                    pass
                time.sleep(0.005)
        receipt=dict(id=folder.name,argv=cmd,cwd=str(root),pid=proc.pid,env_gpu=env["CUDA_VISIBLE_DEVICES"],
                     timeout=timeout,exit_code=proc.returncode,host_mono_duration_ns=time.monotonic_ns()-t0,
                     sampled_process_peak_working_set=rss,sampled_process_peak_private_commit=commit,
                     headroom=headroom,log=fingerprint(log))
        with receipts.open("a",encoding="utf8") as f: f.write(json.dumps(receipt)+"\n")
        print(folder.name,proc.returncode,flush=True)
        if timeout or proc.returncode: failed.append(folder.name)
    if failed: raise RuntimeError(f"failed conditions: {failed}")


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    for arg in ("build","fixtures","volume","profile","output"):
        parser.add_argument("--"+arg,type=Path,required=True)
    parser.add_argument("--partial-ram-error",action="store_true")
    run(parser.parse_args())
