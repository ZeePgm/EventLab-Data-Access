"""Independently bind the final source tree, all named JUnit results and live device evidence."""
from collections import Counter
import csv
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import sys
import xml.etree.ElementTree as ET


def load(path): return json.loads(path.read_bytes())


def digest(path):
    with path.open("rb") as stream: return hashlib.file_digest(stream,"sha256").hexdigest()


def need(ok,reason):
    if not ok: raise ValueError(reason)


def git(repo,*argv): return subprocess.check_output(["git",*argv],cwd=repo)


def junit(cases,required):
    need(bool(required) and Counter(t.get("name") for t in cases)==Counter(required),"missing or duplicate required case")
    need(all(t.get("status")=="run" and all(t.find(s) is None for s in ("skipped","failure","error")) for t in cases),"failed or skipped case")

def source_inputs(repo, rev, names):
    """Read the exact bytes of each source object in a single Git batch."""
    names=sorted(names)
    query="".join(rev+":"+name+"\n" for name in names).encode()
    proc=subprocess.run(["git","cat-file","--batch"],cwd=repo,input=query,stdout=subprocess.PIPE,check=True)
    stream=io.BytesIO(proc.stdout)
    fingerprints={}
    for name in names:
        header=stream.readline().split()
        need(len(header)==3 and header[1]==b"blob","missing source A blob "+name)
        data=stream.read(int(header[2]))
        need(stream.read(1)==b"\n","invalid object framing "+name)
        fingerprints[name]={hashlib.sha256(data).hexdigest()}
    need(not stream.read(1),"extra Git object")
    return fingerprints

def independent_gpu_checker(repo,source):
    relative="validation/ram/r5/review_gate.py"
    path=repo/relative
    need(digest(path) in source_inputs(repo,source,[relative])[relative],"independent R5 checker differs from source A")
    spec=importlib.util.spec_from_file_location("final_gpu_science",path)
    module=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

def checked_receipt(receipt,log):
    record=receipt["log"]
    need(receipt["exit_code"]==0 and Path(record["path"])==log and digest(log)==record["sha256"] and
         log.stat().st_size==record["bytes"],"command exit or log provenance "+str(log))

def verify_gpu_group(science,repo,source,build_run,raw,replay,fixture,profile_path,volume_path,partial,*,require_replay_pids=True,repeated=None):
    frozen=load(raw/"freeze.json")
    bsrc=load(build_run/"source.json")
    tree=git(repo,"rev-parse",source+"^{tree}").decode().strip()
    need(frozen["source_commit_tree"]==[source,tree] and (bsrc["head"],bsrc["tree"])==(source,tree) and
         Path(frozen["cwd"])==repo,"GPU source, built source or cwd")
    for item,path in (("fixtures",fixture/"manifest.json"),("profile",profile_path),("volume",volume_path)):
        rec=frozen[item]
        need(Path(rec["path"])==path and digest(path)==rec["sha256"] and path.stat().st_size==rec["bytes"],"GPU frozen "+item)
    proper_sources=[Path(r["path"]).relative_to(repo).as_posix() for r in frozen["sources"]]
    required_sources=["experiments/ram_gpu/client.cu","experiments/gpu_dependent_access/workload.cu",
        "integrations/real_gpu/include/hbflab/async_device.cuh","integrations/real_gpu/src/async_runtime.cu",
        "integrations/real_gpu/src/backend.cpp","integrations/real_gpu/tests/gpu_run_trace.hpp",
        "integrations/real_gpu/tests/gpu_byte_store.hpp"]
    if partial:required_sources+=["src/data/ram_store.cpp","include/hbf_eventlab/data/read_transfer_probe.hpp"]
    need(Counter(proper_sources)==Counter(required_sources),"incomplete GPU source freeze")
    file_hashes=source_inputs(repo,source,proper_sources)
    for record,relative in zip(frozen["sources"],proper_sources):
        need(bsrc["files"][relative]==record["sha256"] and record["sha256"] in file_hashes[relative],
             "GPU source not from the bound build")
    build_argv=load(build_run/"build.json")["argv"]
    build=Path(build_argv[build_argv.index("-BuildDir")+1])
    products=load(build_run/"products.json")
    approved=["hbflab_gpu_ram_client.exe","hbflab_gpu_dependent_access.exe","hbflab_dependent_replay.exe"]
    need(Counter(Path(b["path"]).name for b in frozen["binary"])==Counter(approved),"wrong executable list")
    for b in frozen["binary"]:
        file=Path(b["path"])
        need(file==build/file.name and file.stat().st_size==b["bytes"] and digest(file)==b["sha256"]==products[file.name],
             "GPU executable not from final source")
    profile=load(profile_path)
    volume=load(volume_path)
    need(frozen["gpu"]==profile["gpu"]==science.UUID and volume["media"]=="SSD" and
         raw.is_relative_to(Path(volume["root"])) and science.VOLID in volume["volume_guid_path"].lower(),"GPU volume binding")
    pairs=[("host-ram","error-B")] if partial else [(m,c) for m in science.MEDIUMS for c in science.CASES]
    ids=[m+"-"+c for m,c in pairs]
    live=science.lines(raw/"commands.jsonl")
    models=science.lines(replay/"commands.jsonl")
    need(Counter(r["id"] for r in live)==Counter(ids) and [r["argv"] for r in live]==frozen["command_argv"],"missing or changed CUDA commands")
    need(Counter(r["label"] for r in models)==Counter(ids+["verify"]),"missing or duplicated self replay")
    if require_replay_pids:
        previous=0
        for child in models:
            elapsed=child["duration_ns"]
            if elapsed==0 and repeated is not None:
                # A zero-resolution original is never scored. Its replacement is
                # a new process on the same executable and same registered input.
                elapsed=repeated[replay.name+"/"+child["label"]]["duration_ns"]
            need(child["pid"]>0 and not child["timeout"] and elapsed>0 and
                 previous<=child["started_unix_ns"]<child["ended_unix_ns"],"unfinished or overlapping replay subprocess")
            previous=child["ended_unix_ns"]
    hardware={r["id"]:r for r in live}
    strict={r["label"]:r for r in models}
    cases={}
    controls={}
    all_pids=[r["pid"] for r in live]
    need(all(x>0 for x in all_pids),"GPU process receipts")
    for medium,case in pairs:
        name=medium+"-"+case
        run=raw/name
        r=hardware[name];cpu=strict[name]
        mode,variant,*count=case.split("-")
        if mode=="chain":
            actual=[build/approved[1],fixture/("F-CHAIN/"+variant+".bin"),run,count[0],"8","0",medium]
        else:
            actual=[build/approved[0],"partial-error" if partial else mode,medium,fixture/"F-GPU/A.bin",fixture/("F-GPU/"+variant+".bin"),run]
        need(r["argv"]==list(map(str,actual)) and Path(r["cwd"])==repo and not r["timeout"] and r["env_gpu"]==science.UUID,
             "GPU case used a different binary, backend, fixture or directory "+name)
        checked_receipt(r,raw/(name+".log"))
        h=r["headroom"]
        need(h["gpu_query_exit"]==0 and len(h["device"])==1 and h["device"][0][:2]==[science.UUID,"12.0"] and
             int(h["device"][0][2])>=profile["min_vram_free_mib"] and h["host"]>=profile["min_host_free_bytes"] and
             h["disk"]>=profile["min_disk_free_bytes"],"GPU process guard "+name)
        need(cpu["argv"]==[str(build/approved[2]),"--registered",str(run),str(replay/name)] and
             Path(cpu["cwd"])==repo/"experiments/ram_gpu","self replay used another stream or executable "+name)
        checked_receipt(cpu,replay/(name+".log"))
        jobs=science.native(run,medium,mode)
        cases[name]=science.client(run,fixture,medium,case,replay/name,jobs)
        if partial:
            cases[name]["inside_medium"]=science.partial_failure(run,fixture,jobs)
            controls["early_failure"]=science.reject("unobserved prefix","in-copy worker bytes",
                       lambda:science.partial_failure(run,fixture,jobs,b"\xd3"*4096))
    verdict=strict["verify"]
    verifier=[str(repo/"experiments/ram_gpu/verify.py"),"--raw",str(raw),"--replay",str(replay),
              "--fixtures",str(fixture),"--profile",str(profile_path)]
    interpreter=Path(build_argv[build_argv.index("-Python")+1])
    need(Path(verdict["argv"][0])==interpreter and verdict["argv"][1:]==["-B",*verifier]+(["--partial-ram-error"] if partial else []) and
         Path(verdict["cwd"])==repo/"experiments/ram_gpu","unbound raw verifier")
    checked_receipt(verdict,replay/"verify.log")
    if not partial:
        for medium in science.MEDIUMS:
            need(cases[medium+"-chain-base-1"]["second_address"]==5120 and
                 cases[medium+"-chain-alternate-1"]["second_address"]==10240,"missing observed dependent counterfactual")
            controls[medium]=science.adverse(raw,fixture,medium)
    positive=load(replay/"verify.log")
    need(set(positive["runs"])==set(ids) and set(positive["rejected"])==
         ({"early-error","false-success"} if partial else {"fallback","lane","address","early-slot","false-success","heartbeat"}),
         "missing original verifier controls")
    return {"processes":len(live),"self_replays":len(pairs),"cases":cases,"negative":controls}


def verify(repo,stage,release_source):
    config=load(stage/"hardware-input.json")
    source=config["source"]
    need(all(git(repo,"rev-parse",rev+"^{commit}").decode().strip()==rev for rev in (source,release_source)),"source binding")
    changes=[]
    repeated=None
    if source!=release_source:
        # The product, clients, input generation, thresholds and every earlier
        # stage verifier must be identical. Only the receipt clock and its
        # targeted collection and review are permitted to differ.
        need(git(repo,"rev-parse",release_source+"^").decode().strip()==source,"unbound original candidate")
        changes=git(repo,"diff","--name-only","--no-renames",source,release_source).decode().splitlines()
        permitted={"experiments/ram_gpu/review.py","validation/ram/r7/hardware_review.py","validation/ram/r7/replay_timing.py"}
        need(set(changes)==permitted,"unexpected implementation, inputs, guard or verifier change")
        for path in changes:
            need(hashlib.sha256(git(repo,"show",release_source+":"+path)).hexdigest()==digest(repo/path),"uncommitted repair "+path)
        runner=":experiments/ram_gpu/review.py"
        previous=git(repo,"show",source+runner)
        clock_only=previous.replace(b"time.monotonic_ns()",b"time.perf_counter_ns()").replace(
            b"duration_ns=time.perf_counter_ns()-start,log=",b'duration_ns=time.perf_counter_ns()-start,clock="perf_counter_ns",log=')
        need(git(repo,"show",release_source+runner)==clock_only,"model command or exit guard changed")
        from replay_timing import verify as validate_replay_timing
        supplement=validate_replay_timing(stage,stage/"replay-timing-001")
        need(supplement["observer_source"]==release_source,"timing supplement did not use release source")
        repeated=supplement["cases"]
        expected={folder+"/"+row["label"] for folder in (config["gpu_replay"],config["gpu_fault_replay"])
                  for row in map(json.loads,(stage/folder/"commands.jsonl").read_bytes().splitlines()) if row["duration_ns"]==0}
        need(set(repeated)==expected and len(expected)==4,"missing or extra targeted high-resolution rerun")
    profile=load(stage/"profile.json")
    device=load(repo/"validation/ram-r0/run-profile.json")
    cpu=load(stage/"runs/admit-001/processor.log")
    need(config["fresh_build_directory_absent"] and cpu==config["cpu"] and
         cpu["Name"].strip()==device["cpu"]["processor"] and cpu["NumberOfLogicalProcessors"]==device["cpu"]["logical_processors"],
         "final CPU or clean build admission")
    with (repo/"validation/cases.tsv").open(encoding="utf-8") as f: frozen=list(csv.DictReader(f,delimiter="\t"))
    required=[r["case"] for r in frozen]+["ram_store_"+x for x in ("bytes","cycles","sparse","quotas")]
    need(profile["mode"]=="cuda" and sorted(required)==profile["expected"] and len(set(required))==773,"frozen applicable suite")
    proof={}
    blob_hashes=None
    scoped=("CMakeLists.txt","build.ps1","cmake","src","include","configs","integrations","tests",
            "examples","experiments","acceptance","validation/ram")
    git_files={p.decode() for p in git(repo,"ls-tree","-r","--name-only","-z",source,"--",*scoped).split(b"\x00") if p}
    for name in ("build-001","build-gpu-suite-001","ctest-001"):
        run=stage/"runs"/name
        src=load(run/"source.json")
        need(src["head"]==source and src["tree"]==git(repo,"rev-parse",source+"^{tree}").decode().strip(),"build at another revision")
        if blob_hashes is None:
            need(src["files"].keys()==git_files,"incomplete clean build source scope")
            blob_hashes=source_inputs(repo,source,src["files"])
        need(src["files"].keys()==blob_hashes.keys(),"build snapshots cover different sources")
        for path,expected in src["files"].items():
            need(expected in blob_hashes[path],"uncommitted or mismatched build input "+path)
        entry=load(run/("ctest.json" if name=="ctest-001" else "build.json"))
        need(entry["pid"]>0 and entry["exit_code"]==0 and not entry["reason"] and digest(run/entry["log"])==entry["sha256"],"unfinished command")
        volume=json.loads((run/"volume.log").read_text(encoding="utf-8-sig"))
        need(volume["media"]=="SSD" and volume["model"]==device["physical_ssd"]["model"] and
             device["physical_ssd"]["volume_guid"] in volume["volume_guid_path"].lower(),"unbound native SSD")
        gpu_record=(run/"gpu.log").read_text().strip().splitlines()
        need(any(r.startswith(device["gpu"]["uuid"]+", ") and r.strip().endswith(device["gpu"]["driver"]) for r in gpu_record),"unbound GPU")
        if name!="ctest-001":
            argv=entry["argv"]
            need(argv[argv.index("-BuildDir")+1]==str(stage/"build") and argv[argv.index("-BackendSource")+1]==str(repo) and
                 argv[argv.index("-CudaArchitectures")+1]==device["gpu"]["cuda_arch"] and
                 argv[argv.index("-PtxArchitecture")+1]==device["gpu"]["ptx_arch"],"wrong compiled frontend or architecture")
            for path,expected in load(run/"products.json").items():
                archived=run/"configuration"/path
                artifact=archived if path in ("build.ninja","CMakeCache.txt") else stage/"build"/path
                need(digest(artifact)==expected,"changed build input or link output "+path)
        proof[name]=dict(argv=entry["argv"],source_inputs=len(src["files"]),log_sha256=entry["sha256"],pid=entry["pid"])
    reg=stage/"runs/ctest-001"
    discovered=[r["name"] for r in load(reg/"discover.log")["tests"]]
    need(len(discovered)==len(set(discovered)) and set(required)<=set(discovered),"final discovery mismatch")
    cases=ET.parse(reg/"results.xml").findall(".//testcase")
    junit(cases,required)
    negative={}
    for key,broken,want in (("empty",[],"missing"),("dropped",cases[:-1],"missing"),
                            ("duplicate",[cases[0]]+cases,"duplicate")):
        try: junit(broken,required)
        except ValueError as e: need(want in str(e),"wrong negative");negative[key]=str(e)
        else: raise ValueError("invalid JUnit accepted")
    science=independent_gpu_checker(repo,source)
    fixture=stage/"fixtures"
    science.verify_input(fixture,repo)
    built=stage/"runs/build-gpu-suite-001"
    groups={}
    for key,replay_key,partial in (("gpu_matrix","gpu_replay",False),("gpu_medium_fault","gpu_fault_replay",True)):
        groups[key]=verify_gpu_group(science,repo,source,built,stage/config[key],stage/config[replay_key],fixture,
                                     stage/"device-profile.json",built/"volume.log",partial,repeated=repeated)
    # Read the actual execution pair rather than relying on its aggregate.
    cancel=stage/"cancel-medium/runs/final-001"
    attempts=load(cancel/"outcomes.json")["attempts"]
    qualifying={r["backend"]:r for r in attempts if r["exit_code"]==0}
    need(set(qualifying)=={"host-ram","physical-ssd"},"missing real in-flight trial")
    for backend,r in qualifying.items():
        d=Path(r["raw"])
        with (d/"medium.tsv").open(encoding="utf-8") as f: sample,=csv.DictReader(f,delimiter="\t")
        need(sample["attempt_blocked"]=="1" and sample["job_taken"]=="0","premature reuse")
        if backend=="physical-ssd":
            need((sample["submit_error"],sample["pre_state"],sample["post_state"])==("997","258","258"),"no actual pending IO")
        else: need(sample["copied"]=="2048","not an active memory transfer")
        with (d/"close.tsv").open() as f: closed,=csv.DictReader(f,delimiter="\t")
        need(all(int(closed[k])==0 for k in ("extents","jobs","buffers","working","outstanding")),"last-use resource leak")
    graph=load(stage/"runs/bind-graph-001/command.log")
    for export in graph["exports"]:
        need(export["exit_code"]==0 and digest(Path(export["raw"]["path"]))==export["raw"]["sha256"],"missing actual compile/link/header export")
    need(Path(graph["build"])==stage/"build" and len(graph["exports"])>=4,"incorrect final build graph")
    client_graph=(stage/"runs/bind-clients-001/command.log").read_text(encoding="utf-8",errors="replace").lower()
    need(all(name in client_graph for name in ("client.cu","workload.cu","replay.cpp","hbflab_gpu_ram_client.exe",
             "hbflab_gpu_dependent_access.exe","hbflab_dependent_replay.exe")),"missing supplemental target compile/link commands")
    return dict(status="ACCEPTED",source=release_source,hardware_candidate=source,verified_reviewer_only_diff=changes,
                receipt_timing_reruns=repeated or {},commands=proof,actual_registered=len(discovered),
                named_pass=len(cases),suites=dict(Counter(r["suite"] for r in frozen))|{"host_ram":4},
                controlled_inflight=list(qualifying),gpu_matrix=groups["gpu_matrix"]["processes"],gpu_inside_medium_faults=1,
                model_replays=sum(group["self_replays"] for group in groups.values()),gpu_raw_reconstruction=groups,
                compile_link_exports=len(graph["exports"]),rejected=negative,skipped=0)


if __name__=="__main__":
    repo,stage,source,output=sys.argv[1:]
    result=verify(Path(repo).resolve(),Path(stage).resolve(),source)
    with Path(output).open("x",encoding="utf-8") as f: json.dump(result,f,indent=2)
    print(result["status"],result["named_pass"],result["gpu_matrix"])
