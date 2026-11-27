"""Read existing evidence, verify record recurrence, and independently recover historical Host waits."""
import csv
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path
from statistics import mean, median
import struct
import subprocess
import sys

OUT=Path(__file__).resolve().parent
WORK=OUT.parents[1]
EXP=WORK/"experiments/ram-plan"
REPO=WORK/"EventLab-SSD-Access"
HIST=WORK/"HBF-EventLab/artifacts/experiments/gpu-dependent-access/20261123-fixed"
FX=WORK/"experiments/ram-r0-20261126/fixtures/fixture-007"


def require(ok,reason):
    if not ok:
        raise ValueError(reason)


def rel(p):
    return p.resolve().relative_to(WORK).as_posix()


def digest(p):
    with p.open("rb") as f: return hashlib.file_digest(f,"sha256").hexdigest()


def file(p):
    return {"path":rel(p),"sha256":digest(p),"bytes":p.stat().st_size}


def js(p): return json.loads(p.read_bytes())
def jsonl(p): return [json.loads(l) for l in p.read_bytes().splitlines()]
def rows(p):
    with p.open(encoding="utf-8-sig",newline="") as f:
        return list(csv.DictReader(f,delimiter="\t"))


def check_chain(p,image,profile=False):
    [meta]=rows(p/"metrics.tsv")
    nc,nsteps=int(meta["chains"]),int(meta["steps"])
    r=rows(p/("admitted.tsv" if profile else "accesses.tsv"))
    require(len(r)==nc*nsteps,"step coverage "+str(p))
    def identity(x):
        return (int(x["producer"]),int(x["ticket"])-1) if profile else (int(x["chain"]),int(x["step"]))
    d={identity(x):x for x in r}
    ends={int(x["chain"]):x for x in rows(p/"results.tsv")}
    for c in range(nc):
        pos=c
        acc=2166136261^c
        for t in range(nsteps):
            x=d[c,t]
            nxt,value=struct.unpack_from("<II",image,64*pos)
            acc=((acc^value)*16777619+nxt)&0xffffffff
            if profile:
                require((int(x["logical"]),int(x["bytes"]))==(64*pos,8),"profile admitted recurrence")
            else:
                require((int(x["record"]),int(x["host_record"]),int(x["next"]),int(x["value"]),int(x["acc"]))==
                        (pos,pos,nxt,value,acc),"GPU observed chain fields "+str(p))
            pos=nxt
        require((int(ends[c]["record"]),int(ends[c]["acc"]))==(pos,acc),"final observed chain state")
    return meta


def union(intervals,left,right):
    covered=0
    previous=left
    for lo,hi in sorted(intervals):
        stop=min(hi,right)
        start=max(lo,left,previous)
        if stop>start:
            covered+=stop-start
            previous=stop
    return covered


def waits(p,golden=None):
    read=rows(p/"backing.bin.read.tsv")
    io=rows(p/"backing.bin.io.tsv")
    assigned={}
    bounds=defaultdict(dict)
    for x in read:
        ev=x["event"]
        parent=int(x["parent"])
        if ev in ("model-finished","external-ready"):
            require(ev not in bounds[parent],"duplicate lifecycle boundary")
            bounds[parent][ev]=int(x["wall_ns"])
        if ev in ("source-read","cache-write"):
            pair=(int(x["job"]),"read" if ev=="source-read" else "write",int(x["extent"]),int(x["allocation_generation"]))
            require(pair not in assigned,"duplicate bound operation")
            assigned[pair]=parent
    pending={}
    intervals=defaultdict(list)
    for x in io:
        key=(int(x["job"]),x["action"],int(x["extent"]),int(x["generation"]))
        if key not in assigned or x["event"] not in ("submit","complete"): continue
        now=int(x["wall_ns"])
        if x["event"]=="submit":
            require(key not in pending,"duplicate physical submission")
            pending[key]=now
        else:
            require(x["status"]=="Ok" and x["actual_bytes"]==x["expected_bytes"],"failed physical action")
            start=pending.pop(key)
            require(start<=now,"negative physical interval")
            intervals[assigned[key]].append((start,now))
    require(not pending and sum(map(len,intervals.values()))==len(assigned),"missing physical action")
    totals=defaultdict(list)
    for parent,ev in bounds.items():
        begin,end=ev["model-finished"],ev["external-ready"]
        first=min(a for a,b in intervals[parent])
        window=end-begin
        prefix=max(0,min(first,end)-begin)
        own=union(intervals[parent],begin,end)
        require(window>=0 and window>=prefix+own,"overlapping accounting")
        if golden is not None:
            g=golden[parent]
            require(tuple(map(int,(g["post_model_window_ns"],g["before_first_own_ns"],g["own_io_overlap_ns"])))==(window,prefix,own),"archive/replay mismatch")
        totals["post_model_window_ms"].append(window/1e6)
        totals["before_first_own_ms"].append(prefix/1e6)
        totals["own_io_overlap_ms"].append(own/1e6)
        totals["other_io_in_prefix_ms"].append(union([ab for j,rr in intervals.items() if j!=parent for ab in rr],begin,min(first,end))/1e6)
    return dict(parents=len(bounds),**{k:mean(v) for k,v in totals.items()})


def history():
    design=js(HIST/"design.json")
    source=js(HIST/"source/source.json")
    require(digest(HIST/"source/working-source.patch")==source["sha256"],"historical patch")
    image=HIST/"records.bin"; alt=HIST/"alternate.bin"
    require(digest(image)==design["input_sha256"] and digest(alt)==design["alternate_sha256"],"old input bytes")
    nativeexe=WORK/"HBF-EventLab/build-dependent-access/hbflab_gpu_dependent_access.exe"
    require(digest(nativeexe)==design["exe_sha256"],"historical executable")
    ref=defaultdict(dict)
    for x in rows(HIST/"parent_waits.tsv"): ref[x["run"]][int(x["parent"])]=x
    records=[]
    for c in jsonl(HIST/"commands.jsonl"):
        p=Path(c["argv"][2])
        fixture=Path(c["argv"][1])
        if not (p/"accesses.tsv").exists(): continue
        require(c["exit_code"]==0 and Path(c["argv"][0])==nativeexe,"legacy process")
        meta=check_chain(p,fixture.read_bytes())
        sample=waits(p,ref[p.name] if p.name in ref else None)
        sample.update(run=c["sample"],path=rel(p),chains=int(meta["chains"]),delay_us=int(meta["delay_us"]),
                      process_wall_ns=c["process_wall_ns"],command=c["argv"],gpu_uuid=meta["gpu_uuid"],
                      actions={n:digest(p/n) for n in ("accesses.tsv","backing.bin.read.tsv","backing.bin.io.tsv","results.tsv","metrics.tsv")})
        records.append(sample)
    base=[r for r in records if r["run"].startswith("runs/") and r["chains"]==16 and r["delay_us"]==0]
    require(len(base)==7 and len(records)==43,"legacy group count")
    return dict(root=rel(HIST),candidate=source["commit"],source_patch=source["sha256"],exe=file(nativeexe),
                fixtures=[file(image),file(alt)],input_defs=design,device=js(HIST/"volume.json"),
                raw={n:file(HIST/n) for n in ("source/source.json","source/working-source.patch","design.json","commands.jsonl","report.md","parent_waits.tsv","summary.tsv","runs.tsv","replay/summary.json")},
                samples=records,normal16_median_within_run_mean_ms={k:median(r[k] for r in base) for k in
                    ("post_model_window_ms","before_first_own_ms","own_io_overlap_ms","other_io_in_prefix_ms")},
                normal16_prefix_covered_pct=median(r["other_io_in_prefix_ms"]/r["before_first_own_ms"]*100 for r in base))


def classify(n):
    phase=EXP/f"r{n}"
    root=phase/"ssd"/("chain-001" if n==6 else "matrix-001")
    freeze=js(root/"freeze.json")
    profile=n==6
    branch=freeze["source" if profile else "source_commit_tree"]
    exe=freeze["exe"] if profile else next(r for r in freeze["binary"] if Path(r["path"]).name=="hbflab_gpu_dependent_access.exe")
    require(digest(Path(exe["path"]))==exe["sha256"],"measured candidate executable")
    tree=subprocess.check_output(["git","-C",str(REPO),"rev-parse",branch[0]+"^{tree}"]).decode().strip()
    require(tree==branch[1],"build tree")
    volume=freeze["volume"]
    require(Path(volume["path"]).is_file() and digest(Path(volume["path"]))==volume["sha256"],"volume raw identity")
    volume=js(Path(volume["path"]))
    assert volume["media"]=="SSD" and volume["bus"]=="NVMe"
    result=[]
    nonchain=[]
    for c in jsonl(root/"commands.jsonl"):
        if "dependent_access" not in Path(c["argv"][0]).name:
            nonchain.append(c["id"])
            continue
        cmd=c["argv"]
        p=Path(cmd[2]);img=Path(cmd[1]); name=img.name
        require(not c["timeout"] and c["exit_code"]==0 and c["pid"]>0 and (FX/"F-CHAIN"/name).read_bytes()==img.read_bytes(),"unbound chain process")
        m=check_chain(p,img.read_bytes(),profile)
        require(m["gpu_uuid"]=="1db35d10e07d84ba36469c7be020f183" and m["delay_us"]=="0","device or imposed delay")
        reached=int(m["chains"])*int(m["steps"])
        require(int(m["submitted"])==int(m["completed"])==int(m["result_acks"])==reached and m["active_results"]=="0","terminal")
        native=waits(p)
        require(native["parents"]==reached and ("--profile" in cmd)==profile,"mode or action count")
        artifacts={f.name:{"bytes":f.stat().st_size,"sha256":digest(f)} for f in sorted(p.iterdir()) if f.is_file() and f.name!="backing.bin"}
        replay=phase/"replay-001"/c["id"]
        if not profile:
            require((p/"model-events.jsonl").is_file() and (replay/"model-events.jsonl").is_file(),"model replay pair")
        else:
            require(not (p/"model-events.jsonl").exists() and not (p/"accesses.tsv").exists() and not replay.exists(),"R6 profile mode")
        result.append(dict(id=c["id"],path=rel(p),pid=c["pid"],argv=cmd,fixture=name,fixture_sha256=digest(img),
                           mode="cost-diagnostic-profile" if profile else "correctness-full-trace",backend=cmd[6],chains=int(m["chains"]),steps=int(m["steps"]),
                           parents=reached,service_ns=int(m["kernel_wall_ns"]),sources={"nand":int(m["physical_nand_reads"]),"cache":int(m["physical_cache_reads"])},
                           gpu_uuid=m["gpu_uuid"],parameters={k:m[k] for k in ("producer_slots","result_slots","native_lanes","time_scale",
                                 "sense_ps","program_ps","erase_ps","cache_access_ps","read_window_ps")},waits=native,
                           absolute_launch_process_window_ns=[c["started_unix_ns"],c["ended_unix_ns"]] if profile else None,
                           optional_own_input_replay=rel(replay) if not profile else None,
                           materialized_fields="gpu next/value/acc each step; actual admitted addresses, final values, full model events" if not profile else
                                  "actual admitted addresses, wanted/arrival/seen/consumed GPU clocks each step, final index/acc, owner/action/ACK; no live full model stream or actual per-step GPU values",
                           raw=artifacts))
    require(len(result)==6,"expected six qualifying chain processes")
    acceptance=js(REPO/f"validation/ram/r{n}/acceptance.json")
    return dict(source=branch[0],tree=tree,accepted_source=acceptance["source"],exe=exe,freeze=file(root/"freeze.json"),
                command_list=file(root/"commands.jsonl"),accepted_manifest=acceptance["manifest_sha256"],volume=volume,
                independent_gate=file(phase/("independent/hardware-002.json" if n==7 else "independent/review-001.json")),
                decoded_samples=result,other_in_matrix=nonchain,protocol=file(phase/"chain-protocol.json") if profile else None)


def main():
    path=OUT/"reuse.json"
    require(not path.exists(),"new reuse.json required")
    stages={f"R{i}":classify(i) for i in (5,6,7)}
    historical=history()
    old=historical["fixtures"]
    current=[file(FX/"F-CHAIN"/n) for n in ("base.bin","alternate.bin","definition.json","base-1.expected.tsv","base-16.expected.tsv","alternate-1.expected.tsv")]
    require(old[0]["sha256"]!=current[0]["sha256"] and old[1]["sha256"]!=current[1]["sha256"],"fixture sources collapsed")
    no_measurements=dict(input_definition=file(FX/"F-CHAIN/definition.json"),files=current,
                         source=js(REPO/"validation/ram-r0/acceptance.json")["source"],raw_manifest=file(WORK/"experiments/ram-r0-20261126/artifact-sha256.json"),
                         admitted_device_profile=file(REPO/"validation/ram-r0/run-profile.json"))
    doc=dict(command=[sys.executable,"-B",str(Path(__file__).resolve())],checker=file(Path(__file__)),workspace=str(WORK),R0=no_measurements,
             historical_ssd=historical,**stages,decision=dict(formal_per_cell=3,chains=[1,16],backends=["host-ram","physical-ssd"],
             new_formal_runs=12,pool_with_old=False,paired=False,r6_role="diagnostic only; six archived 16x8 processes. Add separate fresh offline own-input replays.",
             r5_r7_role="field-by-field correctness, base/alternate and full model. Different instrumentation. No new measurement credit.",
             historical_role="old 23-Nov SSD context only; different fixture and source, 42 process matrix plus one alternate control"))
    with path.open("x",encoding="utf-8") as f:
        json.dump(doc,f,ensure_ascii=False,indent=2)
        f.write("\n")
    print("inspected",len(historical["samples"]),"historical and",sum(len(stage["decoded_samples"]) for stage in stages.values()),"RAM-plan chain samples")


if __name__=="__main__": main()
