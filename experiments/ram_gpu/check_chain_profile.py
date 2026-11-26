"""Independently join W-CHAIN physical, model, GPU, host and allocation records."""
import argparse
import collections
import json
from pathlib import Path
import statistics
import struct

from verify import check, keyed, native, rows, sha


def union(intervals):
    merged=[]
    for a,b in sorted(intervals):
        check(a<=b,"negative duration")
        if merged and a<=merged[-1][1]:merged[-1][1]=max(merged[-1][1],b)
        else:merged.append([a,b])
    return sum(b-a for a,b in merged)


def peak(intervals):
    edges=collections.Counter()
    for a,b in intervals:edges[a]+=1;edges[b]-=1
    concurrency=high=0
    for t in sorted(edges):
        concurrency+=edges[t];high=max(high,concurrency)
    check(concurrency==0,"unbalanced interval endpoints")
    return high


def live_bytes(records, allocate, release):
    live={};peak=total=n=0
    for r in records:
        event=r["event"];key=r["identity"];size=r["bytes"]
        if event==allocate:
            check(key not in live,"duplicate live allocation")
            live[key]=size;total+=size;n+=1;peak=max(peak,total)
        elif event==release:
            check(live.pop(key,None)==size,"unknown release")
            total-=size
    check(not live and total==0,"missing release")
    return {"allocations":n,"peak_bytes":peak}


def allocation_ledger(folder,final):
    mem=rows(folder/"backing.bin.memory.tsv")
    live={};backed=set();valid=set();stage=peak=stage_peak=allocs=releases=0
    regions={};regional={};stage_allocs=stage_releases=0
    names=("input-retention","pending","nand","cache","temporary")
    for r in mem:
        e=r["event"];slot=(r["session"],r["slot"]);n=r["bytes"]
        if e=="register":
            check(slot not in live,"registration overlap");live[slot]=r["generation"];regions[slot]=names[r["region"]]
        elif e=="unregister":
            check(slot not in backed and slot in live,"unregister live backing");del live[slot]
        elif e=="renew":
            check(slot in live,"renew absent");live[slot]=r["generation"];valid.discard(slot)
        elif e=="allocate-backing":
            check(slot in live and slot not in backed,"double materialization");backed.add(slot);allocs+=1
        elif e=="release-backing":
            check(slot in backed,"release unallocated");backed.remove(slot);valid.discard(slot);releases+=1
        elif e in ("write","copy-destination"):
            check(slot in backed and n==4096,"unproved valid initialization");valid.add(slot)
        elif e in ("read","copy-source"):check(slot in valid,"read not materialized")
        elif e=="allocate-staging":stage+=n;stage_allocs+=1
        elif e=="release-staging":stage-=n;stage_releases+=1
        check(stage>=0 and r["registered_bytes"]==4096*len(live) and r["backing_bytes"]==4096*len(backed)
              and r["valid_bytes"]==4096*len(valid) and r["staging_bytes"]==stage,"RAM byte accounting mismatch")
        peak=max(peak,4096*len(backed));stage_peak=max(stage_peak,stage)
        for group,active in (("registered",live),("backing",backed),("valid",valid)):
            count=collections.Counter(regions[k] for k in active)
            for region in names:
                maxima=regional.setdefault(region,{})
                maxima[group]=max(maxima.get(group,0),4096*count[region])
        if e=="allocate-backing":
            part=regional[regions[slot]]
            part["allocation_calls"]=part.get("allocation_calls",0)+1
    check(not live and not backed and stage==0 and allocs==releases and stage_allocs==stage_releases and
          peak==final["peak_backing"] and stage_peak==final["peak_staging"],"RAM lifetime peak/close")
    return {"allocations":allocs,"releases":releases,"peak_backing":peak,"peak_staging":stage_peak,
            "stage_allocations":stage_allocs,"stage_releases":stage_releases,"regional_lifetime_peaks":regional}


def evaluate(folder,fixture,volume,mutation=None):
    medium="host-ram" if folder.name.startswith("ram-") else "physical-ssd"
    io,read=native(folder,medium,volume)
    meta=rows(folder/"metrics.tsv")[0]
    a0,a1=meta["kernel_wall_start_ns"],meta["kernel_wall_end_ns"]
    check(meta["chains"]==16 and meta["steps"]==8 and meta["delay_us"]==0 and meta["init_programs"]==8 and
          meta["submitted"]==meta["completed"]==meta["result_acks"]==128 and meta["active_results"]==0 and
          a1-a0==meta["kernel_wall_ns"],"workload/host endpoints")
    admitted=keyed(rows(folder/"admitted.tsv"),lambda r:(r["producer"],r["ticket"]))
    bindings=keyed(rows(folder/"model-bindings.tsv"),lambda r:(r["stream_id"]-1,r["admitted_ps"]))
    device=keyed(rows(folder/"gpu-consume.tsv"),lambda r:(r["chain"],r["step"]+1))
    ack=keyed(rows(folder/"reclaim.tsv"),lambda r:(r["producer"],r["ticket"]))
    grants=keyed(rows(folder/"grants.tsv"),lambda r:(r["producer"],r["ticket"]))
    pub=keyed(rows(folder/"publication.tsv"),lambda r:(r["producer"],r["ticket"]))
    check(len(bindings)==len(admitted)==128 and set(admitted)==set(device)==set(ack)==set(grants)==set(pub),"missing joined request")
    workers=rows(folder/"worker.tsv")
    scalar=rows(folder/"copy-and-eligibility.tsv")
    if mutation=="cross-clock":workers[0]=dict(workers[0],clock_domain="gpu_ns")
    if mutation=="release":
        scalar=scalar.copy();scalar.pop(next(i for i,r in enumerate(scalar) if r["event"]=="release-parent"))
    if mutation=="copy":
        scalar=scalar.copy();scalar.pop(next(i for i,r in enumerate(scalar) if r["event"]=="copy-spans"))
    check(all(r["clock_domain"]=="steady_ns" for r in workers+scalar+list(pub.values())+list(ack.values())+list(grants.values()))
          and all(r["clock_domain"]=="gpu_ns" for r in device.values()),"cross-clock subtraction")
    check(all(r["success"] for r in rows(folder/"model-finished.tsv")),"model failure")
    by_job=collections.defaultdict(list)
    for r in workers:by_job[r["job"]].append(r)
    actions=collections.Counter();traffic=collections.Counter()
    windows=collections.defaultdict(list);gpu_windows=[];model_windows=[];request_rows=[]
    for jid,raw in by_job.items():
        ts=keyed(raw,lambda r:r["event"])
        q=ts["queued"]["wall_ns"];dispatch=ts["dispatched"]["wall_ns"]
        if not a0<=q<=a1:continue
        key="read" if "read-begin" in ts else "write" if "write-begin" in ts else "copy"
        start=ts[key+"-begin"]["wall_ns"];end=ts[key+"-end"]["wall_ns"];published=ts["published"]["wall_ns"];consumed=ts["consumed"]["wall_ns"]
        check(q<=dispatch<=start<=end<=published<=consumed<=a1,"worker endpoints")
        actions[key]+=1;traffic[key]+=ts[key+"-end"]["bytes"]
        for name,span in (("worker_queue",(q,dispatch)),("physical_action",(start,end)),("worker_dispatch_to_start",(dispatch,start)),
                          ("worker_end_to_publish",(end,published)),("worker_publish_to_consume",(published,consumed)),("physical_inflight",(q,published))):
            windows[name].append(span)
    fixed=keyed([r for r in read if r["event"]=="fixed"],lambda r:r["parent"])
    source=keyed([r for r in read if r["event"]=="source-read"],lambda r:r["parent"])
    eligible=keyed([r for r in scalar if r["event"]=="source-eligible"],lambda r:r["identity"])
    ends=keyed(rows(folder/"model-finished.tsv"),lambda r:r["global_id"])
    milestones={e:keyed([r for r in read if r["event"]==e],lambda r:r["parent"])
                for e in ("bytes-complete","model-finished","delivery-ready")}
    finals=keyed(rows(folder/"results.tsv"),lambda r:r["chain"])
    for chain in range(16):
        index=chain;acc=2166136261^chain;last_gpu=0
        for step in range(8):
            key=(chain,step+1);a=admitted[key];p=pub[key];g=device[key];last=ack[key]
            next_id,value=struct.unpack_from("<II",fixture,index*64)
            check(a["logical"]==index*64 and a["bytes"]==g["bytes"]==p["bytes"]==last["bytes"]==8,"GPU dependent address/content")
            check(last_gpu<=g["wanted_ns"]<=g["arrival_ns"]<=g["seen_ns"]<=g["consumed_ns"],"GPU use order")
            last_gpu=g["consumed_ns"];gpu_windows.append((g["wanted_ns"],last_gpu))
            acc=((acc^value)*16777619+next_id)&0xffffffff;index=next_id
            b=bindings[(chain,a["admitted_ps"])];gid=b["global_id"];start=p["admitted_wall_ns"]
            selected=fixed[gid]["wall_ns"];eligible_at=eligible[gid]["wall_ns"];jobid=source[gid]["job"]
            worker=keyed(by_job[jobid],lambda r:r["event"])
            q=worker["queued"]["wall_ns"];ready=p["ready_wall_ns"];published=p["published_wall_ns"];reclaim=last["wall_ns"]
            check(a0<=start<=selected<=eligible_at<=q<=ready<=published<=reclaim<=a1,"request causality")
            byte_end=milestones["bytes-complete"][gid]["wall_ns"]
            model_end=milestones["model-finished"][gid]
            join=milestones["delivery-ready"][gid]["wall_ns"]
            check(model_end["tick"]==ends[gid]["end_ps"] and
                  max(byte_end,model_end["wall_ns"])<=join<=ready,"physical and model completion join")
            physical_begin=worker["read-begin"]["wall_ns"];physical_end=worker["read-end"]["wall_ns"]
            overlap_after_model=max(0,physical_end-max(model_end["wall_ns"],physical_begin))
            if mutation=="post-model-io":overlap_after_model=published-model_end["wall_ns"]
            check(overlap_after_model<=physical_end-physical_begin and overlap_after_model<=
                  max(0,physical_end-model_end["wall_ns"]),"post-model publication is not the medium transfer")
            if physical_end>max(model_end["wall_ns"],physical_begin):
                windows["source_transfer_after_model_observed"].append((max(model_end["wall_ns"],physical_begin),physical_end))
            check((p["dispatch"],p["slot"],p["generation"])==(a["dispatch"],a["slot"],a["generation"]) and
                  (p["slot"],p["generation"])==(last["slot"],last["generation"]) and not last["fence"],"return slot join")
            grant=grants[key]
            check((grant["slot"],grant["generation"])==(p["slot"],p["generation"]) and a0<=grant["wall_ns"]<=start,"grant identity/ordering")
            windows["result_leased"].append((grant["wall_ns"],reclaim))
            windows["admit_to_publication"].append((start,published))
            model_windows.append((a["admitted_ps"],ends[gid]["end_ps"]))
            for name,span in (("admit_to_selected",(start,selected)),("selected_to_eligibility_observation",(selected,eligible_at)),
                              ("eligibility_to_queue",(eligible_at,q)),("queue_to_payload_ready",(q,ready)),
                              ("payload_ready_to_publish",(ready,published)),("publish_to_ack",(published,reclaim)),
                              ("model_observed_to_publish",(model_end["wall_ns"],published)),
                              ("byte_ready_to_join",(byte_end,join)),("model_observed_to_join",(model_end["wall_ns"],join)),
                              ("request_outstanding",(start,reclaim))):windows[name].append(span)
            request_rows.append(dict(producer=chain,ticket=step+1,global_id=gid,job=jobid,admitted_ns=start,selected_ns=selected,
                                     eligible_ns=eligible_at,queued_ns=q,source_transfer_start_ns=physical_begin,
                                     source_transfer_end_ns=physical_end,physical_read_after_model_ns=overlap_after_model,
                                     bytes_complete_ns=byte_end,model_observed_ns=model_end["wall_ns"],join_ns=join,
                                     payload_ready_ns=ready,published_ns=published,ack_ns=reclaim))
        check((index,acc)==(finals[chain]["record"],finals[chain]["acc"]),"final GPU accumulator")
    memory=keyed(rows(folder/"memory.tsv"),lambda r:r["phase"]);before=memory["before-kernel"];after=memory["after-drain"]
    check(before["wall_ns"]<=a0<a1<=after["wall_ns"] and not after["inflight"] and not after["results"] and
          after["rss"]>0 and after["private_commit"]>0,"invalid memory/drain endpoints")
    calls=collections.Counter();size=collections.Counter()
    for r in scalar:
        if r["event"] in ("result-copy","copy-spans","copy-mapped"):
            calls[r["event"]]+=1;size[r["event"]]+=r["bytes"]
    for k,n in (("result-copy",8192),("copy-spans",1024),("copy-mapped",1024)):
        check(calls[k]==128 and size[k]==n,"missing actual frontend copy")
    for kind,event in (("captured","write"),("returned","read")):
        check(after["stage_"+kind+"_bytes"]-before["stage_"+kind+"_bytes"]==traffic[event] and
              after["stage_"+kind+"_calls"]-before["stage_"+kind+"_calls"]==actions[event],"staging copy mismatch")
    sources=collections.Counter(r["source"] for r in fixed.values())
    check(set(sources)<={"nand","cache"} and sum(sources.values())==128,"unsupported source in initialized chain")
    read_bytes=4096*sources["nand"]+64*sources["cache"] if medium=="host-ram" else 4096*128
    check(not actions["copy"] and actions["read"]==128 and actions["write"]==sources["nand"] and
          traffic["write"]==4096*sources["nand"] and traffic["read"]==read_bytes,"real medium transfer mismatch")
    os={k:after[k] for k in ("rss","private_commit","peak_rss")}
    alloc={"backend_parent":live_bytes(scalar,"allocate-parent","release-parent"),
           "lifecycle_result":live_bytes(scalar,"result-admitted","result-release")}
    if medium=="host-ram":
        alloc["ram"]=allocation_ledger(folder,after)
        for kind,column in (("read","ram_reads"),("write","ram_writes"),("copy","ram_copies")):
            check(traffic[kind]==after[column]-before[column],"RAM transfer ledger and worker mismatch")
    buffers=keyed(rows(folder/"buffer-classes.tsv"),lambda r:r["class"])
    if "working_allocations" in before:
        alloc["read_working_pages"]=live_bytes(scalar,"allocate-read-scratch","release-read-scratch")
        check(alloc["read_working_pages"]["allocations"]==after["working_allocations"]-before["working_allocations"] and
              buffers["store-working-pages-peak"]["allocations"]==after["working_allocations"],"working allocation count")
    check(buffers["gpu-scalar-samples"]["bytes"]==4096 and buffers["mapped-return-slots"]["bytes"]==65536,"unexpected duplicated buffers")
    intervals={k:{"union_ns":union(v),"sum_ns":sum(b-a for a,b in v)} for k,v in windows.items()}
    observed_peaks={"request":peak(windows["admit_to_publication"]),"slot":peak(windows["result_leased"]),
                    "store_job":peak(windows["physical_inflight"])}
    check(observed_peaks["slot"]==meta["peak_results"] and observed_peaks["request"]==meta["peak_inflight"] and
          observed_peaks["store_job"]<=after["peak_inflight"],"inflight peak mismatches endpoints")
    if mutation=="overlap":intervals["request_outstanding"]["union_ns"]=intervals["request_outstanding"]["sum_ns"]
    check(all(0<=v["union_ns"]<=a1-a0 for v in intervals.values()),"overlapping intervals added to completion time")
    return dict(host_wall_ns=a1-a0,host_intervals=intervals,gpu_request_union_ns=union(gpu_windows),model_request_union_ps=union(model_windows),
                medium_calls=dict(actions),medium_bytes=dict(traffic),stage_copy_bytes={"capture":traffic["write"],"return":traffic["read"]},
                stage_copy_calls={"capture":actions["write"],"return":actions["read"]},frontend_copy_calls=dict(calls),frontend_copy_bytes=dict(size),
                device_consume_calls=128,device_consume_bytes=1024,allocations=alloc,buffer_classes=buffers,os= os,
                peaks=observed_peaks,requests=request_rows)


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("root",type=Path);parser.add_argument("output",type=Path)
    args=parser.parse_args();out=args.root.resolve(strict=True)
    freeze=json.loads((out/"freeze.json").read_bytes());p=Path(freeze["fixture"]["path"]);check(sha(p)==freeze["fixture"]["sha256"],"fixture hash")
    payload=p.read_bytes()
    v=Path(freeze["volume"]["path"]);check(sha(v)==freeze["volume"]["sha256"],"volume drift");volume=json.loads(v.read_bytes())
    receipts=[json.loads(line) for line in (out/"commands.jsonl").read_text().splitlines()];result={}
    check(len({r["id"] for r in receipts})==len(receipts)==len(freeze["schedule"]),"sample set")
    if freeze["stage"]=="formal":
        last=0
        for r in receipts:
            check(last<=r["started_unix_ns"]<r["ended_unix_ns"],"overlapping formal W-CHAIN processes")
            last=r["ended_unix_ns"]
    for r,argv in zip(receipts,freeze["argv"]):
        check(r["exit_code"]==0 and not r["timeout"] and r["argv"]==argv and sha(Path(r["log"]["path"]))==r["log"]["sha256"],"receipt")
        result[r["id"]]=evaluate(out/r["id"],payload,volume)
        if freeze["stage"]=="formal":check("read_working_pages" in result[r["id"]]["allocations"],"missing working-page evidence")
    controls={}
    for mutate in ("cross-clock","release","copy","overlap","post-model-io"):
        try:evaluate(out/receipts[0]["id"],payload,volume,mutate)
        except ValueError as e:controls[mutate]=str(e)
        else:raise RuntimeError("undetected control "+mutate)
    with args.output.open("x",encoding="utf8") as f:json.dump({"samples":result,"rejected":controls},f,indent=2)
