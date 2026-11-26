"""Rebuild host service intervals and copy/memory counts from individual production events."""
import argparse
from collections import Counter,defaultdict
import csv
import hashlib
import json
from pathlib import Path

PAGE=4096
NEG=("cross-clock","post-ready-as-media","hidden-copy","unmaterialized","overlap","missing-release","wrong-byte")

def require(value,label):
    if not value: raise ValueError(label)

def rows(path):
    with path.open(encoding="utf-8",newline="") as f: return list(csv.DictReader(f,delimiter="\t"))

def sha(data): return hashlib.sha256(data).hexdigest()
def time(row): return int(row["wall_ns"])
def expected(count):
    body=bytearray()
    for i in range(count):
        key=i.to_bytes(4,"little")
        body+=key+hashlib.shake_256(b"EventLab-R6/6MiB/page/"+key).digest(4092)
    return body

def ram_account(base,neg,slots):
    ledger=rows(base/"medium.memory.tsv")
    live=set();back=set();valid=set();tot=Counter()
    peak=0;peak_staging=0
    if neg=="missing-release": del ledger[next(i for i,r in enumerate(ledger) if r["event"]=="release-backing")]
    for r in ledger:
        kind=r["event"];k=(r["session"],r["slot"],r["generation"]);n=int(r["bytes"])
        if kind=="register":
            require(k not in live,"duplicate extent");live.add(k)
        elif kind=="allocate-backing":
            require(k in live and k not in back,"duplicate backing");back.add(k);tot["allocs"]+=1
        elif kind in ("write","copy-destination"):
            require(k in back and n==PAGE,"unmaterialized")
            valid.add(k);tot[kind]+=n
        elif kind in ("read","copy-source"):
            require(k in valid and n==PAGE,"read invalid range");tot[kind]+=n
        elif kind=="release-backing":
            require(k in back,"backing double release");back.remove(k);valid.discard(k);tot["releases"]+=1
        elif kind=="unregister":
            require(k not in back and k in live,"missing-release");live.remove(k)
        elif kind=="allocate-staging":
            tot["staging"]+=n
        elif kind=="release-staging":
            tot["staging"]-=n
        else: require(kind in ("open","close"),"unsupported memory action")
        observed=int(r["backing_bytes"])
        if neg=="unmaterialized" and kind=="register" and not back: observed=int(r["registered_bytes"])
        require(observed==PAGE*len(back) and int(r["valid_bytes"])==PAGE*len(valid),"unmaterialized")
        require(int(r["registered_bytes"])==PAGE*len(live) and int(r["staging_bytes"])==tot["staging"],"ledger balance")
        peak=max(peak,observed);peak_staging=max(peak_staging,tot["staging"])
    require(not(live or back or valid) and tot["releases"]==tot["allocs"]==2*slots and not tot["staging"],"missing-release")
    return dict(tot,peak_backing=peak,peak_staging=peak_staging)

def evaluate(out,medium,load,repeat,neg):
    case=f"{medium}-{load}-{repeat}"
    path=out/case
    receipt=json.loads((out/(case+".json")).read_bytes())
    require(receipt["exit_code"]==0 and not receipt["reason"] and sha((out/receipt["log"]).read_bytes())==receipt["sha256"],"process receipt")
    bulk=load=="W-BULK";n=1536 if bulk else 8;slots=n if bulk else 1
    body=expected(n);actual=(path/"actual.bin").read_bytes()
    if neg=="wrong-byte": actual=b"X"+actual[1:]
    require(body==actual and body==(out/(load+".bin")).read_bytes(),"wrong-byte")
    ram=medium=="ram"
    bounds={r["event"]:r for r in rows(path/"boundaries.tsv")}
    mem={r["event"]:r for r in rows(path/"memory.tsv")}
    host,=rows(path/"host-buffers.tsv")
    jobs=rows(path/"client.tsv")
    raw=rows(path/"worker.tsv")
    if neg=="cross-clock": raw[0]["clock_domain"]="device_ns"
    require(all(r["clock_domain"]=="steady_ns" for r in list(bounds.values())+jobs+raw),"cross-clock")
    worker=defaultdict(list); io=defaultdict(list)
    for r in raw: worker[r["session"],r["job"],r["job_slot"]].append(r)
    for row in rows(path/"medium.io.tsv"):
        io[row["session"],row["job"],row["job_slot"]].append(row)
    require(len(jobs)==len(worker)==len(io)==3*n,"job cardinality")
    duration=Counter();physical=Counter();calls=Counter(); request=[]; inflight=[]; media=[]
    begin=time(bounds["start"]); registered=time(bounds["registered"]);drain=time(bounds["request-drain"])
    require(time(bounds["source-start"])<=time(bounds["source-ready"])<=begin<=registered<=drain
            <=time(bounds["unregister-start"])<=time(bounds["unregister-end"])<=time(bounds["close-end"]),"outer endpoints")
    duration["registration_ns"]=registered-begin;last=registered
    for j,client in enumerate(jobs):
        op=("write","copy","read")[j%3]; i=j//3; slot=i if bulk else 0
        require((client["op"],int(client["index"]))==(op,i),"request order")
        key=(client["session"],client["job"],client["slot"])
        seq=worker[key]; normal=io[key]; names=[r["event"] for r in seq]
        action=[op] if op!="copy" or ram else ["read","write"]
        require(names==["queued","dispatched"]+[v+s for v in action for s in ("-begin","-end")]+["published","consumed"],
                "worker pipeline")
        points=[int(client["eligible_ns"]),*[time(r) for r in seq],int(client["consume_ns"])]
        require(points==sorted(points) and last<=points[0],"host monotonic order")
        require(points[0]<=int(client["returned_ns"])<=int(client["wait_enter_ns"])<=points[-1],"client endpoints")
        duration["inter_request_host_ns"]+=points[0]-last
        duration["admission_and_capture_ns"]+=points[1]-points[0]
        duration["dispatch_queue_ns"]+=points[2]-points[1]
        duration["worker_before_action_ns"]+=points[3]-points[2]
        for h,kind in enumerate(action):
            a,b=seq[2+2*h:4+2*h]
            require(a["bytes"]==b["bytes"]=="4096","medium count")
            duration["medium_"+kind+"_ns"]+=time(b)-time(a)
            physical[kind]+=PAGE;calls[kind]+=1
            media.append((time(a),time(b)))
            if h: duration["worker_between_actions_ns"]+=time(a)-time(seq[1+2*h])
        real=seq[-3]; pub=seq[-2]; taken=seq[-1]
        require(all(r["status"]=="Ok" and r["system_error"]=="0" for r in normal),"native terminal")
        directions=[("write","Nand",slot)] if op=="write" else ([("read","Cache",slots+slot)] if op=="read" else
                    [("read","Nand",slot),("write","Cache",slots+slot)])
        for direction,region,idx in directions:
            actual_io=[r for r in normal if r["action"]==direction]
            require([r["event"] for r in actual_io]==["submit","complete","terminal"] and
                    all(r["region"]==region and int(r["extent"])==idx and int(r["offset"])==idx*PAGE and
                        r["generation"]=="1" for r in actual_io) and actual_io[1]["actual_bytes"]=="4096","physical I/O identity")
            phase=1 if op=="copy" and not ram and direction=="write" else 0
            start,end=seq[2+2*phase:4+2*phase]
            require(time(actual_io[0])<=time(start)<=time(end)<=time(actual_io[1])<=time(actual_io[2])<=time(pub),"native bracket")
        duration["worker_after_action_ns"]+=time(pub)-time(real)
        duration["publish_to_consume_ns"]+=time(taken)-time(pub)
        duration["consume_to_host_return_ns"]+=points[-1]-time(taken)
        last=points[-1]
        inflight.append((points[1],time(pub)))
        if op=="write": start_page=points[0]
        if op=="read": request.append((start_page,points[-1]))
    duration["last_return_to_drain_ns"]=drain-last
    # A single partition at depth one. Adjacent intervals share endpoints only.
    if neg=="overlap": duration["wrong_duplicate_ns"]+=duration["publish_to_consume_ns"]
    require(sum(duration.values())==drain-begin,"overlap")
    measured_media=sum(stop-start for start,stop in media)
    claimed_media=measured_media if neg!="post-ready-as-media" else drain-begin-duration["registration_ns"]
    require(claimed_media==sum(v for k,v in duration.items() if k.startswith("medium_")),"post-ready-as-media")
    def peak(intervals):
        events=sorted([(s,1) for s,e in intervals if e>s]+[(e,-1) for s,e in intervals if e>s])
        count=maximum=0
        for _,change in events:
            count+=change;maximum=max(maximum,count)
        return maximum
    peaks=dict(request=peak(request),queued_or_issued=peak(inflight),medium_actions=peak(media))
    require(set(peaks.values())=={1},"in-flight count")
    pre,held,closed=[mem[k] for k in ("pre-service","request-drain","closed")]
    copied=int(held["captured_calls"])
    if neg=="hidden-copy": copied-=1
    require(copied==int(held["returned_calls"])==n and int(held["captured_bytes"])==int(held["returned_bytes"])==n*PAGE,
            "hidden-copy")
    require(int(host["return_bytes"])==int(host["input_bytes"])==n*PAGE and 0<int(host["profile_metadata_capacity"])<=2097152 and
            host["audit_payload_copies"]=="0" and int(held["peak_working"])==0,"host class reconciliation")
    if neg=="missing-release" and not ram: closed=dict(closed,extents=str(int(closed["extents"])+1))
    require(all(int(m[k])>0 for m in mem.values() for k in ("rss","private_commit")) and int(held["extents"])==2*slots,
            "drain or OS memory")
    require(all(int(closed[k])==0 for k in ("extents","jobs","buffers","working_pages","inflight")),"missing-release")
    summary=dict(scalar_observer_capacity=int(host["profile_metadata_capacity"]),extent_handle_vectors=int(host["handle_vector_capacity"]),
                 input=int(host["input_bytes"]),returned=int(host["return_bytes"]),working_pages=0,stage_pages=1,
                 audit_payload_copies_in_service=0,after_service_payload_archive_bytes=len(actual),
                 audit_descriptor_file_bytes=(path/"medium.io.tsv").stat().st_size,
                 rss={k:int(v["rss"]) for k,v in mem.items()},private_commit={k:int(v["private_commit"]) for k,v in mem.items()})
    if ram:
        ledger=ram_account(path,neg,slots)
        require(ledger["write"]==ledger["read"]==ledger["copy-source"]==ledger["copy-destination"]==n*PAGE and
                int(held["backing"])==int(held["valid"])==ledger["peak_backing"]==2*slots*PAGE and
                int(held["staging_peak"])==ledger["peak_staging"]==PAGE and all(int(closed[k])==0 for k in ("backing","registered","staging")),
                "RAM allocation and action ledger")
        summary.update(ram=ledger,audit_memory_file_bytes=(path/"medium.memory.tsv").stat().st_size)
    else:
        with (path/"medium").open("rb") as f: file=f.read()
        final=body if bulk else body[-PAGE:]
        require(file==final+final and int(host["ssd_alignment"])==4096,"SSD independent source and destination reread")
        allocation,=rows(path/"ssd-allocation.tsv")
        if neg=="unmaterialized": allocation=dict(allocation,physical_allocation="0")
        require(int(allocation["physical_allocation"])>=len(file)==int(allocation["end_of_file"]),"unmaterialized")
        summary.update(ssd_file_allocated_bytes=int(allocation["physical_allocation"]),ssd_unique_slots_written=2*slots,aligned_stage_bytes=PAGE)
    return dict(case=case,end_to_end_ns=drain-begin,source_prepare_ns=time(bounds["source-ready"])-time(bounds["source-start"]),
        unregister_ns=time(bounds["unregister-end"])-time(bounds["unregister-start"]),
        close_ns=time(bounds["close-end"])-time(bounds["unregister-end"]),partition=duration,
        in_flight_peaks=peaks,medium_bytes=physical,medium_calls=calls,host_staging_copy_in_bytes=n*PAGE,
        host_staging_return_bytes=n*PAGE,content_sha256=sha(actual),memory=summary)

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("observed",type=Path)
    p.add_argument("--negative",choices=NEG)
    p.add_argument("--medium",choices=("ssd","ram"))
    args=p.parse_args();run=args.observed.resolve(strict=True)
    freeze=json.loads((run/"freeze.json").read_bytes())
    results=[evaluate(run,*case,args.negative) for case in freeze["schedule"] if not args.medium or case[0]==args.medium]
    require(bool(results),"empty process selection")
    print(json.dumps(results,indent=2))

if __name__=="__main__": main()
