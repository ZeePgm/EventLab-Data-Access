"""Rebuild R6 costs from process, worker, byte, consumer and live allocation records."""
import argparse
import csv
import hashlib
import json
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from functools import lru_cache
from pathlib import Path
from statistics import median
import struct
import sys

PAGE=4096
CHAIN_SHA="425bf4b82b78d139e6efb3cc852b245d3948c0505bb60c2ef9106599f2bf6009"


def need(ok, message):
    if not ok:
        raise ValueError(message)


def sha(path):
    with Path(path).open("rb") as src:
        return hashlib.file_digest(src,"sha256").hexdigest()


def load(path):
    return json.loads(Path(path).read_bytes())


def table(path):
    with path.open(encoding="utf-8-sig",newline="") as src:
        return [{k:int(v) if v.isdecimal() else v for k,v in row.items()} for row in csv.DictReader(src,delimiter="\t")]


def index(records,*keys):
    result={tuple(r[k] for k in keys):r for r in records}
    need(len(result)==len(records),"duplicate row: "+",".join(keys))
    return result


def keyed(records,key):
    return {k[0]:v for k,v in index(records,key).items()}


def grouped(records,key):
    out=defaultdict(list)
    for r in records:
        out[r[key]].append(r)
    return out


def clock(records,value):
    need(all(r["clock_domain"]==value for r in records),"clock domain")
    return records


def ordered(*instants):
    need(all(a<=b for a,b in zip(instants,instants[1:])),"reversed timestamps")


def stats(intervals):
    edges=Counter()
    total=0
    for a,b in intervals:
        ordered(a,b)
        edges[a]+=1
        edges[b]-=1
        total+=b-a
    live=peak=union=0
    prev=0
    for t,delta in sorted(edges.items()):
        if live:
            union+=t-prev
        live+=delta
        peak=max(live,peak)
        prev=t
    need(live==0,"unbalanced occupancy")
    return {"span_sum":total,"wall_union":union,"peak":peak}


def actual_tail(begin,end,model_end,published):
    ordered(begin,end,published)
    return max(0,end-max(begin,model_end))


def allocation(raw,final):
    owners={}
    backed=set()
    valid=set()
    staging=0
    high=Counter()
    regional=Counter()
    maxima=Counter()
    counts=Counter()
    traffic=Counter()
    for r in raw:
        k=(r["session"],r["slot"])
        e=r["event"]
        n=r["bytes"]
        if e=="register":
            need(k not in owners and n==PAGE,"register")
            owners[k]=(r["generation"],r["region"])
        elif e=="renew":
            need(k in owners and r["generation"]>owners[k][0],"generation")
            owners[k]=(r["generation"],r["region"])
            valid.discard(k)
        elif e=="unregister":
            need(owners.pop(k)==(r["generation"],r["region"]) and k not in backed,"unregister")
        elif e in ("allocate-backing","release-backing"):
            need(owners.get(k)==(r["generation"],r["region"]) and n==PAGE,"backing identity")
            if e=="allocate-backing":
                need(k not in backed,"duplicate backing")
                backed.add(k)
                regional[r["region"]]+=n
                maxima[r["region"]]=max(maxima[r["region"]],regional[r["region"]])
            else:
                backed.remove(k)
                valid.discard(k)
                regional[r["region"]]-=n
            counts[e]+=1
        elif e in ("read","write","copy-source","copy-destination"):
            need(owners[k]==(r["generation"],r["region"]) and k in backed and r["offset"]+n<=PAGE,"medium range")
            if e in ("write","copy-destination"):
                need(r["offset"]==0 and n==PAGE,"partial initialization")
                valid.add(k)
            else:
                need(k in valid,"read uninitialized")
            traffic[e]+=n
            counts[e]+=1
        elif e in ("allocate-staging","release-staging"):
            counts[e]+=1
            staging+=n if e=="allocate-staging" else -n
            need(staging>=0,"staging release")
        else:
            need(e in ("open","close"),"unknown allocation event "+e)
        for metric,amount in (("backing_bytes",len(backed)*PAGE),("registered_bytes",len(owners)*PAGE),
                              ("valid_bytes",len(valid)*PAGE),("staging_bytes",staging)):
            need(r[metric]==amount,"replayed "+metric)
            high[metric]=max(high[metric],amount)
        need(0<=r["backing_bytes"]<=r["reserved_bytes"]<=r["registered_bytes"],"reserved/backing envelope")
        high["reserved_bytes"]=max(high["reserved_bytes"],r["reserved_bytes"])
        for total,kind in (("read_bytes","read"),("write_bytes","write"),("copy_bytes","copy-destination")):
            need(r[total]==traffic[kind],"allocation/action cumulative byte mismatch")
    need(raw[-1]["event"]=="close" and not owners and not backed and not staging,"missing release")
    need(high["backing_bytes"]==final.get("backing_peak",final.get("peak_backing")) and
         high["staging_bytes"]==final.get("staging_peak",final.get("peak_staging")),"backing peaks")
    return {"peak_bytes":dict(high),"regional_backing_peak":dict(maxima),"counts":dict(counts),"traffic":dict(traffic)}


def worker(raw,medium,service_start,service_end):
    trace=grouped(clock(table(raw/"worker.tsv"),"steady_ns"),"job")
    file=("medium" if (raw/"medium.io.tsv").exists() else "backing.bin")+".io.tsv"
    native=grouped(table(raw/file),"job")
    grouped_spans=defaultdict(list)
    count=Counter()
    byte=Counter()
    phases={}
    for job,history in trace.items():
        stages=keyed(history,"event")
        at={k:r["wall_ns"] for k,r in stages.items()}
        q,d,p,c=(at[k] for k in ("queued","dispatched","published","consumed"))
        if not service_start<=q<=service_end:
            continue
        actions=[k.removesuffix("-begin") for k in at if k.endswith("-begin")]
        need(actions and job in native and all(r["status"]=="Ok" for r in native[job]),"worker has no actual operation")
        ordered(service_start,q,d,p,c,service_end)
        parts=[]
        for action in actions:
            a,z=at[action+"-begin"],at[action+"-end"]
            ordered(d,a,z,p)
            n=stages[action+"-end"]["bytes"]
            legs=("read","write") if action=="copy" else (action,)
            for leg in legs:
                records=[r for r in native[job] if r["action"]==leg]
                need([r["event"] for r in records]==["submit","complete","terminal"] and
                     [r["actual_bytes"] for r in records]==[0,n,n] and all(r["expected_bytes"]==n for r in records)
                     and len({(r["extent"],r["generation"],r["offset"],r["session"],r["job_slot"]) for r in records})==1,
                     "I/O identity or byte count")
                ordered(records[0]["wall_ns"],a,z,records[1]["wall_ns"],records[2]["wall_ns"],p)
            count[action]+=1
            byte[action]+=n
            parts.append((a,z))
        parts.sort()
        for (_,b),(a,_) in zip(parts,parts[1:]):
            ordered(b,a)
            grouped_spans["between_native_actions"].append((b,a))
        grouped_spans["actual"].extend(parts)
        grouped_spans["queued"].append((q,d))
        grouped_spans["dispatch_to_action"].append((d,parts[0][0]))
        grouped_spans["action_to_publish"].append((parts[-1][1],p))
        grouped_spans["published_to_consume"].append((p,c))
        grouped_spans["store_inflight"].append((q,p))
        phases[job]=(q,c,parts)
    accounted=sum(sum(b-a for a,b in v) for k,v in grouped_spans.items() if k!="store_inflight")
    need(accounted==sum(c-q for q,c,_ in phases.values()),"worker partition double-count or hole")
    return phases,grouped_spans,dict(count),dict(byte)


@lru_cache(maxsize=2)
def host_bytes(pages):
    out=bytearray()
    for i in range(pages):
        key=i.to_bytes(4,"little")
        out+=key+hashlib.shake_256(b"EventLab-R6/6MiB/page/"+key).digest(PAGE-4)
    return bytes(out)


def host(raw,medium,load_name):
    p=8 if load_name=="W-PAGE" else 1536
    n=p*PAGE
    b={r["event"]:r["wall_ns"] for r in clock(table(raw/"boundaries.tsv"),"steady_ns")}
    start,end=b["start"],b["request-drain"]
    ordered(b["source-start"],b["source-ready"],start,b["registered"],b["last-consumed"],end,b["unregister-start"],b["unregister-end"],b["close-end"])
    data=host_bytes(p)
    need((raw/"actual.bin").read_bytes()==data,"Host result bytes")
    phases,spans,calls,byte=worker(raw,medium,start,end)
    rows=clock(table(raw/"client.tsv"),"steady_ns")
    need(len(rows)==len(phases)==3*p,"work count")
    for i,r in enumerate(rows):
        need(r["index"]==i//3 and r["op"]==("write","copy","read")[i%3],"work order")
        q,c,_=phases[r["job"]]
        ordered(b["registered"],r["eligible_ns"],q,r["returned_ns"],r["wait_enter_ns"],r["consume_ns"],end)
        ordered(q,c,r["consume_ns"])
        spans["eligible_to_queue"].append((r["eligible_ns"],q))
        spans["last_use_to_return"].append((c,r["consume_ns"]))
    expected={"read":p,"write":p,"copy":p} if medium=="ram" else {"read":2*p,"write":2*p}
    need(calls==expected and byte=={k:v*PAGE for k,v in expected.items()},"medium traffic")
    m=keyed(table(raw/"memory.tsv"),"event")
    closed=m["closed"]
    need(all(closed[k]==0 for k in ("backing","extents","working_pages","buffers","jobs","inflight")),"close")
    need((closed["captured_calls"],closed["returned_calls"],closed["captured_bytes"],closed["returned_bytes"])==(p,p,n,n),
         "Host staging copy")
    [buf]=table(raw/"host-buffers.tsv")
    need(buf["input_bytes"]==buf["return_bytes"]==n and not buf["audit_payload_copies"],"Host caller buffers")
    filebytes=2*(PAGE if p==8 else n)
    if medium=="ram":
        memory=allocation(table(raw/"medium.memory.tsv"),closed)
        need(memory["peak_bytes"]["backing_bytes"]==filebytes and memory["counts"]["allocate-backing"]==filebytes//PAGE,"Host backing")
        need(memory["traffic"]=={"read":n,"write":n,"copy-source":n,"copy-destination":n},"Host actual RAM copy counts")
    else:
        [volume]=table(raw/"ssd-allocation.tsv")
        page=data[-PAGE:] if p==8 else data
        need(volume["end_of_file"]==volume["physical_allocation"]==filebytes and (raw/"medium").read_bytes()==page+page,
             "SSD persisted regions")
        memory={"physical_file":filebytes}
    occupancy={k:stats(v) for k,v in spans.items()}
    need(occupancy["store_inflight"]["peak"]==1 and occupancy["actual"]["wall_union"]<end-start,"physical attribution")
    return {"service_ns":end-start,"source_prepare_ns":b["source-ready"]-b["source-start"],
            "registration_ns":b["registered"]-start,"unregister_to_close_ns":b["close-end"]-b["unregister-start"],
            "windows_steady_ns":occupancy,"actions":calls,"action_bytes":byte,"copy_staging_calls":[p,p],
            "copy_staging_bytes":[n,n],"buffers":buf,"memory":memory,"os":os_samples(m.values())}


def os_samples(samples):
    os=[{k:r[k] for k in ("rss","private_commit")} for r in samples]
    need(all(all(n>0 for n in snapshot.values()) for snapshot in os),"OS corroboration")
    return os


def chain(raw,medium,fixture,formal=False):
    need(sha(fixture)==CHAIN_SHA,"frozen F-CHAIN")
    data=fixture.read_bytes()
    [meta]=table(raw/"metrics.tsv")
    start,end=meta["kernel_wall_start_ns"],meta["kernel_wall_end_ns"]
    need((meta["chains"],meta["steps"],meta["delay_us"],meta["time_scale"])==(16,8,0,1) and
         end-start==meta["kernel_wall_ns"],"measured kernel workload")
    phases,spans,calls,byte=worker(raw,medium,start,end)
    actual_io=grouped(table(raw/"backing.bin.io.tsv"),"job")
    scalar_rows=clock(table(raw/"copy-and-eligibility.tsv"),"steady_ns")
    scalar=grouped(scalar_rows,"event")
    bytag={e:keyed(rr,"parent") for e,rr in grouped(table(raw/"backing.bin.read.tsv"),"event").items()}
    admitted=index(table(raw/"admitted.tsv"),"producer","ticket")
    grant,index_pub,ack=[index(clock(table(raw/(f+".tsv")),"steady_ns"),"producer","ticket")
                         for f in ("grants","publication","reclaim")]
    gpu=index(clock(table(raw/"gpu-consume.tsv"),"gpu_ns"),"chain","step")
    finals=keyed(table(raw/"results.tsv"),"chain")
    model=index(table(raw/"model-bindings.tsv"),"stream_id","admitted_ps")
    finished=keyed(table(raw/"model-finished.tsv"),"global_id")
    elig=keyed(scalar["source-eligible"],"identity")
    gpu_spans=[]
    model_spans=[]
    sources=Counter()
    for i in range(16):
        record=i
        value=2166136261^i
        prior_gpu=0
        for step in range(8):
            next_record,payload=struct.unpack_from("<II",data,record*64)
            key=(i,step+1)
            a=admitted[key]
            g,p,receipt=grant[key],index_pub[key],ack[key]
            consumer=gpu[(i,step)]
            need(a["logical"]==64*record and p["bytes"]==a["bytes"]==consumer["bytes"]==receipt["bytes"]==8,
                 "chain content or offer")
            need(all((x["slot"],x["generation"])==(a["slot"],a["generation"]) for x in (g,p,receipt))
                 and a["dispatch"]==p["dispatch"] and not receipt["fence"],"lease generation")
            ordered(prior_gpu,consumer["wanted_ns"],consumer["arrival_ns"],consumer["seen_ns"],consumer["consumed_ns"])
            prior_gpu=consumer["consumed_ns"]
            gpu_spans.append((consumer["wanted_ns"],prior_gpu))
            b=model[(i+1,a["admitted_ps"])]
            gid=b["global_id"]
            finish=finished[gid]
            need(b["logical"]==a["logical"] and b["bytes"]==64 and finish["success"]==1,"model span")
            model_spans.append((a["admitted_ps"],finish["end_ps"]))
            source=bytag["source-read"][gid]
            selected=bytag["fixed"][gid]
            sources[selected["source"]]+=1
            job=source["job"]
            need(all(r["action"]=="read" and r["extent"]==source["extent"] and r["generation"]==source["allocation_generation"]
                     for r in actual_io[job]),"source job generation")
            q,_,real=phases[job]
            model_done=bytag["model-finished"][gid]
            bytes_done=bytag["bytes-complete"][gid]["wall_ns"]
            join=bytag["delivery-ready"][gid]["wall_ns"]
            need(finish["end_ps"]==model_done["tick"] and selected["source"]==source["source"],"model identity")
            begin=p["admitted_wall_ns"]
            publish=p["published_wall_ns"]
            take=receipt["wall_ns"]
            ready=p["ready_wall_ns"]
            pick=selected["wall_ns"]
            admit_io=elig[gid]["wall_ns"]
            ordered(start,g["wall_ns"],begin,pick,admit_io,q,real[0][0],real[-1][1],bytes_done,join,ready,publish,take,end)
            ordered(model_done["wall_ns"],join)
            for label,ab in {"result_slot":(g["wall_ns"],take),"request":(begin,publish),"source_selection":(begin,pick),
                             "wait_for_source":(pick,admit_io),"eligible_to_queue":(admit_io,q),"delivery_join":(bytes_done,join),
                             "join_to_ready":(join,ready),"ready_to_publish":(ready,publish),"publish_to_ack":(publish,take)}.items():
                spans[label].append(ab)
            post_model=sum(actual_tail(left,right,model_done["wall_ns"],publish) for left,right in real)
            clipped=sum(right-max(left,model_done["wall_ns"]) for left,right in real if right>model_done["wall_ns"])
            need(post_model==clipped,"post-model waiting is not physical read service")
            for left,right in real:
                lo=max(left,model_done["wall_ns"])
                if lo<right:
                    spans["actual_read_after_model"].append((lo,right))
            value=((value^payload)*16777619+next_record)&0xffffffff
            record=next_record
        need((record,value)==(finals[i]["record"],finals[i]["acc"]),"GPU result from independent fixture")
    need(all(len(x)==128 for x in (admitted,grant,index_pub,ack,gpu,model,finished,elig)) and len(finals)==16,"chain work count")
    read=sources["nand"]*PAGE+sources["cache"]*(64 if medium=="ram" else PAGE)
    write=sources["nand"]*PAGE
    need(calls=={"read":128,"write":sources["nand"]} and byte=={"read":read,"write":write},"actual chain transfers")
    m=keyed(table(raw/"memory.tsv"),"phase")
    pre,post=m["before-kernel"],m["after-drain"]
    ordered(pre["wall_ns"],start,end,post["wall_ns"])
    for k,delta in {"stage_captured_calls":sources["nand"],"stage_returned_calls":128,
                    "stage_captured_bytes":write,"stage_returned_bytes":read}.items():
        need(post[k]-pre[k]==delta,"chain intermediate staging "+k)
    need(not post["inflight"] and not post["jobs"] and not post["results"],"request drain")
    copies={}
    for name,n in (("result-copy",64),("copy-spans",8),("copy-mapped",8)):
        rows=scalar[name]
        need(len(rows)==128 and all(r["bytes"]==n for r in rows),"copy class "+name)
        copies[name]={"calls":len(rows),"bytes":sum(r["bytes"] for r in rows)}
    classes=[("allocate-parent","release-parent"),("result-admitted","result-release")]
    if formal or "working_allocations" in post:
        classes.append(("allocate-read-scratch","release-read-scratch"))
    for ac,rel in classes:
        live={}
        intervals=[]
        for r in scalar_rows:
            if r["event"] not in (ac,rel):
                continue
            k=r["identity"]
            if r["event"]==ac:
                need(k not in live,"live parent overwrite")
                live[k]=r
            else:
                old=live.pop(k)
                need(old["bytes"]==r["bytes"],"allocation release size")
                intervals.append((old["wall_ns"],r["wall_ns"]))
        expected=post["working_allocations"]-pre["working_allocations"] if ac=="allocate-read-scratch" else 128
        need(not live and len(intervals)==expected and intervals,"buffer lifetime or count")
        copies[ac]={"allocations":len(intervals),"peak_bytes":stats(intervals)["peak"]*scalar[ac][0]["bytes"]}
    buffers=keyed(table(raw/"buffer-classes.tsv"),"class")
    if "working_allocations" in post:
        need(buffers["store-working-pages-peak"]["allocations"]==post["working_allocations"] and
             buffers["store-working-pages-peak"]["bytes"]==post["peak_working"]*PAGE,"working allocation lifetime peak")
    need(buffers["fixture"]["bytes"]==32768 and buffers["mapped-return-slots"]["bytes"]==65536
         and buffers["registered-model-range"]["residence"]=="logical-only","storage classes")
    if medium=="ram":
        memory=allocation(table(raw/"backing.bin.memory.tsv"),post)
        need(post["ram_reads"]-pre["ram_reads"]==read and post["ram_writes"]-pre["ram_writes"]==write,"cross ledger traffic")
    else:
        volume=(raw/"backing.bin.volume.tsv").read_text().strip().split("\t")
        need("dd9de56f-973a-448d-8500-984a57ecf416" in volume[1].lower() and int(volume[2])==(raw/"backing.bin").stat().st_size
             and volume[3:5]==["512","4096"],"SSD direct handle")
        memory={"volume":volume[1],"physical_file":int(volume[2])}
    windows={k:stats(v) for k,v in spans.items()}
    need(all(v["wall_union"]<=end-start for v in windows.values()) and
         windows["request"]["peak"]==meta["peak_inflight"] and windows["result_slot"]["peak"]==meta["peak_results"] and
         windows["store_inflight"]["peak"]<=post["peak_inflight"],"overlap/last use")
    return {"service_ns":end-start,"sources":dict(sources),"actions":calls,"action_bytes":byte,
            "staging":{"capture_bytes":write,"return_bytes":read},"copy_classes":copies,"buffers":buffers,"memory":memory,
            "os":os_samples(m.values()),"windows_steady_ns":windows,"model_ps":stats(model_spans),"gpu_ns":stats(gpu_spans)}


def fingerprint(f):
    need(sha(f["path"])==f["sha256"],"file digest "+str(f["path"]))


def review_runs(host_dir,chain_dir,pilot=False,protocols=None,chain_products=None,stage=None):
    hf=load(host_dir/"freeze.json")
    cf=load(chain_dir/"freeze.json")
    need(hf["preflight"]==pilot and cf["stage"]==("pilot" if pilot else "formal"),"preflight/formal boundary")
    need(not hf["targets"]["pause"] and not hf["targets"]["audit_payload_copy"] and hf["targets"]["warmups"]==0 and
         hf["targets"]["worker_count"]==hf["targets"]["jobs"]==hf["targets"]["buffers"]==1,"Host measurement controls")
    need(cf["warmups"]==cf["correctness_only_full_step_copies"]==0 and cf["initialization_outside_interval"],"GPU controls")
    if not pilot:
        bound=Path(hf["core_source"])
        expected=(stage/"runs/build-001/source.json").resolve(strict=True)
        launch=Path(load(host_dir/"ram-W-PAGE-1.json")["cwd"])
        candidates=[bound] if bound.is_absolute() else [cwd/bound for cwd in (stage,launch,launch.parent)]
        need(any(p.resolve()==expected for p in candidates),"Host core receipt outside frozen stage/cwd")
        core=load(expected)
        need([core["head"],core["tree"]]==cf["source"],"different source/tree identities between the two workload groups")
        core_products=load(expected.with_name("products.json"))
        host_libs={Path(k).name:v for k,v in hf["sources"].items() if k.lower().endswith(".lib")}
        need(host_libs and all(core_products[str(Path("eventlab")/name)]==digest for name,digest in host_libs.items()),
             "Host libraries differ from product receipt")
        for f,digest in hf["sources"].items():
            need(sha(f)==digest,"Host compiled input or checker changed: "+f)
        gpu_products=load(chain_products)
        gpu_source=load(chain_products.with_name("source.json"))
        need([gpu_source["head"],gpu_source["tree"]]==cf["source"] and
             all(gpu_products[str(Path("eventlab")/name)]==digest for name,digest in host_libs.items()),
             "CUDA and Host core/data libraries or source differ")
        need(cf["exe"]["sha256"]==gpu_products.get(Path(cf["exe"]["path"]).name),"W-CHAIN executable not linked to frozen product")
        need(hf["protocol_hash"]==sha(protocols["host"]) and cf["formal_protocol"]["sha256"]==sha(protocols["chain"]),
             "frozen measurement protocols")
        for name in ("host","chain"):
            need(load(protocols[name])["state"]=="frozen","unfrozen protocol "+name)
        need(hf["schedule"]==[r for r in load(protocols["host"])["schedule"] if r[1] in ("W-PAGE","W-BULK")],
             "Host schedule drift")
        need(cf["schedule"]==[[r[0],r[2]] for r in load(protocols["chain"])["schedule"] if r[1]=="W-CHAIN"],
             "chain schedule drift")
    for f in (cf["exe"],cf["fixture"],cf["profile"],cf["volume"]):
        fingerprint(f)
    hb=load(host_dir/"binary.json")
    fingerprint(hb)
    for label,info in hf["input"].items():
        need(sha(info["file"])==info["sha256"],"Host source digest")
        need(Path(info["file"]).read_bytes()==host_bytes(8 if label=="W-PAGE" else 1536),"Host source fixture")
    count=1 if pilot else 3
    need(sorted(map(tuple,hf["schedule"]))==sorted((m,k,i) for m in ("ram","ssd") for k in ("W-PAGE","W-BULK")
                                                   for i in range(1,count+1)),"Host process set")
    need(sorted(map(tuple,cf["schedule"]))==sorted((m,i) for m in ("ram","ssd") for i in range(1,count+1)),"chain process set")
    samples={}
    receipts={}
    times=[]
    for m,k,i in hf["schedule"]:
        slug=f"{m}-{k}-{i}"
        receipt=load(host_dir/(slug+".json"))
        argv=list(map(str,[hb["path"],m,k,hf["input"][k]["file"],host_dir/slug]))
        need(receipt["argv"]==argv and receipt["exit_code"]==0 and not receipt["reason"] and receipt["pid"]>0 and
             sha(host_dir/receipt["log"])==receipt["sha256"],"Host process receipt")
        # The synchronous runner writes this exclusive receipt after wait().
        # Its Unix filesystem timestamp bounds termination in the same domain
        # as started_unix. A monotonic duration carries no Unix epoch.
        # Compare at microsecond resolution for binary64 Windows wall times.
        a=round(receipt["started_unix"]*1e6)*1000
        z=round((host_dir/(slug+".json")).stat().st_mtime_ns/1000)*1000
        times.append((slug,a,z))
        receipts[slug]=receipt
        samples[slug]=host(host_dir/slug,m,k)
    commands=[json.loads(r) for r in (chain_dir/"commands.jsonl").read_text().splitlines()]
    need(len(commands)==len(cf["argv"])==2*count,"chain process count")
    for n,(m,i) in enumerate(cf["schedule"]):
        slug=f"{m}-W-CHAIN-{i}"
        receipt=commands[n]
        mode="host-ram" if m=="ram" else "physical-ssd"
        argv=list(map(str,[cf["exe"]["path"],cf["fixture"]["path"],chain_dir/slug,16,8,0,mode,"--profile"]))
        need(receipt["id"]==slug and receipt["argv"]==cf["argv"][n]==argv and receipt["exit_code"]==0 and
             not receipt["timeout"] and receipt["pid"]>0 and receipt["guard_exit"]==0 and
             receipt["device"][0].lower()=="gpu-1db35d10-e07d-84ba-3646-9c7be020f183","GPU process receipt")
        fingerprint(receipt["log"])
        if not pilot:
            times.append((slug,receipt["started_unix_ns"],receipt["ended_unix_ns"]))
        receipts[slug]=receipt
        samples[slug]=chain(chain_dir/slug,m,Path(cf["fixture"]["path"]),formal=not pilot)
    if not pilot:
        for j,(_,a,z) in enumerate(times):
            need(a<z and (not j or times[j-1][2]<=a),"overlapping process windows")
        qpc=[]
        for slug,_,_ in times:
            if "CHAIN" in slug:
                b=keyed(table(chain_dir/slug/"memory.tsv"),"phase")
                qpc.append((slug,b["before-init"]["wall_ns"],b["after-drain"]["wall_ns"]))
            else:
                b=keyed(table(host_dir/slug/"boundaries.tsv"),"event")
                qpc.append((slug,b["source-start"]["wall_ns"],b["close-end"]["wall_ns"]))
        need(all(left[2]<right[1] for left,right in zip(qpc,qpc[1:])),"concurrent QPC workload windows")
        for slug,a,z in qpc:
            samples[slug]["same_machine_qpc_envelope_ns"]=[a,z]
    return samples,receipts,times


def controls(host_dir,chain_dir,fixture):
    """Inject a single changed raw cell without altering any original file."""
    cases=[("cross-clock","worker.tsv","clock_domain","gpu_ns","clock domain"),
           ("missing-intermediate","memory.tsv","captured_bytes",-1,"Host staging copy"),
           ("unmaterialized-as-backing","medium.memory.tsv","backing_bytes",1,"replayed backing_bytes"),
           ("misordered-physical-end","worker.tsv","wall_ns",0,"reversed timestamps"),
           ("early-ACK","reclaim.tsv","generation",-1,"lease generation")]
    global table
    reader=table
    rejected={}
    for label,file,key,val,reason in cases:
        def changed(path):
            rows=reader(path)
            if path.name==file:
                chosen=next(r for r in rows if r["event"]=="read-end") if label=="misordered-physical-end" else rows[-1]
                chosen[key]=val
            return rows
        table=changed
        try:
            if label=="early-ACK":
                chain(chain_dir/"ram-W-CHAIN-1","ram",fixture)
            else:
                host(host_dir/"ram-W-PAGE-1","ram","W-PAGE")
        except ValueError as error:
            need(str(error)==reason,"mutation rejected for unexpected reason: "+label+" "+repr(error))
            rejected[label]=reason
        finally:
            table=reader
        need(label in rejected,"undetected mutation "+label)
    global actual_tail
    legitimate=actual_tail
    try:
        actual_tail=lambda begin,end,model_end,published: published-model_end
        chain(chain_dir/"ram-W-CHAIN-1","ram",fixture)
    except ValueError as error:
        need(str(error)=="post-model waiting is not physical read service","wrong model-wait negative")
        rejected["post-model-as-media"]=str(error)
    finally:
        actual_tail=legitimate
    need("post-model-as-media" in rejected,"model-wait mutation accepted")
    return rejected


def summarise(samples):
    groups=defaultdict(list)
    for key,r in samples.items():
        groups[key.rsplit("-",1)[0]].append(r["service_ns"])
    return {k:{"service_ns":v,"median_ns":median(v),"minimum_ns":min(v),"maximum_ns":max(v)}
            for k,v in groups.items()}


def review(stage,pilot,measurement_only):
    routing=load(stage/"review-inputs.json")
    def path(key):
        return (stage/routing[key]).resolve(strict=True)
    h,c=path("host_run"),path("chain_run")
    protocols={} if pilot else {"host":path("host_protocol"),"chain":path("chain_protocol")}
    gpu_products=(stage/routing.get("chain_products","runs/build-suite-001/products.json")).resolve()
    samples,receipts,times=review_runs(h,c,pilot,protocols,gpu_products,stage)
    mutations=controls(h,c,Path(load(c/"freeze.json")["fixture"]["path"]))
    report={"status":"PREFLIGHT_CHECKED" if pilot else "MEASUREMENTS_CHECKED","branch":None,"samples":samples,
            "summary":summarise(samples),"negative_controls":mutations,"processes":receipts,"process_windows_unix_ns":times}
    report["process_windows_note"]="Host termination bounded by receipt file written after wait, Unix microsecond resolution; GPU Unix Popen/wait brackets measured directly. Service times use separate per-process clocks."
    raw_digests={}
    for root in (h,c):
        for slug in samples:
            if (root/slug).is_dir():
                for f in (root/slug).iterdir():
                    if f.is_file():
                        raw_digests[str(f)]=sha(f)
        raw_digests[str(root/"freeze.json")]=sha(root/"freeze.json")
    report["raw_sha256"]=raw_digests
    if pilot or measurement_only:
        return report
    decision=load(path("decision"))
    branch=decision["branch"]
    core=load(stage/"runs/build-001/source.json")
    costs=decision["observed_costs"]
    need(decision["source"]==core["head"] and costs["service_ns"]==report["summary"],"decision source or service time")
    for tag,key in (("bulk_ram_actual_action_ns","W-BULK"),("chain_ram_actual_action_ns","W-CHAIN")):
        need(costs[tag]==[samples[f"ram-{key}-{i}"]["windows_steady_ns"]["actual"]["wall_union"] for i in range(1,4)],
             "decision actual medium service")
    scratch=[samples[f"ram-W-CHAIN-{i}"]["copy_classes"]["allocate-read-scratch"] for i in range(1,4)]
    need([r["allocations"] for r in scratch]==costs["working_page_allocations_in_chain"] and
         all(r["peak_bytes"]==PAGE for r in scratch),"decision scratch allocations")
    need(all([samples[f"{m}-W-CHAIN-{i}"]["action_bytes"]["read"] for m in ("ram","ssd")]==costs["chain_native_read_bytes"]
             for i in range(1,4)) and all(samples[f"ram-W-BULK-{i}"]["memory"]["counts"]["allocate-backing"]==
                                          samples[f"ram-W-BULK-{i}"]["memory"]["counts"]["release-backing"]==3072
                                          for i in range(1,4)), "decision bytes/backing lifetimes")
    for k in ("source","based_on","primary_endpoint","observed_costs","candidates_considered","default","affected_tests","scope"):
        need(bool(decision.get(k)) or (k=="default" and decision.get(k) is False),"missing decision field "+k)
    need(branch in ("NONE","RAM_OPT") and decision["frozen_unix_ns"]>=max(z for _,a,z in times),
         "decision precedes completed profiling")
    need(all(decision["protocol_sha256"][k]==sha(v) for k,v in protocols.items()),"decision protocol binding")
    if branch=="NONE":
        need(int(decision["paired_rounds"])==0 and decision["threshold"] in (None,"N/A","NOT_APPLICABLE","not applicable"),
             "NONE conditional scope")
        report["RAM40"]="NOT_SELECTED"
    else:
        # Finalized together with the pre-registered factor and per-pair measurement schema.
        raise ValueError("RAM_OPT requires the selected factor's 14 process pairs (28 runs), correctness and default review")
    regression=(stage/routing.get("regression","runs/ctest-001/verified.json")).resolve(strict=True)
    cap=(stage/routing.get("capability","capabilities.json")).resolve(strict=True)
    checked=load(regression)
    junit=[p for p in regression.parent.glob("*.xml") if sha(p)==checked["junit_sha256"]]
    need(len(junit)==1,"regression JUnit digest")
    cases=list(ET.parse(junit[0]).iter("testcase"))
    need(len(cases)==checked["executed"]>0 and len({r.get("name") for r in cases})==len(cases) and
         checked["failed"]==checked["skipped"]==0 and not any(any(r.find(tag) is not None for tag in ("failure","error","skipped"))
                                                              for r in cases),"affected regression")
    capabilities=load(cap)
    affected=stage/"affected-ctest.txt"
    required=regression.parent/"required.txt"
    names=sorted(r.get("name") for r in cases)
    need(names==sorted(affected.read_text().splitlines())==sorted(required.read_text().splitlines()) and
         all(r.get("status")=="run" for r in cases),"affected CTest names or status")
    proc=load(regression.parent/"ctest.json")
    need(proc["exit_code"]==0 and not proc["reason"] and sha(regression.parent/proc["log"])==proc["sha256"],"CTest execution receipt")
    defaults=capabilities["default"]
    ssd=capabilities["physical_ssd"]
    need(capabilities["source"]==decision["source"] and capabilities["observed"]["three_samples_per_backend_workload"]==
         report["summary"] and set(defaults["explicit_backends"])=={"host-ram","physical-ssd"} and
         defaults["dependent_client_when_backend_omitted"].startswith("physical-ssd") and
         defaults["selected_optimization"] is None and capabilities["host_ram"]["granule_bytes"]==1 and
         not capabilities["host_ram"]["persistent"] and not ssd["changes_to_native_io_policy"] and
         not ssd["explicit_flush_or_powerloss_guarantee"] and ssd["transfer_bytes"]==PAGE and
         set(ssd["native_flags"])=={"CREATE_NEW","FILE_FLAG_NO_BUFFERING","FILE_FLAG_OVERLAPPED"} and
         ssd["volume_guid"]=="dd9de56f-973a-448d-8500-984a57ecf416" and
         capabilities["gpu"]["uuid"].lower()=="gpu-1db35d10-e07d-84ba-3646-9c7be020f183" and
         all(any(k in row.lower() for row in capabilities["exclusions"]) for k in ("llm","gddr","gpu_ra")),
         "capability/source/scope")
    report.update(status="ACCEPTED",branch=branch,decision=decision,capability=capabilities,
                  affected_tests=[r.get("name") for r in cases],RAM37="PASS",RAM38="PASS",RAM39="PASS",RAM41="PASS",RAM42="PASS")
    for item in (regression,junit[0],required,affected,regression.parent/"ctest.json",regression.parent/proc["log"],
                 cap,path("decision"),*protocols.values(),stage/"review-inputs.json"):
        report["raw_sha256"][str(item)]=sha(item)
    return report


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage",type=Path,required=True)
    parser.add_argument("--out",type=Path,required=True)
    parser.add_argument("--pilot",action="store_true")
    parser.add_argument("--measurement-only",action="store_true")
    args=parser.parse_args()
    try:
        report=review(args.stage.resolve(),args.pilot,args.measurement_only)
    except (ValueError,OSError,KeyError,IndexError,TypeError) as error:
        report={"status":"NOT_ACCEPTED","branch":None,"reason":str(error),"type":type(error).__name__}
    report["invocation"]=[sys.executable,*sys.argv]
    report["verifier_sha256"]=sha(__file__)
    with args.out.open("x",encoding="utf-8") as out:
        json.dump(report,out,indent=2,ensure_ascii=False)
        out.write("\n")
    print(report["status"],report.get("reason",""))
    sys.exit(int(report["status"]=="NOT_ACCEPTED"))
