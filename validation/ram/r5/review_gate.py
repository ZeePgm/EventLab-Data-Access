"""Independent R5 reconstruction from the actual GPU output, medium journals and separate core replay."""
import argparse
from collections import Counter, defaultdict
import csv
import hashlib
import json
from pathlib import Path
import struct
import subprocess
import sys
import xml.etree.ElementTree as ET


MEDIUMS=("host-ram","physical-ssd")
CASES=("content-A","content-B","slot-B","cancel-B","error-B","progress-B","chain-base-1","chain-base-16","chain-alternate-1")
UUID="GPU-1db35d10-e07d-84ba-3646-9c7be020f183"
VOLID="dd9de56f-973a-448d-8500-984a57ecf416"
BASE="7a7dccc20bd271dd5d9a11196f94896101736086"
REPAIR="02ad4787eb36cbe31bfbe87b96a6fa109d80672f"


def need(v,why):
    if not v:
        raise ValueError(why)


def exact(actual,expected,label):
    need(len(actual)==len(expected),f"{label}: length {len(actual)} expected {len(expected)}")
    for i,(left,right) in enumerate(zip(actual,expected)):
        if left!=right:
            raise ValueError(f"{label}: first difference at {i}: {left!r} vs {right!r}")


def readj(path):
    return json.loads(path.read_bytes())


def lines(path):
    return [json.loads(x) for x in path.read_bytes().splitlines()]


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f,"sha256").hexdigest()


def tsv(path):
    with path.open(encoding="utf-8-sig",newline="") as f:
        return [{k:int(v) if v and v.isdigit() else v for k,v in row.items()} for row in csv.DictReader(f,delimiter="\t")]


def index(table,*keys):
    out=defaultdict(list)
    for row in table:
        out[tuple(row[k] for k in keys)].append(row)
    return out


def single(values,label):
    need(len(values)==1,f"{label} multiplicity {len(values)}")
    return values[0]


def get(table,*key):
    return single(table[key],str(key))


def increasing(*n):
    need(all(a<=b for a,b in zip(n,n[1:])),f"causal order {n}")


def same_fields(x,y,*keys):
    return all(x[k]==y[k] for k in keys)


def verify_input(fixture,repo):
    manifest=repo/"validation/ram-r0/fixtures/manifest.json"
    need(sha(manifest)==sha(fixture/"manifest.json"),"fixture manifest differs from R0")
    for entry in readj(manifest):
        if entry["path"].startswith(("F-GPU/","F-CHAIN/")):
            f=fixture/entry["path"]
            need(sha(f)==entry["sha256"] and f.stat().st_size==entry["size"],f"changed frozen fixture {f}")
    base=(fixture/"F-CHAIN/base.bin").read_bytes()
    alt=(fixture/"F-CHAIN/alternate.bin").read_bytes()
    need(len(base)==len(alt)==32768 and base[4:]==alt[4:] and base[:4]!=alt[:4],"counterfactual changed another input")
    for j in range(512):
        for blob,delta in ((base,80),(alt,160 if j==0 else 80)):
            need(struct.unpack_from("<II",blob,64*j)==((j+delta)%512,17+257*j),f"F-CHAIN record {j}")
    for variant in ("A","B"):
        values=struct.unpack("<1024I",(fixture/f"F-GPU/{variant}.bin").read_bytes())
        exact(values,[(4096+i if variant=="A" else 73728+17*i) for i in range(1024)],"F-GPU words "+variant)


def native(run,medium,mode):
    records=tsv(run/"backing.bin.io.tsv")
    jobs={}
    physical=[]
    faults=[]
    for key,sequence in index(records,"job","action","region").items():
        events=[r["event"] for r in sequence]
        terminal=sequence[-1]
        need(terminal["event"]=="terminal" and all(same_fields(r,terminal,"session","extent","generation","offset","expected_bytes","job_slot")
             for r in sequence),"native terminal/identity")
        increasing(*(r["wall_ns"] for r in sequence))
        if terminal["status"]=="Ok":
            need(events==["submit","complete","terminal"] and terminal["actual_bytes"]==terminal["expected_bytes"] and
                 all(r["status"]=="Ok" and not r["system_error"] for r in sequence),"nonterminal part of normal action")
        else:
            faults.append(key)
            if medium=="physical-ssd":
                need(events==["submit","complete","injected","terminal"] and sequence[1]["status"]=="Ok" and
                     sequence[1]["actual_bytes"]==4096 and terminal["status"]=="ShortIo" and terminal["actual_bytes"]==2048,
                     "native SSD error did not follow the observed full read")
            elif (run/"partial-read.tsv").exists():
                need(events==["submit","complete","terminal"] and sequence[1]["status"]==terminal["status"]=="Error" and
                     sequence[1]["actual_bytes"]==terminal["actual_bytes"]==0,"partial transfer error receipt")
            else:
                need(events==["injected","terminal"] and terminal["actual_bytes"]==0 and terminal["status"]=="Error",
                     "RAM error injection layer")
        jobs[key]=sequence
        for r in sequence:
            if r["event"]=="complete":
                if r["status"]=="Ok":
                    need(r["actual_bytes"]==r["expected_bytes"],"short native action before injection")
                    physical.append((sequence[0],r))
    need(len(faults)==int(mode=="error"),"unexpected fault count")
    if medium=="physical-ssd":
        p,guid,size,logical,physical_sector,_,alignment,_=(run/"backing.bin.volume.tsv").read_text().strip().split("\t")
        need(Path(p.removeprefix("\\\\?\\")).samefile(run/"backing.bin") and VOLID in guid.lower() and
             int(size)==(run/"backing.bin").stat().st_size and (int(logical),int(physical_sector),int(alignment))==(512,4096,4096)
             and all(r["actual_bytes"]==4096 and r["offset"]%4096==0 for _,r in physical),"physical SSD placement")
    else:
        ledger=tsv(run/"backing.bin.memory.tsv")
        per_alloc=index(ledger,"session","slot","generation")
        ownership=index([r for r in ledger if r["event"] in ("register","renew","unregister")],"session","slot")
        claims=set()
        for a,b in physical:
            alloc=per_alloc[b["session"],b["extent"],b["generation"]]
            kinds=("read","copy-source") if b["action"]=="read" else ("write","copy-destination")
            op=single([r for r in alloc if r["event"] in kinds and r["bytes"]==b["actual_bytes"] and
                       r["offset"]==b["offset"]%4096 and a["wall_ns"]<=r["wall_ns"]<=b["wall_ns"]],"RAM action")
            need(id(op) not in claims,"duplicate actual RAM action")
            claims.add(id(op))
            span=ownership[b["session"],b["extent"]]
            grant=single([r for r in alloc if r["event"] in ("register","renew")],"allocation")
            end=span[span.index(grant)+1]
            need(end["event"] in ("unregister","renew"),"missing allocation retirement")
            increasing(grant["wall_ns"],op["wall_ns"],end["wall_ns"])
        need(len(claims)==sum(r["event"] in ("read","write","copy-source","copy-destination") for r in ledger) and
             ledger[-1]["event"]=="close" and all(ledger[-1][k]==0 for k in ("registered_bytes","backing_bytes","valid_bytes","staging_bytes")),
             "RAM source coverage or final references")
    return jobs


def model_and_joins(run,replay,mode,n,jobs,medium):
    live=lines(run/"model-events.jsonl")
    ref=lines(replay/"model-events.jsonl")
    exact(live,ref,"full independently replayed model projection")
    exact([r["sequence"] for r in live],list(range(1,len(live)+1)),"model event sequence")
    need(not list(replay.glob("backing*")),"model replay opened a medium")
    model=index([r for r in ref if "id" in r],"type","id")
    service=index([r for r in ref if r["type"]=="ReadServed"],"id")
    admitted=tsv(run/"admitted.tsv")
    bind=tsv(run/"model-bindings.tsv")
    finished=tsv(run/"model-finished.tsv")
    exact(bind,tsv(replay/"model-bindings.tsv"),"replay global bindings")
    exact(finished,tsv(replay/"model-finished.tsv"),"replay model terminal")
    exact([r["dispatch"] for r in admitted],list(range(1,n+1)),"admission dispatch")
    unique=[(r["session"],r["launch"],r["producer"],r["ticket"]) for r in admitted]
    need(len(set(unique))==len(admitted) and len(bind)==n and len(set(r["global_id"] for r in bind))==n,"unique parents")
    exact(sorted(r["id"] for r in ref if r["type"]=="GlobalDefined" and r["op"]==0),
          sorted(b["global_id"] for b in bind),"all model reads charged exactly once")
    registrations=index(bind,"stream_id","admitted_ps")
    ends=index(finished,"global_id")
    replayed=index(tsv(replay/"parents.tsv"),"dispatch")
    reads=tsv(run/"backing.bin.read.tsv")
    fixed=index(reads,"parent","request_offset","event")
    work=index([r for r in ref if r["type"]=="WorkDefined"],"parent","local_byte")
    program=index(tsv(run/"backing.bin.model.tsv"),"operation","event")
    cache={}
    read_count=0
    exposed={}
    valid_sources=Counter()
    claimed=set()
    for a in admitted:
        b=get(registrations,a["producer"]+1,a["admitted_ps"])
        gid=b["global_id"]
        aligned=a["logical"]//64*64
        count=(a["logical"]+a["bytes"]-aligned+63)//64
        end=get(ends,gid)
        complete=get(model,"GlobalFinished",gid)
        registered=get(model,"InputRegistered",gid)
        logical=get(model,"GlobalDefined",gid)
        retained=get(replayed,a["dispatch"])
        need(same_fields(a,retained,"dispatch","producer","ticket") and retained["status"]==0 and
             retained["begin_ps"]==a["admitted_ps"]==registered["registered"] and end["end_ps"]==complete["at"]==retained["end_ps"]
             and end["success"]==1 and complete["success"] and b["logical"]==aligned and b["bytes"]==logical["bytes"]==count*64
             and retained["sectors"]==count and logical["op"]==0,"model-visible admission and completion")
        parentrows=[r for r in reads if r["parent"]==gid]
        ex=single([r for r in parentrows if r["event"]==("backend-error" if mode=="error" else "external-ready")],"source-terminal")
        consuming=single([r for r in parentrows if r["event"]=="consumed"],"physical parent consumed once")
        model_end=single([r for r in parentrows if r["event"]=="model-finished"],"physical observer of model completion")
        increasing(model_end["wall_ns"],ex["wall_ns"],consuming["wall_ns"])
        exposed[a["dispatch"]]=ex["wall_ns"]
        for k in range(count):
            off=k*64
            w=get(work,gid,aligned+off)
            need(get(model,"WorkFinished",w["id"])["success"],"model sector failed")
            f=get(fixed,gid,off,"fixed")
            s=get(fixed,gid,off,"source-read")
            cid=f["command"]
            selected=get(service,cid)
            source={0:"Cache",1:"Nand"}[selected["kind"]]
            linked=get(model,"AttemptLinked",cid)
            need(linked["work"]==[w["id"]] and not linked["replay"] and get(model,"AttemptStarted",cid)["local_byte"]==aligned+off
                 and s["source"]==f["source"]==source.lower() and same_fields(s,f,"command","generation","epoch","nand_program",
                 "cache_slot","cache_generation","page_offset") and
                 (same_fields(s,f,"extent","allocation_generation","file_offset") if f["extent"]!="" else
                  source=="Cache" and f["allocation_generation"]==f["file_offset"]=="")
                 and s["page_offset"]==(aligned+off)%4096,"logical source differs from actual selected fragment")
            key=(s["job"],"read",source)
            need(key not in claimed,"physical read attached to more than one sector")
            claimed.add(key)
            leg=jobs[key][-1]
            width=4096 if source=="Nand" or medium=="physical-ssd" else 64
            need((leg["extent"],leg["generation"])==(s["extent"],s["allocation_generation"]) and
                 leg["offset"]==s["file_offset"]+(0 if width==4096 else s["page_offset"]) and leg["expected_bytes"]==width,
                 "physical source range/identity")
            op=s["nand_program"]
            p=get(program,op,"program-copy")
            nand=jobs[p["job"],"write","Nand"][-1]
            need(p["epoch"]==s["epoch"] and p["dlu"]==(aligned+off)//4096 and p["mask"]==(1<<64)-1 and
                 nand["actual_bytes"]==4096,"full NAND program provenance")
            if source=="Nand":
                need((leg["extent"],leg["generation"])==(nand["extent"],nand["generation"]),"NAND allocation rebound")
            if mode!="error":
                copied=get(fixed,gid,off,"bytes-complete")
                increasing(leg["wall_ns"] if leg["event"]!="terminal" else jobs[key][-2]["wall_ns"],
                           copied["wall_ns"],ex["wall_ns"])
                if source=="Nand":
                    fill=get(fixed,gid,off,"cache-write")
                    dst=jobs[fill["job"],"write","Cache"][-1]
                    need(dst["actual_bytes"]==4096 and same_fields(leg,nand,"extent","generation"),"NAND fill")
                    cache[(op,fill["cache_slot"],fill["cache_generation"])]=dst
                else:
                    # Concurrent first loads can be fixed before another parent's bytes become visible.
                    tag=(op,s["cache_slot"],s["cache_generation"])
                    if tag not in cache:
                        other=single([r for r in reads if r["event"]=="cache-write" and
                             (r["nand_program"],r["cache_slot"],r["cache_generation"])==tag],"earlier Cache fill")
                        dst=jobs[other["job"],"write","Cache"][-1]
                        cache[tag]=dst
                    need(same_fields(cache[tag],leg,"extent","generation") and cache[tag]["wall_ns"]<=jobs[key][0]["wall_ns"],
                         "Cache data from the wrong allocation")
            read_count+=1
            valid_sources[source]+=1
    need(sum(r["event"]=="source-read" for r in reads)==read_count,"extraneous physical source read")
    return admitted,exposed,dict(model_rows=len(live),admissions=n,logical_sectors=read_count,sources=valid_sources,
                              native_legs=len(jobs),model_sha256=sha(run/"model-events.jsonl"))


def content_bytes(raw,computed,variant):
    expected=[(4096+i if variant=="A" else 73728+17*i) for i in range(1024)]
    exact(raw,struct.pack("<1024I",*expected),"GPU returned lane bytes")
    arithmetic=[((v^0x9e3779b9)+(i//4)%32)&0xffffffff for i,v in enumerate(expected)]
    exact(computed,struct.pack("<1024I",*arithmetic),"GPU lane arithmetic")


def chain(run,fixture,case,admitted,exposed,mutate=False):
    _,image,count=case.split("-")
    c=int(count)
    record=(fixture/f"F-CHAIN/{image}.bin").read_bytes()
    rows=tsv(run/"accesses.tsv")
    actual=index(rows,"chain","step")
    ends=index(tsv(run/"results.tsv"),"chain")
    by_dispatch=index(admitted,"dispatch")
    need(len(rows)==len(actual)==8*c,"chain step coverage")
    second=None
    for i in range(c):
        j=i
        digest=2166136261^i
        prior_time=0
        for step in range(8):
            next_,value=struct.unpack_from("<II",record,j*64)
            digest=((digest^value)*16777619+next_)&0xffffffff
            r=get(actual,i,step)
            a=get(by_dispatch,r["dispatch"])
            actual_address=r["host_record"]*64
            if mutate and i==0 and step==1:
                actual_address=5120
            need(r["record"]==j and actual_address==a["logical"]==j*64 and r["record_bytes"]==a["bytes"]==8 and
                 same_fields(r,a,"producer","ticket","dispatch","slot","generation","admitted_ps") and
                 (r["next"],r["value"],r["acc"])==(next_,value,digest),f"chain {i} step {step} live GPU address or value")
            increasing(prior_time,r["wanted_ns"],r["granted_ns"],r["arrival_ns"],r["completion_seen_ns"],r["resumed_ns"],r["consumed_ns"])
            increasing(exposed[r["dispatch"]],r["ready_wall_ns"],r["published_wall_ns"])
            prior_time=r["consumed_ns"]
            if i==0 and step==1:
                second=actual_address
            j=next_
        final=get(ends,i)
        need((final["record"],final["acc"])==(j,digest) and final["finished_ns"]>=prior_time,"chain terminal accumulator")
    return second


def slot(events,device,published,returned,fixture,alter=False):
    claim=get(events,"too-late-before-claim")
    held=get(events,"too-late-after-claim")
    blocked=dict(get(events,"second-blocked"))
    ack=get(events,"final-ack-active")
    fenced=get(events,"last-use-fenced")
    if alter:
        blocked["grants"]+=1
    need(len(published)==2 and len(device)==2 and published[0]["slot"]==published[1]["slot"] and
         published[0]["generation"]<published[1]["generation"],"single slot generations")
    need(claim["claim"]==0 and held["claim"]==blocked["claim"]==1 and all(r["completed"]==r["grants"]==r["active"]==1 and
         not r["acks"] and not r["consumed0"] and not r["cancelled"] and r["stream_query"]==600 for r in (claim,held,blocked)),
         "claimed return slot reused or ACKed before device consumption")
    need(ack["acks"]==ack["grants"]==2 and ack["consumed0"]==ack["consumed1"]==1 and not ack["active"] and
         ack["stream_query"]==600 and fenced["stream_query"]==0,"final ACK missing while live")
    increasing(claim["wall_ns"],held["wall_ns"],blocked["wall_ns"],published[1]["admitted_wall_ns"],ack["wall_ns"],fenced["wall_ns"])
    src=(fixture/"F-GPU/B.bin").read_bytes()
    exact(returned[:32],src[:16]+src[64:80],"single-slot data after recycling")
    increasing(device[0]["completion_seen_ns"],device[1]["wanted_ns"],device[0]["resumed_ns"],device[1]["arrival_ns"])


def active_progress(events):
    held=get(events,"held-before-action")
    mid=get(events,"held-progress")
    release=get(events,"release-action")
    fence=get(events,"last-use-fenced")
    need(held["heartbeat"]<mid["heartbeat"]<=release["heartbeat"]<=fence["heartbeat"] and
         all(r["stream_query"]==600 and r["active"]==1 and not r["completed"] for r in (held,mid,release)) and
         fence["stream_query"]==0 and fence["acks"]==1,"heartbeat absent while real job and active kernel overlapped")
    increasing(held["wall_ns"],mid["wall_ns"],release["wall_ns"],fence["wall_ns"])
    return [held["heartbeat"],mid["heartbeat"],release["heartbeat"],fence["heartbeat"]]


def error_or_cancel(mode,stats,public,returned):
    need(not public and stats["completed"]==stats["ack"]==stats["final_active"]==0 and stats["submitted"]==1 and
         stats["cancelled"]==stats["cancel_ack"]==int(mode=="cancel"),"success publish/consumer after terminal error or cancel")
    exact(returned,b"\x6d"*4096,"error/cancel consumer sentinel")


def client(run,fixture,medium,case,replay,jobs):
    mode,variant,*rest=case.split("-")
    n=8*int(rest[0]) if mode=="chain" else {"content":8,"slot":2,"cancel":1,"error":1,"progress":1}[mode]
    admitted,exposed,audit=model_and_joins(run,replay,mode,n,jobs,medium)
    stats=single(tsv(run/("metrics.tsv" if mode=="chain" else "identity.tsv")),"device identity")
    seen=stats.get("gpu_uuid",stats.get("uuid"))
    need(seen==UUID[4:].replace("-","") and stats["submitted"]==n and
         stats.get("active_results",stats.get("final_active"))==0,"GPU UUID or drained ownership")
    if mode=="chain":
        need(stats["result_acks"]==stats["completed"]==n and stats["owner_polls"]>0 and stats["init_programs"]==8,"chain acknowledgement/drain")
        audit["second_address"]=chain(run,fixture,case,admitted,exposed)
        return audit
    need(stats["backend"]==medium and stats["registration_bytes"]==4096,"GPU backend or registered region")
    exact((run/"original-gpu.bin").read_bytes(),(fixture/"F-GPU/A.bin").read_bytes(),"original GPU contents")
    returned=(run/"returned.bin").read_bytes()
    if mode=="content":
        content_bytes(returned,(run/"computed.bin").read_bytes(),variant)
    device=tsv(run/"device.tsv")
    events=index(tsv(run/"events.tsv"),"event")
    published=tsv(run/"published.tsv")
    success=mode not in ("cancel","error")
    if success:
        need(len(published)==stats["completed"]==stats["ack"]==n,"publications and last-use acknowledgements")
        known=index(device,"producer","ticket")
        for r,a in zip(published,admitted,strict=True):
            dev=get(known,a["producer"],a["ticket"])
            need(same_fields(r,a,"dispatch","producer","ticket","slot","generation","bytes","admitted_ps") and
                 same_fields(dev,a,"producer","ticket","slot","generation","bytes") and dev["address"]==a["logical"],"GPU parent -> model -> result slot")
            increasing(exposed[a["dispatch"]],r["ready_wall_ns"],r["published_wall_ns"])
            increasing(dev["wanted_ns"],dev["arrival_ns"],dev["completion_seen_ns"],dev["resumed_ns"])
        if mode=="content":
            exact([(d["parent"],d["address"],d["bytes"]) for d in device],[(i,512*i,512) for i in range(8)],"8 x 512 B warps")
    else:
        error_or_cancel(mode,stats,published,returned)
    need(get(events,"launched")["stream_query"]==600 and get(events,"last-use-fenced")["stream_query"]==0,"GPU stream last-use fence")
    if mode=="slot":
        slot(events,device,published,returned,fixture)
    if mode in ("error","progress","cancel"):
        held=get(events,"held-before-action")
        release=get(events,"release-action")
        fence=get(events,"last-use-fenced")
        j=single(tsv(run/"held-job.tsv"),"held transfer identity")
        seq=single([seq for key,seq in jobs.items() if key[0]==j["generation"] and key[1:] == ("read","Nand") and
                    seq[0]["session"]==j["session"] and seq[0]["job_slot"]==j["slot"]],"held NAND read")
        increasing(held["wall_ns"],release["wall_ns"],seq[0]["wall_ns"],seq[-1]["wall_ns"],fence["wall_ns"])
        if mode=="progress":
            audit["active_gpu_samples"]=active_progress(events)
            exact(returned[:16],(fixture/"F-GPU/B.bin").read_bytes()[:16],"active GPU consumed returned bytes")
            increasing(stats["gpu_entered_ns"],device[0]["wanted_ns"],device[0]["resumed_ns"],stats["gpu_left_ns"])
        elif mode=="cancel":
            cancel=get(events,"cancel-accepted")
            increasing(held["wall_ns"],cancel["wall_ns"],release["wall_ns"])
            need(cancel["completed"]==0 and fence["cancelled"]==fence["cancel_acks"]==1 and not fence["active"],"cancel terminal ACK")
        else:
            need(get(events,"terminal-error-fenced")["stream_query"]==0 and stats["fence"]==1,"terminal failure lacked fence")
    return audit


def blob(repo,rev,file):
    return subprocess.check_output(["git","-C",str(repo),"cat-file","blob",rev+":"+file])


def candidate(raw,replay,root,repo,rev,repair=False):
    ids={m+"-"+c for m in MEDIUMS for c in CASES} if not repair else {"host-ram-error-B"}
    f=readj(raw/"freeze.json")
    build=root/"build"
    where=root/"runs"/("build-002" if repair else "build-suite-001")
    bsrc=readj(where/"source.json")
    products=readj(where/"products.json")
    tree=subprocess.check_output(["git","-C",str(repo),"rev-parse",rev+"^{tree}"],text=True).strip()
    need(f["source_commit_tree"]==[rev,tree] and (bsrc["head"],bsrc["tree"])==(rev,tree),"unexpected source commit/tree")
    for record in f["sources"]:
        relative=Path(record["path"]).relative_to(repo).as_posix()
        source=blob(repo,rev,relative).replace(b"\r\n",b"\n")
        versions=(source,source.replace(b"\n",b"\r\n"))
        need(any(hashlib.sha256(data).hexdigest()==record["sha256"] and len(data)==record["bytes"] for data in versions)
             and bsrc["files"][relative]==record["sha256"],"source git/build/CUDA provenance "+relative)
    binaries={Path(entry["path"]).name:entry for entry in f["binary"]}
    for name,entry in binaries.items():
        need(entry["sha256"]==sha(build/name)==products[name] and Path(entry["path"])==build/name,"executable before run "+name)
    actual=readj(where/"build.json")
    need(actual["exit_code"]==0 and sha(where/"build.log")==actual["sha256"],"candidate build process")
    graph=sha(build/"build.ninja")
    graph_receipt=where
    if repair and graph!=products["build.ninja"]:
        # Building the default-path regressions reconfigures this same build tree.
        graph_receipt=root/"runs/build-cancel-002"
        later=readj(graph_receipt/"products.json")
        need(readj(graph_receipt/"source.json")["head"]==rev and readj(graph_receipt/"build.json")["exit_code"]==0 and
             graph==later["build.ninja"] and all(later[n]==products[n] for n in binaries),"regenerated repair build graph")
    else:
        need(graph==products["build.ninja"],"load graph")
    ninja=(build/"build.ninja").read_text(encoding="utf-8")
    for exe,obj in (("hbflab_dependent_replay","replay.cpp.obj"),("hbflab_gpu_ram_client","client.cu.obj"),
                    ("hbflab_gpu_dependent_access","workload.cu.obj")):
        rule=single([line for line in ninja.splitlines() if line.startswith(f"build {exe}.exe:")],"actual executable link")
        need(obj in rule and "hbf_eventlab.lib" in rule and ("hbflab_async_cuda.lib" in rule)==(exe!="hbflab_dependent_replay"),
             "wrong frontend / no independent replay")
    implementation=blob(repo,rev,"experiments/gpu_dependent_access/replay.cpp").decode()
    strict=implementation.split("int replay_registered(",1)[1].split("int replay(",1)[0]
    need('sample/"admitted.tsv"' in strict and "TimingBackend model(options)" in strict and "replay_stream(model,requests,inputs" in strict and
         all(k not in strict for k in ('sample/"model-events','sample/"model-finished','sample/"published','sample/"backing','open_byte_store')),
         "strict model reads output as expected")
    gpu=blob(repo,rev,"experiments/gpu_dependent_access/workload.cu").decode()
    need(gpu.index("client.consume_read(lease, &record)")<gpu.index("index = record.next;") and "gate_load(" not in gpu,"dependent CUDA source")
    client_source=blob(repo,rev,"experiments/ram_gpu/client.cu").decode()
    need("client.warp_load_contiguous(" in client_source and "client.consume_read(" in client_source and
         "cudaMemcpy(original.pointer,a.data(),4096,cudaMemcpyHostToDevice)" in client_source and "gate_load(" not in client_source,
         "wrong CUDA payload source")
    need(f["gpu"]==UUID and sha(Path(f["profile"]["path"]))==f["profile"]["sha256"] and
         sha(Path(f["volume"]["path"]))==f["volume"]["sha256"],"GPU device profile binding")
    profile=readj(Path(f["profile"]["path"]))
    vol=readj(Path(f["volume"]["path"]))
    need(profile["gpu"]==UUID and vol["media"]=="SSD" and VOLID in vol["volume_guid_path"].lower(),"wrong hardware device")
    fixtures=Path(f["fixtures"]["path"]).parent
    need(sha(fixtures/"manifest.json")==f["fixtures"]["sha256"],"input manifest for runs")
    verify_input(fixtures,repo)
    commands=lines(raw/"commands.jsonl")
    require_labels=[r["id"] for r in commands]
    exact(sorted(require_labels),sorted(ids),"18 CUDA process conditions" if not repair else "partial RAM condition")
    exact([x["argv"] for x in commands],f["command_argv"],"frozen condition commands")
    cpus=lines(replay/"commands.jsonl")
    actual_replays={r["label"]:r for r in cpus if r["label"]!="verify"}
    need(set(actual_replays)==ids and len(cpus)==len(ids)+1,"every GPU process has one fresh replay")
    for command in commands:
        name=command["id"]
        exe="hbflab_gpu_dependent_access.exe" if "-chain-" in name else "hbflab_gpu_ram_client.exe"
        run=raw/name
        c=actual_replays[name]
        need(command["pid"]>0 and command["exit_code"]==0 and not command["timeout"] and
             command["env_gpu"]==UUID and Path(command["argv"][0])==build/exe and
             c["argv"]==[str(build/"hbflab_dependent_replay.exe"),"--registered",str(run),str(replay/name)]
             and c["exit_code"]==0,"recorded physical and strict model commands")
        for receipt in (command,c):
            need(sha(Path(receipt["log"]["path"]))==receipt["log"]["sha256"],"hardware or model process log")
        h=command["headroom"]
        need(h["gpu_query_exit"]==0 and len(h["device"])==1 and h["device"][0][:2]==[UUID,"12.0"] and
             int(h["device"][0][2])>=profile["min_vram_free_mib"] and h["host"]>=profile["min_host_free_bytes"] and
             h["disk"]>=profile["min_disk_free_bytes"],"actual hardware admission")
    return fixtures,dict(commit=rev,tree=tree,executables={k:v["sha256"] for k,v in binaries.items()},
             source_receipt=sha(where/"source.json"),ninja_initial=products["build.ninja"],ninja_checked=graph,
             graph_source_receipt=sha(graph_receipt/"source.json"),media=vol["model"],
             gpu=UUID,processes=len(commands),own_replays=len(actual_replays))


def regression(root,repair=False):
    where=root/"runs"/("ctest-002" if repair else "ctest-001")
    expected=(where/"required.txt").read_text().splitlines()
    if not repair:
        exact(sorted(expected),sorted((root/"affected-ctest.txt").read_text().splitlines()),"affected GPU names")
        need(len(expected)==230,"bound regression scope")
    def collect(xml,names):
        tests=ET.parse(xml).getroot().findall(".//testcase")
        by_name={x.get("name"):x for x in tests}
        need(len(by_name)==len(tests) and all(n in by_name and by_name[n].get("status")=="run" and
             all(by_name[n].find(c) is None for c in ("failure","error","skipped","disabled")) for n in names),
             "missing/skipped GPU or PTX case")
        return sorted(by_name)
    exact(collect(where/"results.xml",expected),sorted(expected),"frozen names/real JUnit")
    if not repair:
        collect(root.parent/"r1/runs/ctest-001/results.xml",expected)
    cmd=readj(where/"ctest.json")
    need(cmd["exit_code"]==0 and not cmd["reason"] and sha(where/"ctest.log")==cmd["sha256"],"ctest terminal")
    return dict(cases=sorted(expected),junit=sha(where/"results.xml"))


def reject(name,why,f):
    try:
        f()
    except ValueError as err:
        need(why in str(err),f"{name} failed for wrong reason {err}")
        return str(err)
    raise ValueError(f"{name} undetected")


def adverse(root,fixture,medium):
    p=lambda suffix:root/(medium+"-"+suffix)
    got=(p("content-B")/"returned.bin").read_bytes()
    computed=(p("content-B")/"computed.bin").read_bytes()
    ctrls={}
    ctrls["fallback"]=reject("fallback A","GPU returned lane",lambda:content_bytes((fixture/"F-GPU/A.bin").read_bytes(),computed,"B"))
    ctrls["missing_lane"]=reject("missing lane","GPU lane arithmetic: length",lambda:content_bytes(got,computed[:-16],"B"))
    events=index(tsv(p("slot-B")/"events.tsv"),"event")
    ctrls["overwrite_claim"]=reject("claim overwrite","before device consumption",lambda:slot(events,tsv(p("slot-B")/"device.tsv"),
        tsv(p("slot-B")/"published.tsv"),(p("slot-B")/"returned.bin").read_bytes(),fixture,True))
    events=index(tsv(p("progress-B")/"events.tsv"),"event")
    get(events,"held-progress")["heartbeat"]=get(events,"held-before-action")["heartbeat"]
    ctrls["stalled_kernel"]=reject("frozen heartbeat","heartbeat absent",lambda:active_progress(events))
    stats=single(tsv(p("error-B")/"identity.tsv"),"device")
    ctrls["false_success"]=reject("false success","success publish",lambda:error_or_cancel("error",stats,[{}],b""))
    ch=p("chain-alternate-1")
    admissions=tsv(ch/"admitted.tsv")
    ctrls["fixed_next"]=reject("unchanged second address","chain 0 step 1",lambda:chain(ch,fixture,"chain-alternate-1",
                                    admissions,dict.fromkeys([a["dispatch"] for a in admissions],0),True))
    truth=lines(p("content-A")/"model-events.jsonl")
    wrong=[dict(x) for x in truth]
    next(x for x in wrong if x["type"]=="ReadServed")["at"]+=1
    ctrls["wrong_model_tick"]=reject("wrong model tick","first difference",lambda:exact(wrong,truth,"strict projection"))
    return ctrls


def partial_failure(run,fixture,jobs,observed=None):
    marker=single(tsv(run/"partial-read.tsv"),"partial RAM copy probe")
    terminal=single(tsv(run/"device-terminal.tsv"),"GPU error consumer")
    worker=(run/"worker-at-failure.bin").read_bytes() if observed is None else observed
    expected=(fixture/"F-GPU/B.bin").read_bytes()[:2048]+b"\xd3"*2048
    exact(worker,expected,"in-copy worker bytes")
    mem=tsv(run/"backing.bin.memory.tsv")
    row=single([r for r in mem if r["event"]=="read-partial-error"],"RAM ledger after interrupted read")
    prior=mem[mem.index(row)-1]
    held=single(tsv(run/"held-job.tsv"),"held job")
    seq=jobs[held["generation"],"read","Nand"]
    need([r["event"] for r in seq]==["submit","complete","terminal"] and
         marker["requested"]==4096 and marker["copied"]==row["bytes"]==row["read_bytes"]-prior["read_bytes"]==2048 and
         marker["probe_calls"]==1 and marker["offset"]==seq[0]["offset"] and
         (row["session"],row["slot"],row["generation"])==(seq[0]["session"],seq[0]["extent"],seq[0]["generation"]) and
         seq[-1]["status"]=="Error" and seq[-1]["actual_bytes"]==0 and
         terminal["status"]==3 and terminal["success_consumed"]==0 and terminal["entered_gpu_ns"]<terminal["exit_gpu_ns"],
         "partial medium action, failed GPU status or actual consumer")
    increasing(seq[0]["wall_ns"],marker["wall_ns"],row["wall_ns"],seq[1]["wall_ns"],seq[-1]["wall_ns"])
    return dict(actual_copy_before_failure=2048,successful_public_bytes=0,worker_sha256=sha(run/"worker-at-failure.bin"),
                job=held["generation"],offset=marker["offset"],physical_time=row["wall_ns"],device_status=terminal["status"])


def review(root,repo):
    raw=root/"ssd/matrix-001"
    replay=root/"replay-001"
    fixture,source=candidate(raw,replay,root,repo,BASE)
    checks=regression(root)
    scope=readj(root/"scope.json")
    need(scope["suite_counts"]=={"gpu130":130,"gpu-ssd6":6,"ptx17":17,"frontend-physical":2,"frontend-cpu":75}
         and sha(root/"affected-ctest.txt")==scope["required"]["sha256"] and scope["candidate"]==[BASE,source["tree"]],
         "frozen CPU/GPU/PTX trial scope")
    samples={}
    controls={}
    for medium in MEDIUMS:
        for case in CASES:
            label=medium+"-"+case
            run=raw/label
            mode=case.split("-")[0]
            jobs=native(run,medium,mode)
            samples[label]=client(run,fixture,medium,case,replay/label,jobs)
        need(samples[medium+"-chain-base-1"]["second_address"]==5120 and
             samples[medium+"-chain-alternate-1"]["second_address"]==10240,"second address unchanged")
        controls[medium]=adverse(raw,fixture,medium)
    repair=root/"repair-002"
    partial=repair/"ssd/matrix-002"
    repeat=repair/"replay-002"
    if not (repeat/"commands.jsonl").is_file() or not (repair/"runs/ctest-002/results.xml").is_file():
        raise ValueError("RAM34 in-copy failure replay or required repair regression pending")
    partial_fixture,source2=candidate(partial,repeat,repair,repo,REPAIR,True)
    need(partial_fixture==fixture,"repair changed input")
    new=partial/"host-ram-error-B"
    low=native(new,"host-ram","error")
    supplement=client(new,fixture,"host-ram","error-B",repeat/new.name,low)
    supplement.update(partial_failure(new,fixture,low))
    supplement["regression"]=regression(repair,True)
    exact(supplement["regression"]["cases"],sorted((repair/"affected-ctest.txt").read_text().splitlines()),"repair required names")
    normal=repair/"default-cancel-002"
    original=(fixture/"F-BYTES/object-1-v17.bin").read_bytes()
    exact((normal/"partial-destination.bin").read_bytes(),original[:2048]+b"\xd3"*2048,"default transfer prefix")
    exact((normal/"completed-tail.bin").read_bytes(),original[2048:4096],"default later transfer continued")
    medium=single(tsv(normal/"medium.tsv"),"default in-copy capture")
    observed=single([r for r in tsv(normal/"backing.io.tsv") if r["job"]==medium["job"] and r["event"]=="terminal"],"default completed RAM action")
    need(medium["copied"]==2048 and medium["attempt_blocked"]==1 and observed["status"]=="Ok" and observed["actual_bytes"]==4096 and
         all(n==0 for k,n in single(tsv(normal/"close.tsv"),"default close").items() if k!="close_ns"),"default R3 behavior changed")
    for directory in ("r3default-002","r3default-review-002"):
        f=repair/"runs"/directory
        receipt=readj(f/"command.json")
        need(receipt["exit_code"]==0 and sha(f/"command.log")==receipt["sha256"],"default R3 command failed")
    supplement["default_previous_behavior"]=dict(actual_bytes=4096,stalled_after_bytes=2048,terminal=observed["status"])
    controls["supplement-pretend-failure-before-copy"]=reject("pretend early failure","in-copy worker bytes",
                    lambda:partial_failure(new,fixture,low,b"\xd3"*4096))
    native_src=blob(repo,REPAIR,"src/data/ram_store.cpp").decode()
    need(native_src.index("std::memcpy(dst,")<native_src.index("probe_->observe")<native_src.index('"read-partial-error"'),
         "RAM probe does not follow prefix copy")
    return dict(verdict="PASS",tasks={
        "RAM31":"PASS — four hardware A/B runs, 8 parents × 32 lanes × 16 B. Returned bytes and GPU arithmetic match the independent inputs.",
        "RAM32":"PASS — 1 and 16 chains × 8 steps on both media. The counterfactual changes only next[0] and the observed second request changes from 5120 to 10240.",
        "RAM33":"PASS — the claimed slot remains locked while the second producer waits, then the final ACK releases it while the CUDA stream is active.",
        "RAM34":"PASS — original pre-medium RAM rejection, native SSD success followed by short-read injection and the repaired real 2048 B RAM prefix failure have distinct witnesses. Both backend cancellations drain.",
        "RAM35":"PASS — the device heartbeat advances on a live stream while the observed NAND job is held on both media.",
        "RAM36":"PASS — 18 primary GPU runs and 18 own-input CPU model replays, one supplemental RAM run and replay. Full model events, parent-sector identities, native jobs and actual GPU output are joined."
    },scope=scope["suite_counts"],candidate=source,repair_candidate=source2,samples=samples,negative_controls=controls,
          supplemental_ram_copy_failure=supplement,regression=checks,
          independence="The strict CPU replay dispatches the frozen model-only TimingBackend for registered inputs. The shared frontend library transitively links the data library. Its registered replay branch does not open a store or read the live model projection.",
          review_sha256=sha(Path(__file__)))


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path,help="R5 raw phase directory")
    parser.add_argument("output",type=Path,help="new JSON result path")
    parser.add_argument("--repo",type=Path,default=Path(__file__).resolve().parents[3])
    args=parser.parse_args()
    report=review(args.root.resolve(strict=True),args.repo.resolve(strict=True))
    with args.output.open("x",encoding="utf-8") as f:
        json.dump(report,f,indent=2,ensure_ascii=False)
        f.write("\n")
    print("GR5 RAM31–36 accepted: 18 primary GPU samples and own-input replays, 1 partial-copy GPU witness and replay, "
          f"{len(report['regression']['cases'])} primary named regressions, {len(report['supplemental_ram_copy_failure']['regression']['cases'])} repair regressions.")
