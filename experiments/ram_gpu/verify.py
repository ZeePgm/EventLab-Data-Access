"""Reconstruct R5 results from immutable fixture bytes, GPU output and native logs."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import struct
import sys


def check(value, reason):
    if not value:
        raise ValueError(reason)


def rows(path):
    with path.open(encoding="utf-8-sig",newline="") as f:
        result=list(csv.DictReader(f,delimiter="\t"))
    return [{k:(int(v) if v and v.isdigit() else v) for k,v in r.items()} for r in result]


def keyed(sequence, key):
    out={key(r):r for r in sequence}
    check(len(out)==len(sequence),"duplicate identity")
    return out


def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def model(folder, replay, n):
    admitted=rows(folder/"admitted.tsv")
    bindings=rows(folder/"model-bindings.tsv")
    check(len(admitted)==n and [r["dispatch"] for r in admitted]==list(range(1,n+1)),"admitted count/order")
    keys=keyed(admitted,lambda r:(r["producer"]+1,r["admitted_ps"]))
    check(len({(r["session"],r["launch"],r["producer"],r["ticket"]) for r in admitted})==n,"duplicate ticket")
    check(bindings==rows(replay/"model-bindings.tsv"),"replay model registration mismatch")
    observed={}
    for b in bindings:
        key=b["stream_id"],b["admitted_ps"]
        check(key in keys and b["global_id"] not in observed,"orphan/duplicate global")
        q=keys[key]
        check(b["logical"]==q["logical"]//64*64 and b["bytes"]==(q["bytes"]+63)//64*64,"model sector coverage")
        observed[b["global_id"]]=key
    check(set(keys)==set(observed.values()),"missing model acceptance")
    out=rows(replay/"parents.tsv")
    check(len(out)==n and all(r["status"]==0 and r["begin_ps"]==a["admitted_ps"] and
           (r["producer"],r["ticket"],r["dispatch"])==(a["producer"],a["ticket"],a["dispatch"])
           for r,a in zip(out,admitted)),"parent replay inputs/results")
    terminal=rows(replay/"model-finished.tsv")
    check(rows(folder/"model-finished.tsv")==terminal and len(terminal)==len(bindings),"online/replay logical completion differs")
    online=[json.loads(line) for line in (folder/"model-events.jsonl").read_bytes().splitlines()]
    reference=[json.loads(line) for line in (replay/"model-events.jsonl").read_bytes().splitlines()]
    check(len(online)==len(reference) and bool(online),"online/replay core event count")
    for i,(event,ref) in enumerate(zip(online,reference),1):
        check(event==ref and event["sequence"]==i,f"core event {i} differs: {event} vs {ref}")
    types={event["type"] for event in online}
    check({"InputRegistered","WorkDefined","ReadServed","GlobalFinished","BankOperationStarted"}<=types,"incomplete core event projection")
    return admitted,out,bindings,len(online)


def native(folder,medium,volume):
    io=rows(folder/"backing.bin.io.tsv")
    identity=lambda r:tuple(r[k] for k in ("session","job","job_slot","action","region","extent","generation","offset"))
    starts=keyed([r for r in io if r["event"]=="submit"],identity)
    ends=keyed([r for r in io if r["event"]=="complete"],identity)
    check(starts and starts.keys()==ends.keys(),"unpaired physical actions")
    partial=(folder/"partial-read.tsv").exists()
    failed=[r for r in ends.values() if r["status"]!="Ok"]
    if partial:
        check(medium=="host-ram" and len(failed)==1 and failed[0]["status"]=="Error" and
              failed[0]["region"]=="Nand" and failed[0]["action"]=="read" and failed[0]["actual_bytes"]==0,"partial-read terminal")
    else:check(not failed,"unexpected failed native action")
    check(all(starts[k]["wall_ns"]<=r["wall_ns"] and (r["status"]!="Ok" or r["actual_bytes"]==r["expected_bytes"])
              for k,r in ends.items()),"incomplete actual transfer")
    if medium=="physical-ssd":
        v=(folder/"backing.bin.volume.tsv").read_text().strip().split("\t")
        actual=Path(v[0].removeprefix("\\\\?\\"))
        check(actual.samefile(folder/"backing.bin") and v[1].lower()==volume["volume_guid_path"].lower() and
              (int(v[3]),int(v[4]))==(volume["logical_sector_bytes"],volume["physical_sector_bytes"]) and int(v[2])==actual.stat().st_size and
              all(r["offset"]%int(v[6])==0 and r["actual_bytes"]==4096 for r in ends.values()),"physical volume/range")
    else:
        memory=rows(folder/"backing.bin.memory.tsv")
        check(not (folder/"backing.bin").exists() and memory[-1]["event"]=="close" and
              memory[-1]["backing_bytes"]==memory[-1]["staging_bytes"]==0,"RAM close/backing")
    read=rows(folder/"backing.bin.read.tsv")
    for r in read:
        if r["event"] not in ("source-read","cache-write"):continue
        region=("Cache" if r["event"]=="cache-write" else {"nand":"Nand","cache":"Cache","pending":"Pending"}[r["source"]])
        matching=[a for a in io if a["job"]==r["job"] and a["extent"]==r["extent"] and
                  a["generation"]==r["allocation_generation"] and a["region"]==region and a["event"]=="terminal"]
        check(matching,"source read missing physical terminal")
    return io,read


def content(folder,fixture,which,mutate):
    got=(folder/"returned.bin").read_bytes()
    if mutate=="fallback":got=(fixture/"F-GPU/A.bin").read_bytes()
    calc=(folder/"computed.bin").read_bytes()
    if mutate=="lane":calc=calc[:-16]
    check(len(got)==len(calc)==4096,"incomplete 8-parent/32-lane coverage")
    expected=rows(fixture/f"F-GPU/{which}.expected.tsv")
    check(len(expected)==1024,"bad independent GPU oracle")
    for i,row in enumerate(expected):
        off=i*4;lane=(i//4)%32
        word=(4096+i) if which=="A" else (73728+17*i)
        cpu=((word^0x9e3779b9)+lane)&0xffffffff
        check((row["parent"],row["lane"],row["offset"],row["uint32"],row["result"])==
              (i//128,lane,off,word,cpu),"fixture word mismatch")
        check(struct.unpack_from("<I",got,off)[0]==word and struct.unpack_from("<I",calc,off)[0]==cpu,
              f"GPU byte/field mismatch at parent {i//128} lane {lane} word {i%4}")


def chain(folder,fixture,image,chains,mutation):
    data=(fixture/f"F-CHAIN/{image}.bin").read_bytes()
    got=keyed(rows(folder/"accesses.tsv"),lambda r:(r["chain"],r["step"]))
    end=keyed(rows(folder/"results.tsv"),lambda r:r["chain"])
    check(len(got)==8*chains and len(end)==chains,"chain row count")
    for c in range(chains):
        i=c;acc=2166136261^c
        for step in range(8):
            nxt,value=struct.unpack_from("<II",data,i*64)
            check(nxt==(i+(160 if image=="alternate" and i==0 else 80))%512 and value==17+257*i,"bad chain input")
            acc=((acc^value)*16777619+nxt)&0xffffffff
            r=got[c,step]
            address=r["host_record"] if not (mutation=="address" and c==0 and step==1) else 80
            check((r["record"],address,r["next"],r["value"],r["acc"],r["record_bytes"])==(i,i,nxt,value,acc,8),
                  f"chain {c} step {step} address/bytes/accumulator")
            check(r["arrival_ns"]<=r["completion_seen_ns"]<=r["resumed_ns"]<=r["consumed_ns"],"device dependency ordering")
            if step:check(got[c,step-1]["consumed_ns"]<=r["wanted_ns"],"dependent request preceded consumption")
            i=nxt
        check((end[c]["record"],end[c]["acc"])==(i,acc),"final GPU accumulator")
    return got[0,1]["host_record"]*64


def accepted_case(folder,replay,fixture,uuid,volume,mutation=None):
    pieces=folder.name.split("-")
    medium="-".join(pieces[:2]);mode=pieces[2];which=pieces[3]
    is_chain=mode=="chain"
    metadata=rows(folder/("metrics.tsv" if is_chain else "identity.tsv"))[0]
    check(str(metadata["gpu_uuid" if is_chain else "uuid"])==uuid,"wrong GPU UUID")
    check(metadata["active_results" if is_chain else "final_active"]==0,"final active result")
    n=8*int(pieces[4]) if is_chain else {"content":8,"slot":2,"progress":1,"error":1,"cancel":1}[mode]
    actual,expected,globals_,event_count=model(folder,replay,n)
    io,read=native(folder,medium,volume)
    fixed={r["parent"] for r in read if r["event"]=="fixed"}
    check(fixed=={g["global_id"] for g in globals_},"model and data parent identities differ")
    if is_chain:
        second=chain(folder,fixture,which,int(pieces[4]),mutation)
        pub=sorted(rows(folder/"accesses.tsv"),key=lambda r:r["dispatch"])
        check(all(r["host_record"]*64==a["logical"] and r["record_bytes"]==a["bytes"] for a,r in zip(actual,pub)),"host address substituted")
    else:
        second=None
        check((folder/"original-gpu.bin").read_bytes()==(fixture/"F-GPU/A.bin").read_bytes(),"original device differs from A")
        pub=rows(folder/"published.tsv")
        mapped=rows(folder/"device.tsv")
        if mode=="content":
            content(folder,fixture,which,mutation)
            check([r["address"] for r in mapped]==list(range(0,4096,512)) and all(r["bytes"]==512 for r in mapped),"GPU parent geometry")
        events=keyed(rows(folder/"events.tsv"),lambda r:r["event"])
        check(events["last-use-fenced"]["stream_query"]==0,"missing final kernel fence")
        if mode=="slot":
            e=events["too-late-before-claim"];f=events["too-late-after-claim"];b=events["second-blocked"];a=events["final-ack-active"]
            check(e["completed"]==1 and not e["claim"] and f["claim"]==1 and not f["acks"],"cancel publish boundary")
            if mutation=="early-slot":b=dict(b,grants=2)
            check(b["active"]==1 and b["grants"]==1 and not b["acks"] and a["acks"]==2 and not a["active"] and a["stream_query"]==600,"last-use/ACK")
            check(len(pub)==2 and pub[0]["slot"]==pub[1]["slot"] and pub[0]["generation"]<pub[1]["generation"],"slot-generation ordering")
            data=(fixture/"F-GPU/B.bin").read_bytes()
            check((folder/"returned.bin").read_bytes()[:32]==data[:16]+data[64:80],"single-slot bytes overwritten")
        if mode in ("progress","cancel"):
            j=rows(folder/"held-job.tsv")[0]
            started=[r for r in io if (r["session"],r["job_slot"],r["job"],r["event"])==(j["session"],j["slot"],j["generation"],"submit")]
            check(started and events["release-action"]["wall_ns"]<min(r["wall_ns"] for r in started),"actual action escaped pause")
            h=events["held-before-action"]
            if mode=="progress":
                mid=events["held-progress"]
                if mutation=="heartbeat":mid=dict(mid,heartbeat=h["heartbeat"])
                check(h["heartbeat"]<mid["heartbeat"] and h["stream_query"]==mid["stream_query"]==600 and not mid["completed"],"no independent GPU progress")
                check((folder/"returned.bin").read_bytes()[:16]==(fixture/"F-GPU/B.bin").read_bytes()[:16],"progress bytes")
            else:check(not events["cancel-accepted"]["completed"] and metadata["cancel_ack"]==metadata["cancelled"]==1,"cancellation terminal")
        if mode in ("error","cancel"):
            if mutation=="false-success":pub=[{}]
            check(not pub and not metadata["completed"] and not metadata["ack"] and len(actual)==1 and
                  (folder/"returned.bin").read_bytes()==bytes([0x6d])*4096,"success consumer after failure/cancel")
            if mode=="error":
                expected_status=("ShortIo",2048) if medium=="physical-ssd" else ("Error",0)
                if (folder/"partial-read.tsv").exists():
                    sample=rows(folder/"partial-read.tsv")[0]
                    probe=(folder/"worker-at-failure.bin").read_bytes()
                    if mutation=="early-error":probe=bytes([0xd3])*4096
                    independent=(fixture/"F-GPU/B.bin").read_bytes()
                    check(probe==independent[:2048]+bytes([0xd3])*2048 and
                          (sample["requested"],sample["copied"],sample["probe_calls"])==(4096,2048,1),"RAM failed before the proven copy boundary")
                    job=rows(folder/"held-job.tsv")[0]
                    terminal=rows(folder/"device-terminal.tsv")[0]
                    check(terminal["status"]==3 and terminal["success_consumed"]==0 and
                          0<terminal["entered_gpu_ns"]<=terminal["exit_gpu_ns"],"device did not finish with BackendError")
                    action=keyed([r for r in io if r["job"]==job["generation"] and r["job_slot"]==job["slot"]],lambda r:r["event"])
                    record,=[r for r in rows(folder/"backing.bin.memory.tsv") if r["event"]=="read-partial-error"]
                    check(set(action)=={"submit","complete","terminal"} and action["submit"]["offset"]==sample["offset"] and
                          action["submit"]["wall_ns"]<=sample["wall_ns"]<=record["wall_ns"]<=action["complete"]["wall_ns"]<=action["terminal"]["wall_ns"] and
                          (record["bytes"],record["slot"],record["generation"])==(2048,action["submit"]["extent"],action["submit"]["generation"]) and
                          (action["terminal"]["status"],action["terminal"]["actual_bytes"])==("Error",0),"partial medium cause, job or terminal mismatch")
                else:check(any((r["event"],r["status"],r["actual_bytes"])==("injected",*expected_status) for r in io),"wrong fault layer")
    if mode not in ("cancel","error"):
        check(len(pub)==n,"missing actual successful publications")
        for r,a,e in zip(pub,actual,expected):
            check((r["producer"],r["ticket"],r["dispatch"],r["slot"],r["generation"],r["admitted_ps"],r["end_ps"])==
                  (a["producer"],a["ticket"],a["dispatch"],a["slot"],a["generation"],e["begin_ps"],e["end_ps"]),"replay/publication mismatch")
    return {"admissions":len(actual),"globals":len(globals_),"core_events":event_count,"native_actions":sum(r["event"]=="complete" for r in io),"second_address":second}


def main():
    parser=argparse.ArgumentParser()
    for name in ("raw","replay","fixtures","profile"):
        parser.add_argument("--"+name,required=True,type=Path)
    parser.add_argument("--partial-ram-error",action="store_true")
    args=parser.parse_args()
    args.raw=args.raw.resolve(strict=True)
    p=json.loads(args.profile.read_text(encoding="utf-8-sig"))
    uuid=p["gpu"].removeprefix("GPU-").replace("-","")
    frozen=json.loads((args.raw/"freeze.json").read_bytes())
    volfile=Path(frozen["volume"]["path"])
    check(sha(volfile)==frozen["volume"]["sha256"],"volume receipt drift")
    volume=json.loads(volfile.read_text(encoding="utf-8-sig"))
    check(sha(args.profile)==frozen["profile"]["sha256"] and sha(args.fixtures/"manifest.json")==frozen["fixtures"]["sha256"],"protocol drift")
    receipts=[json.loads(s) for s in (args.raw/"commands.jsonl").read_text().splitlines()]
    expected={f"{m}-{s}" for m in ("host-ram","physical-ssd") for s in
              ("content-A","content-B","slot-B","cancel-B","error-B","progress-B","chain-base-1","chain-base-16","chain-alternate-1")}
    if args.partial_ram_error:
        expected={"host-ram-error-B"}
        check((args.raw/"host-ram-error-B"/"partial-read.tsv").is_file(),"missing RAM partial proof")
    check(set(keyed(receipts,lambda r:r["id"]))==expected,"incomplete run set")
    for receipt in receipts:
        check(receipt["exit_code"]==0 and not receipt["timeout"] and receipt["env_gpu"]==p["gpu"] and
              sha(Path(receipt["log"]["path"]))==receipt["log"]["sha256"],"missing process terminal/changed raw")
    runs={}
    for name in sorted(expected):
        runs[name]=accepted_case(args.raw/name,args.replay/name,args.fixtures,uuid,volume)
    controls={}
    mutations=(("fallback","content-B"),("lane","content-B"),("address","chain-alternate-1"),("early-slot","slot-B"),
               ("false-success","cancel-B"),("heartbeat","progress-B"))
    if args.partial_ram_error:mutations=(("early-error","error-B"),("false-success","error-B"))
    for mode,suffix in mutations:
        name="host-ram-"+suffix
        try:accepted_case(args.raw/name,args.replay/name,args.fixtures,uuid,volume,mode)
        except ValueError as e:controls[mode]=str(e)
        else:raise ValueError("undetected negative: "+mode)
    print(json.dumps(dict(runs=runs,rejected=controls),indent=2))


if __name__=="__main__":main()
