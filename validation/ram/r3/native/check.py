"""Check public byte results, original model choices, physical stage order and versioned resource receipts."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import sys

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parents[1]/"r2"))
from check_resources import memory_ledger
# Reconstruct the R0 SHAKE-based pages without reading any product buffer.
import importlib.util
spec=importlib.util.spec_from_file_location("r2_model_oracle",HERE.parents[1]/"model_data/check.py")
oracle=importlib.util.module_from_spec(spec)
spec.loader.exec_module(oracle)
from run import CASES, FIXTURE_SHA, NEGATIVES

def check(ok,reason):
    if not ok: raise ValueError(reason)

def read(path):
    with path.open(encoding="utf-8",newline="") as f: return list(csv.DictReader(f,delimiter="\t"))

def where(data,**matches):
    return [r for r in data if all(r[k]==str(v) for k,v in matches.items())]

def one(data,**matches):
    chosen=where(data,**matches)
    check(len(chosen)==1,"record cardinality "+str(matches))
    return chosen[0]

def ns(row): return int(row["wall_ns"])
def abc(row): return tuple(int(row[k]) for k in ("a","b","c"))
def ordered(*seq): return sorted(map(ns,seq))==list(map(ns,seq))
def digest(p): return hashlib.sha256(p.read_bytes()).hexdigest()

def audit(out,fixture,medium,case,neg):
    base=out/(medium+"-"+case)
    witness=read(base/"witness.tsv")
    io=read(base/"medium.io.tsv")
    model=read(base/"medium.model.tsv") if case!="stale" else []
    reads=read(base/"medium.read.tsv") if case!="stale" else []
    def w(event,id=None): return one(witness,event=event,**({"id":id} if id is not None else {}))
    def r(id,event): return one(reads,parent=id,event=event)
    def expect(id,version,address,source):
        offered=w("offer-read",id)
        check(abc(offered)==(address,64,version),"request tuple")
        expected=oracle.image(1,version)
        if neg=="version" and case=="cold" and id==2: expected=oracle.image(1,18)
        check((base/f"read-{id}.bin").read_bytes()==expected[address%4096:address%4096+64],"version")
        fixed,op=r(id,"fixed"),r(id,"source-read")
        if neg=="source" and case=="cold" and id==2: fixed=dict(fixed,source="cache")
        check(fixed["source"]==op["source"]==source and fixed["generation"]==op["generation"]
              and fixed["epoch"]==op["epoch"] and fixed["command"]==op["command"],"source")
        terminal=w("read-terminal",id)
        check(abc(terminal)==(2,64,1),"read state")
        eligible=[v for v in where(reads,parent=id,event="external-ready")]
        if neg=="duplicate" and case=="pending" and id==2: eligible.append(dict(eligible[0]))
        check(len(eligible)==1 and len(where(witness,id=id,event="consume"))==1,"duplicate")
        model_done,bytes_done,public=r(id,"model-finished"),r(id,"bytes-complete"),eligible[0]
        if neg=="early" and case=="dual" and id==2: public=dict(public,wall_ns=str(ns(bytes_done)-1))
        check(ordered(model_done,public,terminal) and ordered(bytes_done,public,terminal),"early")
        result=w("returned-extent",id)
        ret=w("returned-source",id)
        done=one(io,job=op["job"],action="read",region=source.capitalize(),event="complete")
        size=4096 if source=="nand" or medium=="ssd" else 64
        offset=int(op["file_offset"])+(address%4096 if size==64 else 0)
        check(abc(result)==(int(done["session"]),int(done["extent"]),int(done["generation"])) and
              ret["a"]=={"pending":"1","cache":"2","nand":"3"}[source] and ret["b"]==op["generation"] and
              ret["c"]==op["epoch"] and op["extent"]==done["extent"] and op["allocation_generation"]==done["generation"]
              and int(done["offset"])==offset and int(done["actual_bytes"])==size and done["status"]=="Ok",
              "return vs physical identity")
        if medium=="ram":
            native=[m for m in where(mem,event="read",slot=done["extent"],generation=done["generation"],
                                     session=done["session"],offset=offset%4096,bytes=size)
                    if ns(one(io,job=op["job"],event="submit",action="read"))<=ns(m)<=ns(done)]
            check(len(native)==1,"missing RAM dereference")
        if source=="nand":
            fill=r(id,"cache-write")
            cache=one(io,job=fill["job"],event="complete",action="write",region="Cache")
            check(cache["actual_bytes"]=="4096" and cache["extent"]==fill["extent"] and
                  cache["generation"]==fill["allocation_generation"] and ordered(done,cache,bytes_done),"whole cache fill")
        return fixed,done
    mem=[]
    if medium=="ram":
        mem=read(base/"medium.memory.tsv")
        ledger=memory_ledger(base/"medium.memory.tsv",147456,None)
    else:
        ledger={}
        check((base/"medium").stat().st_size==147456,"physical SSD capacity")
    close=w("closed")
    if neg=="leaked-job" and case=="stale": close=dict(close,a="1")
    check([int(close[k]) for k in ("id","a","b","c","detail")]==[0]*5,"leaked-job")
    calls=where(witness,event="callback")
    check(all(r["c"]=="1" for r in calls) and len(calls)==len(set(r["id"] for r in calls)),"extra model callback")
    if case!="stale":
        d=w("request-drain")
        check(abc(d)==(0,0,0) and d["detail"]=="0" and int(d["id"])<=36,"unreclaimed request owner")
        check(abc(w("retained"))[1:]==(0,0),"request retained capture/result")
    if case=="pending":
        fixed,done=expect(2,17,0,"pending")
        owner=w("pending-owner",1)
        check((owner["a"],owner["b"],owner["c"])==(done["extent"],done["generation"],fixed["generation"]),"Pending owner")
        fail=w("read-terminal",3)
        check(abc(fail)==(3,0,1) and fail["detail"]=="ReadStatus:10" and
              not (base/"read-3.bin").read_bytes() and not where(reads,parent=3,event="source-read") and
              not where(reads,parent=3,event="external-ready"),"missing fragment fallback")
    elif case in ("cold","warm"):
        warm=case=="warm"
        old,old_done=expect(2,17,64,"cache" if warm else "nand")
        new,new_done=expect(4,18,64,"nand")
        held,repl,release=w("held-old-action"),w("replacement"),w("release-reads")
        submission=one(io,job=old_done["job"],event="submit",action="read")
        if neg=="early-reuse" and case=="cold": submission=dict(submission,wall_ns=str(ns(repl)-1))
        check(ordered(old,held,repl,release,submission,old_done) and old["epoch"]!=new["epoch"]
              and (held["c"],held["detail"])==(("0","1") if warm else ("1","0"))
              and (new_done["extent"],new_done["generation"])==(repl["a"],repl["b"]),"early-reuse")
        if warm:
            expect(6,17,0,"nand")
            filled=r(6,"cache-write")
            check((filled["extent"],filled["allocation_generation"])==(old_done["extent"],old_done["generation"]),"warm cache origin")
        else:
            check((held["a"],held["b"])==(old_done["extent"],old_done["generation"]) and
                  old_done["extent"]!=new_done["extent"],"old NAND reused")
    elif case=="dual":
        expect(2,17,64,"nand")
        expect(3,17,128,"cache")
        check(ordered(r(2,"model-finished"),w("model-only",2),w("duplicate-model-rejected",2),r(2,"bytes-complete"),
                      r(2,"external-ready")) and ordered(r(3,"bytes-complete"),w("payload-only",3),
                      w("late-old-model",3),r(3,"model-finished"),r(3,"external-ready")),"dual boundary")
    elif case in ("full","missing","mixed"):
        missing=case=="missing"
        retention=where(witness,event="retention-bit")
        actual={(int(v["a"]),int(v["b"])) for v in retention if v["c"]=="1"}
        needed={(p,n) for p in range(2) for n in range(64)}
        if missing: needed.remove((0,0))
        if neg=="fragment" and missing: actual.add((0,0))
        check(len(retention)==128 and len({(r["a"],r["b"]) for r in retention})==128 and actual==needed,"fragment")
        old=w("old-page-pinned"); residual=w("old-page-read")
        frozen=oracle.image(1,17)
        check(abc(old)==abc(residual) and (base/"old-residual.bin").read_bytes()==frozen[:4096],"old physical page bytes")
        outcome=w("recovery-outcome")
        end=w("write-terminal",2)
        if neg=="residual" and missing: end=dict(end,a="2")
        check((abc(outcome),outcome["detail"],end["a"])==
              (((0,0,2),"MissingRecoveryData","3") if missing else ((1,64,4),"","2")),"residual")
        native=[v for v in where(io,action="read",region="Nand",extent=old["a"],generation=old["b"],event="complete")
                if ns(outcome)<=ns(v)<=ns(residual) and v["actual_bytes"]=="4096"]
        check(len(native)==1,"independent old read action")
        if medium=="ssd":
            with (base/"medium").open("rb") as disk:
                disk.seek(4096*int(old["a"]))
                check(disk.read(4096)==frozen[:4096],"independent file reopen")
        before=[v for v in model if v["event"] in ("program-success","program-model-failure") and ns(v)<=ns(outcome)]
        check([v["event"] for v in before]==["program-success","program-model-failure"]+
              ([] if missing else ["program-success","program-success"]),"recovery model operation sequence")
        check(ordered(w("candidate-bytes-only"),before[1],w("callback",2),outcome,residual),"failure incorrectly terminal on issue")
        if not missing:
            for n in (0,1):
                recovered=w("recovered-page",n)
                check((base/f"restored-{n}.bin").read_bytes()==frozen[4096*n:4096*(n+1)] and
                      int(recovered["c"])>int(old["c"]),"replayed page bytes/epoch")
        full,denied,ok=w("retry-full"),w("retry-rejected"),w("retry-admitted")
        check(abc(full)==abc(denied) and full["a"]=="32768" and abc(ok)==(16384,4096,18) and
              ordered(full,denied,ok,w("write-terminal",11)) and w("write-terminal",11)["a"]=="2","retry atomicity")
        if case=="mixed":
            initial,held,returned=(w(k) for k in ("before-temporary","temporary-held","temporary-released"))
            if neg=="temporary-page": returned=dict(returned,c=str(int(returned["c"])+1))
            if neg=="missing-release": returned=dict(returned,id=str(int(returned["id"])+1))
            check(int(held["c"])==int(initial["c"])+1 and initial["c"]==returned["c"],"temporary-page")
            check(int(held["id"])==int(initial["id"])+1 and initial["id"]==returned["id"],"missing-release")
            temp=w("temporary-page")
            wrote=one(io,event="complete",job=temp["c"],action="write",extent=temp["a"],generation=temp["b"])
            check(wrote["region"]=="Temporary" and wrote["actual_bytes"]=="4096" and
                  (base/"temporary.bin").read_bytes()==frozen[:4096],"temporary page copy content")
            check(ordered(w("write-terminal",11),r(12,"cancel-accepted"),r(12,"bytes-complete"),r(12,"cancel-settled"),
                          w("read-terminal",12),w("consume",12)) and w("read-terminal",12)["a"]=="5" and
                  not (base/"read-12.bin").read_bytes() and not where(reads,parent=12,event="external-ready"),
                  "mixed cancellation")
            expect(13,18,16448,"cache")
            check(w("read-terminal",14)["a"]=="4" and not (base/"read-14.bin").read_bytes() and
                  not where(reads,parent=14,event="external-ready"),"mixed error")
    elif case=="stale":
        before=(base/"before.bin").read_bytes()
        after=(base/"after.bin").read_bytes()
        check(before==oracle.image(1,17)[:4096] and after==oracle.image(1,18)[:4096],"recycled slot contents")
        old,foreign=where(witness,event="stale-refused")
        current=w("fresh-terminal"); renewed=w("renewed")
        if neg=="wrong-session": foreign=dict(foreign,id=current["id"])
        check(old["id"]==current["id"]!=foreign["id"] and foreign["b"]==current["b"] and old["a"]==foreign["a"]==current["a"]
              and int(old["b"])<int(current["b"]) and int(renewed["b"])<int(renewed["c"]),"wrong-session")
    else:
        write=case=="write-error"
        id=1 if write else 2
        finish=w("write-terminal" if write else "read-terminal",id)
        if neg=="failure-as-success" and not write: finish=dict(finish,a="2")
        check(finish["a"]=="4" and w("callback",id)["b"]=="1" and not where(reads,parent=id,event="external-ready"),
              "failure-as-success")
        stop=w("store-error")
        check(abc(stop)==((3,4096,0) if medium=="ram" else (2,4096,2048)),"terminal error attribution")
        inj=one(io,event="injected")
        actual=where(io,event="complete",job=inj["job"])
        if medium=="ram":
            check(not actual and inj["actual_bytes"]=="0" and inj["status"]=="Error" and
                  not [v for v in mem if v["event"] in ("write","read","copy-source","copy-destination")
                       and ns(v)>=ns(w("write-model-only" if write else "failure-model-only")) and
                       v["slot"]==inj["extent"] and v["generation"]==inj["generation"] and
                       (not write or v["event"]=="copy-source")],"RAM injection layer")
        else:
            check(inj["actual_bytes"]=="2048" and inj["status"]=="ShortIo" and
                  any(v["action"]==inj["action"] and v["actual_bytes"]=="4096" and v["status"]=="Ok" and
                      ordered(v,inj) for v in actual),"SSD injection layer")
        if not write: check(not (base/"read-2.bin").read_bytes(),"failed read published data")
    return dict(case=case,backend=medium,callbacks=len(calls),physical_terminals=len(where(io,event="terminal")),
                ledger=ledger,raw={p.name:digest(p) for p in base.iterdir() if p.is_file()})

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("out",type=Path)
    p.add_argument("fixture",type=Path)
    p.add_argument("medium",choices=("ram","ssd"))
    p.add_argument("--negative",choices=NEGATIVES)
    args=p.parse_args()
    check(digest(args.fixture/"manifest.json")==FIXTURE_SHA,"fixture manifest")
    for ver in (17,18):
        check((args.fixture/f"F-BYTES/object-1-v{ver}.bin").read_bytes()==oracle.image(1,ver),"fixture formula")
    cases=[]
    for case in CASES:
        cmd=json.loads((args.out/(args.medium+"-"+case+".json")).read_bytes())
        check(cmd["exit_code"]==0 and cmd["reason"]=="" and digest(args.out/cmd["log"])==cmd["sha256"],"client receipt")
        cases.append(audit(args.out,args.fixture,args.medium,case,args.negative))
    print(json.dumps(cases,indent=2))

if __name__=="__main__": main()
