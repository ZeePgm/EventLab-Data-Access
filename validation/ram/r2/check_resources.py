"""Replay the product memory ledger and compare selected ranges with R0.4 F-BYTES."""
import argparse
from collections import Counter
import csv
import hashlib
import json
from pathlib import Path


def check(ok,why):
    if not ok:
        raise ValueError(why)


def rows(path):
    with path.open(encoding="utf-8",newline="") as stream:
        return list(csv.DictReader(stream,delimiter="\t"))


def memory_ledger(path, cap, mutation):
    events=rows(path)
    if mutation == "missing-release":
        del events[next(i for i,r in enumerate(events) if r["event"]=="release-backing")]
    if mutation == "lost-stage":
        del events[next(i for i,r in enumerate(events) if r["event"]=="allocate-staging")]
    pages={}
    counters=Counter()
    high=0
    copy_source=None
    for r in events:
        key=(int(r["session"]),int(r["slot"]))
        kind=r["event"]
        n=int(r["bytes"])
        begin=int(r["offset"])
        generation=int(r["generation"])
        if kind=="register":
            check(key not in pages and n==4096,"duplicate logical allocation")
            pages[key]=dict(generation=generation,valid=bytearray(4096),backed=False)
        elif kind=="unregister":
            check(key in pages and not pages[key]["backed"],"unregister lost backing release")
            del pages[key]
        elif kind=="allocate-staging":
            counters["staging"]+=n
        elif kind=="release-staging":
            counters["staging"]-=n
        elif kind=="allocate-backing":
            check(not pages[key]["backed"] and n==4096,"duplicate backing")
            pages[key]["backed"]=True
            counters["allocations"]+=1
        elif kind=="release-backing":
            p=pages[key]
            check(p["backed"] and n==4096,"backing double free")
            p.update(backed=False,valid=bytearray(4096))
            counters["releases"]+=1
        elif kind=="renew":
            check(generation>pages[key]["generation"],"stale allocation generation")
            pages[key].update(valid=bytearray(4096),generation=generation)
        elif kind in ("copy-source","copy-destination","read","write"):
            p=pages[key]
            check(p["backed"] and 0<n<=4096-begin and generation==p["generation"],"action lacks its backing")
            if kind in ("read","copy-source"):
                check(all(p["valid"][begin:begin+n]),"uninitialized range consumed")
            else:
                p["valid"][begin:begin+n]=bytes([1])*n
            if kind=="copy-source":
                check(not copy_source and n==4096,"unexpected copy source")
                copy_source=key
            elif kind=="copy-destination":
                check(copy_source is not None and n==4096,"missing full copy source")
                counters["copy_or_zero"]+=n
                copy_source=None
            else:
                counters[kind]+=n
        else:
            check(kind in ("open","close"),"unknown allocation event "+kind)
        backed=sum(p["backed"] for p in pages.values())*4096
        valid=sum(p["valid"].count(1) for p in pages.values())
        high=max(high,backed)
        check(int(r["registered_bytes"])==4096*len(pages),"logical registration mismatch")
        check(int(r["backing_bytes"])==backed and backed<=int(r["reserved_bytes"])<=cap,"backing reconstruction")
        check(int(r["valid_bytes"])==valid and valid<=backed,"valid bytes mismatch")
        check(counters["staging"]==int(r["staging_bytes"]),"staging mismatch")
        check(counters["read"]==int(r["read_bytes"]) and counters["write"]==int(r["write_bytes"]),
              "read/write accounting mismatch")
        check(counters["copy_or_zero"]==int(r["copy_bytes"])+int(r["zero_bytes"]),"copy accounting mismatch")
    check(events and not pages and counters["staging"]==0 and not copy_source and
          counters["allocations"]==counters["releases"],"resources not drained")
    return dict(counters,peak_backing=high,events=len(events))


def process_memory_source(captures):
    check(captures, "empty OS resource trace")
    columns = captures[0].keys()
    windows = {"rss", "private_commit"}
    if "linux_rss_bytes" in columns:
        check(not windows.intersection(columns), "mixed Windows and Linux OS metrics")
        source = {"linux_rss_bytes": "/proc/self/smaps_rollup Rss (kB x 1024)"}
    else:
        check(windows.issubset(columns), "missing Windows process memory columns")
        source = {"rss": "GetProcessMemoryInfo WorkingSetSize (bytes)",
                  "private_commit": "GetProcessMemoryInfo PrivateUsage (bytes)"}
    check(all(int(row[key]) > 0 for row in captures for key in source), "missing OS evidence")
    return source


def verify_case(path, fixtures, scenario, mutate=None):
    captures=rows(path/"resources.tsv")
    os_source=process_memory_source(captures)
    data={r["event"]:{k:int(v) for k,v in r.items() if k!="event"} for r in captures}
    states={(int(r["cycle"]),r["event"]):{k:int(v) for k,v in r.items() if k!="event"} for r in captures}
    cap={"sparse":8192,"bytes":9*4096,"quotas":5*4096,"cycles":147456,"borrowed":4096}[scenario]
    ledger=memory_ledger(path/"medium.memory.tsv",cap,mutate)
    close=data["closed"]
    for field in ("backing","reserved","registered","staging","valid","jobs","inflight","working_pages","results","capture","result_bytes"):
        check(close[field]==0,"close retains "+field)
    check(close["allocations"]==close["releases"]==ledger["allocations"] and
          close["peak_backing"]==ledger["peak_backing"],"public counters versus allocations")
    expected=b"".join((fixtures/f"object-{ob}-v{version}.bin").read_bytes()
                      for ob in (1,2) for version in (17,18))
    def debit(a,b):
        keys=("logical","registered","reserved","backing","valid","staging","peak_backing","peak_staging",
              "allocations","releases","extents","jobs","inflight","working_pages","capture","results","result_bytes")
        return all(a[k]==b[k] for k in keys)
    if scenario=="sparse":
        empty=data["logical-only"]
        allocated=data["allocated-before-first-payload-write"]
        partial=data["one-partial"]
        alias=data["shared-alias"]
        if mutate=="logical-as-backing": empty["backing"]=empty["logical"]
        if mutate=="shared-twice": alias["backing"]+=4096
        if mutate=="unmaterialized-valid": allocated["valid"]+=64
        if mutate=="over-budget": data["cap-refused"]["backing"]+=4096
        check(empty["logical"]==empty["registered"]==16384 and empty["backing"]==empty["valid"]==0,
              "logical range presented as materialized")
        check(allocated["backing"]==4096 and allocated["valid"]==0 and allocated["inflight"]==1,
              "unperformed write published valid bytes")
        check(partial["backing"]==4096 and partial["valid"]==64 and debit(partial,data["two-live-aliases"])
              and debit(partial,alias),"shared backing double counted")
        check(debit(data["cap-full"],data["cap-refused"]) and data["cap-full"]["backing"]==8192,
              "cap refusal changed allocations")
        check(data["last-reference"]["backing"]==4096 and data["same-input-retried"]["backing"]==8192,
              "last release and retry failed")
        wanted=expected[128:192]
    elif scenario=="bytes":
        check(ledger["write"]==32768 and ledger["read"]==32768+4096+97 and ledger["copy_or_zero"]==4096,
              "actual RAM action lengths")
        check(data["readback"]["stage_input_copy"]==32768 and data["readback"]["stage_result_copy"]==ledger["read"],
              "missing intermediate copy")
        io=rows(path/"medium.io.tsv")
        done=[r for r in io if r["event"]=="complete"]
        order=[7,0,3,4,1,6,2,5]
        wanted_actions=[("write","Nand",n*4096,4096) for n in order]
        wanted_actions.extend(("read","Nand",((k*37)%512)*64,64) for k in range(512))
        wanted_actions.extend([("read","Nand",7*4096,4096),("write","Cache",8*4096,4096),
                               ("read","Cache",8*4096,4096),("read","Nand",4079,17),("read","Nand",4096,80)])
        actions=[(r["action"],r["region"],int(r["offset"]),int(r["actual_bytes"])) for r in done]
        if mutate=="wrong-offset":
            action,region,offset,n=actions[8]
            actions[8]=(action,region,offset+64,n)
        check(actions==wanted_actions and all(r["status"]=="Ok" for r in done),"physical action offset or length mismatch")
        for i,finished in zip(order,done):
            capture,overwrite=(states[i,k] for k in ("issued-capture-held","source-overwritten-worker-paused"))
            check(capture["inflight"]==overwrite["inflight"]==1 and
                  capture["wall_ns"]<=overwrite["wall_ns"]<=int(finished["wall_ns"]),
                  "write did not follow caller overwrite")
        wanted=expected+expected[-4096:]+(fixtures/"span.expected.bin").read_bytes()
    elif scenario=="quotas":
        for name,field,limit in [("region","extents",1),("job","jobs",1),("working","working_pages",1),
                                ("capture","capture",4096)]:
            full, refused, retry=(data[name+"-"+s] for s in ("full","refused","retried"))
            check(full[field]==limit and debit(full,refused),"rejection changed "+name+" ownership")
            check(retry[field]==(0 if name=="job" else limit),name+" retry lost")
        check(data["close-held"]["backing"]==4096 and data["close-held"]["extents"]==1,
              "close released an externally owned extent")
        wanted=b""
    elif scenario=="borrowed":
        before,overwrite,finished=(data[key] for key in ("borrow-caller-address","overwrite-before-submission","read-borrowed-input"))
        check(before["wall_ns"]<=overwrite["wall_ns"]<=finished["wall_ns"] and
              before["backing"]==overwrite["backing"]==0 and ledger["write"]==ledger["read"]==4096,
              "borrowed-buffer trial did not execute")
        wanted=expected[:4096]
    else:
        drains=[]
        expected_chunks=[]
        for i in range(32):
            full=states[i,"result-full"]
            capture,release=(states[i,k] for k in ("captured","caller-overwritten-and-released"))
            check(capture["capture"]==release["capture"]==4096 and capture["wall_ns"]<=release["wall_ns"]<full["wall_ns"],
                  "snapshot is missing during caller release")
            refused=states[i,"result-refused"]
            if mutate=="extra-result": refused["results"]+=1
            check(full["results"]==1 and full["result_bytes"]==64 and debit(full,refused),"result overcommit/partial admission")
            drained=states[i,"request-drain"]
            check(all(drained[k]==0 for k in ("working_pages","jobs","inflight","results","result_bytes","capture")),
                  "request drain retains transient resources")
            drains.append(tuple(drained[k] for k in ("registered","backing","staging","extents")))
            start=(i%8)*4096+64*(i%63)
            expected_chunks.append(expected[start:start+128])
        check(set(drains)=={(12288,8192,32768,3)} and data["unregistered"]["registered"]==0 and
              data["unregistered"]["backing"]==0 and data["unregistered"]["staging"]==32768,
              "unexplained steady-state growth")
        wanted=b"".join(expected_chunks)
    observed_bytes=(path/"observed.bin").read_bytes()
    if mutate=="missing-sector":
        observed_bytes=observed_bytes[:-64]
    if observed_bytes!=wanted:
        if scenario=="borrowed" and observed_bytes==bytes([0xea])*4096:
            raise ValueError("borrowed caller changed captured bytes")
        diff=next((i for i,(a,b) in enumerate(zip(observed_bytes,wanted)) if a!=b),min(len(wanted),len(observed_bytes)))
        raise ValueError(f"observed byte mismatch at {diff}")
    return dict(scenario=scenario, checked_bytes=len(wanted), expected_sha256=hashlib.sha256(wanted).hexdigest(),
                ledger=ledger,os_samples=len(captures),os_metric_sources=os_source,cycles=32 if scenario=="cycles" else 0)


def judge(observed, fixtures, scenario, mutate=None):
    return verify_case(observed/scenario, fixtures, scenario, mutate)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("observed",type=Path,help="root containing the scenario subdirectory, or a case directory with --case-dir")
    p.add_argument("fixtures",type=Path)
    p.add_argument("scenario",choices=("sparse","bytes","quotas","cycles","borrowed"))
    p.add_argument("--case-dir",action="store_true",help="read resources.tsv directly from the observed directory")
    p.add_argument("--mutate",choices=("logical-as-backing","shared-twice","unmaterialized-valid","extra-result",
                                     "missing-sector","wrong-offset","over-budget","missing-release","lost-stage"))
    args=p.parse_args()
    case_dir = args.observed if args.case_dir else args.observed/args.scenario
    print(json.dumps(verify_case(case_dir,args.fixtures,args.scenario,args.mutate),indent=2))
