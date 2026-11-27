"""Locate pre-action and post-permission waits within a single Host QPC domain."""
import argparse
import csv
import json
from collections import defaultdict
from pathlib import Path
from statistics import mean


def rows(root, file):
    with (root/file).open(encoding="utf-8") as stream:
        return list(csv.DictReader(stream, delimiter="\t"))


def coverage(start, end, windows):
    cursor=start
    total=0
    for a,b in sorted(windows):
        if b<a: raise ValueError("inverted Host observation")
        lo,hi=max(start,cursor,a),min(end,b)
        if hi>lo:
            total+=hi-lo
            cursor=hi
    return total


def analyze(folder):
    workers=defaultdict(dict)
    for r in rows(folder,"worker.tsv"):
        if r["clock_domain"]!="steady_ns": raise ValueError("worker clock")
        workers[r["job"]][r["event"]]=int(r["wall_ns"])
    live=defaultdict(dict)
    for r in rows(folder,"backing.bin.read.tsv"):
        live[r["parent"]][r["event"]]=r
    bind={(r["stream_id"],r["admitted_ps"]):r for r in rows(folder,"model-bindings.tsv")}
    pubs={r["dispatch"]:r for r in rows(folder,"publication.tsv")}
    eligibility={r["identity"]:int(r["wall_ns"]) for r in rows(folder,"copy-and-eligibility.tsv") if r["event"]=="source-eligible"}
    spans={}
    for gid,steps in live.items():
        for event,verb in (("source-read","read"),("cache-write","write")):
            if event in steps:
                job=steps[event]["job"]
                w=workers[job]
                if job in spans: raise ValueError("duplicate native action")
                spans[job]=(w[verb+"-begin"],w[verb+"-end"],gid)
    result=[]
    for r in rows(folder,"admitted.tsv"):
        gid=bind[(str(int(r["producer"])+1),r["admitted_ps"])]["global_id"]
        events=live[gid]
        job=events["source-read"]["job"]
        tm=lambda e:int(events[e]["wall_ns"])
        p=pubs[r["dispatch"]]
        if p["clock_domain"]!="steady_ns": raise ValueError("publication clock")
        admit,select,eligible=int(p["admitted_wall_ns"]),tm("fixed"),eligibility[gid]
        queue,dispatch=workers[job]["queued"],workers[job]["dispatched"]
        first=spans[job][0]
        model,byte=tm("model-finished"),tm("bytes-complete")
        if sorted([admit,select,eligible,queue,dispatch,first,byte])!=[admit,select,eligible,queue,dispatch,first,byte]:
            raise ValueError("Host dependency chronology")
        extra=max(0,byte-model)
        after_first=max(0,first-model)
        owned=[(a,b) for a,b,owner in spans.values() if owner==gid]
        other=[(a,b) for a,b,owner in spans.values() if owner!=gid]
        active=coverage(max(model,first),byte,owned)
        overlap=coverage(admit,first,other)
        residual=extra-after_first-active
        if residual<0 or overlap>first-admit: raise ValueError("double-counted overlapped service")
        result.append(dict(dispatch=r["dispatch"],producer=r["producer"],ticket=r["ticket"],global_id=gid,source=events["fixed"]["source"],
                           before_first_ns=first-admit,admit_to_fixed_ns=select-admit,fixed_to_eligible_ns=eligible-select,
                           eligible_to_queue_ns=queue-eligible,queue_to_dispatch_ns=dispatch-queue,dispatch_to_first_ns=first-dispatch,
                           other_native_overlap_before_first_ns=overlap,other_native_overlap_after_permission_before_first_ns=coverage(model,first,other),
                           extra_payload_ns=extra,extra_permission_ns=max(0,model-byte),
                           after_permission_before_first_ns=after_first,own_native_after_permission_ns=active,
                           remaining_payload_wait_ns=residual,own_native_union_ns=coverage(first,byte,owned)))
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("matrix",type=Path)
    parser.add_argument("output",type=Path)
    args=parser.parse_args()
    args.output.mkdir(parents=True,exist_ok=False)
    summary={}
    if args.matrix.is_file():
        samples=json.loads(args.matrix.read_bytes())["samples"]
        folders=[Path(s["raw"]).resolve(strict=True) for s in samples]
        if any(f.name!=s["id"] for f,s in zip(folders,samples)) or len(set(folders))!=len(samples):
            raise ValueError("input index contains duplicate or inconsistent identities")
    else:
        folders=sorted(p for p in args.matrix.iterdir() if (p/"metrics.tsv").exists())
    for folder in folders:
        data=analyze(folder)
        with (args.output/(folder.name+".tsv")).open("x",newline="",encoding="utf-8") as stream:
            writer=csv.DictWriter(stream,fieldnames=data[0],delimiter="\t");writer.writeheader();writer.writerows(data)
        summary[folder.name]={k:mean(r[k] for r in data) for k in data[0] if k.endswith("_ns")}
    if not summary: raise ValueError("no measured processes")
    with (args.output/"means.json").open("x",encoding="utf-8") as stream: json.dump(summary,stream,indent=2)


if __name__=="__main__": main()
