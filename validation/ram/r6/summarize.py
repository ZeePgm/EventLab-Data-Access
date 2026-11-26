"""Report per-process Host times and distinct physical and staging byte counts."""
from collections import defaultdict
import json
from pathlib import Path
import statistics
import sys


def read(file): return json.loads(file.read_bytes())


def summarize(host,chain):
    records={}
    for medium in ("ram","ssd"):
        for row in read(host/("analyze-"+medium+".log")):
            records[row["case"]]=dict(host_service_ns=row["end_to_end_ns"],
                  medium_bytes=row["medium_bytes"],medium_calls=row["medium_calls"],
                  staging_in_bytes=row["host_staging_copy_in_bytes"],staging_out_bytes=row["host_staging_return_bytes"],
                  host_partition=row["partition"],memory=row["memory"],inflight=row["in_flight_peaks"])
    for case,row in read(chain)["samples"].items():
        records[case]=dict(host_service_ns=row["host_wall_ns"],medium_bytes=row["medium_bytes"],
             medium_calls=row["medium_calls"],staging_in_bytes=row["stage_copy_bytes"]["capture"],
             staging_out_bytes=row["stage_copy_bytes"]["return"],gpu_consume_bytes=row["device_consume_bytes"],
             allocation=row["allocations"],os=row["os"],inflight=row["peaks"],host_intervals=row["host_intervals"],
             model_interval_ps=row["model_request_union_ps"],gpu_interval_ns=row["gpu_request_union_ns"])
    groups=defaultdict(list)
    for case,row in records.items():
        medium,workload,iteration=case.split("-",1)[0],case.rsplit("-",1)[0].split("-",1)[1],int(case.rsplit("-",1)[1])
        if medium not in ("ram","ssd") or workload not in ("W-PAGE","W-BULK","W-CHAIN") or iteration not in (1,2,3):
            raise ValueError("unexpected process label "+case)
        groups[medium+" "+workload].append(row)
    if len(records)!=18 or len(groups)!=6 or any(len(samples)!=3 for samples in groups.values()):
        raise ValueError("requires all 18 independent process samples")
    summary={}
    for label,samples in groups.items():
        times=[r["host_service_ns"]/1e6 for r in samples]
        summary[label]=dict(host_ms=times,median_host_ms=statistics.median(times),min_host_ms=min(times),max_host_ms=max(times),
                            sample_count=3,physical_bytes_per_sample=[r["medium_bytes"] for r in samples])
    return dict(samples=records,distributions=summary,
          endpoints={"W-PAGE/W-BULK":"Host service start through request-drain; registration included",
          "W-CHAIN":"Host launch to runtime idle; registration and device result download outside the interval"})


if __name__=="__main__":
    host,chain,output=map(Path,sys.argv[1:])
    summary=summarize(host,chain)
    with output.open("x",encoding="utf-8") as stream: json.dump(summary,stream,indent=2)
    for name,item in sorted(summary["distributions"].items()):
        print(f"{name}: {item['median_host_ms']:.3f} ms [{item['min_host_ms']:.3f}, {item['max_host_ms']:.3f}]")
