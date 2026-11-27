"""Independent audit of dependent GPU read samples. Never starts a GPU workload."""
import argparse
import copy
import csv
import hashlib
import json
import math
from collections import Counter, defaultdict
from pathlib import Path
import statistics
import struct
import subprocess
import sys
import xml.etree.ElementTree as ET


SOURCE = Path(__file__).resolve()
REPO = SOURCE.parents[2]
BASE_IMAGE = "425bf4b82b78d139e6efb3cc852b245d3948c0505bb60c2ef9106599f2bf6009"
R6_MANIFEST = "71826919f79dd7e69f50e555ba9f514deb7c760cdb49cc229413054ebb7981be"
GPU = "1db35d10e07d84ba36469c7be020f183"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def load(path):
    return json.loads(path.read_bytes())


def lines(path):
    return [json.loads(x) for x in path.read_bytes().splitlines()]


def tsv(path):
    def number(v):
        return int(v) if v.lstrip("-").isdigit() else v
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader=csv.DictReader(stream,delimiter="\t")
        result=[]
        for row in reader:
            if path.name=="lifetime.tsv" and all(k==v for k,v in row.items()):
                continue
            result.append({k:number(v) for k,v in row.items()})
        return result


def unique(rows, *fields):
    result = {tuple(r[f] for f in fields):r for r in rows}
    require(len(result) == len(rows), "duplicate identity " + repr(fields))
    return result


def between(*values):
    require(list(values) == sorted(values), "reversed same-clock observations " + str(values))


def same_model(sample, replay, expected):
    admissions = tsv(sample/"admitted.tsv")
    bindings = tsv(sample/"model-bindings.tsv")
    endings = tsv(sample/"model-finished.tsv")
    require(bindings == tsv(replay/"model-bindings.tsv"), "replay registration differs")
    require(endings == tsv(replay/"model-finished.tsv"), "replay finish differs")
    require(len(admissions) == len(bindings) == len(endings) == expected, "model row coverage")
    end = unique(endings, "global_id")
    globals_ = unique(bindings, "stream_id", "admitted_ps")
    replay_parents = unique(tsv(replay/"parents.tsv"), "producer", "ticket")
    require(len(replay_parents) == expected, "replay parent count")
    events = lines(replay/"model-events.jsonl")
    require([e["sequence"] for e in events] == list(range(1,len(events)+1)), "model event sequence")
    defined, received, finished = [unique([r for r in events if r["type"] == key], "id") for key in
                                   ("GlobalDefined", "InputRegistered", "GlobalFinished")]
    work = defaultdict(list)
    for e in events:
        if e["type"] == "WorkDefined":
            work[e["parent"]].append(e["local_byte"])
    served=unique([e for e in events if e["type"]=="ReadServed"],"id")
    selected=unique([r for r in tsv(sample/"backing.bin.read.tsv") if r["event"]=="fixed"],"command")
    require(set(served)==set(selected) and len(selected)==expected,"model selected read command coverage")
    for command,choice in selected.items():
        event=served[command]
        require((event["at"],event["kind"])==(choice["tick"],{"cache":0,"nand":1}[choice["source"]]),
                "offline and live model source/tick differs")
    require(len(defined) == len(received) == len(finished) == 8+expected, "model event global coverage")
    for init_id in range(1,9):
        item = defined[(init_id,)]
        require(item["op"] == 1 and item["bytes"] == 4096 and finished[(init_id,)]["success"], "model initialization")
    live_globals = set()
    for a in admissions:
        reg = globals_[(a["producer"]+1,a["admitted_ps"])]
        gid = (reg["global_id"],)
        e = end[gid]
        live_globals.add(gid)
        p = replay_parents[(a["producer"],a["ticket"])]
        require((reg["logical"],reg["bytes"],e["success"]) == (a["logical"],64,1), "model address/success")
        require((p["dispatch"],p["begin_ps"],p["end_ps"],p["sectors"],p["status"]) ==
                (a["dispatch"],a["admitted_ps"],e["end_ps"],1,0), "replay route or terminal")
        require((defined[gid]["op"],defined[gid]["bytes"],defined[gid]["release"],received[gid]["registered"],
                 finished[gid]["at"],finished[gid]["success"],work[gid[0]]) ==
                (0,64,a["admitted_ps"],a["admitted_ps"],e["end_ps"],True,[a["logical"]]), "offline model global content")
    require(live_globals == set(end), "model identity set")
    return {"requests":expected,"source_decisions":len(served),"model_event_count":len(events),
            "projection_files":["model-bindings.tsv","model-finished.tsv","backing.bin.read.tsv/fixed"],
            "onsite_full_core_events":(sample/"model-events.jsonl").exists(),"replay":str(replay),
            "offline_sha256":{p.name:sha(p) for p in sorted(replay.iterdir()) if p.is_file()}}


def historical(root):
    r6 = root.parent/"ram-plan/r6"
    manifest = r6.parent/"manifests/r6.json"
    require(sha(manifest) == R6_MANIFEST, "R6 sealed manifest")
    inventory = {r["path"]:r for r in load(manifest)["files"]}
    def original(p):
        entry = inventory[p.relative_to(r6).as_posix()]
        require(entry["sha256"] == sha(p) and entry["bytes"] == p.stat().st_size, "sealed R6 payload " + str(p))
    matrix = r6/"ssd/chain-001"
    original(matrix/"commands.jsonl")
    commands = lines(matrix/"commands.jsonl")
    replay = root/"historical-replay-001"
    receipts = lines(replay/"commands.jsonl")
    require(len(commands) == len(receipts) == 6, "R6 six fresh offline replays")
    exe = r6/"build/hbflab_dependent_replay.exe"
    original(exe)
    samples = {}
    for hardware,cpu in zip(commands,receipts,strict=True):
        name = hardware["id"]
        p = matrix/name
        dest = replay/name
        require(cpu["argv"] == list(map(str,(exe,"--registered",p,dest))) and not cpu["timeout"] and
                cpu["exit_code"] == 0 and cpu["pid"] > 0 and cpu["original_gpu_pid"] == hardware["pid"] and
                cpu["end_qpc_ns"] > cpu["start_qpc_ns"] and cpu["log_sha256"] == sha(replay/(name+".log")), "R6 replay process")
        for n in ("metrics.tsv","admitted.tsv","model-finished.tsv","model-bindings.tsv","publication.tsv","backing.bin.read.tsv"):
            original(p/n)
        result = same_model(p,dest,128)
        require(not result["onsite_full_core_events"], "R6 measurement mode")
        samples[name] = {**result,"gpu_pid":hardware["pid"],"offline_pid":cpu["pid"],"argv":cpu["argv"]}
    return {"samples":samples,"executable_sha256":sha(exe),"sealed_r6_manifest_sha256":R6_MANIFEST,
            "original_records":6,"total_model_reads":sum(v["requests"] for v in samples.values()),
            "offline_command_log_sha256":sha(replay/"commands.jsonl")}


def group_by(data, field):
    groups = defaultdict(list)
    for r in data:
        groups[r[field]].append(r)
    return groups


def union(intervals):
    points = []
    for a,b in intervals:
        between(a,b)
        if a != b:
            points.extend(((a,1),(b,-1)))
    active = total = peak = 0
    prior = 0
    for t,change in sorted(points):
        if active:
            total += t-prior
        active += change
        prior = t
        peak = max(active,peak)
    require(active==0,"interval closure")
    return total,peak


def covered(intervals,left,right):
    return union([(max(left,a),min(right,b)) for a,b in intervals if max(left,a)<min(right,b)])[0]


def old_waits(raw):
    jobs=group_by(tsv(raw/"backing.bin.io.tsv"),"job")
    parents=group_by(tsv(raw/"backing.bin.read.tsv"),"parent")
    physical={}
    windows={}
    for parent,events in parents.items():
        live={s:x for (s,),x in unique(events,"event").items()}
        own=[]
        for name in ("source-read","cache-write"):
            if name in live:
                source=live[name]
                rows=jobs[source["job"]]
                native={s:x for (s,),x in unique(rows,"event").items()}
                submit=native["submit"]
                done=native["complete"]
                require(submit["extent"]==done["extent"]==source["extent"] and
                        submit["generation"]==done["generation"]==source["allocation_generation"] and
                        done["status"]=="Ok" and done["actual_bytes"]==done["expected_bytes"],"historical source binding")
                own.append((submit["wall_ns"],done["wall_ns"]))
        physical[parent]=own
        windows[parent]=(live["model-finished"]["wall_ns"],live["external-ready"]["wall_ns"])
    result=[]
    for parent,(model,ready) in windows.items():
        cut=min(ready,min(start for start,end in physical[parent]))
        other=[t for owner,intervals in physical.items() if owner!=parent for t in intervals]
        result.append((ready-model,max(0,cut-model),covered(other,model,cut)))
    mean=[statistics.mean(c) for c in zip(*result)]
    return [v/1e6 for v in mean],100*mean[2]/mean[1] if mean[1] else None


def read_observations(path):
    return {k:tsv(path/(k+".tsv")) for k in ("metrics","admitted","gpu-steps","gpu-consume","results","publication",
            "grants","reclaim","worker","copy-and-eligibility","lifetime","model-bindings","model-finished",
            "backing.bin.read","backing.bin.io","memory","buffer-classes")}


def inspect_sample(observed, cohort, fixture):
    name = cohort["id"]
    chains = cohort["chains"]
    count = chains*8
    [m] = observed["metrics"]
    require(m["gpu_uuid"] == GPU and (m["chains"],m["steps"],m["delay_us"],m["init_programs"],m["time_scale"],
            m["result_slots"],m["producer_slots"],m["native_lanes"],m["sense_ps"],m["program_ps"],m["erase_ps"],
            m["cache_access_ps"],m["read_window_ps"]) == (chains,8,0,8,1,16,16,9,100000,500000,1000000,100,10000),
            "sample hardware and model parameters "+name)
    require((m["submitted"],m["completed"],m["result_acks"],m["fence_reclaims"],m["active_results"]) ==
            (count,count,count,0,0), "sample terminal coverage")
    start,stop = m["kernel_wall_start_ns"],m["kernel_wall_end_ns"]
    require(m["kernel_wall_ns"] == stop-start > 0,"Host service window")
    require(all(r["clock_domain"]=="gpu_ns" for r in observed["gpu-consume"]) and
            all(r["clock_domain"]=="steady_ns" for f in ("grants","reclaim","publication","worker","copy-and-eligibility")
                for r in observed[f]), "clock domain changed")
    adm,pub,grant,ack = [unique(observed[x],"producer","ticket") for x in ("admitted","publication","grants","reclaim")]
    dev,device_times = [unique(observed[x],"chain","step") for x in ("gpu-steps","gpu-consume")]
    ends = unique(observed["results"],"chain")
    bindings = unique(observed["model-bindings"],"stream_id","admitted_ps")
    terminals = unique(observed["model-finished"],"global_id")
    ready = unique([r for r in observed["copy-and-eligibility"] if r["event"]=="source-eligible"],"identity")
    require(set(adm)==set(pub)==set(ack)==set(grant) and len(adm)==count and len(ends)==chains and
            len(dev)==len(device_times)==len(bindings)==len(terminals)==len(ready)==count,"sample missing or duplicated rows")
    resident = leased = peak_scratch = 0
    for row in observed["copy-and-eligibility"]:
        if row["event"]=="allocate-read-scratch":
            resident+=row["bytes"]
            peak_scratch=max(peak_scratch,resident)
            leased+=1
        elif row["event"]=="release-read-scratch":
            resident-=row["bytes"]
            require(resident>=0,"scratch release before acquire")
    require(resident==0 and leased>0,"scratch lifetime")
    require([r["phase"] for r in observed["lifetime"]]==["before-kernel","after-drain","after-unregister","after-close"],
            "unique lifetime data rows in order")
    resources = {r["phase"]:r for r in observed["lifetime"]}
    before, drain, unregister, closed = [resources[s] for s in ("before-kernel","after-drain","after-unregister","after-close")]
    between(before["wall_ns"],start,stop,drain["wall_ns"],unregister["wall_ns"],closed["wall_ns"])
    for row in (drain,unregister,closed):
        require(all(row[k]==0 for k in ("jobs","buffers","working","outstanding")),"live service resources")
    require(unregister["extents"]==closed["extents"]==0 and drain["working_allocations"]-before["working_allocations"]==leased
            and drain["working_requests"]-before["working_requests"]>=leased,"physical/store close leases")
    if cohort["backend"]=="host-ram":
        require(all(closed[k]==0 for k in ("ram_registered_bytes","ram_backing_bytes","ram_valid_bytes","ram_staging_bytes")),
                "RAM backing still live")
    traces = group_by(observed["backing.bin.read"],"parent")
    workers = group_by(observed["worker"],"job")
    media = group_by(observed["backing.bin.io"],"job")
    action_spans, held = {},[]
    requests = {}
    sources = Counter()
    volume_bytes = 0
    for c in range(chains):
        idx = c
        acc = 2166136261^c
        prev = ends[c,]["started_ns"]
        for step in range(8):
            key = (c,step+1)
            a,p,g,r = [table[key] for table in (adm,pub,grant,ack)]
            h = device_times[c,step]
            obs = dev[c,step]
            next_idx,val = struct.unpack_from("<II",fixture,idx*64)
            acc = ((acc^val)*16777619+next_idx) & 0xffffffff
            require((obs["index"],obs["next"],obs["value"],obs["acc"]) == (idx,next_idx,val,acc) and
                    (a["logical"],a["bytes"]) == (64*idx,8), "actual GPU register, intermediate accumulator or next admission")
            between(prev,h["wanted_ns"],h["granted_ns"],h["arrival_ns"],h["seen_ns"],h["resumed_ns"],
                    h["consumed_ns"],ends[c,]["finished_ns"])
            prev = h["consumed_ns"]
            id_fields=("slot","generation")
            require(all(tuple(row[k] for k in id_fields)==tuple(a[k] for k in id_fields) for row in (g,p,r))
                    and a["launch"]==g["launch"]==r["launch"] and p["dispatch"]==a["dispatch"] and
                    (p["bytes"],r["bytes"],h["bytes"],r["fence"])==(8,8,8,0),"returned slot/ACK generation")
            binding=bindings[c+1,a["admitted_ps"]]
            gid=binding["global_id"]
            trace={event:x for (event,),x in unique(traces[gid],"event").items()}
            fixed=trace["fixed"]
            source=fixed["source"]
            require(source in ("nand","cache") and binding["logical"]==64*idx and binding["bytes"]==64,"source/model range")
            physical_read=trace["source-read"]
            for component in ("generation","epoch","operation","cache_slot","cache_generation","region","extent",
                              "allocation_generation","file_offset","nand_program","channel","die","bank","block","page","page_offset"):
                if fixed[component]!="":
                    require(fixed[component]==physical_read[component],"source version or physical binding "+component)
            require(fixed["page_offset"]==64*idx%4096,"returned fragment page offset")
            is_nand=source=="nand"
            require(("cache-write" in trace)==is_nand,"Cache fill ownership")
            sources[source]+=1
            parents_jobs=[]
            for event in ("source-read","cache-write") if is_nand else ("source-read",):
                read=trace[event]
                j=read["job"]
                require(j not in action_spans and read["source"]==source,"duplicate job or wrong fixed source")
                native=media[j]
                require([x["event"] for x in native]==["submit","complete","terminal"],"native terminal missing")
                fr=native[0]
                kind="write" if event=="cache-write" else "read"
                region="Nand" if is_nand and kind=="read" else "Cache"
                size=4096 if (is_nand or cohort["backend"]=="physical-ssd") else 64
                for row in native:
                    require((row["extent"],row["generation"],row["region"],row["action"],row["expected_bytes"],
                            row["status"],row["system_error"],row["job_slot"],row["session"]) ==
                            (read["extent"],read["allocation_generation"],region,kind,size,"Ok",0,fr["job_slot"],fr["session"]),
                            "medium action binding/source/extent/bytes")
                require([x["actual_bytes"] for x in native]==[0,size,size],"medium actual byte count")
                owner={ev:x for (ev,),x in unique(workers[j],"event").items()}
                require(all((x["session"],x["job_slot"])==(fr["session"],fr["job_slot"]) for x in owner.values()),"worker job identity")
                q,d,b,e,published,taken=[owner[ev]["wall_ns"] for ev in
                                         ("queued","dispatched",kind+"-begin",kind+"-end","published","consumed")]
                between(start,q,d,fr["wall_ns"],b,e,native[1]["wall_ns"],native[2]["wall_ns"],published,taken,stop)
                action_spans[j]=(b,e)
                parents_jobs.append((q,d,b,e,taken))
                volume_bytes+=size
            first,last=parents_jobs[0],parents_jobs[-1]
            if len(parents_jobs)==2:
                between(first[4],last[0])
            a0,selection,elig=p["admitted_wall_ns"],fixed["wall_ns"],ready[gid,]["wall_ns"]
            bytes_done,permit,join=[trace[ev]["wall_ns"] for ev in ("bytes-complete","model-finished","delivery-ready")]
            publo,pubhi=p["published_wall_ns"],p["release_upper_ns"]
            acktime=r["wall_ns"]
            between(start,g["wall_ns"],a0,selection,elig,*first[:3],last[3],last[4],bytes_done,join,
                    p["ready_wall_ns"],publo,pubhi,acktime,stop)
            between(a0,permit,join)
            finish=terminals[gid,]
            require(finish["success"]==1 and trace["model-finished"]["tick"]==finish["end_ps"],"model clock or terminal")
            native_sum=sum(x[3]-x[2] for x in parents_jobs)
            held.append((a0,publo))
            requests[name,c,step]={
                "global_id":gid,"logical_byte":idx*64,"gpu_index":idx,"gpu_next":next_idx,"gpu_value":val,"gpu_acc":acc,
                "source":source,"source_job":trace["source-read"]["job"],"source_extent":trace["source-read"]["extent"],
                "source_allocation_generation":physical_read["allocation_generation"],"source_generation":fixed["generation"],
                "epoch":fixed["epoch"],"cache_slot":fixed["cache_slot"],"cache_generation":fixed["cache_generation"],
                "nand_program":fixed["nand_program"],"physical_channel":fixed["channel"],"die":fixed["die"],"bank":fixed["bank"],
                "physical_block":fixed["block"],"physical_page":fixed["page"],"page_offset":fixed["page_offset"],
                "host_admit_to_ack_ns":acktime-a0,"admit_to_first_action_ns":first[2]-a0,"actual_service_sum_ns":native_sum,
                "grant_to_admit_ns":a0-g["wall_ns"],"admit_to_selection_ns":selection-a0,
                "selection_to_observed_eligibility_ns":elig-selection,"eligible_to_queue_ns":first[0]-elig,
                "first_queue_ns":first[1]-first[0],"first_dispatch_to_action_ns":first[2]-first[1],
                "eligible_to_first_action_ns":first[2]-elig,"first_action_service_ns":first[3]-first[2],
                "between_actual_actions_ns":last[3]-first[2]-native_sum,"last_action_to_bytes_ns":bytes_done-last[3],
                "bytes_after_admission_ns":bytes_done-a0,"model_permission_after_admission_ns":permit-a0,
                "payload_extra_wait_ns":max(0,bytes_done-permit),"permission_extra_wait_ns":max(0,permit-bytes_done),
                "both_to_join_ns":join-max(permit,bytes_done),"join_to_backend_ready_ns":p["ready_wall_ns"]-join,
                "ready_to_publish_ns":publo-p["ready_wall_ns"],"join_to_publish_ns":publo-join,
                "publish_bracket_ns":pubhi-publo,"publish_to_ack_ns":acktime-publo,"host_admit_to_publish_ns":publo-a0,
                "gpu_wanted_to_grant_ns":h["granted_ns"]-h["wanted_ns"],"gpu_grant_to_arrival_ns":h["arrival_ns"]-h["granted_ns"],
                "gpu_wanted_to_seen_ns":h["seen_ns"]-h["wanted_ns"],"gpu_wanted_to_consume_ns":h["consumed_ns"]-h["wanted_ns"],
                "gpu_arrival_to_seen_ns":h["seen_ns"]-h["arrival_ns"],"gpu_seen_to_resume_ns":h["resumed_ns"]-h["seen_ns"],
                "gpu_seen_to_consume_ns":h["consumed_ns"]-h["seen_ns"],"model_request_ps":finish["end_ps"]-a["admitted_ps"]}
            idx=next_idx
        require((ends[c,]["record"],ends[c,]["acc"])==(idx,acc),"GPU final walk")
    measured={r["job"] for r in observed["worker"] if r["event"]=="queued" and start<=r["wall_ns"]<=stop}
    require(measured==action_spans.keys(),"unassigned measured physical action")
    require((sources["nand"],sources["cache"])==(m["physical_nand_reads"],m["physical_cache_reads"]),"source counters")
    gpu_elapsed=max(x["finished_ns"] for x in ends.values())-min(x["started_ns"] for x in ends.values())
    service,concurrent=union(action_spans.values())
    require(concurrent<=1 and gpu_elapsed>0,"native worker count or GPU makespan")
    process={"requests":count,"logical_bytes":count*8,"host_launch_to_live_idle_ns":stop-start,
             "gpu_first_chain_start_to_last_finish_ns":gpu_elapsed,"host_reqs_per_s":count*1e9/(stop-start),
             "gpu_reqs_per_s":count*1e9/gpu_elapsed,"physical_action_count":len(action_spans),
             "physical_action_bytes":volume_bytes,"physical_service_union_ns":service,"request_peak":union(held)[1],
             "working_request_attempts":drain["working_requests"]-before["working_requests"],
             "working_leases":leased,"underlying_working_allocations":drain["working_allocations"]-before["working_allocations"],
             "scratch_peak_bytes":peak_scratch}
    return process,requests,dict(sources)


def close_number(one,two):
    return math.isclose(float(one),float(two),abs_tol=1e-6,rel_tol=1e-12)


def check_summary(folder, processes, requests, schedule):
    exported=unique(tsv(folder/"requests.tsv"),"id","chain","step")
    require(set(exported)==set(requests),"request table cohort")
    for key,values in requests.items():
        for field,observed in values.items():
            require(exported[key][field]==observed, "request export "+str(key)+" "+field)
    by_process=unique(tsv(folder/"process-values.tsv"),"id")
    require({k[0] for k in by_process}==set(processes),"process table cohort")
    for name,expected in processes.items():
        for metric,value in expected.items():
            require(close_number(by_process[name,][metric],value),"process export "+name+" "+metric)
    def fields(values):
        v=sorted(values)
        return dict(count=len(v),mean=statistics.mean(v),median=statistics.median(v),min=v[0],max=v[-1],
                    p90=v[math.ceil(len(v)*.90)-1],p95=v[math.ceil(len(v)*.95)-1],p99=v[math.ceil(len(v)*.99)-1],
                    positive=sum(x>0 for x in v))
    metrics=[k for k in next(iter(requests.values())) if k.endswith("_ns") or k=="model_request_ps"]
    cohorts={(s["backend"],s["chains"]) for s in schedule}
    process_dist=unique(tsv(folder/"process-request-distributions.tsv"),"id","metric")
    group_dist=unique(tsv(folder/"group-request-distributions.tsv"),"backend","chains","metric")
    source_dist=unique(tsv(folder/"source-distributions.tsv"),"backend","chains","source","metric")
    group_stats=unique(tsv(folder/"group-process-values.tsv"),"backend","chains","metric")
    diff=unique(tsv(folder/"descriptive-differences.tsv"),"from_backend","from_chains","to_backend","to_chains","metric")
    def check_fields(row,values):
        require(all(close_number(row[k],val) for k,val in fields(values).items()),"request distribution "+str(row))
    observed_groups={}
    for medium,chains in sorted(cohorts):
        names=[s["id"] for s in schedule if (s["backend"],s["chains"])==(medium,chains)]
        selected={name:[r for (tag,_,_),r in requests.items() if tag==name] for name in names}
        require(len(names)==3 and all(len(v)==8*chains for v in selected.values()),"independent process unit")
        joint=[r for v in selected.values() for r in v]
        group_key=(medium,chains)
        for metric in metrics:
            for name,within in selected.items():
                check_fields(process_dist[name,metric],[r[metric] for r in within])
            check_fields(group_dist[*group_key,metric],[r[metric] for r in joint])
            for src,values in group_by(joint,"source").items():
                check_fields(source_dist[*group_key,src,metric],[r[metric] for r in values])
        per_run={m:[processes[n][m] for n in names] for m in processes[names[0]]}
        for m in metrics:
            per_run["mean_"+m]=[statistics.mean(r[m] for r in selected[n]) for n in names]
        for m,values in per_run.items():
            row=group_stats[*group_key,m]
            require(all(close_number(a,b) for a,b in zip(row["process_values"].split(","),values,strict=True)) and
                    all(close_number(row[k],v) for k,v in fields(values).items() if k in ("mean","median","min","max")),
                    "group includes wrong process, statistic or weighting: "+m)
            observed_groups[*group_key,m]=(statistics.mean(values),statistics.median(values))
    required=[(("physical-ssd",n),("host-ram",n)) for n in (1,16)]
    required += [((b,1),(b,16)) for b in ("physical-ssd","host-ram")]
    verified_diffs=0
    for left,right in required:
        for lb,n,m in observed_groups:
            if (lb,n)==left:
                a=observed_groups[*left,m]
                b=observed_groups[*right,m]
                d=diff[*left,*right,m]
                require(close_number(d["unpaired_mean_difference"],b[0]-a[0]) and
                        close_number(d["unpaired_median_difference"],b[1]-a[1]),"unpaired contrast "+m)
                verified_diffs+=1
    return {"samples":len(processes),"groups":len(cohorts),"regenerated_requests":len(requests),
            "within_process_and_pooled_metrics":len(metrics),"independent_unpaired_contrasts":verified_diffs,
            "tables":{p.name:sha(p) for p in folder.glob("*.tsv")}}


def check_schedule(rows,schedule):
    keys=("id","backend","chains","rep","steps","order")
    require(len(rows)==len(schedule)==12 and
            [tuple(r[k] for k in keys) for r in rows]==[tuple(r[k] for k in keys) for r in schedule],
            "frozen series identity/order")
    require(Counter((r["backend"],r["chains"]) for r in rows)==Counter({(b,n):3 for b in
            ("physical-ssd","host-ram") for n in (1,16)}), "independent design cells")
    require(len({r["id"] for r in rows})==len({Path(r["raw"]).resolve() for r in rows})==
            len({Path(r["replay"]).resolve() for r in rows})==12,"copied process identity")


def controls(cohort,fixture,raw,schedule,index):
    mutations={
        "missing actual GPU value file":lambda x:x.pop("gpu-steps"),
        "wrong GPU step value":lambda x:x["gpu-steps"][0].update(value=-1),
        "wrong intermediate accumulator":lambda x:x["gpu-steps"][1].update(acc=-1),
        "offered next address unchanged after data dependency":lambda x:x["admitted"][0].update(logical=-1),
        "duplicated request ticket":lambda x:x["admitted"].append(x["admitted"][0]),
        "wrong GPU clock domain":lambda x:x["gpu-consume"][0].update(clock_domain="steady_ns"),
        "false arrival ordering":lambda x:x["gpu-consume"][0].update(consumed_ns=0),
        "premature ACK or wrong reuse generation":lambda x:x["reclaim"][0].update(generation=-1),
        "missing media terminal":lambda x:x["backing.bin.io"].remove(next(r for r in x["backing.bin.io"]
            if r["event"]=="terminal" and r["job"]==next(s["job"] for s in x["backing.bin.read"] if s["event"]=="source-read"))),
        "changed extent binding":lambda x:next(r for r in x["backing.bin.read"] if r["event"]=="source-read").update(allocation_generation=-1),
        "changed payload/permission ordering":lambda x:next(r for r in x["backing.bin.read"] if r["event"]=="delivery-ready").update(wall_ns=0),
        "changed model permit Tick":lambda x:x["model-finished"][0].update(end_ps=0),
        "open resources at close":lambda x:next(r for r in x["lifetime"] if r["phase"]=="after-close").update(outstanding=1),
    }
    rejected={}
    def rejection(label,call):
        try:
            call()
        except (KeyError,ValueError,FileNotFoundError) as err:
            rejected[label]=str(err)
        else:
            raise ValueError("failed to reject "+label)
    for label,mutate in mutations.items():
        trial=copy.deepcopy(raw)
        mutate(trial)
        rejection(label,lambda:inspect_sample(trial,cohort,fixture))
    repeated=copy.deepcopy(index)
    repeated[-1]["raw"]=repeated[0]["raw"]
    rejection("historical or copied process counted again",lambda:check_schedule(repeated,schedule))
    rejection("missing independent process",lambda:check_schedule(index[:-1],schedule))
    rejection("copied replay from other medium",lambda:same_model(Path(index[0]["raw"]),Path(index[2]["replay"]),8))
    return rejected


def preaction(folder, matrices):
    means=load(folder/"means.json")
    require(set(means)=={n for n,_ in matrices},"pre-action cohorts")
    total=0
    for name,raw in matrices:
        work=group_by(tsv(raw/"worker.tsv"),"job")
        lifecycle=group_by(tsv(raw/"backing.bin.read.tsv"),"parent")
        admissions=unique(tsv(raw/"admitted.tsv"),"dispatch")
        mapped=unique(tsv(raw/"model-bindings.tsv"),"stream_id","admitted_ps")
        labels=unique(tsv(raw/"publication.tsv"),"dispatch")
        elig=unique([r for r in tsv(raw/"copy-and-eligibility.tsv") if r["event"]=="source-eligible"],"identity")
        check=unique(tsv(folder/(name+".tsv")),"dispatch")
        require(set(check)==set(admissions),"pre-action cases")
        spans={}
        for gid,evs in lifecycle.items():
            for row in evs:
                ev=row["event"]
                if ev in ("source-read","cache-write"):
                    job=row["job"]
                    events=unique(work[job],"event")
                    verb="read" if ev=="source-read" else "write"
                    spans[job]=(gid,events[verb+"-begin",]["wall_ns"],events[verb+"-end",]["wall_ns"],
                                events["queued",]["wall_ns"],events["dispatched",]["wall_ns"])
        refreshed=defaultdict(list)
        for dispatch,row in admissions.items():
            gid=mapped[row["producer"]+1,row["admitted_ps"]]["global_id"]
            events=unique(lifecycle[gid],"event")
            own=[(a,b) for g,a,b,_,_ in spans.values() if g==gid]
            other=[(a,b) for g,a,b,_,_ in spans.values() if g!=gid]
            _,first,_,queued,dispatched=spans[events["source-read",]["job"]]
            admit=labels[dispatch]["admitted_wall_ns"]
            fixed=events["fixed",]["wall_ns"]
            eligible=elig[gid,]["wall_ns"]
            model=events["model-finished",]["wall_ns"]
            last=events["bytes-complete",]["wall_ns"]
            paid=max(0,last-model)
            prefix=max(0,first-model)
            active=covered(own,max(model,first),last)
            components=dict(before_first_ns=first-admit,admit_to_fixed_ns=fixed-admit,fixed_to_eligible_ns=eligible-fixed,
                            eligible_to_queue_ns=queued-eligible,queue_to_dispatch_ns=dispatched-queued,dispatch_to_first_ns=first-dispatched,
                            other_native_overlap_before_first_ns=covered(other,admit,first),
                            other_native_overlap_after_permission_before_first_ns=covered(other,model,first),
                            extra_payload_ns=paid,extra_permission_ns=max(0,model-last),after_permission_before_first_ns=prefix,
                            own_native_after_permission_ns=active,remaining_payload_wait_ns=paid-prefix-active,
                            own_native_union_ns=covered(own,first,last))
            require(all(v>=0 for v in components.values()) and all(check[dispatch][k]==v for k,v in components.items()),
                    "pre-action overlap/residual "+name+str(dispatch))
            for k,v in components.items():
                refreshed[k].append(v)
            total+=1
        require(set(means[name])==set(refreshed) and all(close_number(means[name][k],statistics.mean(v)) for k,v in refreshed.items()),
                "pre-action aggregation "+name)
    return {"parents":total,"means_sha256":sha(folder/"means.json"),"per_process_tables":{name:sha(folder/(name+".tsv")) for name,_ in matrices}}


def git(*args):
    return subprocess.check_output(["git","-C",str(REPO),*args])


def regression(root, names):
    p=root/"runs/ctest-001"
    [receipt]=lines(root/"regression-guard-001/commands.jsonl")
    require(not receipt["reason"] and not receipt["exit_code"] and receipt["end_qpc_ns"]>receipt["start_qpc_ns"],"CTest launcher")
    actual=load(p/"ctest.json")
    require(actual["pid"]>0 and actual["exit_code"]==0 and
            actual["sha256"]==sha(p/actual["log"]) and "--tests-from-file" in actual["argv"],"CTest run identity")
    required=(p/"required.txt").read_text(encoding="utf-8-sig").splitlines()
    actual_tests=ET.parse(p/"results.xml").getroot().findall(".//testcase")
    require(sorted(required)==sorted(names)==sorted(x.attrib["name"] for x in actual_tests) and
            len(names)==len(set(names)) and all(x.attrib["status"]=="run" and
            not any(x.find(k) is not None for k in ("failure","error","skipped")) for x in actual_tests),"named regression coverage")
    found=load(p/"discover.log")["tests"]
    require(set(required)<={r["name"] for r in found},"CTest discovery")
    return {"registered":len(found),"named_executed":len(actual_tests),"pid":actual["pid"],"junit_sha256":sha(p/"results.xml")}


def provenance(root,protocol):
    binding=load(root/"source-build.json")
    source=binding["revision"]
    suite=Path(binding["real_build"])
    require(suite==root/"runs/build-suite-001" and git("rev-parse",source+"^{tree}").decode().strip()==binding["tree"],
            "candidate source/build mismatch")
    probe=load(suite/"source.json")
    immutable={Path(path).as_posix():h for path,h in load(suite/"products.json").items()}
    for name,expected in binding["binaries"].items():
        require(immutable[name]==expected==sha(root/"build"/name),"product digest "+name)
    for kind in ("headers-001","graph-001"):
        path=root/"runs"/kind
        cmd=load(path/"command.json")
        require(cmd["exit_code"]==0 and cmd["pid"]>0 and sha(path/cmd["log"])==cmd["sha256"],"Ninja provenance "+kind)
    deps=(root/"runs/headers-001/command.log").read_text(encoding="utf-8",errors="replace").replace("\\","/").lower()
    topic="cmakefiles/hbflab_gpu_dependent_access.dir/"
    dependency_section=deps[deps.index(topic):].split("\n\n")[0]
    require(all(t in dependency_section for t in ("workload.cu.obj", "(valid)", "eventlab-ssd-access/experiments/ram_gpu/chain_profile.hpp",
                "eventlab-ssd-access/include/hbf_eventlab/data/byte_store.hpp")),"Ninja observed headers in CUDA object")
    graph=(root/"runs/graph-001/command.log").read_text(encoding="utf-8",errors="replace").lower().replace("\\","/")
    for product in ("hbflab_gpu_dependent_access.exe","hbflab_dependent_replay.exe"):
        link=[row for row in graph.splitlines() if "/out:"+product in row]
        require(len(link)==1 and "eventlab/hbf_eventlab.lib" in link[0] and "hbflab_backend.lib" in link[0],"actual model library link")
        if product.startswith("hbflab_gpu"):
            require("eventlab/hbf_eventlab_data.lib" in link[0] and "hbflab_async_cuda.lib" in link[0],"actual GPU medium link")
    ev=load(root/"event-map.json")
    require(ev["revision"]==source,"event map revision")
    for entry in ev["events"]:
        content=git("show",source+":"+entry["path"])
        require(sha(REPO/entry["path"])==entry["sha256"]==probe["files"][entry["path"]] and
                content.replace(b"\r\n",b"\n")==(REPO/entry["path"]).read_bytes().replace(b"\r\n",b"\n") and
                all(1<=n<=len(content.splitlines()) for n in entry["source_lines"]),"event/source definition")
    require((root/"protocol.json").read_bytes()==(SOURCE.parent/"protocol.json").read_bytes() and
            sha(root/"protocol.json")==binding["protocol_sha256"],"frozen protocol")
    b=load(suite/"build.json")
    require(b["exit_code"]==0 and b["pid"]>0 and b["sha256"]==sha(suite/"build.log"),"real build")
    vol=load(root/"preflight-001/volume.json")
    cpu=load(root/"preflight-001/cpu.json")
    require("9800X3D" in cpu["Name"] and cpu["NumberOfLogicalProcessors"]==16 and
            (vol["model"],vol["bus"],vol["media"],vol["filesystem"],vol["logical_sector_bytes"],vol["physical_sector_bytes"])==
            ("Predator SSD GM7 1TB","NVMe","SSD","NTFS",512,4096),"enrolled physical devices")
    fixture=Path(protocol["normal"]["fixture"])
    require(sha(fixture)==BASE_IMAGE==sha(root/"fixture/F-CHAIN/base.bin") and fixture.stat().st_size==32768,"frozen byte fixture")
    for n in ("base-1.expected.tsv","base-16.expected.tsv","alternate.bin","alternate-1.expected.tsv","definition.json"):
        require((root/"fixture/F-CHAIN"/n).read_bytes()==(fixture.parent/n).read_bytes(),"fixture oracle binding")
    artifact=load(root/"reuse.json")
    for stage in (5,6,7):
        entry=artifact["R"+str(stage)]
        exe=entry["exe"]
        require(sha(Path(exe["path"]))==exe["sha256"] and len(entry["decoded_samples"])==6 and
                sha(root.parent/"ram-plan/manifests"/("r"+str(stage)+".json"))==entry["accepted_manifest"],"historical sample sources")
        for record in entry["decoded_samples"]:
            p=REPO.parent/record["path"]
            for name,file_binding in record["raw"].items():
                require(sha(p/name)==file_binding["sha256"] and (p/name).stat().st_size==file_binding["bytes"],
                        "historical sample raw "+name)
    old=artifact["historical_ssd"]
    require(len(old["samples"])==43 and close_number(old["normal16_median_within_run_mean_ms"]["post_model_window_ms"],3.5388984375)
            and close_number(old["normal16_median_within_run_mean_ms"]["before_first_own_ms"],3.286225),"historical metric identity")
    for record in old["samples"]:
        for name,hash_ in record["actions"].items():
            require(sha(REPO.parent/record["path"]/name)==hash_,"older raw "+name)
    base=[r for r in old["samples"] if r["run"].startswith("runs/") and r["chains"]==16 and r["delay_us"]==0]
    legacy=[old_waits(REPO.parent/r["path"]) for r in base]
    result=[statistics.median(row[0][j] for row in legacy) for j in (0,1)]
    coverage=statistics.median(row[1] for row in legacy)
    require(len(base)==7 and close_number(result[0],3.5388984375) and close_number(result[1],3.286225) and
            close_number(coverage,old["normal16_prefix_covered_pct"]),"legacy 16-chain waits reconstructed from actual raw")
    return {"source":source,"tree":binding["tree"],"build_pid":b["pid"],"products":binding["binaries"],
            "event_map_sha256":sha(root/"event-map.json"),"fixture_sha256":BASE_IMAGE,"protocol_sha256":binding["protocol_sha256"],
            "published_release":binding["old_report"],"inheritance_manifest_sha256":sha(root/"reuse.json"),
            "old_ssd_normal16":{"processes":7,"median_mean_external_minus_model_ms":result[0],
                                 "median_mean_before_first_submit_ms":result[1],"prefix_covered_by_other_io_pct":coverage}}


def receipt_checks(receipt,argv):
    require(receipt["argv"]==list(map(str,argv)) and receipt["pid"]>0 and receipt["exit_code"]==0
            and not receipt["timeout"] and not receipt.get("reason") and receipt["end_qpc_ns"]>receipt["start_qpc_ns"]
            and receipt["log_sha256"]==sha(Path(receipt["log"])),"real measured process and command "+str(argv))


def guard(root, folder, row):
    pre,active,post=lines(folder/(row["id"]+".guard.jsonl"))
    require([x["phase"] for x in (pre,active,post)]==["before","active","after"],"hardware checks")
    between(pre["ended_unix_ns"],row["started_unix_ns"],row["ended_unix_ns"],post["began_unix_ns"])
    baseline=root/"guard-preflight-001.jsonl"
    enrolled={tuple(line.split(", ",2)[:2]) for line in lines(baseline)[0]["driver"]["apps"]["rows"]}
    for x in (pre,post):
        d=x["driver"]
        require(not x["process"]["exit_code"] and x["process"]["count"]>0 and not x["process"]["relevant"] and
                not x["leases"]["conflicts"] and len(x["leases"]["records"])>0 and not d["gpu"]["exit_code"] and
                not d["apps"]["exit_code"] and not d["types_exit"],"hardware occupancy")
        gpu=[f.strip() for f in d["gpu"]["rows"][0].split(",")]
        require(gpu[0].lower().replace("gpu-","").replace("-","")==GPU and gpu[1:5]==
                ["616.56","WDDM","NVIDIA GeForce RTX 5070","12.0"] and int(gpu[-1])>=1024 and
                d["disk_free"]>=8589934592 and d["host_free"]>=2147483648,"hardware admission limits")
        typed={(p["pid"],p["path"]):p["type"] for p in d["types"]}
        present=set(typed)|{tuple(line.split(", ",2)[:2]) for line in d["apps"]["rows"]}
        require(d["baseline_sha256"]==sha(baseline) and all(k in enrolled and typed.get(k)=="C+G" for k in present),
                "new or compute-only GPU process")
    require(all(not s["conflicts"] and row["pid"] in s["allowed"] for s in active["samples"]),"active competing process")
    return {"before":pre["ended_unix_ns"],"after":post["began_unix_ns"],"active_process_observations":len(active["samples"])}


def backend_bind(raw, backend):
    physical=backend=="physical-ssd"
    require((raw/"backing.bin").is_file()==physical and (raw/"backing.bin.volume.tsv").is_file()==physical
            and (raw/"backing.bin.memory.tsv").is_file()!=physical,"medium path identity")
    if physical:
        file,vol,limit,logical,sector,_,page,serial=(raw/"backing.bin.volume.tsv").read_text().strip().split("\t")
        require(file.removeprefix("\\\\?\\")==str(raw/"backing.bin") and "dd9de56f-973a-448d-8500-984a57ecf416" in vol
                and (int(limit),int(logical),int(sector),int(page))==(126976,512,4096,4096) and int(serial)>0,
                "SSD handle or geometry")
        return {"file":file,"file_id":serial,"volume":vol}
    mem=tsv(raw/"backing.bin.memory.tsv")
    require(mem[0]["event"]=="open" and mem[0]["bytes"]==126976 and mem[-1]["event"]=="close" and
            all(mem[-1][k]==0 for k in ("registered_bytes","backing_bytes","valid_bytes","staging_bytes")),"RAM close events")
    return {"memory_events":len(mem),"memory_log_sha256":sha(raw/"backing.bin.memory.tsv")}


def check_freeze(folder,source,schedule):
    freeze=load(folder/"freeze.json")
    require(freeze["candidate"]==source["source"] and freeze["candidate_tree"]==source["tree"] and
            not freeze["harness_status"] and freeze["schedule"]==schedule,"build and process freeze")
    for name,h in freeze["native_sources"].items():
        require(sha(REPO/name)==h,"actual build input changed "+name)
    for name,x in freeze["harness"].items():
        p=SOURCE.parent/name
        original=git("show",freeze["harness_head"]+":"+p.relative_to(REPO).as_posix())
        normalized=original.replace(b"\r\n",b"\n")
        variants=(original,normalized,normalized.replace(b"\n",b"\r\n"))
        require(any(hashlib.sha256(b).hexdigest()==x["sha256"] and len(b)==x["bytes"] for b in variants),
                "executed harness not bound to its own historical Git revision")
    return freeze


def release(root,analysis,index_path):
    protocol=load(root/"protocol.json")
    source=provenance(root,protocol)
    inherited=historical(root)
    regress=regression(root,protocol["regression"])
    schedule=protocol["schedule"]
    index=load(index_path)["samples"]
    check_schedule(index,schedule)
    first=root/"ssd/matrix-001"
    resumed=root/"ssd/matrix-002"
    replay=root/"replay-001"
    first_run=lines(first/"commands.jsonl")
    remaining=lines(resumed/"commands.jsonl")
    require(len(first_run)==1 and len(remaining)==11,"first process reuse or extra timed processes")
    gpu_receipts=first_run+remaining
    cpu_receipts=lines(replay/"commands.jsonl")
    freezes=[check_freeze(f,source,schedule) for f in (first,resumed)]
    for field in ("candidate","candidate_tree","native_sources","products","environment","fixture","volume","build_receipts"):
        require(freezes[0][field]==freezes[1][field],"resumed measurement binding "+field)
    failed=load(root/"runs/matrix-001/command.json")
    failing_log=root/"runs/matrix-001"/failed["log"]
    require(failed["exit_code"]!=0 and failed["pid"]>0 and sha(failing_log)==failed["sha256"] and
            "post-close ownership" in failing_log.read_text(encoding="utf-8",errors="replace"),"first runner failure retained")
    corrected=load(resumed/"resumed-first.json")
    resolved=load(root/"runs/matrix-002/command.json")
    require(resolved["exit_code"]==0 and resolved["pid"]==corrected["revalidated_by_pid"] and
            corrected["old_outer"]["sha256"]==sha(root/"runs/matrix-001/command.json") and
            corrected["old_log"]["sha256"]==failed["sha256"] and corrected["inherited"]["process"]==first_run[0] and
            corrected["case"]["pid"]==first_run[0]["pid"] and corrected["end_qpc_ns"]>corrected["start_qpc_ns"],
            "raw first measurement / repaired process receipt")
    routed=load(resumed/"cohort.json")["cases"]
    require(set(routed)=={s["id"] for s in schedule},"continuation row coverage")
    require(len(gpu_receipts)==len(cpu_receipts)==12 and len({r["pid"] for r in gpu_receipts})==12,"twelve real launch processes")
    all_requests={}
    processes={}
    samples={}
    closed=0
    image=Path(protocol["normal"]["fixture"])
    for s,i,g,c in zip(schedule,index,gpu_receipts,cpu_receipts,strict=True):
        name=s["id"]
        matrix=first if s["order"]==1 else resumed
        raw=matrix/name
        dest=replay/name
        require(Path(i["raw"])==raw and Path(i["replay"])==dest and Path(i["fixture"])==image,"wrong sample path")
        receipt_checks(g,[root/"build/hbflab_gpu_dependent_access.exe",image,raw,s["chains"],8,0,s["backend"],"--wait-profile"])
        receipt_checks(c,[root/"build/hbflab_dependent_replay.exe","--registered",raw,dest])
        require(g["id"]==c["id"]==name and c["start_qpc_ns"]>g["end_qpc_ns"]>=g["start_qpc_ns"]>closed,
                "fresh process chronology")
        closed=g["end_qpc_ns"]
        occupancy=guard(root,matrix,g)
        route=routed[name]
        require(Path(route["raw"])==raw and route["process"]==g,"historical/fresh cohort receipt mismatch")
        for field,p in (("commands",matrix/"commands.jsonl"),("guard",matrix/(name+".guard.jsonl")),("freeze",matrix/"freeze.json")):
            require(Path(route[field]["path"])==p and route[field]["sha256"]==sha(p) and route[field]["bytes"]==p.stat().st_size,
                    "detached per-case source, receipt, or guard")
        medium=backend_bind(raw,s["backend"])
        observed=read_observations(raw)
        if name==schedule[0]["id"]:
            first_observed=observed
        summary,requests,sources=inspect_sample(observed,s,image.read_bytes())
        replay_projection=same_model(raw,dest,s["chains"]*8)
        all_requests.update(requests)
        processes[name]=summary
        samples[name]={"gpu_pid":g["pid"],"gpu_qpc_ns":[g["start_qpc_ns"],g["end_qpc_ns"]],
                       "gpu_argv":g["argv"],"replay_pid":c["pid"],"replay_argv":c["argv"],"sources":sources,
                       "costs":summary,"medium":medium,"model":replay_projection,"occupancy":occupancy,
                       "raw_sha256":{p.name:sha(p) for p in sorted(raw.iterdir()) if p.is_file()}}
    require(len(all_requests)==816,"all 12 sampled request sets")
    negatives=controls(schedule[0],image.read_bytes(),first_observed,schedule,index)
    metrics=check_summary(analysis,processes,all_requests,schedule)
    attribution=preaction(root/"preaction-001",[(i["id"],Path(i["raw"])) for i in index])
    inherited_prefix=preaction(root/"r6-preaction-001",[(name,root.parent/"ram-plan/r6/ssd/chain-001"/name) for name in inherited["samples"]])
    return {"source_binding":source,"regression":regress,"historical_replay":inherited,"samples":samples,
            "recovered_first_process":{"outer_failure_pid":failed["pid"],"exit_code":failed["exit_code"],
                                       "log_sha256":failed["sha256"],"original_gpu_pid":first_run[0]["pid"],
                                       "revalidation_pid":corrected["revalidated_by_pid"],"revalidation_sha256":sha(resumed/"resumed-first.json"),
                                       "harness_heads":[f["harness_head"] for f in freezes],"cohort_index_sha256":sha(index_path)},
            "statistics_recomputed":metrics,"preaction":attribution,"inherited_preaction":inherited_prefix,"negative_controls":negatives}


def emit(path, doc):
    path.parent.mkdir(parents=True,exist_ok=True)
    with path.open("x",encoding="utf-8") as f:
        json.dump(doc,f,indent=2,ensure_ascii=False,allow_nan=False)
        f.write("\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode",choices=("historical","release"))
    parser.add_argument("root",type=Path)
    parser.add_argument("output",type=Path)
    parser.add_argument("--analysis",type=Path)
    parser.add_argument("--index",type=Path)
    args = parser.parse_args()
    root = args.root.resolve()
    if args.mode=="release" and args.analysis is None:
        parser.error("--analysis is required for release")
    result = historical(root) if args.mode == "historical" else release(root, args.analysis.resolve(),
            args.index.resolve() if args.index else root/"sample-index-002.json")
    emit(args.output,{"status":"ACCEPTED","mode":args.mode,"reviewer_sha256":sha(SOURCE),
                      "command":[sys.executable,*sys.argv],**result})
