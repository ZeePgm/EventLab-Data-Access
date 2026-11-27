"""Join request, model, GPU and medium observations. Each duration uses a single clock."""
import argparse
import csv
import hashlib
import json
import math
from collections import Counter, defaultdict
from pathlib import Path
from statistics import mean, median
import struct
import sys

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parents[1]/"validation/ram/r6"))
from review_gate import allocation, clock, keyed, need, ordered, sha, stats, table

CHAIN_SHA="425bf4b82b78d139e6efb3cc852b245d3948c0505bb60c2ef9106599f2bf6009"


def columns(rows,*keys):
    result={tuple(r[k] for k in keys):r for r in rows}
    need(len(result)==len(rows),"duplicate "+str(keys))
    return result


def by(rows,key):
    group=defaultdict(list)
    for row in rows:
        group[row[key]].append(row)
    return group


def dist(values):
    v=sorted(values)
    need(v,"empty metric")
    return {"count":len(v),"mean":mean(v),"median":median(v),"p90":v[math.ceil(.90*len(v))-1],
            "p95":v[math.ceil(.95*len(v))-1],"p99":v[math.ceil(.99*len(v))-1],
            "min":v[0],"max":v[-1],"positive":sum(n>0 for n in v)}


def out_tsv(path,rows):
    need(rows,"empty output: "+path.name)
    with path.open("x",encoding="utf-8",newline="") as stream:
        w=csv.DictWriter(stream,delimiter="\t",fieldnames=list(rows[0]),lineterminator="\n")
        w.writeheader()
        w.writerows(rows)


def write(path,data):
    with path.open("x",encoding="utf-8") as f:
        json.dump(data,f,indent=2,ensure_ascii=False,allow_nan=False)
        f.write("\n")


def medium_jobs(raw,start,end):
    history=by(clock(table(raw/"worker.tsv"),"steady_ns"),"job")
    native=by(table(raw/"backing.bin.io.tsv"),"job")
    service={}
    for job,events in history.items():
        trace=keyed(events,"event")
        if not start<=trace["queued"]["wall_ns"]<=end:
            continue
        kinds=[e[:-6] for e in trace if e.endswith("-begin")]
        need(len(kinds)==1 and kinds[0] in ("read","write"),"unexpected measured physical operation")
        k=kinds[0]
        q,d,a,z,p,c=[trace[tag]["wall_ns"] for tag in ("queued","dispatched",k+"-begin",k+"-end","published","consumed")]
        ordered(start,q,d,a,z,p,c,end)
        rows=native[job]
        need([r["event"] for r in rows]==["submit","complete","terminal"] and
             all(r["status"]=="Ok" and r["system_error"]==0 and r["action"]==k for r in rows),"medium result")
        n=trace[k+"-end"]["bytes"]
        need(all(r["expected_bytes"]==n for r in rows) and [r["actual_bytes"] for r in rows]==[0,n,n],
             "wrong medium byte count")
        ii=rows[0]
        identity=("session","job","job_slot","extent","generation","region","offset")
        need(all(tuple(r[x] for x in identity)==tuple(ii[x] for x in identity) for r in rows) and
             all((r["session"],r["job_slot"],r["job"])==(ii["session"],ii["job_slot"],job) for r in events),"physical identity changed")
        ordered(d,ii["wall_ns"],a,z,rows[1]["wall_ns"],rows[2]["wall_ns"],p)
        service[job]={**{x:ii[x] for x in identity},"medium_op":k,"bytes":n,
                      "queued_host_ns":q,"dispatched_host_ns":d,"medium_begin_host_ns":a,"medium_end_host_ns":z,
                      "published_host_ns":p,"consumed_host_ns":c,"queue_ns":d-q,"dispatch_to_medium_ns":a-d,
                      "medium_service_ns":z-a,"medium_to_publication_ns":p-z,"publication_to_take_ns":c-p}
    return service


def memory_rows(raw,medium,formal):
    scalar=table(raw/"copy-and-eligibility.tsv")
    mem=keyed(table(raw/"memory.tsv"),"phase")
    pre,post=mem["before-kernel"],mem["after-drain"]
    live=0
    calls=peak=0
    for r in scalar:
        if r["event"]=="allocate-read-scratch":
            live+=r["bytes"]
            calls+=1
            peak=max(peak,live)
        if r["event"]=="release-read-scratch":
            live-=r["bytes"]
            need(live>=0,"working page prematurely released")
    need(not live and calls==post["working_allocations"]-pre["working_allocations"] and
         not any(post[k] for k in ("jobs","inflight","results","working","buffers")),"request-drain/working-page identities")
    result={"working_observed_successful_read_scratch_leases":calls,"working_underlying_allocations_service":post["working_allocations"]-pre["working_allocations"],
            "working_underlying_allocations_lifetime_to_drain":post["working_allocations"],"working_peak_read_scratch_bytes_service":peak,
            "working_peak_all_pages_lifetime_to_drain":post["peak_working"],"working_request_attempts_service":None,
            "successful_job_terminal_count":None,"snapshot_pre":pre,"snapshot_drain":post}
    if medium=="ram":
        result["physical_memory"]=allocation(table(raw/"backing.bin.memory.tsv"),post)
    if (raw/"lifetime.tsv").exists():
        # MSVC append mode can re-emit this exact header for each snapshot.
        # Keep every other record subject to the count, phase and value checks.
        with (raw/"lifetime.tsv").open(encoding="utf-8-sig",newline="") as f:
            tsv=csv.reader(f,delimiter="\t")
            header=next(tsv)
            need(header=="phase wall_ns extents jobs buffers working outstanding working_requests working_allocations ram_registered_bytes ram_backing_bytes ram_valid_bytes ram_staging_bytes".split(),"lifetime schema")
            records=[]
            for rr in tsv:
                if rr==header:
                    continue
                need(len(rr)==len(header) and rr[0]!="phase","malformed lifetime row or repeated header")
                records.append({k:int(v) if v.isdecimal() else v for k,v in zip(header,rr)})
        lifetime=keyed(records,"phase")
        need(set(lifetime)=={"before-kernel","after-drain","after-unregister","after-close"},"lifetime measurement phases")
        covered=[lifetime[n] for n in ("before-kernel","after-drain","after-unregister","after-close")]
        ordered(*(x["wall_ns"] for x in covered))
        requests=covered[1]["working_requests"]-covered[0]["working_requests"]
        allocs=covered[1]["working_allocations"]-covered[0]["working_allocations"]
        need(requests>=allocs==calls and all(all(s[k]==0 for k in ("jobs","buffers","working","outstanding"))
                                              for s in covered[1:]) and all(s["extents"]==0 for s in covered[2:]),
             "real working allocation or close imbalance")
        if medium=="ram":
            need(all(covered[-1][k]==0 for k in ("ram_registered_bytes","ram_backing_bytes","ram_valid_bytes","ram_staging_bytes")) and
                 all(covered[2][k]==0 for k in ("ram_registered_bytes","ram_backing_bytes","ram_valid_bytes")),
                 "RAM backing remains after unregister/close")
        result.update(working_request_attempts_service=requests,rejected_working_requests_service=requests-allocs,lifetime=lifetime)
    elif formal:
        raise ValueError("missing formal session-close observations")
    return result


def process(raw,fixture,medium,chains,formal):
    need(sha(fixture)==CHAIN_SHA,"F-CHAIN content")
    data=fixture.read_bytes()
    [meta]=table(raw/"metrics.tsv")
    total=chains*8
    need(chains in (1,16) and meta["chains"]==chains and meta["steps"]==8 and meta["delay_us"]==0 and
         meta["time_scale"]==1 and meta["submitted"]==meta["completed"]==meta["result_acks"]==total and
         not meta["active_results"] and not meta["fence_reclaims"],"workload / ACK identity")
    need(meta["gpu_uuid"].lower()=="1db35d10e07d84ba36469c7be020f183" and meta["init_programs"]==8 and
         (meta["sense_ps"],meta["program_ps"],meta["erase_ps"],meta["cache_access_ps"],meta["read_window_ps"])==
         (100000,500000,1000000,100,10000) and (meta["producer_slots"],meta["result_slots"],meta["native_lanes"])==(16,16,9),
         "hardware or fixed model settings drifted")
    if medium=="ssd":
        volume=(raw/"backing.bin.volume.tsv").read_text().strip().split("\t")
        need("dd9de56f-973a-448d-8500-984a57ecf416" in volume[1].lower() and
             int(volume[2])==(raw/"backing.bin").stat().st_size==126976 and volume[3:5]==["512","4096"],"native SSD identity")
    start,end=meta["kernel_wall_start_ns"],meta["kernel_wall_end_ns"]
    need(end-start==meta["kernel_wall_ns"]>0,"Host completion bracket")
    jobs=medium_jobs(raw,start,end)
    admission=columns(table(raw/"admitted.tsv"),"producer","ticket")
    def mailbox(file):
        return columns(clock(table(raw/(file+".tsv")),"steady_ns"),"producer","ticket")
    pubs,acks,grants=[mailbox(n) for n in ("publication","reclaim","grants")]
    gpu=columns(clock(table(raw/"gpu-consume.tsv"),"gpu_ns"),"chain","step")
    dev=columns(table(raw/"gpu-steps.tsv"),"chain","step") if (raw/"gpu-steps.tsv").exists() else None
    need(not formal or dev is not None,"per-step GPU return values unavailable")
    model=columns(table(raw/"model-bindings.tsv"),"stream_id","admitted_ps")
    ends=keyed(table(raw/"model-finished.tsv"),"global_id")
    read=by(table(raw/"backing.bin.read.tsv"),"parent")
    elig=keyed([r for r in clock(table(raw/"copy-and-eligibility.tsv"),"steady_ns") if r["event"]=="source-eligible"],"identity")
    finals=keyed(table(raw/"results.tsv"),"chain")
    need(len(finals)==chains and all(len(t)==total for t in (admission,pubs,acks,grants,gpu,model,ends,elig))
         and (dev is None or len(dev)==total),"incomplete read cohort")
    parents=[]
    actions=[]
    job_seen=set()
    for chain_id in range(chains):
        record=chain_id
        acc=2166136261 ^ chain_id
        chain_result=finals[chain_id]
        prev=chain_result["started_ns"]
        for step in range(8):
            key=(chain_id,step+1)
            a,p,g,ack=(v[key] for v in (admission,pubs,grants,acks))
            slot_gen=(a["slot"],a["generation"])
            need(all((r["slot"],r["generation"])==slot_gen for r in (p,g,ack)) and p["dispatch"]==a["dispatch"] and
                 not ack["fence"] and a["bytes"]==p["bytes"]==ack["bytes"]==8,"result slot identity")
            expected_next,expected_val=struct.unpack_from("<II",data,record*64)
            acc=((acc ^ expected_val)*16777619+expected_next)&0xffffffff
            need(a["logical"]==record*64,"offered address disagrees with independent CPU walk")
            d=gpu[(chain_id,step)]
            need(d["bytes"]==8,"GPU delivery size")
            ordered(prev,d["wanted_ns"],d["arrival_ns"],d["seen_ns"],d["consumed_ns"],chain_result["finished_ns"])
            if formal or "granted_ns" in d:
                ordered(d["wanted_ns"],d["granted_ns"],d["arrival_ns"],d["seen_ns"],d["resumed_ns"],d["consumed_ns"])
            prev=d["consumed_ns"]
            observed={k:None for k in ("index","next","value","acc")} if dev is None else dev[(chain_id,step)]
            if dev is not None:
                need(tuple(observed[k] for k in ("index","next","value","acc"))==(record,expected_next,expected_val,acc),
                     "GPU register values disagree with independent CPU walk")
            binding=model[(chain_id+1,a["admitted_ps"])]
            gid=binding["global_id"]
            finish=ends[gid]
            need(binding["logical"]==record*64 and binding["bytes"]==64 and finish["success"]==1,"model binding or finish")
            trace=keyed(read[gid],"event")
            fixed,source=trace["fixed"],trace["source-read"]
            source_kind=fixed["source"]
            need(source_kind in ("nand","cache") and source_kind==source["source"],"unexpected source")
            parts=[("source-read",source)]
            if source_kind=="nand":
                parts.append(("cache-fill",trace["cache-write"]))
            else:
                need("cache-write" not in trace,"unexpected Cache fill")
            owned=[]
            for pos,(label,row) in enumerate(parts):
                job=row["job"]
                need(job not in job_seen,"job attached twice")
                job_seen.add(job)
                j=jobs[job]
                n=4096 if source_kind=="nand" or medium=="ssd" else 64
                need(j["extent"]==row["extent"] and j["generation"]==row["allocation_generation"] and
                     j["region"]==("Nand" if source_kind=="nand" and pos==0 else "Cache") and
                     j["medium_op"]==("write" if pos else "read") and j["bytes"]==n,"fixed source / fill identity or bytes")
                owned.append(j)
                actions.append({"chain":chain_id,"step":step,"global_id":gid,"source":source_kind,"parent_action_index":pos,
                                "role":label,**j})
            first,last=owned[0],owned[-1]
            q,dispatch,begin=(first[k] for k in ("queued_host_ns","dispatched_host_ns","medium_begin_host_ns"))
            physical_end=last["medium_end_host_ns"]
            if len(owned)>1:
                ordered(first["consumed_host_ns"],last["queued_host_ns"],physical_end)
            admitted,selected,e=g["wall_ns"],fixed["wall_ns"],elig[gid]["wall_ns"]
            admitted_at=p["admitted_wall_ns"]
            byte_end,permit,join=(trace[k]["wall_ns"] for k in ("bytes-complete","model-finished","delivery-ready"))
            ready,published,reclaimed=p["ready_wall_ns"],p["published_wall_ns"],ack["wall_ns"]
            upper=p.get("release_upper_ns")
            if formal or upper is not None:
                need(upper is not None,"missing Host publication upper bound")
                ordered(published,upper,reclaimed)
            ordered(start,admitted,admitted_at,selected,e,q,dispatch,begin,physical_end,last["consumed_host_ns"],
                    byte_end,join,ready,published,reclaimed,end)
            ordered(admitted_at,permit,join)
            need(trace["model-finished"]["tick"]==finish["end_ps"],"model tick mismatch")
            native=sum(j["medium_service_ns"] for j in owned)
            gap=physical_end-begin-native
            need(gap>=0,"overlapping actual operations inside one parent")
            row={"chain":chain_id,"step":step,"global_id":gid,"session":a["session"],"launch":a["launch"],"ticket":step+1,
                 "slot":a["slot"],"slot_generation":a["generation"],"dispatch":a["dispatch"],"logical_byte":a["logical"],
                 "cpu_index":record,"cpu_next":expected_next,"cpu_value":expected_val,"cpu_acc":acc,
                 **{"gpu_"+k:observed[k] for k in ("index","next","value","acc")},
                 "source":source_kind,"source_generation":fixed["generation"],"cache_slot":fixed["cache_slot"],
                 "cache_generation":fixed["cache_generation"],"epoch":fixed["epoch"],"nand_program":fixed["nand_program"],
                 "source_extent":source["extent"],"source_allocation_generation":source["allocation_generation"],
                 "physical_channel":fixed["channel"],"die":fixed["die"],"bank":fixed["bank"],
                 "physical_block":fixed["block"],"physical_page":fixed["page"],"page_offset":fixed["page_offset"],
                 "source_job":first["job"],"fill_job":last["job"] if len(owned)>1 else None,
                 "action_count":len(owned),"physical_bytes":sum(j["bytes"] for j in owned),
                 "grant_host_ns":admitted,"admitted_host_ns":admitted_at,"selected_host_ns":selected,"eligibility_observed_host_ns":e,
                 "first_queued_host_ns":q,"first_dispatched_host_ns":dispatch,"first_medium_begin_host_ns":begin,
                 "last_medium_end_host_ns":physical_end,"parent_bytes_host_ns":byte_end,"model_permit_host_ns":permit,
                 "joined_host_ns":join,"backend_ready_host_ns":ready,"publication_lower_host_ns":published,"publication_upper_host_ns":upper,
                 "ack_host_ns":reclaimed,"publish_bracket_ns":upper-published if upper is not None else None,
                 "model_arrival_ps":a["arrival_ps"],"model_admitted_ps":a["admitted_ps"],"model_finished_ps":finish["end_ps"],
                 "gpu_wanted_ns":d["wanted_ns"],"gpu_granted_ns":d.get("granted_ns"),"gpu_arrival_ns":d["arrival_ns"],
                 "gpu_seen_ns":d["seen_ns"],"gpu_resumed_ns":d.get("resumed_ns"),"gpu_consumed_ns":d["consumed_ns"],
                 "grant_to_admit_ns":admitted_at-admitted,"admit_to_selection_ns":selected-admitted_at,
                 "selection_to_observed_eligibility_ns":e-selected,"eligible_to_queue_ns":q-e,"first_queue_ns":dispatch-q,
                 "first_dispatch_to_action_ns":begin-dispatch,"eligible_to_first_action_ns":begin-e,"admit_to_first_action_ns":begin-admitted_at,
                 "first_action_service_ns":first["medium_service_ns"],"actual_service_sum_ns":native,"between_actual_actions_ns":gap,
                 "last_action_to_bytes_ns":byte_end-physical_end,"bytes_after_admission_ns":byte_end-admitted_at,
                 "model_permission_after_admission_ns":permit-admitted_at,"payload_extra_wait_ns":max(0,byte_end-permit),
                 "permission_extra_wait_ns":max(0,permit-byte_end),"both_to_join_ns":join-max(permit,byte_end),
                 "join_to_backend_ready_ns":ready-join,"ready_to_publish_ns":published-ready,"join_to_publish_ns":published-join,
                 "publish_to_ack_ns":reclaimed-published,
                 "host_admit_to_publish_ns":published-admitted_at,"host_admit_to_ack_ns":reclaimed-admitted_at,
                 "gpu_wanted_to_grant_ns":d["granted_ns"]-d["wanted_ns"] if "granted_ns" in d else None,
                 "gpu_grant_to_arrival_ns":d["arrival_ns"]-d["granted_ns"] if "granted_ns" in d else None,
                 "gpu_seen_to_resume_ns":d["resumed_ns"]-d["seen_ns"] if "resumed_ns" in d else None,
                 "gpu_wanted_to_seen_ns":d["seen_ns"]-d["wanted_ns"],"gpu_wanted_to_consume_ns":d["consumed_ns"]-d["wanted_ns"],
                 "gpu_arrival_to_seen_ns":d["seen_ns"]-d["arrival_ns"],"gpu_seen_to_consume_ns":d["consumed_ns"]-d["seen_ns"],
                 "model_request_ps":finish["end_ps"]-a["admitted_ps"]}
            partition=("admit_to_selection_ns","selection_to_observed_eligibility_ns","eligible_to_queue_ns","first_queue_ns",
                       "first_dispatch_to_action_ns","actual_service_sum_ns","between_actual_actions_ns","last_action_to_bytes_ns",
                       "permission_extra_wait_ns","both_to_join_ns","join_to_backend_ready_ns","ready_to_publish_ns","publish_to_ack_ns")
            need(sum(row[k] for k in partition)==row["host_admit_to_ack_ns"],"Host request decomposition")
            parents.append(row)
            record=expected_next
        need((chain_result["record"],chain_result["acc"])==(record,acc),"GPU final state")
    need(job_seen==jobs.keys(),"unassigned measured physical action")
    memory=memory_rows(raw,medium,formal)
    memory["successful_job_terminal_count"]=len(jobs)
    pre,post=memory["snapshot_pre"],memory["snapshot_drain"]
    ordered(pre["wall_ns"],start,end,post["wall_ns"])
    if "lifetime" in memory:
        life=memory["lifetime"]
        ordered(life["before-kernel"]["wall_ns"],start,end,life["after-drain"]["wall_ns"],life["after-unregister"]["wall_ns"],life["after-close"]["wall_ns"])
    writes=[j for j in actions if j["medium_op"]=="write"]
    reads=[j for j in actions if j["medium_op"]=="read"]
    for k,actual in (("stage_captured_calls",len(writes)),("stage_captured_bytes",sum(j["bytes"] for j in writes)),
                     ("stage_returned_calls",len(reads)),("stage_returned_bytes",sum(j["bytes"] for j in reads))):
        need(post[k]-pre[k]==actual,"staging activity differs from physical job traffic "+k)
    gpu_begin=min(r["started_ns"] for r in finals.values())
    gpu_end=max(r["finished_ns"] for r in finals.values())
    need(gpu_end>gpu_begin,"GPU kernel request work bracket")
    first=min(parents,key=lambda p:p["first_medium_begin_host_ns"])
    case={"backend":medium,"chains":chains,"steps":8,"requests":total,"logical_bytes":total*8,
          "host_launch_to_live_idle_ns":end-start,"gpu_first_chain_start_to_last_finish_ns":gpu_end-gpu_begin,
          "host_reqs_per_s":total*1e9/(end-start),"gpu_reqs_per_s":total*1e9/(gpu_end-gpu_begin),
          "host_logical_bytes_per_s":total*8e9/(end-start),"gpu_logical_bytes_per_s":total*8e9/(gpu_end-gpu_begin),
          "first_action_job":first["source_job"],"first_action_global":first["global_id"],"first_action_source":first["source"],
          "first_action_after_host_start_ns":first["first_medium_begin_host_ns"]-start,
          "first_action_after_its_admission_ns":first["admit_to_first_action_ns"],"first_action_actual_ns":first["first_action_service_ns"],
          "physical_action_count":len(actions),"physical_action_bytes":sum(r["bytes"] for r in actions),
          "physical_service_union_ns":stats([(j["medium_begin_host_ns"],j["medium_end_host_ns"]) for j in actions])["wall_union"],
          "request_peak":stats([(r["admitted_host_ns"],r["publication_lower_host_ns"]) for r in parents])["peak"],
          "working_request_attempts":memory["working_request_attempts_service"],"working_leases":memory["working_observed_successful_read_scratch_leases"],
          "underlying_working_allocations":memory["working_underlying_allocations_service"],"scratch_peak_bytes":memory["working_peak_read_scratch_bytes_service"],
          "value_witness":"GPU scalar per step" if dev is not None else "R6 address offers and final GPU accumulator only"}
    return case,parents,actions,memory


METRICS=("grant_to_admit_ns","admit_to_selection_ns","selection_to_observed_eligibility_ns","eligible_to_queue_ns",
         "first_queue_ns","first_dispatch_to_action_ns","eligible_to_first_action_ns","admit_to_first_action_ns",
         "first_action_service_ns","actual_service_sum_ns","between_actual_actions_ns","last_action_to_bytes_ns",
         "bytes_after_admission_ns","model_permission_after_admission_ns","payload_extra_wait_ns","permission_extra_wait_ns",
         "both_to_join_ns","join_to_backend_ready_ns","ready_to_publish_ns","join_to_publish_ns","publish_bracket_ns",
         "publish_to_ack_ns","host_admit_to_publish_ns","host_admit_to_ack_ns","gpu_wanted_to_seen_ns",
         "gpu_wanted_to_consume_ns","gpu_wanted_to_grant_ns","gpu_grant_to_arrival_ns","gpu_arrival_to_seen_ns",
         "gpu_seen_to_resume_ns","gpu_seen_to_consume_ns","model_request_ps")


def replay(raw,folder,parents,formal):
    if folder is None:
        need(not formal,"missing same-core replay")
        return None
    expected_files=("model-bindings.tsv","model-finished.tsv")
    hashes={}
    for name in expected_files:
        hashes[name]=sha(folder/name)
        need(table(raw/name)==table(folder/name),"model replay drift: "+name)
    records=columns(table(folder/"parents.tsv"),"producer","ticket")
    need(len(records)==len(parents),"replay parent count")
    for p in parents:
        r=records[(p["chain"],p["ticket"])]
        need((r["dispatch"],r["begin_ps"],r["end_ps"],r["sectors"],r["status"])==
             (p["dispatch"],p["model_admitted_ps"],p["model_finished_ps"],1,0),"same-core replay terminal or routing")
    hashes["parents.tsv"]=sha(folder/"parents.tsv")
    hashes["model-events.jsonl"]=sha(folder/"model-events.jsonl")
    if (raw/"model-events.jsonl").exists():
        need(sha(raw/"model-events.jsonl")==hashes["model-events.jsonl"],"full model-event stream drift")
    return {"directory":str(folder),"hashes":hashes,"records":len(parents),
            "live_projection_compared":["model-bindings.tsv","model-finished.tsv"],"full_live_model_events":(raw/"model-events.jsonl").exists()}


def run_distributions(parents):
    return {k:dist([r[k] for r in parents]) for k in METRICS if all(r[k] is not None for r in parents)}


def spans(parents):
    stages={"inflight":("admitted_host_ns","publication_lower_host_ns"),
            "slot_lease":("grant_host_ns","ack_host_ns"),
            "before_first_action":("admitted_host_ns","first_medium_begin_host_ns"),
            "permit_to_later_bytes":("model_permit_host_ns","parent_bytes_host_ns"),
            "bytes_to_later_permit":("parent_bytes_host_ns","model_permit_host_ns"),
            "after_ready_to_publish":("joined_host_ns","publication_lower_host_ns")}
    return {k:stats([(p[a],p[z]) for p in parents if p[z]>=p[a]]) for k,(a,z) in stages.items()}


def analyze_one(raw,fixture,medium,chains,formal,identity,replay_folder):
    case,parents,actions,memory=process(raw,fixture,medium,chains,formal)
    case["same_core_replay"]=replay(raw,replay_folder,parents,formal)
    case["distributions"]=run_distributions(parents)
    case["intervals"]=spans(parents)
    need(all(v["wall_union"]<=case["host_launch_to_live_idle_ns"] for v in case["intervals"].values()),"summed an overlapping window")
    case["sources"]=dict(Counter(r["source"] for r in parents))
    for source,count in case["sources"].items():
        need(count>0 and source in ("nand","cache"),"unexpected read source")
    case["role_traffic"]={}
    for key,group in by(actions,"role").items():
        case["role_traffic"][key]={"count":len(group),"bytes":sum(j["bytes"] for j in group),"ns":sum(j["medium_service_ns"] for j in group)}
    case["raw_sha256"]={p.name:sha(p) for p in raw.iterdir() if p.is_file()}
    case["memory"]=memory
    case["identity"]=identity
    case["raw"]=str(raw)
    return case,[identity|r for r in parents],[identity|j for j in actions]


def describe():
    return {"statistical_unit":"independent process. No pairing. Every process has equal weight. Percentiles use nearest rank; median averages its two central observations when even.",
            "groups":"Group distributions of requests pool rows only within one fixed chain count and backend. Every process in a group contributes exactly the same number. Descriptive only; requests are not independent trials.",
            "differences":"All differences are descriptive second minus first; median-of-process-means and mean-of-process-means reported separately. No paired estimate, randomization inference, or inference from range overlap.",
            "host":"Host steady_clock ns, before launch_live to observed live_idle. p50/95 per request uses owner admission to observed slot reclaim/ACK.",
            "device":"GPU globaltimer ns, first chain start to last chain finish. Per-request elapsed runs from wanted to consume_read return. No Host-to-GPU timestamp subtraction.",
            "observer":"Both media use the same measured kernel. Storing per-step scalar witnesses on the GPU is inside service; D2H download and CPU content comparison are outside.",
            "model":"core Tick ps; admission and finish from this process's own model trace. Host permission is owner observation of global model completion, not model duration converted to wall time.",
            "publication":"Host lower timestamp is before mailbox done_sequence release; upper timestamp follows that release on the same serialized owner. Host lower-to-ACK is an enclosing duration. The exact release timestamp and cross-domain publish-to-GPU-seen latency are unmeasured.",
            "eligibility":"Observed by owner after source readiness and lane availability have been checked. Selection-to-eligibility includes progress scheduling and dependency waits; hardware readiness and owner polling are not independently timed.",
            "parent":"Each requested and consumed GPU value is 8 B, inside a 64 B model fragment. A NAND source read incurs a whole Cache-fill write. First and last physical medium brackets include all assigned jobs. Between-action wall is separate from service sum.",
            "native_service":"Worker brackets enclose the actual RAM medium call or Windows unbuffered overlapped DirectFile call through completion. They do not isolate copy-instruction cycles or SSD internal NAND-array time.",
            "extra_wait":"payload_extra_wait=max(0,bytes_complete_host_ns-model_permit_host_ns); permission_extra_wait is the reverse. Only permission_extra_wait extends a partition already taken through bytes-complete. Neither extra equals medium delay.",
            "allocation":"A request is entry into the accepting working-page allocator. A successful read scratch lease is a lifecycle acquire/release. Underlying allocations count StoreWorkingPage make_shared events. Peak bytes are concurrent, not total allocated bytes.",
            "provenance":"Per-sample digests identify raw; historical R6 rows, if analyzed with --historical, are partial observation diagnostics only."}


def study(path,out,historical=False):
    out.mkdir(parents=True)
    spec=json.loads(path.read_bytes())
    rows=spec["samples"]
    protocol=json.loads((HERE/"protocol.json").read_bytes())
    if not historical:
        if "protocol" in spec:
            need(sha(Path(spec["protocol"]))==sha(HERE/"protocol.json"),"archived protocol differs from checked-in freeze")
        schedule=protocol["schedule"]
        need(len(rows)==len(schedule)==12 and
             all(all(r[k]==s[k] for k in ("id","backend","chains","rep","order")) for r,s in zip(rows,schedule)),
             "formal cohort differs from frozen process schedule")
    cases={}
    parents=[]
    actions=[]
    for r in rows:
        sample=r["id"]
        need(sample not in cases,"duplicate sample")
        raw=Path(r["raw"]).resolve(strict=True)
        replay_folder=Path(r["replay"]).resolve(strict=True) if r.get("replay") else None
        identity={k:r[k] for k in ("id","backend","chains","rep","order")}
        fixture=Path(r.get("fixture",protocol["normal"]["fixture"])).resolve(strict=True)
        medium={"host-ram":"ram","physical-ssd":"ssd"}[r["backend"]]
        c,ps,js=analyze_one(raw,fixture,medium,r["chains"],not historical,identity,replay_folder)
        cases[sample]=c
        parents.extend(ps)
        actions.extend(js)
    out_tsv(out/"requests.tsv",parents)
    out_tsv(out/"actions.tsv",actions)
    per_case=[]
    distributions=[]
    groups=defaultdict(list)
    for slug,case in cases.items():
        ident=case["identity"]
        groups[(ident["backend"],ident["chains"])].append(case)
        values={k:v for k,v in case.items() if k not in ("backend","chains","steps") and isinstance(v,(int,float))}
        values.update({f"mean_{k}":v["mean"] for k,v in case["distributions"].items()})
        per_case.append(ident|values)
        distributions.extend(ident|{"metric":k}|v for k,v in case["distributions"].items())
    out_tsv(out/"process-values.tsv",per_case)
    out_tsv(out/"process-request-distributions.tsv",distributions)
    group_rows=[]
    group_dist=[]
    source_rows=[]
    operation_rows=[]
    position_rows=[]
    for (backend,chains),group in groups.items():
        ident={"backend":backend,"chains":chains}
        ids={r["identity"]["id"] for r in group}
        selected=[r for r in parents if r["id"] in ids]
        selected_process=[r for r in per_case if r["id"] in ids]
        for k in selected_process[0]:
            if k in group[0]["identity"] or k.startswith("first_action_global") or k=="first_action_job":
                continue
            nums=[r[k] for r in selected_process]
            group_rows.append(ident|{"metric":k,"process_values":",".join(map(str,nums)),"mean":mean(nums),
                                     "median":median(nums),"min":min(nums),"max":max(nums)})
        group_dist.extend(ident|{"metric":k}|v for k,v in run_distributions(selected).items())
        for src,rr in by(selected,"source").items():
            for k,v in run_distributions(rr).items():
                source_rows.append(ident|{"source":src,"metric":k}|v)
        selected_actions=[j for j in actions if j["id"] in ids]
        types=defaultdict(list)
        for j in selected_actions:
            types[(j["source"],j["role"],j["medium_op"],j["bytes"])].append(j)
        for (src,role,op,size),jj in types.items():
            for metric in ("queue_ns","dispatch_to_medium_ns","medium_service_ns","medium_to_publication_ns","publication_to_take_ns"):
                operation_rows.append(ident|{"source":src,"role":role,"operation":op,"bytes_per_action":size,"metric":metric}|dist([j[metric] for j in jj]))
        pos=defaultdict(list)
        for r in selected:
            pos[(r["chain"],r["step"])].append(r)
        for (chain,step),rr in pos.items():
            first_bytes=[jobs["bytes"] for jobs in selected_actions if jobs["chain"]==chain and jobs["step"]==step and jobs["parent_action_index"]==0]
            need(len(first_bytes)==len(rr),"missing position first action")
            position_rows.append(ident|{"chain":chain,"step":step,"logical_bytes_address":rr[0]["logical_byte"],
                                       "process_ids":",".join(r["id"] for r in rr),"sources":",".join(r["source"] for r in rr),
                                       "first_action_bytes":",".join(map(str,first_bytes)),
                                       "mean_admit_to_first_action_ns":mean(r["admit_to_first_action_ns"] for r in rr),
                                       "mean_first_action_service_ns":mean(r["first_action_service_ns"] for r in rr),
                                       "mean_payload_extra_wait_ns":mean(r["payload_extra_wait_ns"] for r in rr),
                                       "mean_permission_extra_wait_ns":mean(r["permission_extra_wait_ns"] for r in rr)})
    out_tsv(out/"group-process-values.tsv",group_rows)
    out_tsv(out/"group-request-distributions.tsv",group_dist)
    out_tsv(out/"source-distributions.tsv",source_rows)
    out_tsv(out/"operation-distributions.tsv",operation_rows)
    out_tsv(out/"first-action-by-position.tsv",position_rows)
    contrasts=[]
    lookup={(r["backend"],r["chains"],r["metric"]):r for r in group_rows}
    configs=[(("physical-ssd",i),("host-ram",i)) for i in (1,16)]
    configs+=[((b,1),(b,16)) for b in ("physical-ssd","host-ram")]
    for left,right in configs:
        if left not in groups or right not in groups:
            continue
        for k in sorted({r["metric"] for r in group_rows}):
            if (*left,k) not in lookup or (*right,k) not in lookup:
                continue
            a,b=lookup[(*left,k)],lookup[(*right,k)]
            contrasts.append({"from_backend":left[0],"from_chains":left[1],"to_backend":right[0],"to_chains":right[1],
                              "metric":k,"from_process_mean":a["mean"],"to_process_mean":b["mean"],
                              "unpaired_mean_difference":b["mean"]-a["mean"],"from_median":a["median"],"to_median":b["median"],
                              "unpaired_median_difference":b["median"]-a["median"],
                              "from_range":str([a["min"],a["max"]]),"to_range":str([b["min"],b["max"]])})
    if contrasts:
        out_tsv(out/"descriptive-differences.tsv",contrasts)
    report={"status":"HISTORICAL_PARTIAL" if historical else "ANALYZED","samples":cases,"unit_and_limits":describe(),
            "groups":group_rows,"differences":contrasts,"process_count":len(cases),"parent_count":len(parents),
            "action_count":len(actions),"fixture_sha256":CHAIN_SHA,"index_sha256":sha(path),"protocol_sha256":sha(HERE/"protocol.json"),
            "analyzer_sha256":sha(Path(__file__)),"imported_review_helpers_sha256":sha(HERE.parents[1]/"validation/ram/r6/review_gate.py")}
    write(out/"analysis.json",report)
    return report


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest="mode",required=True)
    one=sub.add_parser("process")
    one.add_argument("--raw",required=True,type=Path)
    one.add_argument("--fixture",required=True,type=Path)
    one.add_argument("--backend",choices=("host-ram","physical-ssd"),required=True)
    one.add_argument("--chains",choices=(1,16),type=int,required=True)
    one.add_argument("--replay",type=Path)
    allcases=sub.add_parser("study")
    allcases.add_argument("--index",required=True,type=Path)
    for cmd in (one,allcases):
        cmd.add_argument("--historical",action="store_true")
        cmd.add_argument("--out",required=True,type=Path)
    args=parser.parse_args()
    if args.mode=="study":
        r=study(args.index,args.out,args.historical)
        print(r["status"],r["process_count"],r["parent_count"],r["action_count"])
    else:
        args.out.mkdir(parents=True)
        i={"id":args.raw.name,"backend":args.backend,"chains":args.chains,"rep":1,"order":1}
        c,p,j=analyze_one(args.raw,args.fixture,"ram" if args.backend=="host-ram" else "ssd",args.chains,
                          not args.historical,i,args.replay)
        write(args.out/"analysis.json",{"sample":c,"unit_and_limits":describe()})
        out_tsv(args.out/"requests.tsv",p)
        out_tsv(args.out/"actions.tsv",j)
