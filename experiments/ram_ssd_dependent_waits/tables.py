"""Render numerical tables from the registered processes, preserving process and request denominators."""
import csv
import json
from pathlib import Path
from statistics import mean, median
import sys


def tables(stage):
    def read(name): return json.loads((stage/name).read_bytes())
    def tsv(name):
        with (stage/name).open(encoding="utf-8") as f: return list(csv.DictReader(f,delimiter="\t"))
    analysis=read("analysis-001/analysis.json")
    cases=analysis["samples"]
    order=read("protocol.json")["schedule"]
    before=read("preaction-001/means.json")
    dist={(r["backend"],int(r["chains"]),r["metric"]):r for r in tsv("analysis-001/group-request-distributions.tsv")}
    def group(n,m):return [cases[x["id"]] for x in order if x["chains"]==n and x["backend"]==m]
    def interval(v,digits):
        return f"{median(v):.{digits}f}（{min(v):.{digits}f}–{max(v):.{digits}f}）"
    def table(headers,rows):
        return "\n".join(["| "+" | ".join(headers)+" |","|"+"|".join(["---"]*len(headers))+"|"]+
                         ["| "+" | ".join(map(str,row))+" |" for row in rows])
    def means(g,field):return mean(x["distributions"][field]["mean"] for x in g)/1000
    requests=tsv("analysis-001/requests.tsv")
    actions=tsv("analysis-001/actions.tsv")
    def peak(records,start,end):
        from collections import Counter
        changes=Counter()
        for r in records:
            a,z=int(r[start]),int(r[end])
            if z<a: raise ValueError("reversed interval")
            changes[a]+=1
            changes[z]-=1
        current=0
        maximum=0
        for t in sorted(changes):
            current+=changes[t]
            maximum=max(maximum,current)
        if current!=0: raise ValueError("open interval")
        return maximum
    group_rows=[]; pre_rows=[]; latency=[]; overlap=[]; memory=[]; distribution=[]; concurrency=[]
    for n in (1,16):
        for medium,title in (("host-ram","RAM"),("physical-ssd","SSD")):
            g=group(n,medium)
            get=lambda k:[s[k] for s in g]
            group_rows.append([title,n,n*8,interval([v/1e6 for v in get("gpu_first_chain_start_to_last_finish_ns")],3),
                interval([v/1e6 for v in get("host_launch_to_live_idle_ns")],3),interval(get("gpu_reqs_per_s"),0),
                interval(get("host_reqs_per_s"),0),interval([x["distributions"]["gpu_wanted_to_consume_ns"]["mean"]/1000 for x in g],1)])
            pre_rows.append([title,n]+[f"{means(g,k):.2f}" for k in ("admit_to_first_action_ns","admit_to_selection_ns",
                "selection_to_observed_eligibility_ns","eligible_to_queue_ns","first_queue_ns","first_dispatch_to_action_ns")])
            latency.append([title,n]+[f"{means(g,k):.2f}" for k in ("actual_service_sum_ns","between_actual_actions_ns","last_action_to_bytes_ns","payload_extra_wait_ns","permission_extra_wait_ns",
                "join_to_publish_ns","publish_to_ack_ns","gpu_seen_to_consume_ns")])
            vals=[before[s["identity"]["id"]] for s in g]
            overlap.append([title,n]+[f"{mean(v[k] for v in vals)/1000:.2f}" for k in ("other_native_overlap_before_first_ns",
                "after_permission_before_first_ns","own_native_after_permission_ns","remaining_payload_wait_ns")]+[
                interval([x["first_action_after_host_start_ns"]/1000 for x in g],1)])
            for field,short in (("admit_to_first_action_ns","受理到首动作"),("payload_extra_wait_ns","载荷额外等待"),("permission_extra_wait_ns","许可额外等待"),
                                ("publish_to_ack_ns","发布观测到 ACK"),("gpu_wanted_to_consume_ns","GPU 请求延迟")):
                d=dist[medium,n,field]
                distribution.append([title,n,short,d["count"],d["positive"],f"{float(d['median'])/1000:.2f}",f"{float(d['p95'])/1000:.2f}",f"{float(d['max'])/1000:.2f}"])
            def seq(k):return " / ".join(str(x[k]) for x in g)
            memory.append([title,n,seq("physical_action_count"),seq("physical_action_bytes"),seq("working_request_attempts"),
                           seq("underlying_working_allocations"),seq("scratch_peak_bytes"),seq("request_peak")])
            peaks=[]
            traffic=[]
            for s in g:
                name=s["identity"]["id"]
                rr=[r for r in requests if r["id"]==name]
                jj=[j for j in actions if j["id"]==name]
                peaks.append((peak(rr,"gpu_wanted_ns","gpu_consumed_ns"),peak(rr,"grant_host_ns","ack_host_ns"),
                              peak(jj,"queued_host_ns","consumed_host_ns"),peak(jj,"medium_begin_host_ns","medium_end_host_ns")))
                traffic.append(f"{s['sources'].get('nand',0)}+{s['sources'].get('cache',0)}")
            concurrency.append([title,n]+[" / ".join(str(v[k]) for v in peaks) for k in range(4)]+[" / ".join(traffic)])
    processes=[]
    for spec in order:
        s=cases[spec["id"]]
        d=s["distributions"]
        processes.append([spec["order"],spec["id"],s["requests"],f"{s['gpu_first_chain_start_to_last_finish_ns']/1e6:.4f}",
                          f"{s['host_launch_to_live_idle_ns']/1e6:.4f}",f"{s['gpu_reqs_per_s']:.0f}",f"{d['gpu_wanted_to_consume_ns']['mean']/1000:.2f}",
                          f"{d['admit_to_first_action_ns']['mean']/1000:.2f}",f"{d['payload_extra_wait_ns']['mean']/1000:.2f}"])
    return dict(
        completion=table(["后端","独立链","请求/进程","GPU 完工 ms","Host 完工 ms","GPU 请求/s","Host 请求/s","GPU 每请求均值 µs"],group_rows),
        pre=table(["后端","链","受理→首动作","受理→来源绑定","绑定→owner 观察到资格","资格→入队","队列→派发","派发→介质开始"],pre_rows),
        tail=table(["后端","链","本请求实际动作之和","动作之间","末动作→字节齐","载荷额外等待","许可额外等待","汇合→发布观测","发布观测→ACK","GPU 看见完成→消费"],latency),
        overlap=table(["后端","链","首动作前与其他 parent 原生服务相交","许可后至首动作","许可后自身原生服务","其余载荷等待","整次 launch→首个实际动作 µs，中位（范围）"],overlap),
        resources=table(["后端","链","原生动作数","原生读写字节","工作页申请次数","真实工作页分配次数","活跃读工作页峰值 B","Host 受理至发布在途峰值"],memory),
        concurrency=table(["后端","链","GPU 请求在途峰值","Host 槽租约峰值","排队至回收的介质作业峰值","原生动作执行峰值","模型来源 NAND+Cache 次数"],concurrency),
        distribution=table(["后端","链","时段","请求数","正值数","p50 µs","p95 µs","最大 µs"],distribution),
        processes=table(["顺序","进程 ID","请求","GPU ms","Host ms","GPU 请求/s","GPU 每请求 µs","首动作前 µs","载荷额外 µs"],processes))


if __name__=="__main__":
    result=tables(Path(sys.argv[1]).resolve(strict=True))
    with Path(sys.argv[2]).open("x",encoding="utf-8") as f: json.dump(result,f,indent=2,ensure_ascii=False)
