"""Reconstruct finite workload outcomes, media bindings, copies and model projections."""
import argparse
from collections import Counter, defaultdict
import csv
import hashlib
import json
from pathlib import Path
import struct


def need(value, message):
    if not value:
        raise ValueError(message)


def one(items, name):
    values=list(items)
    need(len(values)==1, f"{name}: expected one, observed {len(values)}")
    return values[0]


def project(left, right):
    need(len(left)==len(right),f"model projection length {len(left)} / {len(right)}")
    for idx,(a,b) in enumerate(zip(left,right)):
        need(a==b,f"model projection row {idx+1}: {a} / {b}")


def tsv(path):
    with path.open(encoding="utf-8",newline="") as f:
        return list(csv.DictReader(f,delimiter="\t"))


def expected_byte_image(seed, version):
    def sector(page, offset):
        header=struct.pack("<BBHI",1,version,page,offset)
        return header+hashlib.shake_256(seed.encode()+header).digest(56)
    return b"".join(sector(p,i) for p in (0,1) for i in range(0,4096,64))


def same_bytes(actual,expected,label):
    need(len(actual)==len(expected),f"{label} length {len(actual)} / {len(expected)}")
    for i,(a,b) in enumerate(zip(actual,expected)):
        need(a==b,f"{label} byte {i}: {a} / {b}")


def ingest(run, desc, inputs):
    trace=[json.loads(l) for l in (run/"model.jsonl").read_bytes().splitlines()]
    receipt=json.loads((run/"observe.json").read_bytes())
    manifest=json.loads((run/"input.json").read_bytes())
    expected_exit=2 if desc["name"] in ("pending","recovery-missing") else 0
    need(receipt["terminal"]=="wait returned" and receipt["observed_exit"]==expected_exit,"process terminal")
    need(manifest["workload"][1:]==desc["workload"] and manifest["overrides"]==desc["overrides"],"workload/config")
    need(manifest["binary_sha256"]==hashlib.sha256(Path(receipt["argv"][0]).read_bytes()).hexdigest(),"observer identity")
    need((run/"effective.ini").stat().st_size>128,"effective configuration")
    result=one((r for r in trace if r["type"]=="Result"),"Result")
    need(result["host_drained"] and result["device_drained"] and result["success"]==(expected_exit==0),"model drain")
    d=defaultdict(list)
    for row in trace: d[row["type"]].append(row)
    def keyed(kind): return {r["id"]:r for r in d[kind]}
    parents={int(line.split()[1]):int(line.split()[3]) for line in desc["workload"]}
    # Finite Host.load records definitions/releases; InputRegistered is an
    # incremental producer event exercised separately by the Host replay.
    for kind in ("GlobalDefined","GlobalReleased","GlobalFinished"):
        need(Counter(r["id"] for r in d[kind])==Counter(parents.keys()),"parent identities "+kind)
    need(Counter(r["id"] for r in d["WorkDefined"])==Counter(r["id"] for r in d["WorkFinished"]),"fragment terminal")
    need(Counter(r["parent"] for r in d["WorkDefined"])==Counter({p:n//64 for p,n in parents.items()}),"sector accounting")
    terminal=keyed("GlobalFinished")
    starts=keyed("AttemptStarted")
    links=keyed("AttemptLinked")
    work=keyed("WorkDefined")
    commands=[r for r in d["DeviceTrace"] if r["action"]=="accepted"]
    need(Counter(r["id"] for r in d["AttemptStarted"])==Counter(r["command"] for r in commands),"model accepted command count")
    need(Counter(w for link in links.values() if not link["replay"] for w in link["work"])==Counter(work.keys()),"missing or duplicate non-replay charge")
    reads={}
    for pid,source,ver,off,n in desc["expected"].get("reads",[]):
        read_cmd=one((c for c in commands if starts[c["command"]]["op"]==0 and
                      any(work[w]["parent"]==pid for w in links[c["command"]]["work"])),"read attempt")
        command=read_cmd["command"]
        if read_cmd.get("immediate_source")=="pending":
            derived="Pending" if terminal[pid]["success"] else "PendingWriteMissing"
        else:
            service=one((r for r in d["ReadServed"] if r["id"]==command),"read service")
            derived={0:"Cache",1:"Nand"}[service["kind"]]
        need((source,off)==(derived,starts[command]["local_byte"]),"independent model source or address")
        need(terminal[pid]["success"]==bool(n),"model read failure/success")
        reads[pid]=(source,ver,off,n,command)
    outcomes=[r["outcome"] for r in d["ProgramOutcome"]]
    if "program_outcomes" in desc["expected"]:
        need(outcomes==[0 if x=="Success" else 1 for x in desc["expected"]["program_outcomes"]],"program failure/recovery")
    if "replay_passes" in desc["expected"]:
        need(result["replay_passes"]==desc["expected"]["replay_passes"],"replay count")
    if "terminal_failure" in desc["expected"]:
        pid,reason=desc["expected"]["terminal_failure"]
        need(terminal[pid]["reason"]==reason and not terminal[pid]["success"],"recovery eligibility")
    for pid in desc["expected"].get("writes_success",[]): need(terminal[pid]["success"],"write terminal")
    totals=dict(model_rows=len(trace),parents=len(parents),sectors=len(work),accepted=len(commands),
                replay=sum(x["replay"] for x in links.values()),model_terminal_tick=result["at"],actions=0)
    return trace,reads,totals,terminal


def ordered(*times):
    need(list(times)==sorted(times),"early publication or release: "+str(times))


def data_check(run, desc, trace, reads, terminals, images, mode):
    client=tsv(run/"observer.tsv")
    life=tsv(run/"backing.bin.read.tsv")
    write=tsv(run/"backing.bin.model.tsv")
    ios=tsv(run/"backing.bin.io.tsv")
    parents=defaultdict(list)
    for r in life: parents[int(r["parent"])].append(r)
    jobs=defaultdict(list)
    for r in ios: jobs[(r["session"],r["job"],r["action"],r["extent"],r["generation"])].append(r)
    for key,legs in jobs.items():
        need([r["event"] for r in legs]==["submit","complete","terminal"],"unbalanced physical leg "+str(key))
        need(all(r["status"]=="Ok" for r in legs) and legs[-1]["expected_bytes"]==legs[-1]["actual_bytes"],"short action")
        ordered(*(int(r["wall_ns"]) for r in legs))
    if mode=="S":
        vol=(run/"backing.bin.volume.tsv").read_text().split("\t")
        need(Path(vol[0].removeprefix("\\\\?\\")).resolve()==(run/"backing.bin").resolve()
             and "dd9de56f-973a-448d-8500-984a57ecf416" in vol[1].lower() and int(vol[6])==4096,"native file/volume")
    else:
        mem=tsv(run/"backing.bin.memory.tsv")
        need(mem[-1]["event"]=="close" and all(int(mem[-1][k])==0 for k in ("registered_bytes","backing_bytes","valid_bytes","staging_bytes")),"RAM close")
    need(client[-1]["event"]=="closed","session close")
    resource=tsv(run/"resources.tsv")
    end=one((r for r in resource if r["event"]=="request-drain"),"request drain")
    need(all(int(end[k])==0 for k in ("outstanding","parents","result_bytes","tickets","captured_bytes")),"request resource leak")
    close=one((r for r in resource if r["event"]=="close"),"close snapshot")
    need(all(int(v)==0 for k,v in close.items() if k!="event"),"close resource leak")
    caches=tsv(run/"cache-pages.tsv")
    graphs=[]
    for pid,(source,ver,offset,n,command) in reads.items():
        rows=parents[pid]
        def row(event): return one((r for r in rows if r["event"]==event),str(pid)+" "+event)
        def at(event): return int(row(event)["wall_ns"])
        model=at("model-finished")
        published=at("external-ready" if n else "external-model-error")
        peek=one((r for r in client if r["event"]=="peek" and int(r["parent"])==pid),"public terminal")
        need(int(peek["model_tick"])==terminals[pid]["at"],"model completion timestamp")
        ordered(model,published,int(peek["host_ns"]),at("consumed"))
        actual=(run/f"result-{pid}.bin").read_bytes()
        same_bytes(actual,images[ver][offset:offset+n] if n else b"",f"{run.name} parent {pid}")
        usage=[r for r in resource if int(r["parent"])==pid]
        need([r["event"] for r in usage]==["before-consume","after-consume"] and
             int(usage[0]["parents"])-int(usage[1]["parents"])==1,"result slot release")
        graph=dict(parent=pid,model=model,publish=published,consume=at("consumed"),bytes=n,version=ver,command=command)
        if n:
            fixed=row("fixed")
            issued=row("source-read")
            need(issued["source"]==source.lower() and int(issued["command"])==command,"source binding")
            fields=("extent","allocation_generation","generation","epoch","nand_program","cache_slot","cache_generation")
            need(all(fixed[k]==issued[k] for k in fields if fixed[k]!=""),"generation/extent rebound")
            leg=one((v for k,v in jobs.items() if k[1:]==(issued["job"],"read",issued["extent"],issued["allocation_generation"])),"source allocation")
            ordered(at("fixed"),int(leg[0]["wall_ns"]),int(leg[1]["wall_ns"]),at("bytes-complete"),published)
            if source=="Nand":
                dest=row("cache-write")
                fill=one((v for k,v in jobs.items() if k[1:]==(dest["job"],"write",dest["extent"],dest["allocation_generation"])),"Cache fill")
                need(leg[1]["actual_bytes"]==fill[1]["actual_bytes"]=="4096","complete Cache fill")
                ordered(int(leg[1]["wall_ns"]),int(fill[0]["wall_ns"]),int(fill[1]["wall_ns"]),at("bytes-complete"))
            graph.update(source=source,offset=offset,allocation=[issued[k] for k in fields],job=issued["job"],
                         fixed=at("fixed"),action_start=int(leg[0]["wall_ns"]),action_end=int(leg[1]["wall_ns"]),bytes_ready=at("bytes-complete"))
            if source in ("Cache","Nand"):
                cache=one((r for r in caches if int(r["parent"])==pid),"Cache inspection")
                need((cache["slot"],cache["generation"],cache["program"])==(issued["cache_slot"],issued["cache_generation"],issued["nand_program"]),"Cache inspection identity")
                if desc["name"]=="late-retire" and pid==2:
                    need(cache["job"]=="-" and cache["file"]=="-","retired Cache exposed")
                else:
                    actual_page=(run/cache["file"]).read_bytes()
                    same_bytes(actual_page,images[ver][:4096],"whole Cache")
                    physical=one((v for k,v in jobs.items() if k[1:3]==(cache["job"],"read")),"Cache inspection leg")
                    need(physical[1]["actual_bytes"]=="4096" and physical[1]["region"]=="Cache","Cache readback origin")
        else:
            need(all(r["event"] not in ("external-ready","source-read") for r in rows),"failed fragment produced bytes")
        graphs.append(graph)
    # Every visible mapped page is physically read after workload. Determine the content
    # from the independent input's logical address, write version and successful model program.
    programs={r["operation"]:r for r in trace if r["type"]=="ProgramOutcome" and r["outcome"]==0}
    expected_pages={0:18 if desc["name"]=="late-retire" else 17}
    if desc["name"]=="recovery-full": expected_pages[1]=17
    page_rows=tsv(run/"pages.tsv")
    need(len(page_rows)==len(expected_pages),"missing complete mapped page")
    for p in page_rows:
        program=programs[int(p["program"])]
        page=program["dlu"]
        need(program["physical"][3:5]==[int(p["block"]),int(p["page"])] and program["erase_epoch"]==int(p["epoch"]),"wrong page generation")
        version=expected_pages.pop(page)
        same_bytes((run/p["file"]).read_bytes(),images[version][page*4096:(page+1)*4096],"whole NAND")
    for p in (r for r in write if r["event"]=="program-copy"):
        pairs=[v for k,v in jobs.items() if k[1]==p["job"]]
        need(len(pairs)==2 and {v[0]["region"] for v in pairs}=={"Pending","Nand"} and
             all(v[1]["actual_bytes"]=="4096" for v in pairs),"whole program copy")
    if desc["name"]=="late-retire":
        old,new=graphs
        mark=one((r for r in client if r["event"]=="release-old-source"),"old source release")
        ordered(old["fixed"],new["fixed"],int(mark["host_ns"]),old["action_start"])
        need(old["allocation"]!=new["allocation"],"late read used replacement")
    return graphs,len(jobs)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("matrix",type=Path)
    p.add_argument("repo",type=Path)
    p.add_argument("out",type=Path)
    p.add_argument("--pilot",action="store_true")
    args=p.parse_args()
    args.out.mkdir(parents=True)
    design=json.loads((args.repo/"validation/ram-r0/fixtures/design.json").read_bytes())
    images={v:expected_byte_image(design["F-BYTES"]["seed_ascii"],v) for v in (17,18)}
    records={}
    reps=1 if args.pilot else 2
    for case in design["F-MODEL"]["cases"]:
        ref=None
        for mode in ("M","R","S"):
            for repeat in range(1,reps+1):
                run=args.matrix/f"{case['name']}-{mode}-{repeat}"
                trace,reads,total,term=ingest(run,case,images)
                effective=(run/"effective.ini").read_bytes()
                if ref is None: ref,config=trace,effective
                project(ref,trace)
                need(config==effective,"effective config differs")
                if mode!="M":
                    total["joins"],total["actions"]=data_check(run,case,trace,reads,term,images,mode)
                records[run.name]=total
    (args.out/"matrix.json").write_text(json.dumps(records,indent=2),encoding="utf-8")
    print(f"{len(records)} samples, {sum(x['model_rows'] for x in records.values())} model rows, {sum(x['actions'] for x in records.values())} physical legs")


if __name__=="__main__":
    main()
