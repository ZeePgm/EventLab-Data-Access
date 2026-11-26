"""Independently audit R4 immutable matrix, binaries, retained data and producer replays."""
import argparse
from collections import Counter, defaultdict
import csv
import hashlib
import json
from pathlib import Path
import struct
import sys
import xml.etree.ElementTree as ET


CASES = ("capture-nand", "pending", "cold-then-cache", "late-retire", "recovery-full", "recovery-missing")


def need(ok, label):
    if not ok:
        raise ValueError(label)


def readj(path):
    return json.loads(path.read_bytes())


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def tsv(path):
    with path.open(encoding="utf-8-sig",newline="") as stream:
        return list(csv.DictReader(stream,delimiter="\t"))


def stream(path):
    return [json.loads(line) for line in path.read_bytes().splitlines()]


def ix(records, *columns):
    table=defaultdict(list)
    for row in records:
        table[tuple(row[c] for c in columns)].append(row)
    return table


def unit(iterable, label):
    records=list(iterable)
    need(len(records)==1,f"{label} cardinality {len(records)}")
    return records[0]


def pick(table, *key):
    return unit(table[key],str(key))


def ns(row):
    return int(row.get("wall_ns",row.get("host_ns")))


def before(*points):
    need(all(a<=b for a,b in zip(points,points[1:])),f"early publish or release {points}")


def image(version):
    result=bytearray()
    for page in (0,1):
        for offset in range(0,4096,64):
            key=struct.pack("<BBHI",1,version,page,offset)
            result.extend(key+hashlib.shake_256(b"EventLab-R0.1/bytes/"+key).digest(56))
    return bytes(result)


def compare(actual,want,label):
    need(len(actual)==len(want),f"{label}: length {len(actual)} vs {len(want)}")
    for i,(a,b) in enumerate(zip(actual,want)):
        need(a==b,f"{label}: first difference {i}, {a!r} vs {b!r}")


def cmd(path,expected):
    data=readj(path)
    status=data.get("observed_exit",data.get("code",data.get("exit_code")))
    need(status==expected and not data.get("timed_out",False) and data["pid"]>0,f"process {path} exit {status}")
    if "log_sha256" in data:
        need(digest(path.with_suffix(".log"))==data["log_sha256"],f"log hash {path}")
    return data["argv"]


def requests(fixture,case):
    data={}
    for line in (fixture/"F-MODEL"/(case+".txt")).read_text().splitlines()[1:]:
        name,pid,off,n,*params=line.split()
        data[int(pid)]=(int(name=="WRITE"),int(off),int(n),dict(x.split("=") for x in params))
    return data


def model(rows,req,oracle,case):
    tab=ix(rows,"type")
    end=pick(tab,"Result")
    need(pick(tab,"StreamEnd")["stop_reason"]=="Completed" and end["host_drained"] and end["device_drained"],"model drain")
    seq=[r["sequence"] for r in rows if "sequence" in r]
    compare(seq,list(range(1,len(seq)+1)),"statistics event sequence")
    sets={k:ix(tab[k,],"id") for k in ("GlobalDefined","GlobalReleased","GlobalFinished","WorkDefined","WorkFinished","AttemptStarted","AttemptLinked","AttemptDelivered")}
    def lookup(k,id):
        return pick(sets[k],id)
    for k in ("GlobalDefined","GlobalReleased","GlobalFinished"):
        compare(sorted(p[0] for p in sets[k]),sorted(req),k+" parent identities")
    expected_sectors=[]
    for pid,(op,addr,count,params) in req.items():
        defined=lookup("GlobalDefined",pid)
        need((defined["op"],defined["bytes"])==(op,count),f"parent definition {pid}")
        accepted=lookup("GlobalReleased",pid)
        floor=int(params.get("at",0))
        need(accepted["at"]==floor,f"release input {pid}")
        expected_sectors.extend((pid,addr+i) for i in range(0,count,64))
    work={}
    for r in tab["WorkDefined",]:
        wid,pid=r["id"],r["parent"]
        need(wid not in work and r["content"]==(int(req[pid][3]["content"]) if "content" in req[pid][3] else None),"sector identity/content")
        work[wid]=r
        need(lookup("WorkFinished",wid)["success"]==lookup("GlobalFinished",pid)["success"],"sector terminal")
    compare(sorted((x["parent"],x["local_byte"]) for x in work.values()), sorted(expected_sectors),"sector ranges")
    compare(sorted(k[0] for k in sets["WorkFinished"]), sorted(work),"work terminal multiplicity")
    accepts=[r for r in tab["DeviceTrace",] if r["action"]=="accepted"]
    charged=[]
    commands={}
    for a in accepts:
        cid=a["command"]
        need(cid not in commands, "duplicate accepted command")
        start=lookup("AttemptStarted",cid)
        link=lookup("AttemptLinked",cid)
        lookup("AttemptDelivered",cid)
        if link["replay"]:
            need(not link["work"] and link["replay_pass"]==1,"recovery charged parent sectors twice")
        else:
            charged.extend(link["work"])
            for wid in link["work"]:
                params=req[work[wid]["parent"]][3]
                if "after" in params:
                    need(start["at"]>=lookup("GlobalFinished",int(params["after"]))["at"],"dependency bypass at issue")
        commands[cid]=(start,link,a)
    compare(sorted(charged),sorted(work),"accepted work-sector charges")
    need(len(commands)==len(tab["AttemptStarted",])==len(tab["AttemptLinked",])==len(tab["AttemptDelivered",]),"attempt totals")
    reads={}
    need(end["success"]==(case not in ("pending","recovery-missing")),"model workload success or error missing")
    for pid,source,version,offset,count in oracle.get("reads",[]):
        start,link,a=unit((v for v in commands.values() if v[0]["op"]==0 and
                        any(work[w]["parent"]==pid for w in v[1]["work"])),f"read model attempt {pid}")
        if a.get("immediate_source")=="pending":
            kind="Pending" if (int(a["received_mask"],2)>>(offset//64))&1 else "PendingWriteMissing"
        else:
            served=unit((x for x in tab["ReadServed",] if x["id"]==start["id"]),f"read served {pid}")
            kind={0:"Cache",1:"Nand"}.get(served["kind"])
        need((kind,start["local_byte"],lookup("GlobalFinished",pid)["success"])==(source,offset,bool(count)),f"independent model source {pid}")
        reads[pid]=(source,version,offset,count,start["id"])
    programs={x["operation"]:x for x in tab["ProgramOutcome",]}
    failed=[x for x in programs.values() if x["outcome"]!=0]
    replay=[st["local_byte"] for st,link,_ in commands.values() if link["replay"]]
    if case.startswith("recovery-"):
        need(len(failed)==1 and failed[0]["dlu"]==1 and end["recovery_tasks"]==1, "fault and retention input")
        retained=128 if case=="recovery-full" else 127
        bounds=list(range(128))[-retained:]
        need(([0,4096] if len(bounds)==128 else [])==replay,"eligibility vs real replay")
        result=lookup("GlobalFinished",2)
        need(result["success"]==(len(bounds)==128) and result["reason"]==("" if len(bounds)==128 else "MissingRecoveryData"),
             "retention eligibility vs terminal")
        need(end["replay_commands"]==len(replay) and end["replay_passes"]==int(bool(replay)),"recovery accounting")
    else:
        need(not failed and not replay,"unexpected recovery")
    return reads,programs,{k:lookup("GlobalFinished",k) for k in req},dict(parents=len(req),sectors=len(charged),
            attempts=len(commands),replay_commands=len(replay),model_rows=len(rows),terminal_tick=end["at"])


def physical(run,mode):
    ios=tsv(run/"backing.bin.io.tsv")
    jobs={}
    actions=[]
    for key,seq in ix(ios,"job","action","region").items():
        need([r["event"] for r in seq]==["submit","complete","terminal"],f"bad native lifecycle {key}")
        a,b,c=seq
        identity=("session","job_slot","extent","generation","offset","expected_bytes")
        need(all(a[k]==b[k]==c[k] for k in identity) and
             all(r["status"]=="Ok" and r["system_error"]=="0" for r in seq) and
             b["actual_bytes"]==c["actual_bytes"]==a["expected_bytes"] and a["actual_bytes"]=="0",f"short/rebound native {key}")
        before(ns(a),ns(b),ns(c))
        jobs[key]=seq
        actions.append((a,b))
    if mode=="S":
        vol=(run/"backing.bin.volume.tsv").read_text().strip().split("\t")
        need(Path(vol[0].removeprefix("\\\\?\\")).resolve()==(run/"backing.bin").resolve() and
             "dd9de56f-973a-448d-8500-984a57ecf416" in vol[1].lower() and int(vol[2])==(run/"backing.bin").stat().st_size
             and int(vol[6])==4096 and all(int(r["actual_bytes"])==4096 and int(r["offset"])%4096==0 for _,r in actions),
             "SSD file, volume or native alignment")
    else:
        mem=tsv(run/"backing.bin.memory.tsv")
        ledger=ix(mem,"session","slot","generation")
        claims=set()
        for a,b in actions:
            group=ledger[a["session"],a["extent"],a["generation"]]
            reg=unit((r for r in group if r["event"]=="register"),"allocation register")
            end=unit((r for r in group if r["event"]=="unregister"),"allocation unregister")
            kinds=("read","copy-source") if b["action"]=="read" else ("write","copy-destination")
            native=unit((r for r in group if r["event"] in kinds and ns(a)<=ns(r)<=ns(b) and
                int(r["offset"])==int(b["offset"])%4096 and r["bytes"]==b["actual_bytes"]),"RAM native operation")
            need(id(native) not in claims,"RAM action charged twice")
            claims.add(id(native))
            before(ns(reg),ns(a),ns(native),ns(b),ns(end))
        physical_count=sum(r["event"] in ("read","copy-source","write","copy-destination") for r in mem)
        need(len(claims)==physical_count and mem[-1]["event"]=="close" and all(int(mem[-1][k])==0
                for k in ("backing_bytes","staging_bytes","registered_bytes","reserved_bytes","valid_bytes")),"RAM unclaimed action or leak")
    return jobs


def data(run,mode,case,req,reads,programs,term,pilot):
    client=tsv(run/"observer.tsv")
    user=ix(client,"parent","event")
    journals=tsv(run/"backing.bin.model.tsv")
    book=ix(journals,"operation","event")
    read_log=ix(tsv(run/"backing.bin.read.tsv"),"parent","event")
    jobs=physical(run,mode)
    attributed=[]
    done=pick(user,"0","closed")
    addr=lambda r:(r["extent"],r["generation"])
    program_nand={}
    for op,m in programs.items():
        issued=pick(book,str(op),"program-issued")
        tag="program-success" if m["outcome"]==0 else "program-model-failure"
        verdict=pick(book,str(op),tag)
        copy=pick(book,str(op),"program-copy")
        ready=pick(book,str(op),"program-bytes-ready")
        need(copy["job"]==ready["job"] and all(int(r["dlu"])==m["dlu"] and int(r["epoch"])==m["erase_epoch"] and
            int(r["generation"])==m["generation"] and int(r["mask"])==2**64-1 for r in (issued,verdict,copy,ready)),"program identity/coverage")
        pending=jobs[copy["job"],"read","Pending"][1]
        nand=jobs[copy["job"],"write","Nand"][1]
        attributed.extend(((copy["job"],"read","Pending"),(copy["job"],"write","Nand")))
        need(nand["actual_bytes"]==pending["actual_bytes"]=="4096" and nand["offset"]==issued["extent_offset"],"program allocation bytes")
        fills=[jobs[r["job"],"write","Pending"][1] for r in journals if r["event"]=="pending-write" and r["generation"]==issued["generation"]]
        need(fills and all(addr(f)==addr(pending) and ns(f)<=ns(pending) for f in fills),"source Pending generation for program")
        before(ns(nand),ns(ready),ns(done))
        program_nand[op]=nand
    earliest_action=min(ns(seq[0]) for seq in jobs.values())
    for pid,(op,off,n,params) in req.items():
        if op:
            capture=pick(user,str(pid),"captured-and-overwritten")
            terminal=pick(user,str(pid),"write-terminal")
            need(int(capture["bytes"])==n and int(terminal["model_tick"])==term[pid]["at"] and
                 int(terminal["state"])==(2 if term[pid]["success"] else 3),"write terminal model/byte state")
            before(ns(capture),earliest_action,ns(terminal),ns(done))
            if term[pid]["success"]:
                committed=unit((r for r in journals if r["event"]=="global-commit" and r["parent"]==str(pid)),"write physical commit")
                before(ns(committed),ns(terminal))
    bind={}
    covered=[]
    for pid,(src,version,offset,n,cmdid) in reads.items():
        key=str(pid)
        model_done=pick(read_log,key,"model-finished")
        peek=pick(user,key,"peek")
        pub=pick(read_log,key,"external-ready" if n else "external-model-error")
        consumed=pick(read_log,key,"consumed")
        before(ns(model_done),ns(pub),ns(peek),ns(consumed),ns(pick(user,key,"consumed")),ns(done))
        need(int(peek["model_tick"])==int(model_done["tick"])==term[pid]["at"] and int(peek["bytes"])==n,"public completion")
        want=image(version)[offset:offset+n] if n else b""
        compare((run/f"result-{pid}.bin").read_bytes(),want,f"effective parent {pid} bytes")
        if not n:
            need(not read_log[key,"source-read"] and not read_log[key,"bytes-complete"],"ineligible source materialized")
            continue
        fixed=pick(read_log,key,"fixed")
        actual=pick(read_log,key,"source-read")
        need(fixed["source"]==actual["source"]==src.lower() and int(fixed["command"])==cmdid and
             all(fixed[f]==actual[f] for f in ("command","extent","allocation_generation","epoch","generation","file_offset",
                  "nand_program","cache_slot","cache_generation","page_offset")),"source changed from selection")
        start,io,terminal=jobs[actual["job"],"read",src]
        attributed.append((actual["job"],"read",src))
        need((io["extent"],io["generation"])==(actual["extent"],actual["allocation_generation"]),"unrelated physical source allocation")
        if src in ("Nand","Cache"):
            need(int(actual["page_offset"])==offset%4096,"wrong page byte range")
            operation=int(actual["nand_program"])
            authority=programs[operation]
            need(authority["outcome"]==0 and authority["erase_epoch"]==int(actual["epoch"]) and authority["dlu"]==offset//4096,
                 "unpublished NAND outcome")
            if src=="Nand":
                need(addr(io)==addr(program_nand[operation]) and io["offset"]==program_nand[operation]["offset"] and
                     io["actual_bytes"]=="4096","read NAND from wrong program allocation")
                cache=pick(read_log,key,"cache-write")
                start_cache,fill,_=jobs[cache["job"],"write","Cache"]
                attributed.append((cache["job"],"write","Cache"))
                need(fill["actual_bytes"]=="4096" and (fill["extent"],fill["generation"])==(cache["extent"],cache["allocation_generation"]),"Cache fill allocation")
                before(ns(io),ns(start_cache),ns(fill),ns(pick(read_log,key,"bytes-complete")))
                bind[operation]=fill
            else:
                x=bind[operation]
                need(addr(x)==addr(io),"retrieved wrong Cache incarnation")
                before(ns(x),ns(io))
        if mode=="R" and src!="Nand":
            need(int(io["actual_bytes"])==64 and int(io["offset"])==int(actual["file_offset"])+offset%4096,"RAM sector range")
        if mode=="S" or src=="Nand":
            need(io["offset"]==actual["file_offset"],"wrong block offset")
        before(ns(fixed),ns(start),ns(io),ns(pick(read_log,key,"bytes-complete")),ns(pub))
        covered.append(dict(parent=pid,source=src,version=version,logical_offset=offset,job=io["job"],
                 allocation=addr(io),model_tick=int(model_done["tick"]),fixed_ns=ns(fixed),physical_start=ns(start),
                 physical_end=ns(io),model_ns=ns(model_done),external_ns=ns(pub),consume_ns=ns(consumed)))
    if case=="late-retire":
        a,b=covered
        before(a["fixed_ns"],b["fixed_ns"],ns(pick(user,"2","release-old-source")),a["physical_start"])
        need(a["allocation"]!=b["allocation"],"late read rebound to overwritten source")
    # The fault on the second nominal program leaves old page 0 physically present.
    intended={0:18 if case=="late-retire" else 17}
    if case=="recovery-full":
        intended[1]=17
    observed_pages=[]
    for page in tsv(run/"pages.tsv"):
        op=int(page["program"])
        m=programs[op]
        logical=m["dlu"]
        need(logical in intended and m["outcome"]==0 and m["physical"][3:5]==[int(page["block"]),int(page["page"])]
             and int(page["epoch"])==m["erase_epoch"],"NAND residual or incorrect mapping")
        version=intended.pop(logical)
        want=image(version)[4096*logical:4096*(logical+1)]
        compare((run/page["file"]).read_bytes(),want,"whole page "+page["file"])
        if mode=="S":
            at=int(program_nand[op]["offset"])
            with (run/"backing.bin").open("rb") as disk:
                disk.seek(at)
                compare(disk.read(4096),want,"physical file after close")
        observed_pages.append(dict(dlu=logical,version=version,operation=op,epoch=m["erase_epoch"]))
        page_reads=[key for key,seq in jobs.items() if key not in attributed and key[1:]==("read","Nand")
                    and addr(seq[1])==addr(program_nand[op])]
        attributed.append(unit(page_reads,"native published page readback"))
    need(not intended,"missing published page")
    if not pilot:
        resources=ix(tsv(run/"resources.tsv"),"event","parent")
        for pid,(_,_,_,length,_) in reads.items():
            a,b=[pick(resources,e,str(pid)) for e in ("before-consume","after-consume")]
            need(int(a["parents"])-int(b["parents"])==1 and int(a["result_bytes"])-int(b["result_bytes"])==req[pid][2],
                 "one parent reservation not returned at consume")
        for label in ("request-drain","close"):
            r=pick(resources,label,"0")
            fields=set(r)-{"event","parent"}
            if label=="request-drain":
                fields.discard("extents")
            need(all(int(r[k])==0 for k in fields),f"{label} resource leak")
        cache_rows=ix(tsv(run/"cache-pages.tsv"),"parent")
        for pid,(src,version,offset,n,cid) in reads.items():
            if src not in ("Cache","Nand"):
                need(not cache_rows[str(pid),],"unexpected cached page")
                continue
            rec=pick(cache_rows,str(pid))
            fixed=pick(read_log,str(pid),"fixed")
            need((rec["slot"],rec["generation"],rec["program"])==(fixed["cache_slot"],fixed["cache_generation"],fixed["nand_program"]),
                 "cache readback wrong model identity")
            if case=="late-retire" and pid==2:
                need(rec["job"]==rec["file"]=="-","retired tag remained addressable")
                continue
            fill=bind[int(rec["program"])]
            _,physical_cache,_=jobs[rec["job"],"read","Cache"]
            attributed.append((rec["job"],"read","Cache"))
            need(addr(physical_cache)==addr(fill) and physical_cache["actual_bytes"]=="4096","cache readback rebound")
            compare((run/rec["file"]).read_bytes(),image(version)[(offset//4096)*4096:(offset//4096+1)*4096],"whole Cache")
    for tag,kind,region in (("input-read","read","InputRetention"),("pending-write","write","Pending")):
        for step in (r for r in journals if r["event"]==tag):
            key=(step["job"],kind,region)
            actual=jobs[key][1]
            if mode=="R" and kind=="read":
                need(int(actual["offset"])//4096==int(step["extent_offset"])//4096,"retained input action page")
            attributed.append(key)
    input_writes=[k for k in jobs if k[1:]==("write","InputRetention")]
    pages={addr(jobs[k][1]) for k in input_writes}
    ranges={sector//4096 for op,addr0,n,params in req.values() if op for sector in range(addr0,addr0+n,64)}
    count=len(ranges)+(1 if case=="late-retire" else 0)
    need(len(input_writes)==len(pages)==count,"input retention snapshot charge")
    for k in (k for k in attributed if k[1:]==("read","InputRetention")):
        read=jobs[k][1]
        need(any(addr(jobs[w][1])==addr(read) and ns(jobs[w][1])<=ns(read) for w in input_writes),
             "retention read without matching earlier captured allocation")
    attributed.extend(input_writes)
    compare(sorted(attributed),sorted(jobs),"all native operations individually charged")
    return dict(physical_actions=len(jobs),parents_with_data=covered,whole_pages=observed_pages)


def matrix_review(repo,matrix,pilot):
    protocol=readj(matrix/"protocol.json")
    fixture=matrix/"fixtures"
    frozen=repo/"validation/ram-r0/fixtures"
    cmd(matrix/"volume.json",0)
    volume=readj(matrix/"volume.log")
    need(volume["media"]=="SSD" and volume["model"]=="Predator SSD GM7 1TB" and
         "dd9de56f-973a-448d-8500-984a57ecf416" in volume["volume_guid_path"].lower()
         and Path(volume["root"])==matrix,"physical SSD record")
    cmd(matrix/"generate.json",0)
    need(protocol["fixture_sha256"]==digest(fixture/"manifest.json"),"generated manifest receipt")
    for row in readj(frozen/"manifest.json"):
        need(digest(fixture/row["path"])==row["sha256"],"R0 fixture "+row["path"])
    for version in (17,18):
        compare((fixture/f"F-BYTES/object-1-v{version}.bin").read_bytes(),image(version),"frozen sector image")
    reps=1 if pilot else 2
    need(protocol["repetitions"]==reps and set(protocol["scenarios"])==set(CASES),"matrix coverage protocol")
    for path,bound in protocol["core_and_observers"].items():
        need(Path(path).is_absolute() and digest(Path(path))==bound,"bound source or executable changed "+path)
    report={}
    for case in CASES:
        workload=fixture/"F-MODEL"/(case+".txt")
        oracle_path=fixture/"F-MODEL"/(case+".expected.json")
        expected=readj(oracle_path)
        req=requests(fixture,case)
        design=unit((x for x in readj(frozen/"design.json")["F-MODEL"]["cases"] if x["name"]==case),"frozen case")
        ref=None
        for mode in ("M","R","S"):
            for repeat in range(1,reps+1):
                run=matrix/f"{case}-{mode}-{repeat}"
                manifest=readj(run/"input.json")
                argv=cmd(run/"observe.json",2 if case in ("pending","recovery-missing") else 0)
                exe=Path(argv[0])
                need((manifest["scenario"],manifest["mode"],manifest["repeat"])==(case,mode,repeat) and
                     manifest["workload"]==workload.read_text().splitlines() and manifest["overrides"]==design["overrides"]
                     and manifest["workload_sha256"]==digest(workload) and manifest["oracle_sha256"]==digest(oracle_path)
                     and manifest["config_sha256"]==digest(fixture/"F-MODEL/small.ini") and
                     manifest["binary_sha256"]==digest(exe)==protocol["core_and_observers"][str(exe)],"input and executable binding")
                if mode=="M":
                    need(exe.name=="ram_model.exe" and Path(argv[1])==fixture/"F-MODEL/small.ini" and Path(argv[2])==workload and
                         Path(argv[3])==run/"model.jsonl" and argv[5:]==design["overrides"] and not list(run.glob("backing*")),"model-only inputs")
                else:
                    need(exe.name=="ram_data.exe" and argv[1]=={"R":"host-ram","S":"physical-ssd"}[mode] and
                         Path(argv[2])==fixture and argv[3]==case and Path(argv[4])==run and Path(argv[5])==fixture/"F-MODEL/small.ini" and
                         argv[6:]==design["overrides"],"data-path input or backend")
                tr=stream(run/"model.jsonl")
                effective=(run/"effective.ini").read_bytes()
                if ref is None:
                    ref,config=tr,effective
                else:
                    compare(tr,ref,"full model projection "+run.name)
                    compare(effective,config,"effective configuration "+run.name)
                reads,programs,term,counts=model(tr,req,expected,case)
                extra={} if mode=="M" else data(run,mode,case,req,reads,programs,term,pilot)
                report[run.name]=dict(**counts,**extra,raw_model=digest(run/"model.jsonl"),input=digest(run/"input.json"))
    need(len(report)==6*3*reps,"matrix sample cardinality")
    return report


def live_check(rows,trace,root):
    tab=ix(trace,"type")
    accepted=[]
    refusals=[]
    free=True
    owner=None
    now=0
    advances=[]
    ack=[]
    closed=False
    for r in rows:
        event=r["event"]
        pid=int(r["parent"])
        requested=int(r["requested"])
        start=int(r["before"])
        after=int(r["after"])
        if event=="advance":
            need(now==start<=requested==after and r["accepted_at_floor"]=="1","crossed known arrival")
            advances.append(requested)
            now=after
            continue
        if closed:
            need(event=="ack" and pid==4 and start>=now,"producer action after close")
        else:
            need(start==after==now==requested,"backdated or advanced live input")
        if event=="accepted":
            if pid>1:
                need(free,"unreleased result used by accepted retry")
                owner,free=pid,False
            accepted.append((pid,int(r["offered"]),requested,int(r["offset"])))
        elif event=="backpressured":
            need(not free and owner!=pid,"failed offer without occupied credit")
            refusals.append((pid,int(r["offered"]),requested))
        elif event=="ack":
            need(owner==pid,"missing or wrong result ACK")
            ack.append(pid)
            owner,free=None,True
        elif event=="write-ack":
            need(pid==1 and requested==2000000,"wrong write receipt")
        elif event=="close":
            need(not closed,"close repeated")
            closed=True
        else:
            raise ValueError("unknown producer event "+event)
    compare(advances,[2000000,2500000,3000000],"known arrivals")
    need(free and closed and ack==[2,3,4],"incomplete producer credits")
    expected=[(1,0,0,0),(2,2000000,2000000,0),(3,2000000,2500000,64),
              (4,2500000,3000000,128+64*(image(17)[8]%4))]
    compare(accepted,expected,"recorded wall-feedback-derived admissions")
    compare(refusals,[(3,2000000,2000000),(3,2000000,2500000),(4,2500000,2500000)],"unaccepted charges")
    compare([(x["id"],x["offered"],x["registered"]) for x in tab["InputRegistered",]],[x[:3] for x in accepted],"registered IDs, floors")
    compare([(x["id"],x["at"]) for x in tab["GlobalReleased",]],[(x[0],x[2]) for x in accepted],"released input")
    compare([x["id"] for x in tab["GlobalFinished",] if x["success"]],[1,2,3,4],"live model terminal")
    for pid,_,_,off in accepted[1:]:
        compare((root/f"read-{pid}.bin").read_bytes(),image(17)[off:off+64],"live parent byte "+str(pid))
    return dict(events=len(trace),advances=advances,retries=refusals,accepted=accepted,acks=ack)


def online_review(matrix,online,formal):
    results={}
    for backend in ("host-ram","physical-ssd"):
        root=online/backend
        live=root/"live"
        producer=live/"producer.tsv"
        for name in ("live","replay","bad-replay"):
            argv=cmd(root/(name+"-command.json"),0)
            if formal:
                need(Path(argv[2])==matrix/"fixtures","online fixture binding")
            if name=="live":
                need(argv[1]==backend and Path(argv[3])==live,"online live binding")
            elif name=="replay":
                need(Path(argv[1])==producer and Path(argv[3])==root/"replay","producer replay binding")
        recorded=tsv(producer)
        trace=stream(live/"online.jsonl")
        results[backend]=live_check(recorded,trace,live)
        compare(stream(root/"replay/online.jsonl"),trace,"own producer replay "+backend)
        dropped=tsv(root/"missing-feedback/input.tsv")
        compare(dropped,[r for r in recorded if not (r["parent"]=="4" and r["event"]=="accepted")],"negative missing accepted")
        damaged=stream(root/"missing-feedback/online.jsonl")
        need(damaged!=trace and not any(x["type"]=="InputRegistered" and x["id"]==4 for x in damaged),"ignored missing accepted control")
        adverse=[("missing-ack",[r for r in recorded if not (r["parent"]=="2" and r["event"]=="ack")],"unreleased result"),
                 ("wrong-floor",[dict(r,after="2000001") if r["event"]=="advance" and r["before"]=="0" else r for r in recorded],"crossed known arrival")]
        for name,changed,message in adverse:
            try:
                live_check(changed,trace,live)
            except ValueError as e:
                need(message in str(e),"wrong negative cause "+str(e))
            else:
                raise ValueError("missing negative detection "+name)
    return results


def links(repo,build,matrix,online):
    source=readj(build/"source.json")
    products=readj(build/"products.json")
    protocol=readj(matrix/"protocol.json")
    need(source["head"]==protocol["source"],"build head differs from finite run")
    for p,d in source["files"].items():
        need(digest(Path(p))==d,"source during build "+p)
    defs=dict(source["files"])
    libs={Path(p).name.lower(): Path(p) for p in defs if p.lower().endswith(".lib")}
    model_source=repo/"acceptance/p0/fixtures/observer.cpp"
    text=model_source.read_text(encoding="utf-8")
    need("std::ifstream config(argv[1]), input(argv[2])" in text and "SimulationRunner" in text and
         all(k not in text for k in ("data/","SsdStore","RamStore","ReadLifecycle","model.jsonl","ByteStore")),"model dependency isolation")
    def dependency_ok(line,actual_reads,expected_core,expected_data):
        return (all(str(path).lower() in trace for path in (expected_core,libs["hbf_eventlab_workload_io.lib"])
                    for trace in (line,actual_reads)) and
                all(("hbf_eventlab_data.lib" in trace)==expected_data for trace in (line,actual_reads)))
    for name,is_data in (("ram_model",False),("ram_data",True),("ram_online",True),("ram_replay",False)):
        f=build/f"build/{name}.dir/Release/{name}.tlog/link.command.1.tlog"
        line=f.read_text(encoding="utf-16").lower()
        actual_reads=f.with_name("link.read.1.tlog").read_text(encoding="utf-16").lower()
        compile_command=f.with_name("CL.command.1.tlog").read_text(encoding="utf-16").lower()
        if name=="ram_model":
            need(str(model_source).lower() in compile_command and "data_observer.cpp" not in compile_command,
                 "M compiled from a data frontend")
        if name=="ram_replay":
            need("online.cpp" in compile_command and "ram_live" not in compile_command,"replay executable links live producer")
        need(dependency_ok(line,actual_reads,libs["hbf_eventlab.lib"],is_data),
             "model and data linker boundaries "+name)
        if name=="ram_data":
            need(not dependency_ok(line,actual_reads,libs["hbf_eventlab.lib"],False),"wrong model source accepted")
        if name=="ram_model":
            other=matrix.parent.parent/"r2/build/eventlab/hbf_eventlab.lib"
            need(other.is_file() and not dependency_ok(line,actual_reads,other,False),"wrong core accepted")
        exe=build/f"build/Release/{name}.exe"
        need(digest(exe)==products[exe.name],"executable fingerprint")
        if name in ("ram_model","ram_data"):
            need(protocol["core_and_observers"][str(exe)]==products[exe.name],"wrong matrix observer build")
        else:
            for backend in ("host-ram","physical-ssd"):
                receipt=online/backend/("live-command.json" if name=="ram_online" else "replay-command.json")
                need(Path(readj(receipt)["argv"][0])==exe,"wrong replay build")
    return dict(head=source["head"],components=source["files"],products=products)


def regressions(root):
    suite=root/"runs/ctest-001"
    expected=(root/"affected-ctest.txt").read_text().splitlines()
    compare(sorted((suite/"required.txt").read_text().splitlines()),sorted(expected),"frozen regression scope")
    receipt=readj(suite/"ctest.json")
    need(receipt["exit_code"]==0 and not receipt["reason"] and digest(suite/"ctest.log")==receipt["sha256"],"ctest process or log")
    def cases(path):
        xml=ET.parse(path).getroot()
        record={}
        for t in xml.findall(".//testcase"):
            name=t.get("name")
            need(name not in record,"duplicate JUnit "+name)
            record[name]=t.get("status")=="run" and all(t.find(s) is None for s in ("failure","error","skipped","disabled"))
        return record
    results=cases(suite/"results.xml")
    baseline=cases(root.parent/"r3/runs/ctest-001/results.xml")
    previous=cases(root.parent/"r3/repair-001/runs/ctest-001/results.xml")
    compare(sorted(results),sorted(expected),"required vs actual named JUnit")
    need(expected and all(results[n] and baseline[n] and previous[n] for n in expected),"affected named baseline absent, failed or skipped")
    return dict(count=len(expected),names=sorted(expected),junit_sha256=digest(suite/"results.xml"))


def controls(matrix,root,pilot):
    evidence={}
    def rejected(name,needle,fn):
        try:
            fn()
        except ValueError as exc:
            need(needle in str(exc),name+" unexpected check "+str(exc))
            evidence[name]=str(exc)
        else:
            raise ValueError("undetected mutation "+name)
    fixture=matrix/"fixtures"
    for name,reason in (("early-publish","early publish"),("early-release","early publish"),("missing-sector","effective parent"),
             ("wrong-version","effective parent"),("missing-parent","statistics event sequence"),
             ("duplicate-accept","duplicate accepted command"),("missing-retention-bypass","sector terminal")):
        case="recovery-missing" if name=="missing-retention-bypass" else "capture-nand"
        directory=root/name
        def recalculate():
            req=requests(fixture,case)
            reads,programs,term,_=model(stream(directory/"model.jsonl"),req,
                                    readj(fixture/"F-MODEL"/(case+".expected.json")),case)
            data(directory,"R",case,req,reads,programs,term,pilot)
        rejected(name,reason,recalculate)
    ref=stream(matrix/"capture-nand-M-1/model.jsonl")
    for field in ("kind","at"):
        pairs=[]
        for mode in ("R","S"):
            candidate=stream(matrix/f"capture-nand-{mode}-1/model.jsonl")
            target=unit((r for r in candidate if r["type"]=="ReadServed"),"negative read service")
            target[field]+=1
            pairs.append(candidate)
            rejected("both-wrong-"+field+"-"+mode,"first difference",lambda:compare(candidate,ref,"independent M"))
        compare(pairs[0],pairs[1],"same corruption shared by R/S")
    for model_done,physical_done in ((4,8),(8,4)):
        before(model_done,9,10)
        before(physical_done,9,10)
    return evidence


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--repo",type=Path,required=True)
    p.add_argument("--matrix",type=Path,required=True)
    p.add_argument("--online",type=Path,required=True)
    p.add_argument("--controls",type=Path,required=True)
    p.add_argument("--observers",type=Path)
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--pilot",action="store_true")
    args=p.parse_args()
    repo,matrix,online=(v.resolve(strict=True) for v in (args.repo,args.matrix,args.online))
    results=matrix_review(repo,matrix,args.pilot)
    live=online_review(matrix,online,not args.pilot)
    negatives=controls(matrix,args.controls.resolve(strict=True),args.pilot)
    bindings=regression=None
    if not args.pilot:
        bindings=links(repo,args.observers.resolve(strict=True),matrix,online)
        regression=regressions(matrix.parent)
    gates=None
    if not args.pilot:
        gates={
            "RAM25":dict(status="PASS",inputs="R0 fixture manifest",actual_linker_inputs=bindings["components"],
                         rejected_link_controls=["linked data observer advertised as M","different-stage core path"]),
            "RAM26":dict(status="PASS",matrix=len(results),event_rows=sum(r["model_rows"] for r in results.values()),
                         modes=["independent M","physical RAM","physical SSD"],identity="exact per-run semantic ID, ordered full records"),
            "RAM27":dict(status="PASS",nand_pages=sum(len(r.get("whole_pages",[])) for r in results.values()),
                         content_oracle="recomputed 64 B sectors, explicit valid ranges, fresh native RAM/SSD readbacks and reopened SSD bytes"),
            "RAM28":dict(status="PASS",physical_legs=sum(r.get("physical_actions",0) for r in results.values()),
                         terminals="both prerequisites before published; public consume decrements live slot/bytes; post-close zero"),
            "RAM29":dict(status="PASS",online_inputs=live,controls=["lost ACK","crossed arrival","omitted admitted feedback-derived request"]),
            "RAM30":dict(status="PASS",named_regressions=regression["count"],reference="prior full R3 and repaired R3 by test name",
                         charging="planned parent/sector -> attempts and replay -> actual medium legs, no unaccounted leg")
        }
    report=dict(pilot=args.pilot,sha256_self=digest(Path(__file__)),samples=results,online=live,bindings=bindings,
                regression=regression,negative_controls=negatives,verdict="PILOT" if args.pilot else "PASS",tasks=gates)
    with args.out.open("x",encoding="utf-8") as dst:
        json.dump(report,dst,indent=2)
    print(f"{len(results)} matrix samples; {sum(r['model_rows'] for r in results.values())} model rows; "
          f"{sum(r.get('physical_actions',0) for r in results.values())} physical actions; {len(live)} producer replays")


if __name__=="__main__":
    main()
