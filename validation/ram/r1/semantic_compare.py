"""Reconstruct R1's model and native evidence from the original per-operation traces."""
import argparse
from collections import defaultdict
import csv
import json
from pathlib import Path

from semantic_run import REPO, SCENARIOS, digest, save


class Mismatch(ValueError):
    pass


def require(ok, why):
    if not ok:
        raise Mismatch(why)


def read_rows(path):
    with path.open(encoding="utf-8-sig",newline="") as stream:
        return list(csv.DictReader(stream,delimiter="\t"))


def pick(rows, event, **where):
    return [r for r in rows if r["event"]==event and all(r[k]==v for k,v in where.items())]


def one(rows, event, **where):
    result=pick(rows,event,**where)
    require(len(result)==1,f"expected one {event} {where}, got {len(result)}")
    return result[0]


def events(rows, accepted, keys):
    return [[r[k] for k in keys] for r in rows if r["event"] in accepted]


def native_pairs(rows):
    pending, finished = {}, {}
    fields = ("session","job","job_slot","action","region","extent","generation","offset","expected_bytes")
    for r in rows:
        key=tuple(r[k] for k in fields)
        if r["event"]=="submit":
            require(key not in pending and key not in finished, "duplicate native action")
            pending[key]=r
        if r["event"]=="complete":
            require(key in pending, "native completion lacks action")
            begin=pending.pop(key)
            require(int(begin["wall_ns"])<=int(r["wall_ns"]) and r["actual_bytes"]==r["expected_bytes"]=="4096"
                    and r["status"]=="Ok", "unexpected native terminal")
            finished[key]=r
    require(not pending and finished,"missing native evidence")
    return list(finished.values())


def match(rows, **where):
    found=[r for r in rows if all(r[k]==v for k,v in where.items())]
    require(len(found)==1,f"native join cardinality {len(found)} for {where}")
    return found[0]


def bill(model):
    # 'accepted' is one fragment, including burst-mode commands. received_mask is cumulative per DLU generation.
    masks={}
    accepted=set()
    app_registered=set()
    result=[]
    for r in model:
        if r["event"]=="registered":
            require(r["parent"] not in app_registered, "parent registered twice")
            app_registered.add(r["parent"])
        if r["event"]!="accepted":
            continue
        dlu=(r["channel"],r["dlu"],r["generation"])
        old=masks.get(dlu,0)
        new=int(r["mask"])
        changed=new^old
        require(changed.bit_count()==1 and new & old == old,"duplicate or missing received fragment")
        slot=changed.bit_length()-1
        key=(r["parent"],*dlu,r["command"],slot)
        require(key not in accepted,"duplicate model charge")
        accepted.add(key)
        masks[dlu]=new
        result.append(key)
    return result


def fault_contract(case, model, read, native, log):
    if case=="backend_error_completion":
        for parent in ("2","3"):
            one(read,"model-finished",parent=parent)
            one(read,"backend-error",parent=parent)
            require(not pick(read,"external-ready",parent=parent),"backend failure overwritten")
        require(not pick(model,"program-model-failure"),"backend error relabelled ProgramFail")
        one(model,"backend-error")
        injected=one(native,"injected",status="ShortIo",actual_bytes="2048")
        ok=one(native,"complete",job=injected["job"],action=injected["action"])
        require(int(ok["wall_ns"])<=int(injected["wall_ns"]) and ok["actual_bytes"]=="4096","short injection layer")
    if case.startswith("retention_"):
        one(model,"program-model-failure",dlu="1")
        commits=[r["parent"] for r in pick(model,"global-commit")]
        eviction=case=="retention_eviction"
        require(commits==(["1"] if eviction else ["1","2"]),"wrong recovery public terminals")
        require(len(pick(model,"program-issued"))==(2 if eviction else 4),"wrong replay program count")
        require(("slot0_retained=0" if eviction else "slot0_retained=1") in log and
                ("replay_passes=0 final_reason=MissingRecoveryData" if eviction else "replay_passes=1") in log,
                "retention eligibility or terminal reason lost")


def verify_page(image, offset, page):
    actual=image[offset:offset+4096]
    require(len(actual)==4096 and actual==page,f"wrong full-page bytes at {offset}")
    return actual


def projection(folder, output, case, expected):
    directory,=(folder/case).glob(case+"-*")
    backing=directory/"backing.bin"
    model=read_rows(directory/"backing.bin.model.tsv")
    read_path=directory/"backing.bin.read.tsv"
    read=read_rows(read_path) if read_path.exists() else []
    io=read_rows(directory/"backing.bin.io.tsv")
    receipt=json.loads((folder/case/"client.command.json").read_bytes())
    require(receipt["exit_code"]==0 and not receipt["timed_out"],"client lacks success terminal")
    log=(folder/case/"client.log").read_text(encoding="utf-8")
    complete=native_pairs(io)
    charges=bill(model)
    fault_contract(case,model,read,io,log)
    # Reconstruct every selected read's actual source job, including erased NAND and in-flight claimed errors.
    joins=[]
    for r in pick(read,"source-read"):
        src={"nand":"Nand","erased-nand":"Nand","pending":"Pending","cache":"Cache"}[r["source"]]
        action=match(complete,job=r["job"],action="read",region=src,extent=r["extent"],
                     generation=r["allocation_generation"],offset=r["file_offset"])
        joins.append(dict(parent=r["parent"],offset=r["request_offset"],logical_source=r["source"],
                     model_command=r["command"],model_generation=r["generation"],native=action))
    programs=[]
    for r in pick(model,"program-copy"):
        issued=one(model,"program-issued",operation=r["operation"])
        require(issued["generation"]==r["generation"] and issued["dlu"]==r["dlu"] and
                int(issued["mask"])==2**64-1,"wrong whole-page operation")
        # An explicit input fault can prevent the destination copy. The client records the error terminal.
        src=match(complete,job=r["job"],action="read",region="Pending")
        dst=match(complete,job=r["job"],action="write",region="Nand",offset=r["extent_offset"])
        programs.append(dict(operation=r["operation"],dlu=r["dlu"],epoch=r["epoch"],
                             generation=r["generation"],physical=[src,dst]))
    # Exact full physical bytes at named NAND/cache destinations, using only caller-side oracle slices.
    checks=[]
    if case=="sense_cache_origin":
        one(read,"fixed",parent="2",source="nand")
        one(read,"fixed",parent="3",source="cache")
        fill=one(read,"cache-write",parent="2")
        dst=match(complete,job=fill["job"],action="write",region="Cache",offset=fill["file_offset"])
        checks.append(("cache-fill-v17",int(dst["offset"]),0))
    if case in ("sense_cache_origin","retention_prefix_replay","retention_eviction","write_admission_trace"):
        for index,entry in enumerate(programs):
            checks.append((f"program-{index}-dlu-{entry['dlu']}", int(entry["physical"][1]["offset"]),int(entry["dlu"])))
    whole_pages=[]
    if checks:
        image=backing.read_bytes()
        for name,ofs,i in checks:
            actual=verify_page(image,ofs,expected[i])
            artifact=output/(case+"-"+name+".bin")
            artifact.write_bytes(actual)
            whole_pages.append(dict(path=artifact.name,sha256=digest(artifact),file_offset=ofs,
                                    expected_object=1,expected_version=17,expected_page=i))
    if case=="parent_read_aggregate":
        split=[r for r in pick(read,"fixed",parent="2")]
        require(sorted(int(r["request_offset"]) for r in split)==list(range(0,384,64)) and
                len({r["command"] for r in split})==6,"missing split child")
    if case=="retention_prefix_replay":
        require(len(charges)==256 and len(pick(model,"registered"))==2 and
                len({k[3] for k in charges})==4,"recovery attempts not distinguished")
    if case=="write_admission_trace":
        require(len(charges)==128 and [r["parent"] for r in pick(model,"registered")]==["1","2"],
                "incorrect atomic admission")
    save(output/(case+"-joins.json"),dict(source=str(backing),charges=charges,programs=programs,
         reads=joins,whole_pages=whole_pages,action_count=len(complete)))
    model_fields=("event","tick","parent","command","channel","dlu","generation","mask","epoch","operation")
    read_fields=("event","tick","parent","request_offset","command","source","generation","epoch","operation",
                 "cache_slot","cache_generation","nand_program","channel","die","bank","block","page","page_offset")
    model_events={"accepted","registered","global-model-finish","program-issued","program-success",
                  "program-model-failure","pending-retired","erase"}
    read_events={"fixed","egress","delivered","host-fragment-success","host-fragment-error","model-finished"}
    terminal={"external-ready","external-model-error","backend-error","consumed","cancelled","global-commit"}
    # Different parents may finish physical work in either order. Preserve terminal order within each parent.
    terminals=defaultdict(list)
    for domain,records in (("w",model),("r",read)):
        for r in records:
            if r["event"] in terminal:
                terminals[domain+r["parent"]].append(r["event"])
    return dict(model=events(model,model_events,model_fields),reads=events(read,read_events,read_fields),
                terminals=dict(terminals),whole_pages=[[r["expected_page"],r["sha256"]] for r in whole_pages])


def check_refs(rows, native):
    events_expected=["issued-before-native","client-dropped-both-reuse-refused","release-worker","taken-once","new-generation"]
    require([r["event"] for r in rows]==events_expected,"missing reference transition")
    native_pairs(native)
    job,session=rows[0]["job"],rows[0]["session"]
    for action,prefix in (("read","source"),("write","destination")):
        old=rows[0]
        start=one(native,"submit",job=job,session=session,action=action,extent=old[prefix+"_slot"],
                  generation=old[prefix+"_gen"])
        end=one(native,"complete",job=job,session=session,action=action)
        times=[int(r["host_ns"]) for r in rows[:3]]+[int(start["wall_ns"]),int(end["wall_ns"])]+[int(r["host_ns"]) for r in rows[3:]]
        require(times==sorted(times),"native operation escaped action/ref lifetime")
        require(rows[-1][prefix+"_slot"]==old[prefix+"_slot"] and int(rows[-1][prefix+"_gen"])>int(old[prefix+"_gen"]),
                "stale generation")


def refs(folder,expected):
    sub=folder/"actions"
    rows=read_rows(sub/"references.tsv")
    native=read_rows(sub/"backing.bin.io.tsv")
    check_refs(rows,native)
    require((sub/"reopened-page.bin").read_bytes()==expected,"copy did not preserve whole page")
    require("win32=33" in (folder/"run.log").read_text() and json.loads((folder/"run.command.json").read_bytes())["exit_code"]==0,
            "native lock-error witness missing")
    attempts=read_rows(sub/"admission.tsv")
    require([r["event"] for r in attempts]==["offered","backpressured","registered","consumed"],"retry sequence")
    require(all(attempts[0][k]==attempts[1][k] for k in attempts[0] if k!="event"),"rejected attempt changed state")
    require(len({r["input_tick"] for r in attempts})==1 and attempts[-1]["callback_count"]=="1","double application charge")
    require(int(attempts[-1]["model_handoffs"])-int(attempts[0]["model_handoffs"])==2 and
            int(attempts[-1]["model_accepted"])-int(attempts[0]["model_accepted"])==2,
            "two-sector application charged an incorrect number of model commands")
    require((sub/"parent3.bin").read_bytes()==expected[128:256],"retried parent content")
    rd=read_rows(sub/"admission.bin.read.tsv")
    require(sorted(int(r["request_offset"]) for r in pick(rd,"fixed",parent="3"))==[0,64],"retry split lost a sector")
    return rows,native


def rejected(name,fn):
    try:
        fn()
    except Mismatch as error:
        return dict(name=name,diagnostic=str(error))
    raise Mismatch("corruption escaped detection: "+name)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for k in ("before","after","before-refs","after-refs","out"):
        p.add_argument("--"+k,required=True,type=Path)
    a=p.parse_args()
    a.out.mkdir(parents=True,exist_ok=False)
    projections=[]
    for label,folder,ref in (("before",a.before,a.before_refs),("after",a.after,a.after_refs)):
        out=a.out/label
        out.mkdir()
        frozen=json.loads((folder/"freeze.json").read_bytes())
        manifest={r["path"]:r["sha256"] for r in json.loads((REPO/"validation/ram-r0/fixtures/manifest.json").read_bytes())}
        for item in frozen["fixture"]:
            original=Path(item["input"])
            require(digest(original)==manifest["F-BYTES/"+original.name],"input differs from R0 fixture")
            start=4096*item["page"]
            require(original.read_bytes()[start:start+4096]==(folder/"oracle"/item["output"]).read_bytes(),
                    "oracle slice differs from independent input page")
        expected=[(folder/"oracle"/f"page-{i}-v17.bin").read_bytes() for i in (0,1)]
        projection_by_case={s:projection(folder,out,s,expected) for s in SCENARIOS}
        save(out/"projection.json",projection_by_case)
        rows,native=refs(ref,expected[0])
        projections.append(projection_by_case)
    errors=[s for s in SCENARIOS if projections[0][s]!=projections[1][s]]
    require(not errors,"before/after difference in "+str(errors))
    recovery=next((a.after/"retention_prefix_replay").glob("retention_prefix_replay-*"))
    model=read_rows(recovery/"backing.bin.model.tsv")
    first=pick(model,"accepted")[0]
    wrong_page=bytearray(expected[0])
    wrong_page[64:128]=b"\0"*64
    early=[r.copy() for r in rows]
    early[-1]["host_ns"]="0"
    bdir=next((a.after/"backend_error_completion").glob("backend_error_completion-*"))
    m=read_rows(bdir/"backing.bin.model.tsv")
    rd=read_rows(bdir/"backing.bin.read.tsv")
    io=read_rows(bdir/"backing.bin.io.tsv")
    bad=[
        rejected("duplicate model subtransaction",lambda:bill([first,first])),
        rejected("missing model handoff",lambda:bill([r for r in model if r is not first])),
        rejected("early reuse",lambda:check_refs(early,native)),
        rejected("callback-only delay",lambda:check_refs([dict(r,host_ns=str(2**63)) if r["event"]=="release-worker" else r for r in rows],native)),
        rejected("shadow instead of native",lambda:native_pairs([])),
        rejected("missing sector",lambda:verify_page(wrong_page,0,expected[0])),
        rejected("wrong page addressing",lambda:verify_page(expected[1],0,expected[0])),
        rejected("BackendError relabelled ProgramFail",lambda:fault_contract("backend_error_completion",m+[dict(m[0],event="program-model-failure")],rd,io,"")),
        rejected("missing public error",lambda:fault_contract("backend_error_completion",m,[r for r in rd if r["event"]!="backend-error"],io,""))]
    save(a.out/"comparison.json",dict(differing_cases=errors,matched_cases=list(SCENARIOS),negatives=bad,
        scope="Native read lock denial and synthetic short I/O are distinct. Timings of native completions and batching of legal materialization work may differ."))


if __name__=="__main__":
    main()
