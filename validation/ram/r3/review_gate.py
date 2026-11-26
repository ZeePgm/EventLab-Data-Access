"""Replay GR3, including the native-active cancellation window and bad-evidence controls."""
import argparse
from collections import Counter
import csv
import hashlib
import json
from pathlib import Path
import runpy
import subprocess
import sys
import xml.etree.ElementTree as ET

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]
WORK = REPO.parent
FIX = WORK / "experiments/ram-r0-20261126/fixtures/fixture-007"
sys.path.insert(0,str(HERE/"native"))
NATIVE = runpy.run_path(str(HERE/"native/check.py"))
CANCEL = runpy.run_path(str(HERE/"check_cancel.py"))
R2 = runpy.run_path(str(HERE.parent/"r2/review_gate.py"))
DIGESTS = {}
NEG = {}
FACTS = {}


def need(ok, msg):
    if not ok:
        raise ValueError(msg)


def digest(buf):
    return hashlib.sha256(buf).hexdigest()


def data(p):
    buf=p.read_bytes()
    DIGESTS[str(p)]=digest(buf)
    return buf


def doc(p):
    return json.loads(data(p).decode("utf-8-sig"))


def table(p):
    return list(csv.DictReader(data(p).decode().splitlines(),delimiter="\t"))


def which(rows, **fields):
    return [r for r in rows if all(r[k]==str(v) for k,v in fields.items())]


def one(rows, **fields):
    matches=which(rows,**fields)
    need(len(matches)==1,f"record cardinality {fields}: {len(matches)}")
    return matches[0]


def ts(r):
    return int(r["wall_ns"])


def order(*values):
    need(all(a<=b for a,b in zip(values,values[1:])),f"invalid time order {values}")


def receipt(path, code=0):
    cmd=doc(path)
    need(cmd["pid"]>0 and cmd["exit_code"]==code and not cmd["reason"] and not cmd.get("timed_out"),str(path))
    need(digest(data(path.parent/cmd["log"]))==cmd["sha256"],"command log digest")
    return cmd["argv"]


def negative(label,fn,reason=None):
    try:
        fn()
    except ValueError as exc:
        need(reason is None or str(exc)==reason, f"unrelated failure for {label}: {exc}")
        NEG[label]=str(exc)
        return
    raise ValueError("mutation accepted: "+label)


def verify_suite(run, names):
    receipt(run/"ctest.json")
    wanted=set(names)
    registered=data(run/"required.txt").decode().splitlines()
    cases=ET.fromstring(data(run/"results.xml")).findall("testcase")
    need(wanted==set(registered)=={r.get("name") for r in cases} and len(wanted)==len(cases)==len(registered),"CTest roster mismatch")
    need(all(r.get("status")=="run" and not any(r.find(k) is not None for k in ("skipped","failure","error")) for r in cases),"CTest unsuccessful")
    return len(cases)


def git_source(build, others, paths):
    src=doc(build/"source.json")
    rev=src["head"]
    keys=[k for k in src["files"] if k.startswith(("src/","include/","acceptance/","tests/","cmake/","integrations/","experiments/","examples/","configs/"))
          or k in paths or k=="CMakeLists.txt"]
    for other in others:
        prev=doc(other/"source.json")["files"]
        need(all(prev.get(k)==src["files"][k] for k in keys),"source byte mismatch "+str(other))
    proc=subprocess.Popen(["git","cat-file","--batch"],cwd=REPO,stdin=subprocess.PIPE,stdout=subprocess.PIPE)
    for key in keys:
        proc.stdin.write(f"{rev}:{key}\n".encode())
        proc.stdin.flush()
        hdr=proc.stdout.readline().split()
        need(hdr[1]==b"blob" and digest(proc.stdout.read(int(hdr[2])))==src["files"][key] and proc.stdout.read(1)==b"\n", "Git source "+key)
    proc.stdin.close()
    need(proc.wait(timeout=10)==0,"Git receipt")
    return rev,len(keys)


def native_review(root, fixtures):
    p0,p1=fixtures[0],fixtures[2]
    tested={}
    for media in ("ram","ssd"):
        cases={}
        for case in NATIVE["CASES"]:
            label=f"{media}-{case}"
            path=root/label
            cmd=receipt(root/(label+".json"))
            need(Path(cmd[0])==Path(doc(root/"binary.json")["path"]) and cmd[1:3]==[media,case] and Path(cmd[3])==FIX and Path(cmd[4])==path,"native command binding")
            case_result=NATIVE["audit"](root,FIX,media,case,None)
            for name,h in case_result["raw"].items():
                need(digest(data(path/name))==h,"native raw drift "+name)
            w=table(path/"witness.tsv")
            streams=[] if case=="stale" else [table(path/"medium.read.tsv"),table(path/"medium.model.tsv")]
            for stream in streams:
                need([int(r["owner_sequence"]) for r in stream]==list(range(1,len(stream)+1)), "missing serial owner event")
            cases[case]={k:case_result[k] for k in ("callbacks","physical_terminals")}
            if case in ("cold","warm","pending"):
                ops=table(path/"medium.io.tsv")
                selected=one(streams[0],event="fixed",parent=2)
                source=one(streams[0],event="source-read",parent=2)
                ac=one(ops,event="complete",action="read",job=source["job"])
                name={"cold":"nand","warm":"cache","pending":"pending"}[case]
                need(selected["source"]==source["source"]==ac["region"].lower()==name,"model selection or physical region")
                need((source["extent"],source["allocation_generation"])==(ac["extent"],ac["generation"]),"wrong physical source")
                off=0 if case=="pending" else 64
                need(data(path/"read-2.bin")==p0[off:off+64],"frozen old content")
                if case!="pending":
                    need(data(path/"read-4.bin")==p1[64:128] and p1[64:128]!=p0[64:128],"old and current return mixed")
                    # Old fixed source and new mapping coexist across the actual medium read.
                    submit=one(ops,job=source["job"],action="read",event="submit")
                    order(ts(selected),ts(one(w,event="held-old-action")),ts(one(w,event="replacement")),ts(one(w,event="release-reads")),ts(submit),ts(ac))
            if case in ("full","missing","mixed"):
                bits=which(w,event="retention-bit")
                retained={(int(r["a"]),int(r["b"])) for r in bits if r["c"]=="1"}
                wanted={(d,s) for d in (0,1) for s in range(64)}
                if case=="missing":
                    wanted.remove((0,0))
                need(retained==wanted and len(bits)==128,"eligibility inventory")
                need(data(path/"old-residual.bin")==p0,"residual old page")
                if case=="missing":
                    need(not list(path.glob("restored-*.bin")) and one(w,event="callback",id=2)["detail"]=="MissingRecoveryData","promoted residual data")
                else:
                    need(data(path/"restored-0.bin")==p0 and data(path/"restored-1.bin")==fixtures[1],"recovered two-page image")
            if case=="mixed":
                temp=one(w,event="temporary-page")
                tr=table(path/"medium.io.tsv")
                actions=[r for r in which(tr,event="complete",job=temp["c"])]
                need([(r["action"],r["region"],r["actual_bytes"]) for r in actions]==[("read","Nand","4096"),("write","Temporary","4096")],"whole Temporary copy")
                need(data(path/"temporary.bin")==p0,"temporary page readback")
                held=one(w,event="temporary-held")
                before=one(w,event="before-temporary")
                after=one(w,event="temporary-released")
                need((int(before["id"])+1,int(before["c"])+1)==(int(held["id"]),int(held["c"])) and
                     (before["id"],before["c"])==(after["id"],after["c"]),"temp extent and working page balance")
        for mutation,case in {"source":"cold","version":"cold","early":"dual","duplicate":"pending","failure-as-success":"backend-error",
                              "early-reuse":"cold","wrong-session":"stale","residual":"missing","fragment":"missing","leaked-job":"stale",
                              "missing-release":"mixed","temporary-page":"mixed"}.items():
            negative(media+"/"+mutation,lambda: NATIVE["audit"](root,FIX,media,case,mutation),mutation)
        tested[media]=cases
    return tested


def medium_window(path,media,page,mutation=None):
    states=table(path/"backing.read.tsv")
    w=table(path/"client.tsv")
    physical=table(path/"backing.io.tsv")
    [sample]=table(path/"medium.tsv")
    src=one(states,parent=2,event="source-read")
    related=dict(job=src["job"],action="read",region="Nand")
    submitted=one(physical,event="submit",**related)
    done=one(physical,event="complete",**related)
    terminal=one(physical,event="terminal",**related)
    for r in (submitted,done,terminal):
        need((r["extent"],r["generation"])==(src["extent"],src["allocation_generation"]) and
             all(sample[k]==r[field] for k,field in (("session","session"),("slot","job_slot"),("job","job"),("offset","offset"),("bytes","expected_bytes"))),"source job or slot changed")
    need(done["actual_bytes"]==terminal["actual_bytes"]=="4096" and done["status"]==terminal["status"]=="Ok","missing true transfer completion")
    need(int(sample["operation"],16)>0 and int(sample["destination"],16)>0,"missing native operation and destination")
    if mutation=="early-take":
        sample["job_taken"]="1"
    need((sample["attempt_blocked"],sample["job_taken"])==("1","0"),"premature job/parent reuse")
    accepted=ts(one(states,parent=2,event="cancel-accepted"))
    pre,post=int(sample["pre_ns"]),int(sample["post_ns"])
    release=ts(one(w,event="release-worker"))
    start=ts(submitted) if mutation!="before-submit" else post+1
    order(start,pre,accepted,post,ts(one(w,event="issued-still-owned")),release,ts(done),ts(terminal),
          ts(one(states,parent=2,event="bytes-complete")),ts(one(states,parent=2,event="cancel-settled")),ts(one(states,parent=2,event="consumed")))
    need(not which(states,parent=2,event="external-ready") and not which(states,parent=2,event="claimed") and not data(path/"cancelled.bin"),"cancelled publication")
    need((lambda r:(r["parent_slots"],r["result_bytes"],r["read_jobs"]))(one(w,event="issued-still-owned"))==("1","64","1"),"owner lost before permission")
    need(ts(one(states,parent=2,event="consumed"))<ts(one(states,parent=3,event="fixed")),"slot reuse before last use")
    need(data(path/"next-cache.bin")==page[192:256] and data(path/"completed-tail.bin")==page[2048:4096],"fresh parent or resumed tail")
    if media=="host-ram":
        mid=data(path/"partial-destination.bin")
        if mutation=="already-complete": mid=page
        need(int(sample["event"],16)==0 and sample["copied"]=="2048" and mid==page[:2048]+bytes([0xd3])*2048,"RAM half copy")
        m=table(path/"backing.memory.tsv")
        real=[r for r in which(m,event="read",region=2,slot=src["extent"],generation=src["allocation_generation"],bytes=4096) if release<=ts(r)<=ts(done)]
        need(len(real)==1,"real RAM read completion")
    else:
        if mutation=="already-complete": sample["post_state"]="0"
        need(int(sample["event"],16)>0 and sample["copied"]=="0" and
             (int(sample["submit_error"]),int(sample["pre_state"]),int(sample["post_state"]))==(997,258,258),"SSD pending/two unsignaled polls")
        with (path/"backing").open("rb") as f:
            f.seek(int(sample["offset"]))
            need(f.read(4096)==page,"reopened SSD source")
    return dict(parent=2,job=int(src["job"]),allocated_slot=int(src["extent"]),allocation_generation=int(src["allocation_generation"]),
                native_submit_ns=ts(submitted),pre_ns=pre,cancel_ns=accepted,post_ns=post,release_permission_ns=release,
                physical_complete_ns=ts(done),worker_terminal_ns=ts(terminal),captured_half_bytes=int(sample["copied"]),
                windows_result=[int(sample[k]) for k in ("submit_error","pre_state","post_state")] if media=="physical-ssd" else None)


def cancellation(legacy,active,page):
    old=doc(legacy/"binding.json")
    limits=doc(active/"binding.json")
    results={}
    for backend in ("host-ram","physical-ssd"):
        verified=[]
        for pos in ("before-queue","issued","ready-unpublished","published-unclaimed","consuming"):
            tag=f"{backend}-{pos}"
            cmd=receipt(legacy/f"execute-{tag}.json")
            path=Path(old["raw"][tag])
            need(Path(cmd[4])==path and cmd[1:3]==[backend,pos],"wrong cancellation case")
            CANCEL["check"](path,FIX,backend,pos)
            for f in path.iterdir():
                if f.is_file(): data(f)
            if pos!="issued": verified.append(pos)
        attempts=sorted(active.glob("execute-"+backend+"-medium-*.json"))
        cap=limits["ram_attempt_cap" if backend=="host-ram" else "ssd_attempt_cap"]
        need(0<len(attempts)<=cap,"out of bounded native attempts")
        wins=0
        for i,attempt in enumerate(attempts,1):
            label=f"{backend}-medium-{i:02d}"
            need(attempt.stem=="execute-"+label,"missing native attempt")
            code=doc(attempt)["exit_code"]
            need(code in (0,77) and not wins,"bad or unnecessary retry")
            cmd=receipt(attempt,code)
            path=(active if backend=="host-ram" else Path(limits["physical_raw_root"]))/label
            need(Path(cmd[4])==path and cmd[1:3]==[backend,"medium-active"],"wrong native trial")
            CANCEL["check"](path,FIX,backend,"medium-active",miss=bool(code))
            for f in path.iterdir():
                if f.is_file(): data(f)
            if code: continue
            wins+=1
            record=medium_window(path,backend,page)
            for bad in ("before-submit","early-take","already-complete"):
                negative(backend+"/independent-"+bad, lambda:medium_window(path,backend,page,bad))
            for bad,reason in (("before-physical-submit","worker gate chronology"),("early-take","premature reuse"),
                ("publish-after-cancel","prohibited external-ready/claimed/claim-published"),("wrong-extent","real action identity or completion"),
                (("complete-before-cancel","RAM destination not partial") if backend=="host-ram" else ("native-finished","SSD native pending"))):
                archived=active/f"reject-{label}-{bad}.json"
                receipt(archived,1)
                negative(backend+"/"+bad,lambda:CANCEL["check"](path,FIX,backend,"medium-active",mutate=bad),reason)
            results[backend]={"positions":verified+["medium-active"],"prior_worker_gate_supplementary":True,"attempts":i,"native_window":record}
        need(wins==1,"no native-active window")
    return results


def bindings(args,base,rep,native,legacy,medium):
    prior=base/"runs"/args.prior_build
    fixed=rep/"runs"/args.build
    full=base/"runs"/args.prior_tests
    subset=rep/"runs"/args.tests
    a,inputs=git_source(prior,(legacy,full),("validation/ram/r3/cancel.cpp",))
    b,repair_inputs=git_source(fixed,(medium,subset),("validation/ram/r3/cancel.cpp",))
    if args.candidate: need(args.candidate==b,"requested candidate mismatch")
    receipt(prior/"build.json")
    receipt(fixed/"build.json")
    pprod=doc(prior/"products.json")
    rprod=doc(fixed/"products.json")
    nb=doc(native/"binding.json")
    rb=doc(medium/"binding.json")
    lb=doc(legacy/"binding.json")
    need(not nb["preflight"] and (lb["build_head"],rb["build_head"])==(a,b),"stage binary source tags")
    need((digest(data(prior/"products.json")),digest(data(fixed/"products.json")))==(lb["products_sha256"],rb["build_products_sha256"]),"frozen product lists")
    hashes=doc(native/"source.json")["files"]
    for k,h in nb["source_files"].items():
        need(hashes["validation/ram/r3/native/"+k]==h,"native fixture source hash "+k)
    older=doc(Path(nb["core_source_receipt"]))["files"]
    sources=doc(prior/"source.json")["files"]
    parts=("src/","include/","cmake/","integrations/")
    need(all(older.get(k)==h==hashes.get(k) for k,h in sources.items() if k.startswith(parts) or k=="CMakeLists.txt"),"isolated native link input differs")
    for binary,h in nb["libraries"].items():
        item=Path(binary)
        need(digest(data(item))==h==pprod[str(Path("eventlab")/item.name)],"native model/data library mismatch")
    for p in ("configure","build"): receipt(native/f"{p}.json")
    standalone=doc(native/"binary.json")
    need(digest(data(Path(standalone["path"])))==standalone["sha256"],"native executable hash")
    for run,products,binding in ((legacy,pprod,lb),(medium,rprod,rb)):
        commands=sorted(run.glob("execute-*.json"))
        exes={doc(c)["argv"][0] for c in commands}
        need(len(exes)==1 and digest(data(Path(next(iter(exes)))))==binding["binary_sha256"]==products[str(Path("eventlab/hbf_ram_r3_cancel.exe"))],"cancel executable hash")
    manifest_hash=digest(data(FIX/"manifest.json"))
    need(manifest_hash==lb["fixture_manifest_sha256"]==rb["fixture_manifest_sha256"]==nb["fixture_manifest"]==
         "c8e75b75ee188bff6c4d4dc791aa27eddca1e6e9352ae732c6fdb7c9372152a9","R0 independent fixture identity")
    for file,h in nb["artifacts"].items():
        need(digest(data(FIX/file))==h,"native fixture drift "+file)
    baseline_count=verify_suite(full,doc(base/"profile.json")["expected"])
    # The dedicated repair suite is pinned to the published test selection; a new
    # full final suite can instead supply a run without a selection.json.
    if (subset/"selection.json").exists():
        selector=doc(subset/"selection.json")
        names=data(Path(selector["path"]))
        need(digest(names)==selector["sha256"],"repair test input")
        selected=names.decode().splitlines()
        required=[n for n in doc(base/"profile.json")["expected"] if n.startswith(("data_lifecycle_","ram_store_"))]
        need(set(required)<=set(selected),"missing default-path lifecycle/media regression")
    else:
        selected=doc(rep/"profile.json")["expected"]
    repair_count=verify_suite(subset,selected)
    changes=subprocess.check_output(["git","diff","--name-only",a,b,"--","src","include","CMakeLists.txt","tests","integrations"],cwd=REPO).decode().splitlines()
    if a!=b:
        need(set(changes)<={"src/data/direct_file.cpp","src/data/ram_store.cpp","src/data/ssd_store.cpp",
             "include/hbf_eventlab/data/byte_store.hpp","include/hbf_eventlab/data/direct_file.hpp","include/hbf_eventlab/data/read_transfer_probe.hpp"},
             "unreviewed product change between inherited and repair runs")
    return {"candidate":b,"previous_candidate":a,"baseline_cpu_tests":baseline_count,"repair_cpu_tests":repair_count,
            "baseline_git_inputs":inputs,"repair_git_inputs":repair_inputs,"inherited_core_paths_changed":changes,
            "native_run":str(native),"cancellation_run":str(legacy),"native_active_run":str(medium),
            "native_binary":standalone["sha256"],"repair_cancel_binary":rb["binary_sha256"]}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output",type=Path,help="new review JSON, existing files are preserved")
    parser.add_argument("--stage",type=Path,default=WORK/"experiments/ram-plan/r3")
    parser.add_argument("--repair",type=Path,help="repair stage (defaults to STAGE/repair-001)")
    parser.add_argument("--candidate")
    parser.add_argument("--native",default="formal-002")
    parser.add_argument("--cancel",default="cpu-002")
    parser.add_argument("--medium",default="native-001")
    parser.add_argument("--prior-build",default="build-002")
    parser.add_argument("--build",default="build-001")
    parser.add_argument("--prior-tests",default="ctest-001")
    parser.add_argument("--tests",default="ctest-001")
    args=parser.parse_args()
    need(not args.output.exists(),"new output required")
    base=args.stage.resolve()
    repair=(args.repair or base/"repair-001").resolve()
    native=base/"native/runs"/args.native
    legacy=base/"cancel/runs"/args.cancel
    active=repair/"cancel-medium/runs"/args.medium
    report={"gate":"GR3","invocation":[sys.executable,"-B",str(Path(__file__).resolve()),*sys.argv[1:]]}
    try:
        pages=R2["fixture"]()
        source=bindings(args,base,repair,native,legacy,active)
        report["source"]=source
        verified=native_review(native,pages)
        report["native_evidence"]=verified
        FACTS.update(RAM19={"backends":["ram","ssd"],"model_sources":["pending","nand","cache"],"versions":[17,18]},
          RAM20={"joined_orders":["model then bytes","bytes then model"],"terminal_errors":["missing model fragment","data read","data write"]},
          RAM21={"delayed_sources":["Nand","Cache"],"version_slices":[17,18],"also_checked":["late model completion","duplicate model completion","stale and foreign job identity"]},
          RAM23={"retention_fragments":{"complete":128,"missing":127},"missing_fragment":[0,0],"residual_bytes_per_backend":4096,
                 "restored_bytes_per_successful_trial":8192,"recovery_error":"MissingRecoveryData","retry":True},
          RAM24={"mixed_sequence":["recover","space refusal","retry","temporary page copy/read/release","cancel","success","error","drain","close"],
                 "temporary_bytes":4096,"both_closed":True})
        FACTS["RAM22"]=cancellation(legacy,active,pages[0])
        report["status"]="ACCEPTED"
    except Exception as exc:
        report.update(status="NOT_ACCEPTED",error=f"{type(exc).__name__}: {exc}")
    report.update(items={k:dict(status="ACCEPTED",**v) for k,v in sorted(FACTS.items())},negatives=NEG,
                  raw_input_sha256=DIGESTS,
                  verifier_sha256={str(p):digest(p.read_bytes()) for p in [Path(__file__),HERE/"native/check.py",HERE/"native/run.py",HERE/"check_cancel.py",
                                   HERE.parent/"r2/check_resources.py",HERE.parent/"r2/review_gate.py",HERE.parent/"model_data/check.py"]})
    with args.output.open("x",encoding="utf-8") as f:
        json.dump(report,f,indent=2,ensure_ascii=False)
        f.write("\n")
    print(report["status"],report.get("error",""))
    return int(report["status"]!="ACCEPTED")


if __name__=="__main__":
    raise SystemExit(main())
