"""Read detached stage payloads, replay science, and verify the committed RAM release."""
import argparse
import csv
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import runpy
import subprocess
import sys
import time


R0_ANCHOR = "ddfd0b3116230b80e32f6c717992d312459ff62c"
R0_BASE = "ada0d24642afb6703f7097808d19401f0ca1970a"
R0_DIR = "experiments/ram-r0-20261126"
SCRIPT_SPEC = "validation/ram/r7/replay.json"
FINAL_REPORT = "validation/ram/r7/acceptance.json"


def require(ok, why):
    if not ok:
        raise ValueError(why)


def readj(path):
    return json.loads(path.read_bytes().decode("utf-8-sig"))


def git(repo,*args):
    command = ["git","-C",str(repo),*args]
    p = subprocess.run(command,capture_output=True,timeout=60)
    require(p.returncode==0, "git "+args[0]+": "+p.stderr.decode(errors="replace").strip())
    return p.stdout


def commit(repo, rev):
    return git(repo,"rev-parse","--verify",rev+"^{commit}").decode().strip()


def blob(repo, rev, path):
    return git(repo,"show",rev+":"+path)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def measurement(path):
    h = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        while buf := stream.read(1024*1024):
            size += len(buf)
            h.update(buf)
    return size,h.hexdigest()


def relative(name):
    p=PurePosixPath(name)
    require(str(p)==name and p.parts and all(part not in (".","..") and ":" not in part and "\\" not in part for part in p.parts)
            and not p.is_absolute(),"invalid recorded relative path "+name)
    return p


def inside(root,name):
    p=root/relative(name)
    require(p.resolve().is_relative_to(root.resolve()),"file outside its stage "+name)
    return p


def reference(root,name):
    p=Path(name)
    if p.is_absolute():
        return p.resolve().relative_to(root.resolve()).as_posix()
    return str(relative(name.replace("\\","/")))


def files(root):
    return {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()}


def parse_inventory(rows):
    require(isinstance(rows,list) and rows,"empty manifest")
    out={}
    for r in rows:
        n=str(relative(r["path"]))
        require(n not in out and type(r["bytes"]) is int and r["bytes"]>=0 and re.fullmatch("[0-9a-f]{64}",r["sha256"]),
                "invalid or duplicate manifest entry "+n)
        out[n]=(r["bytes"],r["sha256"])
    require(len({s.casefold() for s in out})==len(out),"case-alias in inventory")
    return out


def read_inventory(root, rows, exact=True):
    entries=parse_inventory(rows)
    if exact:
        actual=files(root)
        require(set(entries)==actual,"file set mismatch missing="+str(sorted(set(entries)-actual)[:4])+" extra="+str(sorted(actual-set(entries))[:4]))
    total=0
    for name,expected in entries.items():
        p=inside(root,name)
        require(p.is_file(),"missing payload "+name)
        observed=measurement(p)
        require(observed==expected,"payload hash/size mismatch "+name)
        total+=observed[0]
    return entries,total


def reports_only(repo,a,b,allowed):
    require(a!=b,"report B must be a distinct committed Git object")
    git(repo,"merge-base","--is-ancestor",a,b)
    changed=[n.decode() for n in git(repo,"diff","--name-only","--no-renames","-z",a,b).split(b"\0") if n]
    require(FINAL_REPORT in changed and set(changed)<=set(allowed),"unexpected source change or missing committed final report: "+str(changed))
    for n in allowed:
        path=relative(n)
        require(path.suffix.lower() in (".json",".md",".tsv",".txt",".csv") and
                (n=="README.md" or n.startswith(("docs/","validation/ram/r7/","evidence/"))) and n!=SCRIPT_SPEC,
                "invalid report-only allowance "+n)
    for n in changed:
        blob(repo,b,n)
    # Inspect intermediate commits too: a later revert leaves an identical end
    # tree, while a claimed report-only history would still be incorrect.
    for rev in git(repo,"rev-list",a+".."+b).decode().splitlines():
        names={p.decode() for p in git(repo,"diff-tree","--root","-m","-r","--no-commit-id",
                                        "--no-renames","--name-only","-z",rev).split(b"\0") if p}
        require(names<=set(allowed),"non-report change in intermediate commit "+rev)
    return changed


def final_mode(full,report,strict):
    require(full and report and strict,"full payload verification plus committed B and fresh science required")


def stage_report(n):
    return "validation/ram-r0/acceptance.json" if n==0 else f"validation/ram/r{n}/acceptance.json"


def stage_audit(repo,work,rev,n):
    report=json.loads(blob(repo,rev,stage_report(n)))
    require(report["stage"].upper()==f"R{n}" and report["gate"].upper()==f"GR{n}","stage/report mismatch")
    pending=n==7 and report["stage_status"] in ("READY_FOR_REVIEW","PENDING_POST_COMMIT")
    require(report["stage_status"]=="ACCEPTED" or pending,"open stage "+str(n))
    s=commit(repo,report["source"])
    git(repo,"merge-base","--is-ancestor",s,rev)
    root=work/R0_DIR if n==0 else work/f"experiments/ram-plan/r{n}"
    if n==0:
        key="validation/ram-r0/evidence-index.json"
        signed=blob(repo,R0_ANCHOR,key)
        require(signed==blob(repo,rev,key) and blob(repo,rev,stage_report(0))==blob(repo,R0_ANCHOR,stage_report(0)),
                "historical R0 Git-bound index/report changed")
        ptr=json.loads(signed)
        info=ptr["manifest"]
        manifest=inside(work,info["path"])
        require(measurement(manifest)==(info["bytes"],info["sha256"]),"R0 signed index mismatch")
        rows=readj(manifest)["files"]
        first=R0_DIR+"/"
        prefix=repo.name+"/validation/ram-r0/"
        for k in rows:
            require(k["path"].startswith((first,prefix)),"outside R0 package")
        checked,total=read_inventory(work,rows,exact=False)
        listed={k[len(first):] for k in checked if k.startswith(first)}
        require(files(root)==listed|{manifest.relative_to(root).as_posix()},"R0 payload set differs")
        require((len(checked),total)==(ptr["inventoried_files"],ptr["inventoried_bytes"]),"R0 size/count")
        for k,(length,digest) in checked.items():
            if k.startswith(prefix):
                sealed=blob(repo,R0_ANCHOR,k[len(repo.name)+1:])
                require((len(sealed),sha(sealed))==(length,digest),"R0 package Git bytes")
        cited_count=len(checked)
    else:
        manifest=work/f"experiments/ram-plan/manifests/r{n}.json"
        require(Path(report["manifest"]).name==manifest.name and measurement(manifest)[1]==report["manifest_sha256"],"detached manifest digest or path")
        m=readj(manifest)
        require(m["schema"]==1 and m["stage"].upper()==f"R{n}" and m["source"]==s and
                m["tree"]==git(repo,"rev-parse",s+"^{tree}").decode().strip(),"source tree or manifest mismatch")
        checked,total=read_inventory(root,m["files"])
        listed=set(checked)
        cited_count=len(checked)
    coverage={r["acceptance_id"]:r for r in csv.DictReader(io.StringIO(blob(repo,R0_ANCHOR,"validation/ram-r0/fixtures/coverage.tsv").decode()),delimiter="\t")}
    expect={f"RAM{i:02d}" for i in range(n*6+1,n*6+7)}
    items={}
    for row in report["items"]:
        tag=row["acceptance_id"]
        require(tag in expect and tag not in items and row["owner_task"]==coverage[tag]["owner_task"],"duplicate/wrong stage or owner "+tag)
        condition=tag=="RAM40" and row["scope_status"]=="NOT_SELECTED" and row["execution_status"]=="NOT_RUN"
        require(row["scope_status"]!="NOT_SELECTED" or condition,"wrong scope/execution status for "+tag)
        post=pending and tag in ("RAM47","RAM48") and row["execution_status"] in ("IN_PROGRESS","PENDING_POST_COMMIT")
        require(row["execution_status"]=="PASS" or condition or post,"open required item "+tag)
        refs=[]
        for field in ("source_manifest","raw_artifacts","evidence","independent_review"):
            values=row.get(field,[])
            if isinstance(values,str): values=[values]
            for v in values:
                k=reference(root,v)
                require(k in listed or any(p.startswith(k+"/") for p in listed),"item cites unsealed evidence "+tag+" "+k)
                refs.append(k)
        require(refs,"no item evidence "+tag)
        # Early reports referenced a shared stage command list. Keep that
        # distinction explicit instead of assigning suite counts to each AP.
        direct=row.get("actual_commands")
        commands=direct if direct is not None else report.get("commands",[])
        if n==0:
            registry=json.loads(blob(repo,R0_ANCHOR,"validation/ram-r0/command-registry.json"))["entries"]
            known={r.get("id",r.get("command_id")) for r in registry} if isinstance(registry,list) else set(registry)
            require(set(commands)<=known,"unregistered R0 command "+tag)
        else:
            for command in commands:
                k=reference(root,command)
                require(k in listed or any(p.startswith(k+"/") for p in listed),"unsealed command reference "+tag+" "+k)
        items[tag]=dict(source=s,owner=row["owner_task"],scope=row["scope_status"],execution=row["execution_status"],paths=refs,
                        command_scope="item" if direct is not None else "stage",command_references=commands)
    require(set(items)==expect,"missing acceptance item")
    return dict(stage=n,source=s,manifest_sha256=measurement(manifest)[1],files_read=cited_count,bytes_read=total,items=items),listed


def reject(label,func):
    try:
        func()
    except (ValueError,FileNotFoundError) as exc:
        return str(exc)
    raise ValueError("negative control accepted "+label)


def controls(dst,repo,a):
    out={}
    base=dst/"negative-payloads"
    base.mkdir()
    for case,actual,want in (("missing",None,b"expired"),("altered",b"altered",b"correct")):
        d=base/case
        d.mkdir()
        if actual is not None: (d/"payload.bin").write_bytes(actual)
        entries=[{"path":"payload.bin","bytes":len(want),"sha256":sha(want)}]
        out[case]=reject(case,lambda:read_inventory(d,entries))
    out["manifest-only"]=reject("manifest-only",lambda:final_mode(False,"B",True))
    out["uncommitted-local-report"]=reject("uncommitted-local-report",lambda:reports_only(repo,a,a,[FINAL_REPORT]))
    out["missing-Git-object"]=reject("missing-Git-object",lambda:commit(repo,"0000000000000000000000000000000000000000"))
    fixture=base/"synthetic-git"
    fixture.mkdir()
    git(fixture,"init","-q")
    (fixture/"implementation.cpp").write_text("int candidate = 1;\n",encoding="utf-8")
    git(fixture,"add","--","implementation.cpp")
    def save(message):
        git(fixture,"-c","user.email=ram-review@localhost","-c","user.name=RAM review fixture",
            "-c","commit.gpgSign=false","commit","-qm",message)
        return commit(fixture,"HEAD")
    first=save("source fixture")
    pending=fixture/FINAL_REPORT
    pending.parent.mkdir(parents=True)
    pending.write_text('{"fixture":"report"}\n',encoding="utf-8")
    out["report-present-only-in-worktree"]=reject("local-only report",lambda:blob(fixture,first,FINAL_REPORT))
    git(fixture,"add","--",FINAL_REPORT)
    good=save("committed report fixture")
    reports_only(fixture,first,good,[FINAL_REPORT])
    (fixture/"implementation.cpp").write_text("int candidate = 2;\n",encoding="utf-8")
    git(fixture,"add","--","implementation.cpp")
    altered=save("changed implementation fixture")
    out["report-over-new-implementation"]=reject("report-over-change",lambda:reports_only(fixture,first,altered,[FINAL_REPORT]))
    (fixture/"implementation.cpp").write_text("int candidate = 1;\n",encoding="utf-8")
    git(fixture,"add","--","implementation.cpp")
    restored=save("restored implementation fixture")
    out["non-report-change-reverted-before-B"]=reject("report-over-revert",lambda:reports_only(fixture,first,restored,[FINAL_REPORT]))
    return out


def r0_science(repo,work,out):
    root=work/R0_DIR
    frozen=readj(root/"source-01/source-manifest.json")
    rev=frozen["head"]
    require(rev==R0_BASE and git(repo,"rev-parse",rev+"^{tree}").decode().strip()==frozen["tree"],"R0 source commit/tree")
    obj=git(repo,"ls-tree","-r","-z",rev).split(b"\0")[:-1]
    records={v["path"]:v for v in frozen["files"]}
    require(len(obj)==len(records),"R0 source inventory")
    proc=subprocess.Popen(["git","-C",str(repo),"cat-file","--batch"],stdin=subprocess.PIPE,stdout=subprocess.PIPE)
    for line in obj:
        meta,name=line.split(b"\t",1)
        h=meta.split()[2].decode()
        entry=records[name.decode()]
        proc.stdin.write((h+"\n").encode())
        proc.stdin.flush()
        header=proc.stdout.readline().split()
        require(header[1]==b"blob" and h==entry["git_blob"],"R0 source object")
        n=int(header[2])
        require(n==entry["bytes"] and sha(proc.stdout.read(n))==entry["sha256"] and proc.stdout.read(1)==b"\n","R0 source bytes")
    proc.stdin.close()
    require(proc.wait(timeout=10)==0,"R0 Git terminal")
    script=root/"independent-review-01/review.py"
    original=sys.argv
    sys.argv=[str(script),str(root/"fixtures/fixture-run-008/payloads"),str(root/"fixtures/model-check-005"),str(out)]
    try:
        checks=runpy.run_path(str(script))
        for fn in ("baseline","native","fixtures","protocol"):
            checks[fn]()
    finally:
        sys.argv=original
    facts=checks["facts"]
    facts.update(gate="GR0",status="ACCEPTED",source=rev,git_blob_count=len(obj),reviewer_payload_sha256=measurement(script)[1])
    # The legacy evidence package describes external historical runs. Its records
    # remain hash-bound; they supply no runtime credit in this replay.
    facts["ancestor_history_credit"]=0
    with out.open("x",encoding="utf-8") as stream: json.dump(facts,stream,indent=2)


def pointer(doc,path):
    require(isinstance(path,str) and path.startswith("/") and path!="/","JSON pointer required")
    for part in path[1:].split("/"):
        doc=doc[part.replace("~1","/").replace("~0","~")]
    return doc


def frozen_python(repo,rev,entry):
    path=inside(repo,entry)
    require(entry.endswith(".py") and entry.startswith("validation/ram/"),"science entry must be a repository Python reviewer")
    require(sha(blob(repo,rev,entry))==measurement(path)[1],"science entry differs from frozen Git source "+entry)
    return path


def science(repo,work,a,n,out,spec):
    result=out/f"science-r{n}.json"
    log=out/f"science-r{n}.log"
    receipt=out/f"science-r{n}.command.json"
    committed=spec.get("science",{})
    accepted="ACCEPTED"
    if n==0:
        script=Path(__file__).resolve()
        argv=[sys.executable,"-B",str(script),"r0-replay","--repo",str(repo),"--workspace",str(work),"--output",str(result)]
        status="/status"
    else:
        fmt={"output":str(result),"workspace":str(work),"repo":str(repo),"stage":str(work/f"experiments/ram-plan/r{n}"),"source":a}
        if n==1:
            entry=work/"experiments/ram-plan/r1/independent/review.py"
            argv=[sys.executable,"-B",str(entry),str(result)]
            status="/decision"
        else:
            row=committed.get(f"R{n}")
            if row is None and n in (2,3):
                row={"entry":f"validation/ram/r{n}/review_gate.py","args":["{output}"],"status_pointer":"/status"}
            require(row is not None,"missing frozen science CLI for R"+str(n))
            entry=frozen_python(repo,a,row["entry"])
            require(row["args"].count("{output}")==1,"fresh verifier output is required")
            argv=[sys.executable,"-B",str(entry),*[v.format_map(fmt) for v in row["args"]]]
            status=row.get("status_pointer","/status")
            accepted=row.get("accepted","ACCEPTED")
            require(accepted in ("ACCEPTED","PASS"),"invalid accepted result")
    started=time.time_ns()
    env=os.environ|{"PYTHONDONTWRITEBYTECODE":"1","PYTHONUTF8":"1"}
    # Only independent offline review scripts are registered; this command does
    # not launch a hardware or benchmark runner.
    with log.open("xb") as output:
        with subprocess.Popen(argv,cwd=repo,stdout=output,stderr=subprocess.STDOUT,env=env) as proc:
            timed_out=False
            try: code=proc.wait(timeout=int(spec.get("timeout_s",600)))
            except subprocess.TimeoutExpired:
                proc.kill()
                code=proc.wait(timeout=30)
                timed_out=True
    terminal=dict(argv=argv,pid=proc.pid,start_unix_ns=started,end_unix_ns=time.time_ns(),exit_code=code,timed_out=timed_out,log=log.name,log_sha256=measurement(log)[1])
    receipt.write_text(json.dumps(terminal,indent=2),encoding="utf-8")
    require(code==0 and not timed_out and result.is_file(),"science replay failed R"+str(n)+" "+str(log))
    computed=readj(result)
    require(pointer(computed,status)==accepted,"independent science did not accept R"+str(n))
    summary=dict(result=result.name,sha256=measurement(result)[1],receipt=receipt.name)
    if n==6:
        summary["branch"]=pointer(computed,committed["R6"]["branch_pointer"])
        require(summary["branch"] in ("RAM_OPT","NONE"),"unknown computed R6 branch")
    if n==7:
        require(pointer(computed,committed["R7"]["source_pointer"])==a,"final hardware/science receipt is for a different A")
    return summary


def measure(repo,work,source,report_rev,depth,out,replay,spec):
    results=[]
    for i in range(depth+1):
        facts,_=stage_audit(repo,work,report_rev,i)
        if replay:
            facts["fresh_science"]=science(repo,work,source,i,out,spec)
            if i==6:
                item=facts["items"]["RAM40"]
                selected=facts["fresh_science"]["branch"]=="RAM_OPT"
                require((item["execution"]=="PASS")==selected,"RAM40 disagrees with independently derived R6 branch")
        results.append(facts)
    return results


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=("audit","science","publish","r0-replay","controls"))
    parser.add_argument("--repo",type=Path,required=True)
    parser.add_argument("--workspace",type=Path,required=True)
    parser.add_argument("--source",help="Git candidate A")
    parser.add_argument("--report",help="committed release report B")
    parser.add_argument("--output",type=Path,required=True,help="new external directory; r0-replay takes a new JSON file")
    parser.add_argument("--through",type=int,choices=range(8),help="audit/science preparation only")
    parser.add_argument("--rehearsal-spec",type=Path,help="provisional replay registry for prepublication science only")
    args=parser.parse_args()
    repo,work,out=args.repo.resolve(),args.workspace.resolve(),args.output.resolve()
    if args.action=="r0-replay":
        r0_science(repo,work,out)
        return 0
    require(args.source,"source A required")
    # Post-commit outputs cannot become entries in the evidence being measured.
    require(not out.is_relative_to(repo) and not out.is_relative_to(work/R0_DIR) and
            not any(out.is_relative_to(work/f"experiments/ram-plan/r{i}") for i in range(1,8)),
            "use a fresh verification directory outside all measured roots")
    out.mkdir(parents=True,exist_ok=False)
    result={"action":args.action,"invocation":[sys.executable,"-B",str(Path(__file__).resolve()),*sys.argv[1:]],"started_unix_ns":time.time_ns()}
    try:
        source=commit(repo,args.source)
        report=commit(repo,args.report) if args.report else source
        depth=7 if args.through is None else args.through
        publish=args.action=="publish"
        if args.action=="controls":
            result["negatives"]=controls(out,repo,source)
        else:
            require(not args.rehearsal_spec or args.action=="science","temporary registry allowed only for rehearsal science")
            if args.rehearsal_spec:
                spec=readj(args.rehearsal_spec)
            else:
                spec=json.loads(blob(repo,source,SCRIPT_SPEC)) if publish or (args.action=="science" and depth>=4) else {}
            if publish:
                final_mode(depth==7,args.report,args.through is None)
                result["report_changes"]=reports_only(repo,source,report,spec["report_paths"])
                for name in result["report_changes"]:
                    require(sha(blob(repo,report,name))==measurement(inside(repo,name))[1],
                            "report on disk differs from committed B: "+name)
                execpath="validation/ram/r7/review_release.py"
                require(measurement(Path(__file__))[1]==sha(blob(repo,source,execpath)),"release verifier differs from source A")
                # Imported verification helpers must also match source A. Tests
                # run with isolated new outputs and disabled bytecode generation.
                py=[s for s in git(repo,"ls-tree","-r","--name-only",source,"--","validation/ram","validation/ram-r0").decode().splitlines() if s.endswith(".py")]
                require(all(sha(blob(repo,source,p))==measurement(repo/p)[1] for p in py),"imported validation code drift")
                result["negatives"]=controls(out,repo,source)
            result["stages"]=measure(repo,work,source,report,depth,out,args.action!="audit",spec)
            if publish:
                require(result["stages"][-1]["source"]==source,"R7 evidence does not bind source A")
                result["post_commit"]={"RAM47":"ACCEPTED","RAM48":"ACCEPTED"}
        result.update(status={"audit":"PAYLOADS_VERIFIED","controls":"NEGATIVES_REJECTED","science":"SCIENCE_REPLAYED","publish":"GR7_ACCEPTED"}[args.action],
                      source=source,report=report)
    except Exception as exc:
        result.update(status="NOT_ACCEPTED",failure=f"{type(exc).__name__}: {exc}")
    result["finished_unix_ns"]=time.time_ns()
    (out/"result.json").write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
    print(result["status"],result.get("failure",""))
    return int(result["status"]=="NOT_ACCEPTED")


if __name__=="__main__":
    raise SystemExit(main())
