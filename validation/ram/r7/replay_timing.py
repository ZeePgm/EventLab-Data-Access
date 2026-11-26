"""Repair zero coarse-clock model process intervals using the original inputs and executable."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import time


REPO=Path(__file__).resolve().parents[3]
MODEL_FILE="hbflab_dependent_replay.exe"
MODEL_OUTPUTS={"parents.tsv","model-bindings.tsv","model-finished.tsv","model-events.jsonl"}


def need(ok, why):
    if not ok:raise ValueError(why)


def load(path):
    return json.loads(path.read_bytes())


def lines(path):
    return [json.loads(s) for s in path.read_bytes().splitlines()]


def fingerprint(path):
    with path.open("rb") as f:
        return {"path":str(path),"bytes":path.stat().st_size,"sha256":hashlib.file_digest(f,"sha256").hexdigest()}


def put(path,obj):
    with path.open("x",encoding="utf8") as f:
        json.dump(obj,f,indent=2)


def qpc():
    info=time.get_clock_info("perf_counter")
    need(info.implementation=="QueryPerformanceCounter()" and info.monotonic and not info.adjustable and
         0<info.resolution<=1e-6,"required high-resolution Windows QPC is unavailable")
    return dict(api="perf_counter_ns",implementation=info.implementation,resolution_s=info.resolution,
                monotonic=info.monotonic,adjustable=info.adjustable)


def original_cases(stage):
    config=load(stage/"hardware-input.json")
    built=stage/"runs/build-gpu-suite-001"
    source=load(built/"source.json")
    exe=stage/"build"/MODEL_FILE
    binary=fingerprint(exe)
    need(binary["sha256"]==load(built/"products.json")[MODEL_FILE],"original model executable drift")
    needed={}
    for raw_key,replay_key in (("gpu_matrix","gpu_replay"),("gpu_medium_fault","gpu_fault_replay")):
        raw=stage/config[raw_key];replay=stage/config[replay_key];group=replay.name
        frozen=load(raw/"freeze.json")
        fixture_manifest=stage/"fixtures/manifest.json"
        need(frozen["source_commit_tree"]==[source["head"],source["tree"]] and binary in frozen["binary"] and
             frozen["fixtures"]==fingerprint(fixture_manifest),"original model candidate or fixture binding")
        expected={item["path"]:item for item in load(fixture_manifest)}
        live=lines(raw/"commands.jsonl")
        by_id={r["id"]:r for r in live}
        need(len(by_id)==len(live) and [r["argv"] for r in live]==frozen["command_argv"],"original frozen native commands")
        records=lines(replay/"commands.jsonl")
        need(len(records)==len(by_id)+1 and {r["label"] for r in records}==set(by_id)|{"verify"},
             "incomplete original replay set")
        for r in records:
            need(r["exit_code"]==0 and r["pid"]>0 and not r["timeout"] and r["started_unix_ns"]<r["ended_unix_ns"]
                 and r["duration_ns"]>=0,"unsuccessful original process")
            if r["duration_ns"]:continue
            label=r["label"]
            need(label in by_id and not r.get("clock"),"zero interval outside the original coarse model observer")
            run=raw/label
            need(r["argv"]==[str(exe),"--registered",str(run),str(replay/label)] and Path(r["cwd"])==REPO/"experiments/ram_gpu"
                 and r["log"]==fingerprint(replay/(label+".log")),"original model argv, cwd or log changed")
            native=by_id[label]
            need(native["exit_code"]==0 and native["pid"]>0 and not native["timeout"] and
                 native["log"]==fingerprint(raw/(label+".log")),"original native input producer")
            fixtures=[]
            for arg in native["argv"]:
                path=Path(arg)
                if path.is_absolute() and path.is_relative_to(fixture_manifest.parent):
                    item=expected[path.relative_to(fixture_manifest.parent).as_posix()]
                    data=fingerprint(path)
                    need((data["sha256"],data["bytes"])==(item["sha256"],item["size"]),"changed original fixture")
                    fixtures.append(data)
            need(len(fixtures)==(1 if "-chain-" in label else 2),"missing original case fixture")
            inputs=[fingerprint(run/name) for name in ("admitted.tsv","metrics.tsv" if "-chain-" in label else "identity.tsv")]
            key=group+"/"+label
            needed[key]=dict(label=label,group=group,original=r,exe=binary,core_source=frozen["source_commit_tree"],
                build_products=fingerprint(built/"products.json"),gpu_freeze=fingerprint(raw/"freeze.json"),
                fixture_manifest=fingerprint(fixture_manifest),fixtures=fixtures,model_inputs=inputs,
                original_native_log=native["log"],original_model_receipts=fingerprint(replay/"commands.jsonl"))
    need(bool(needed),"no zero-tick original model process")
    return needed


def comparison(old,new):
    def names(folder):return {p.relative_to(folder).as_posix() for p in folder.rglob("*") if p.is_file()}
    need(names(old)==MODEL_OUTPUTS and names(new)==MODEL_OUTPUTS,"missing or extra model output")
    result={}
    for name in sorted(MODEL_OUTPUTS):
        before=(old/name).read_bytes();after=(new/name).read_bytes()
        if before!=after:
            pos=next((i for i,(a,b) in enumerate(zip(before,after)) if a!=b),min(len(before),len(after)))
            raise ValueError(f"{name} differs at byte {pos}, old/new sizes {len(before)}/{len(after)}")
        result[name]={"bytes":len(after),"sha256":hashlib.sha256(after).hexdigest()}
    return result


def run(stage,output):
    stage=stage.resolve(strict=True);output=output.resolve()
    need(output.parent==stage,"supplement must be inside the bound final stage")
    outcases=original_cases(stage)
    output.mkdir(exist_ok=False)
    revision=subprocess.check_output(["git","rev-parse","HEAD"],cwd=REPO,text=True).strip()
    put(output/"freeze.json",dict(observer_source=revision,observer=fingerprint(Path(__file__).resolve()),
            clock=qpc(),timeout_s=120,kill_wait_s=30,cases=outcases))
    for key,case in outcases.items():
        new=output/key
        new.parent.mkdir(exist_ok=True)
        argv=case["original"]["argv"][:-1]+[str(new)]
        log=new.with_suffix(".log")
        with log.open("xb") as stream:
            wall_start=time.time_ns()
            started=time.perf_counter_ns()
            child=subprocess.Popen(argv,cwd=case["original"]["cwd"],stdout=stream,stderr=subprocess.STDOUT)
            timed_out=False
            try:exit_code=child.wait(timeout=120)
            except subprocess.TimeoutExpired:
                timed_out=True;child.kill();exit_code=child.wait(timeout=30)
            ended=time.perf_counter_ns()
            wall_end=time.time_ns()
        receipt=dict(key=key,argv=argv,cwd=case["original"]["cwd"],pid=child.pid,exit_code=exit_code,timeout=timed_out,
             started_qpc_ns=started,ended_qpc_ns=ended,duration_ns=ended-started,clock="perf_counter_ns",
             started_unix_ns=wall_start,ended_unix_ns=wall_end,log=fingerprint(log))
        with (output/"commands.jsonl").open("a",encoding="utf8") as f:f.write(json.dumps(receipt)+"\n")
        need(exit_code==0 and not timed_out,key+" supplemental replay failed")
        put(new.parent/(new.name+".comparison.json"),comparison(Path(case["original"]["argv"][-1]),new))
    result=verify(stage,output)
    put(output/"verified.json",result)
    return result


def verify(stage,output):
    stage=Path(stage).resolve(strict=True);output=Path(output).resolve(strict=True)
    need(output.parent==stage,"unbound timing evidence")
    f=load(output/"freeze.json")
    cases=original_cases(stage)
    observer=Path(__file__).resolve()
    blob=subprocess.check_output(["git","cat-file","blob",f["observer_source"]+":"+observer.relative_to(REPO).as_posix()],cwd=REPO)
    lf=blob.replace(b"\r\n",b"\n")
    need(f["observer"]==fingerprint(observer) and observer.read_bytes() in (blob,lf,lf.replace(b"\n",b"\r\n")),"uncommitted timing observer")
    need(f["clock"]==qpc() and f["timeout_s"]==120 and f["kill_wait_s"]==30 and f["cases"]==cases,"changed timing freeze")
    receipts=lines(output/"commands.jsonl")
    need([r["key"] for r in receipts]==list(cases),"supplement covers the wrong original processes")
    result={}
    last_qpc=last_wall=0
    for r in receipts:
        key=r["key"];case=cases[key];new=output/key
        need(r["argv"]==case["original"]["argv"][:-1]+[str(new)] and r["cwd"]==case["original"]["cwd"] and
             r["clock"]=="perf_counter_ns" and r["pid"]>0 and r["exit_code"]==0 and not r["timeout"] and
             r["log"]==fingerprint(new.with_suffix(".log")),"different or failed supplemental process "+key)
        start,end=r["started_qpc_ns"],r["ended_qpc_ns"]
        need(last_qpc<=start<end and end-start==r["duration_ns"] and
             last_wall<=r["started_unix_ns"]<r["ended_unix_ns"],"invalid QPC endpoints "+key)
        last_qpc=end;last_wall=r["ended_unix_ns"]
        matched=comparison(Path(case["original"]["argv"][-1]),new)
        need(load(new.parent/(new.name+".comparison.json"))==matched,"changed model comparison "+key)
        result[key]=dict(duration_ns=end-start,clock=r["clock"],pid=r["pid"],original_pid=case["original"]["pid"],
                         original_duration_ns=case["original"]["duration_ns"],files=matched)
    return dict(clock=f["clock"],observer_source=f["observer_source"],cases=result)


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=("run","verify"))
    parser.add_argument("stage",type=Path);parser.add_argument("output",type=Path)
    args=parser.parse_args()
    print(json.dumps((run if args.action=="run" else verify)(args.stage,args.output),indent=2))
