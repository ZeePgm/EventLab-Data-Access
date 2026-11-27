"""Collect the twelve frozen dependent GPU/medium processes in their prescribed order."""
import argparse
import csv
import json
import os
from pathlib import Path
import struct
import subprocess
import time

from guard import HERE, REPO, hardware_window, run_process, save, sha


CANDIDATE = "cfee59e8a7a6a36f88cf03003bde8a4c75ad6b3f"
CLIENT = "hbflab_gpu_dependent_access.exe"
REPLAY = "hbflab_dependent_replay.exe"


def rows(path):
    with path.open(encoding="utf-8",newline="") as stream:
        return list(csv.DictReader(stream,delimiter="\t"))


def require(value, message):
    if not value:
        raise ValueError(message)


def git(*args):
    return subprocess.check_output(["git",*args],cwd=REPO).decode().strip()


def fingerprint(path):
    return dict(path=str(path.resolve()),bytes=path.stat().st_size,sha256=sha(path))


def identity(stage, build_run):
    protocol = json.loads((stage/"protocol.json").read_bytes())
    require(sha(stage/"protocol.json")==sha(HERE/"protocol.json"),"protocol mismatch")
    b=stage/"runs"/build_run
    src=json.loads((b/"source.json").read_bytes())
    build=json.loads((b/"build.json").read_bytes())
    product=json.loads((b/"products.json").read_bytes())
    require(src["head"]==CANDIDATE and build["exit_code"]==0 and not build["reason"] and
            build["argv"][-2:]==["-BuildTarget","hbflab_ram_gpu_suite"] and
            sha(b/"build.log")==build["sha256"],"unbound build")
    actual={}
    for name,expected in src["files"].items():
        path=REPO/name
        if path.name in ("CMakeLists.txt","build.ps1") or path.suffix.lower() in (".cc",".c",".cpp",".cxx",".cu",".h",".hpp",".cuh",".inl",".cmake",".ptx"):
            require(sha(path)==expected,"changed native source or configuration: "+name)
            actual[name]=expected
    build_path=stage/"build"
    require(Path(build["argv"][build["argv"].index("-BuildDir")+1]).samefile(build_path),"wrong build directory")
    bound={}
    for name in [CLIENT,REPLAY,"CMakeCache.txt","build.ninja"]+[n for n in product if n.lower().endswith(".dll")]:
        require(sha(build_path/name)==product[name],"product mismatch: "+name)
        if name in ("CMakeCache.txt","build.ninja"):
            require(sha(b/"configuration"/name)==product[name],"archived configuration mismatch")
        bound[name]=fingerprint(build_path/name)
    normal=protocol["normal"]
    fixture=Path(normal["fixture"])
    require(sha(fixture)==normal["fixture_sha256"] and fixture.stat().st_size==normal["input_bytes"],"fixture drift")
    volume=json.loads((b/"volume.log").read_text(encoding="utf-8-sig"))
    require(volume["media"]=="SSD" and volume["bus"]=="NVMe" and volume["model"]=="Predator SSD GM7 1TB"
            and volume["logical_sector_bytes"]==512 and volume["physical_sector_bytes"]==4096
            and "dd9de56f-973a-448d-8500-984a57ecf416" in volume["volume_guid_path"].lower()
            and (stage/"ssd").samefile(volume["root"]),"frozen physical volume differs")
    paths=[HERE/s for s in ("runner.py","replay.py","guard.py","protocol.json")]
    return dict(candidate=CANDIDATE,candidate_tree=src["tree"],harness_head=git("rev-parse","HEAD"),
                harness_status=git("status","--porcelain","--",*(str(p.relative_to(REPO)) for p in paths)),
                native_sources=actual,products=bound,fixture=fingerprint(fixture),protocol=fingerprint(stage/"protocol.json"),
                harness={p.name:fingerprint(p) for p in paths},volume=fingerprint(b/"volume.log"),
                build_run=build_run,build_receipts={n:fingerprint(b/n) for n in ("source.json","build.json","products.json")})


def environment(normal):
    cuda=Path(normal["cuda_root"])
    delta=dict(CUDA_VISIBLE_DEVICES=normal["gpu"],CUDA_DEVICE_ORDER="PCI_BUS_ID")
    prefix=[str(cuda/"bin/x64"),str(cuda/"bin")]
    env=os.environ|delta
    env["PATH"]=os.pathsep.join(prefix+[env["PATH"]])
    return env,dict(values=delta,path_prefix=prefix)


def inspect_case(folder, case, normal):
    fixture=Path(normal["fixture"]).read_bytes()
    chains,steps=case["chains"],case["steps"]
    total=chains*steps
    metrics,=rows(folder/"metrics.tsv")
    require([int(metrics[k]) for k in ("submitted","completed","result_acks","active_results","fence_reclaims")]
            ==[total,total,total,0,0],"outstanding transfers or acknowledgements")
    require(int(metrics["chains"])==chains and int(metrics["steps"])==steps and int(metrics["delay_us"])==0 and
            metrics["gpu_uuid"]==normal["gpu"].replace("GPU-","").replace("-",""),"GPU/shape drift")
    actual=rows(folder/"gpu-steps.tsv")
    keys={(int(r["chain"]),int(r["step"])):r for r in actual}
    accepted=rows(folder/"admitted.tsv")
    tickets={(int(r["producer"]),int(r["ticket"])):r for r in accepted}
    require(len(keys)==len(actual)==len(tickets)==len(accepted)==total and
            [int(r["dispatch"]) for r in accepted]==list(range(1,total+1)),"admission uniqueness")
    for chain in range(chains):
        index,acc=chain,2166136261^chain
        for step in range(steps):
            nxt,val=struct.unpack_from("<II",fixture,index*64)
            acc=((acc^val)*16777619+nxt)&0xffffffff
            transfer=tickets[(chain,step+1)]
            require([int(keys[(chain,step)][k]) for k in ("index","next","value","acc")]
                    ==[index,nxt,val,acc] and (int(transfer["logical"]),int(transfer["bytes"]))==(index*64,8),
                    f"{folder.name} chain {chain} step {step} value/address")
            index=nxt
    # MSVC's append-only stream can emit the identical column header at each snapshot.
    life=[r for r in rows(folder/"lifetime.tsv") if not all(k==v for k,v in r.items())]
    require([r["phase"] for r in life]==["before-kernel","after-drain","after-unregister","after-close"]
            and all(int(life[-1][k])==0 for k in ("extents","jobs","buffers","working","outstanding")),
            "post-close ownership")
    return dict(chains=chains,steps=steps,completed=total,acknowledgements=total,
                closing=life[-1],raw={p.name:fingerprint(p) for p in folder.iterdir() if p.is_file()})


def source_entry(folder, receipt):
    parent=folder.parent
    return dict(raw=str(folder),process=receipt,commands=fingerprint(parent/"commands.jsonl"),
                guard=fingerprint(parent/(folder.name+".guard.jsonl")),freeze=fingerprint(parent/"freeze.json"))


def carry_first(stage, previous, output, case, freeze, normal):
    previous=previous.resolve(strict=True)
    require(previous.parent.samefile(stage/"ssd") and not (previous/"result.json").exists(),"wrong interrupted run")
    old=json.loads((previous/"freeze.json").read_bytes())
    for key in ("candidate","candidate_tree","products","fixture","protocol","environment","schedule"):
        require(freeze[key]==old[key],"interrupted case differs in "+key)
    name=case["id"]
    folder=previous/name
    rec,=[json.loads(s) for s in (previous/"commands.jsonl").read_bytes().splitlines()]
    expected=[freeze["products"][CLIENT]["path"],normal["fixture"],str(folder),str(case["chains"]),
              str(case["steps"]),"0",case["backend"],normal["profile"]]
    require(rec["id"]==name and rec["argv"]==expected and rec["exit_code"]==0 and rec["pid"]>0 and
            not rec["reason"] and not rec["timeout"] and rec["elapsed_ns"]==rec["end_qpc_ns"]-rec["start_qpc_ns"]>0
            and sha(rec["log"])==rec["log_sha256"],"invalid inherited native process")
    guards=[json.loads(s) for s in (previous/(name+".guard.jsonl")).read_bytes().splitlines()]
    require([g["phase"] for g in guards]==["before","active","after"] and all(not g["leases"]["conflicts"]
            and not g["process"]["relevant"] and not g["driver"]["conflicts"] for g in (guards[0],guards[2]))
            and not any(s["conflicts"] for s in guards[1]["samples"]),"inherited guard conflict")
    start,utc=time.perf_counter_ns(),time.time_ns()
    data=inspect_case(folder,case,normal)|dict(pid=rec["pid"])
    end=time.perf_counter_ns()
    phase=stage/"runs"/previous.name
    failure=json.loads((phase/"command.json").read_bytes())
    require(failure["exit_code"]==1 and failure["reason"]=="" and
            "ValueError: post-close ownership" in (phase/"command.log").read_text(),"unbound failed wrapper")
    receipt=source_entry(folder,rec)
    save(output/"resumed-first.json",dict(id=name,revalidated_by_pid=os.getpid(),
         utc_begin_ns=utc,utc_end_ns=time.time_ns(),clock="time.perf_counter_ns/Windows QPC",
         start_qpc_ns=start,end_qpc_ns=end,old_outer=fingerprint(phase/"command.json"),
         old_log=fingerprint(phase/"command.log"),inherited=receipt,case=data))
    return data,receipt


def run(stage,output,build_run,previous=None):
    stage=stage.resolve(strict=True)
    output=output.resolve()
    freeze=identity(stage,build_run)
    require(not freeze["harness_status"],"harness must be committed before sampling")
    require(output.parent.samefile(stage/"ssd"),"matrix output outside admitted volume")
    spec=json.loads((stage/"protocol.json").read_bytes())
    normal=spec["normal"]
    env,delta=environment(normal)
    output.mkdir(exist_ok=False)
    freeze=freeze|dict(schedule=spec["schedule"],environment=delta,previous=str(previous.resolve()) if previous else None)
    save(output/"freeze.json",freeze)
    records={}
    cohort={}
    if previous:
        first=spec["schedule"][0]
        records[first["id"]],cohort[first["id"]]=carry_first(stage,previous,output,first,freeze,normal)
    with hardware_window(stage):
        for case in spec["schedule"][len(records):]:
            name=case["id"]
            folder=output/name
            argv=[freeze["products"][CLIENT]["path"],normal["fixture"],str(folder),str(case["chains"]),
                  str(case["steps"]),"0",case["backend"],normal["profile"]]
            rec=run_process(output,name,argv,normal["per_case_timeout_s"],env,stage)
            records[name]=inspect_case(folder,case,normal)|dict(pid=rec["pid"])
            print(f"{name} pid={rec['pid']} completed={records[name]['completed']}",flush=True)
    for line in (output/"commands.jsonl").read_bytes().splitlines():
        rec=json.loads(line)
        cohort[rec["id"]]=source_entry(output/rec["id"],rec)
    require(list(cohort)==[c["id"] for c in spec["schedule"]],"aggregate process coverage")
    save(output/"cohort.json",dict(cases=cohort))
    save(output/"result.json",dict(status="complete",cases=records,commands=fingerprint(output/"commands.jsonl"),
                                    cohort=fingerprint(output/"cohort.json")))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("stage",type=Path)
    p.add_argument("output",type=Path)
    p.add_argument("--build-run",default="build-suite-001")
    p.add_argument("--carry-first",type=Path,help="Revalidate the first native process from the interrupted collector.")
    args=p.parse_args()
    run(args.stage,args.output,args.build_run,args.carry_first)
