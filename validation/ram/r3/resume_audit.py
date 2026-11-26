"""Read the published handoff, actual raw and candidate binaries before resuming RAM22."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import xml.etree.ElementTree as ET

import psutil


repo=Path(__file__).resolve().parents[3]
root=repo.parent/"experiments/ram-plan"
stage=root/"r3"
candidate="7f1aac2b2805e563f999c3ff90e93a1546dd56a5"


def load(p): return json.loads(p.read_bytes())


def sha(p):
    with p.open("rb") as f: return hashlib.file_digest(f,"sha256").hexdigest()


def git(*args): return subprocess.check_output(["git",*args],cwd=repo)


def must(ok,label):
    if not ok: raise ValueError(label)


def inspect():
    prev=load(repo/"validation/ram/r2/acceptance.json")
    must(prev["stage_status"]=="ACCEPTED" and sha(Path(prev["manifest"]))==prev["manifest_sha256"],"GR2 handoff")
    git("merge-base","--is-ancestor",candidate,"HEAD")
    build=stage/"runs/build-002"
    source=load(build/"source.json")
    must(source["head"]==candidate and source["tree"]==git("rev-parse",candidate+"^{tree}").decode().strip(),"build tree")
    product_names=[name for name in source["files"] if name.startswith(("src/","include/")) or name=="CMakeLists.txt"]
    for name in product_names:
        must(hashlib.sha256(git("show",candidate+":"+name)).hexdigest()==source["files"][name],"source "+name)
    products=load(build/"products.json")
    lib=stage/"build/eventlab"
    formal=stage/"native/runs/formal-002"
    cancel=stage/"cancel/runs/cpu-002"
    native_bind=load(formal/"binding.json")
    cancel_bind=load(cancel/"binding.json")
    files=[lib/"hbf_eventlab.lib",lib/"hbf_eventlab_data.lib",lib/"hbf_ram_r3_cancel.exe"]
    for f in files:
        must(sha(f)==products[str(f.relative_to(lib.parent))],"binary "+str(f))
    must(cancel_bind["build_head"]==candidate and cancel_bind["binary_sha256"]==sha(files[-1]),"cancel witness")
    for name,expected in native_bind["libraries"].items(): must(sha(Path(name))==expected,"native linked library")
    for name,expected in native_bind["source_files"].items():
        must(sha(repo/"validation/ram/r3/native"/name)==expected,"formal observer "+name)
    processes=[]
    for location in [build,stage/"runs/ctest-001",cancel,formal,stage/"cancel/runs/cpu-001"]:
        for p in location.glob("*.json"):
            r=load(p)
            if not isinstance(r,dict) or "pid" not in r: continue
            if "log" not in r: continue
            must(sha(location/r["log"])==r["sha256"],"command log "+str(p))
            must(type(r["exit_code"])==int and not r["reason"],"unterminated command "+str(p))
            if psutil.pid_exists(r["pid"]):
                try: started=psutil.Process(r["pid"]).create_time()
                except psutil.NoSuchProcess: started=0
                must(not started or abs(started-r["started_unix"])>2.0,"original process still live "+str(p))
            processes.append(dict(receipt=str(p.relative_to(root)),pid=r["pid"],exit=r["exit_code"]))
    junit=stage/"runs/ctest-001/results.xml"
    cases=ET.parse(junit).findall(".//testcase")
    required=(stage/"runs/ctest-001/required.txt").read_text().splitlines()
    must(sorted(c.get("name") for c in cases)==sorted(required) and len(cases)==637,"JUnit names")
    must(all(c.get("status")=="run" and not any(c.find(e) is not None for e in ("error","skipped","failure")) for c in cases),"JUnit results")
    gpu=root/"prep/gpu/ssd/preflight-01"
    gpu_receipts=[json.loads(line) for line in (gpu/"commands.jsonl").read_text().splitlines()]
    for r in gpu_receipts:
        must(r["exit_code"]==0 and r["timeout"] is False and sha(Path(r["log"]["path"]))==r["log"]["sha256"],"GPU prep receipt")
    finding=load(stage/"independent/worker-issued-003.json")
    must(finding["status"]=="NOT_ACCEPTED" and len(finding["native_control"])==2,"in-flight findings")
    return dict(handoff=prev["handoff"],candidate=candidate,tree=source["tree"],source_files=product_names,
                binary_sha256={str(p):sha(p) for p in files},raw_witness_sha256=sha(formal/"build/Release/hbf_r3_contract.exe"),
                command_terminals=processes,junit_cases=len(cases),gpu_preflight_only=len(gpu_receipts),
                gpu_command_file_sha256=sha(gpu/"commands.jsonl"),finding=finding["native_control"],
                review_status="GR3 open; RAM22 action-in-flight subcase requires both media",
                next="T-R3-03 / RAM22. Preserve original evidence, bind instrumented candidates separately. Frozen resource and timeout limits still apply.")


if __name__=="__main__":
    result=inspect()
    dest=Path(sys.argv[1])
    dest.parent.mkdir(parents=True,exist_ok=True)
    with dest.open("x",encoding="utf-8") as stream: json.dump(result,stream,indent=2)
    print(len(result["command_terminals"]),"terminal receipts,",result["junit_cases"],"JUnit,",result["gpu_preflight_only"],"GPU preflight")
