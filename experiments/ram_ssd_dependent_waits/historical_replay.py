"""Replay the six sealed R6 input streams without invoking a GPU or changing original files."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import time


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def table(path):
    with path.open(encoding="utf-8") as stream:
        return list(csv.DictReader(stream, delimiter="\t"))


def run(stage, output):
    repo = Path(__file__).resolve().parents[2]
    stage, output = stage.resolve(strict=True), output.resolve()
    if output.is_relative_to(stage):
        raise ValueError("R6 is read-only")
    output.mkdir(parents=True, exist_ok=False)
    manifest = stage.parent / "manifests/r6.json"
    report = json.loads(subprocess.check_output(["git", "show", "01381941ddf4a6bd6f50f0c95e63b88bc2295abf:validation/ram/r6/acceptance.json"],cwd=repo))
    if sha(manifest) != report["manifest_sha256"]:
        raise ValueError("R6 inventory differs from the committed report")
    signed = {r["path"]:r for r in json.loads(manifest.read_bytes())["files"]}
    def bound(path):
        entry = signed[path.relative_to(stage).as_posix()]
        if sha(path) != entry["sha256"] or path.stat().st_size != entry["bytes"]:
            raise ValueError("changed R6 input " + str(path))
        return entry
    executable = stage / "build/hbflab_dependent_replay.exe"
    binary = bound(executable)
    matrix = stage / "ssd/chain-001"
    bound(matrix/"commands.jsonl")
    original = [json.loads(s) for s in (matrix/"commands.jsonl").read_bytes().splitlines()]
    if len(original)!=6 or len({r["id"] for r in original})!=6:
        raise ValueError("R6 sample list")
    records = {}
    for sample in original:
        name = sample["id"]
        raw = matrix/name
        if sample["timeout"] or sample["exit_code"] or not sample["pid"]:
            raise ValueError("unfinished original process")
        inputs = [bound(raw/n) for n in ("metrics.tsv","admitted.tsv","model-bindings.tsv","model-finished.tsv","publication.tsv")]
        dest=output/name
        argv=[str(executable),"--registered",str(raw),str(dest)]
        start=time.perf_counter_ns()
        with (output/(name+".log")).open("xb") as log:
            proc=subprocess.Popen(argv,cwd=repo,stdout=log,stderr=subprocess.STDOUT)
            timeout=False
            try:
                rc=proc.wait(timeout=120)
            except subprocess.TimeoutExpired:
                timeout=True
                proc.kill()
                rc=proc.wait(timeout=30)
        stop=time.perf_counter_ns()
        receipt=dict(argv=argv,cwd=str(repo),pid=proc.pid,exit_code=rc,timeout=timeout,start_qpc_ns=start,end_qpc_ns=stop,
                     log_sha256=sha(output/(name+".log")),original_gpu_pid=sample["pid"],inputs=inputs)
        with (output/"commands.jsonl").open("a",encoding="utf-8") as f:
            f.write(json.dumps(receipt)+"\n")
        if rc or timeout or stop<=start:
            raise RuntimeError("CPU reference replay failed " + name)
        for f in ("model-bindings.tsv","model-finished.tsv"):
            if table(raw/f)!=table(dest/f):
                raise ValueError(name+" differs in "+f)
        admissions=table(raw/"admitted.tsv")
        parents=table(dest/"parents.tsv")
        bindings=table(raw/"model-bindings.tsv")
        ends={v["global_id"]:v["end_ps"] for v in table(raw/"model-finished.tsv") if v["success"]=="1"}
        if len(admissions)!=128 or len(parents)!=128 or len(ends)!=128:
            raise ValueError(name+" missing parent")
        for a,p,b in zip(admissions,parents,bindings,strict=True):
            if ([a[k] for k in ("dispatch","producer","ticket","admitted_ps")]+[ends[b["global_id"]],"1","0"] !=
                [p[k] for k in ("dispatch","producer","ticket","begin_ps","end_ps","sectors","status")]):
                raise ValueError(name+" parent projection "+a["dispatch"])
        records[name]=dict(parents=len(parents),bindings=len(bindings),outputs={p.name:sha(p) for p in dest.iterdir()})
    with (output/"result.json").open("x",encoding="utf-8") as f:
        json.dump(dict(status="ACCEPTED",stage_source=report["source"],executable=binary,records=records,
                       compared="Registered globals and terminal model ticks recorded live, parent routing, sectors and status. Full model-only events are produced offline."),f,indent=2)


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("r6",type=Path)
    parser.add_argument("output",type=Path)
    args=parser.parse_args()
    run(args.r6,args.output)
