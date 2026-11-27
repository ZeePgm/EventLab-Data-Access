"""Replay only each process's own registered inputs on its frozen core executable."""
import argparse
import json
from pathlib import Path

from guard import run_process, save
from runner import REPLAY, environment, fingerprint, identity, require, rows


def compare(raw, dest, count):
    bindings=rows(raw/"model-bindings.tsv")
    finishes=rows(raw/"model-finished.tsv")
    require(bindings==rows(dest/"model-bindings.tsv") and finishes==rows(dest/"model-finished.tsv"),
            "registered globals or model terminal projection differ")
    by_key={(int(b["stream_id"]),int(b["admitted_ps"])):b for b in bindings}
    done={r["global_id"]:r for r in finishes}
    admits=rows(raw/"admitted.tsv")
    parents=rows(dest/"parents.tsv")
    require(len(bindings)==len(by_key)==len(done)==len(admits)==len(parents)==count,"parent coverage")
    for a,p in zip(admits,parents,strict=True):
        b=by_key[(int(a["producer"])+1,int(a["admitted_ps"]))]
        terminal=done[b["global_id"]]
        require(terminal["success"]=="1" and
                [p[k] for k in ("dispatch","producer","ticket","begin_ps","end_ps","sectors","status")]
                ==[a["dispatch"],a["producer"],a["ticket"],a["admitted_ps"],terminal["end_ps"],"1","0"],
                "parent routing, terminal status or geometry")
    # The live read's fixed marker identifies the true model command, source and tick.
    served={}
    with (dest/"model-events.jsonl").open(encoding="utf-8") as stream:
        for line in stream:
            event=json.loads(line)
            if event["type"]=="ReadServed":
                command=str(event["id"])
                require(command not in served,"duplicate model command")
                served[command]=(event["at"],event["kind"])
    fixed=[r for r in rows(raw/"backing.bin.read.tsv") if r["event"]=="fixed"]
    require(len(fixed)==len(served)==count and {r["command"] for r in fixed}==set(served),"served command coverage")
    for r in fixed:
        require(served[r["command"]]==(int(r["tick"]),{"nand":1,"cache":0}[r["source"]]),"model source or tick drift")
    return dict(parents=count,registered_globals=len(bindings),terminal_globals=len(finishes),
                source_decisions=len(fixed),outputs={p.name:fingerprint(p) for p in dest.iterdir()})


def run(stage, matrix, output):
    stage=stage.resolve(strict=True)
    matrix=matrix.resolve(strict=True)
    output=output.resolve()
    frozen=json.loads((matrix/"freeze.json").read_bytes())
    bound=identity(stage,frozen["build_run"])
    for key in ("candidate","candidate_tree","products","fixture","protocol","harness","build_receipts","native_sources"):
        require(bound[key]==frozen[key],"changed "+key)
    require(not bound["harness_status"],"replay harness has local changes")
    outputs=json.loads((matrix/"result.json").read_bytes())
    require(outputs["status"]=="complete" and outputs["commands"]==fingerprint(matrix/"commands.jsonl")
            and outputs["cohort"]==fingerprint(matrix/"cohort.json"),"matrix incomplete")
    cohort=json.loads((matrix/"cohort.json").read_bytes())["cases"]
    spec=json.loads((stage/"protocol.json").read_bytes())
    env,delta=environment(spec["normal"])
    output.mkdir(parents=True,exist_ok=False)
    save(output/"freeze.json",dict(candidate=bound["candidate"],harness_head=bound["harness_head"],
         executable=bound["products"][REPLAY],matrix_freeze=fingerprint(matrix/"freeze.json"),
        matrix_result=fingerprint(matrix/"result.json"),cohort=outputs["cohort"],environment=delta,protocol=bound["protocol"]))
    results={}
    for case in spec["schedule"]:
        name=case["id"]
        evidence=cohort[name]
        raw=Path(evidence["raw"]).resolve(strict=True)
        require(raw.name==name and all(fingerprint(Path(evidence[k]["path"]))==evidence[k]
                for k in ("commands","freeze","guard")),"changed original process evidence")
        require(evidence["process"] in [json.loads(s) for s in Path(evidence["commands"]["path"]).read_bytes().splitlines()],
                "source receipt absent")
        original=outputs["cases"][name]
        inputs={f:fingerprint(raw/f) for f in ("metrics.tsv","admitted.tsv","model-bindings.tsv","model-finished.tsv","backing.bin.read.tsv")}
        require(all(original["raw"][n]==d for n,d in inputs.items()),"changed original inputs")
        dest=output/name
        argv=[bound["products"][REPLAY]["path"],"--registered",str(raw),str(dest)]
        rec=run_process(output,name,argv,spec["normal"]["per_case_timeout_s"],env)
        results[name]=compare(raw,dest,case["chains"]*case["steps"])|dict(pid=rec["pid"],gpu_pid=original["pid"],inputs=inputs)
        print(f"{name} pid={rec['pid']} compared={results[name]['parents']}",flush=True)
    save(output/"result.json",dict(status="complete",cases=results,commands=fingerprint(output/"commands.jsonl")))


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    for arg in ("stage","matrix","output"):
        parser.add_argument(arg,type=Path)
    args=parser.parse_args()
    run(args.stage,args.matrix,args.output)
