"""Export exact successful and failed commands from original process receipts, with sample identity."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import subprocess


def records(path):
    if path.suffix==".jsonl":
        return [json.loads(s) for s in path.read_text(encoding="utf-8").splitlines() if s.strip()]
    return [json.loads(path.read_bytes())]


def ledger(root,dest):
    samples=json.loads((root/"sample-index-002.json").read_bytes())["samples"]
    phases={}
    for s in samples:
        phases[Path(s["raw"]).parent/"commands.jsonl"]="GPU"
        phases[Path(s["replay"]).parent/"commands.jsonl"]="own-input replay"
    phases[root/"historical-replay-001/commands.jsonl"]="R6 own-input replay"
    for path in sorted((root/"runs").glob("*/*.json")):
        obj=json.loads(path.read_bytes())
        if isinstance(obj,dict) and "argv" in obj and "exit_code" in obj:
            phases[path]="phase"
    rows=[]
    for path,phase in phases.items():
        for r in records(path):
            args=r.get("argv",r.get("command"))
            ident=Path(args[-1]).name if phase=="R6 own-input replay" else r.get("id",path.parent.name)
            rows.append(dict(kind=phase,id=ident,receipt=path.relative_to(root).as_posix(),
                             pid=r["pid"],exit_code=r["exit_code"],command_windows=subprocess.list2cmdline(args),
                             argv_json=json.dumps(args,ensure_ascii=False),
                             receipt_sha256=hashlib.sha256(path.read_bytes()).hexdigest()))
    for phase in ("GPU","own-input replay"):
        group=[r for r in rows if r["kind"]==phase]
        if sorted(r["id"] for r in group)!=sorted(s["id"] for s in samples) or any(r["exit_code"] for r in group):
            raise ValueError("incomplete native or model process cohort")
    with dest.open("x",encoding="utf-8",newline="") as out:
        writer=csv.DictWriter(out,fieldnames=list(rows[0]),delimiter="\t",lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("root",type=Path)
    p.add_argument("dest",type=Path)
    args=p.parse_args()
    ledger(args.root.resolve(strict=True),args.dest)
