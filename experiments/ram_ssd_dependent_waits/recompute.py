"""Recalculate the formal distributions in a new directory, including after unpacking the evidence."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f,"sha256").hexdigest()


def recalculate(raw, output):
    raw=raw.resolve(strict=True)
    output=output.resolve()
    output.mkdir(parents=True,exist_ok=False)
    catalog=json.loads((raw/"relative-index.json").read_bytes())
    def resolve(name):
        path=(raw/name).resolve(strict=True)
        path.relative_to(raw)
        return str(path)
    samples=[{**i,"raw":resolve(i["raw"]),"replay":resolve(i["replay"]),"fixture":resolve(i["fixture"])}
             for i in catalog["samples"]]
    index=output/"input.json"
    index.write_text(json.dumps({"protocol":str(raw/"protocol.json"),"samples":samples},indent=2),encoding="utf-8")
    command=[sys.executable,"-B",str(Path(__file__).with_name("analyze.py")),"study","--index",str(index),"--out",str(output/"analysis")]
    subprocess.run(command,check=True,timeout=120)
    expected=sorted((raw/catalog["accepted_analysis"]).glob("*.tsv"))
    actual=sorted((output/"analysis").glob("*.tsv"))
    if not expected or [p.name for p in expected]!=[p.name for p in actual]:
        raise ValueError("different analysis table inventory")
    checks={}
    for left,right in zip(expected,actual):
        if digest(left)!=digest(right):
            raise ValueError("different calculated table "+left.name)
        checks[left.name]=digest(right)
    result={"status":"RECOMPUTED","command":command,"processes":len(samples),"compared_tables":checks}
    (output/"verification.json").write_text(json.dumps(result,indent=2),encoding="utf-8")
    print(result["status"],len(samples),len(checks))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("raw",type=Path)
    p.add_argument("output",type=Path)
    args=p.parse_args()
    recalculate(args.raw,args.output)
