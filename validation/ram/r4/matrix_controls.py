"""Try known wrong projections, byte ranges, request counts and orderings on real samples."""
import argparse
import copy
import csv
import json
from pathlib import Path
import shutil

from check_matrix import data_check, expected_byte_image, ingest, need, ordered, project, tsv
from matrix import save
from online_run import link_check


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ("repo","matrix","build","libs","out"): p.add_argument(name,type=Path)
    a=p.parse_args()
    a.out.mkdir(parents=True)
    defs=json.loads((a.repo/"validation/ram-r0/fixtures/design.json").read_bytes())
    cases={c["name"]:c for c in defs["F-MODEL"]["cases"]}
    images={v:expected_byte_image(defs["F-BYTES"]["seed_ascii"],v) for v in (17,18)}
    report={}
    def reject(label, expected, function):
        try: function()
        except ValueError as e:
            need(expected in str(e),f"{label} failed for another reason: {e}")
            report[label]=str(e)
            return
        raise ValueError(label+" was accepted")
    src=a.matrix/"capture-nand-R-1"
    def tv(run): return [json.loads(r) for r in (run/"model.jsonl").read_bytes().splitlines()]
    baseline=tv(a.matrix/"capture-nand-M-1")
    for field in ("kind","at"):
        corrupted=[]
        for mode in ("R","S"):
            tr=tv(a.matrix/("capture-nand-"+mode+"-1"))
            next(r for r in tr if r["type"]=="ReadServed")[field]+=1
            corrupted.append(tr)
            reject(f"both paths wrong {field}: M to {mode}","model projection row",lambda:project(baseline,tr))
        project(*corrupted)
    reject("data target as M","unexpected physical linkage",
           lambda:link_check(a.build.resolve(),a.libs,"ram_data",False))
    def folder(label):
        d=a.out/label
        shutil.copytree(src,d)
        return d
    def reader(d):
        tr,reads,total,end=ingest(d,cases["capture-nand"],images)
        data_check(d,cases["capture-nand"],tr,reads,end,images,"R")
    def alter_tsv(path,operation):
        rows=tsv(path)
        operation(rows)
        with path.open("w",newline="") as f:
            w=csv.DictWriter(f,rows[0].keys(),delimiter="\t")
            w.writeheader()
            w.writerows(rows)
    for name,event,time in (("early-publish","external-ready",1),("early-release","consumed",2)):
        d=folder(name)
        alter_tsv(d/"backing.bin.read.tsv",lambda rows:next(r for r in rows if r["event"]==event).update(wall_ns=str(time)))
        reject(name,"early publication or release",lambda:reader(d))
    for name in ("missing-sector","wrong-version"):
        d=folder(name)
        observed=d/"result-2.bin"
        observed.write_bytes(observed.read_bytes()[:-1] if name=="missing-sector" else images[18][:64])
        reject(name,"parent 2",lambda:reader(d))
    d=folder("missing-parent")
    events=tv(d)
    events.pop(next(i for i,r in enumerate(events) if r["type"]=="GlobalFinished"))
    (d/"model.jsonl").write_text("\n".join(json.dumps(r) for r in events))
    reject("missing-parent","parent identities",lambda:reader(d))
    d=folder("duplicate-accept")
    events=tv(d)
    accepted=next(r for r in events if r.get("action")=="accepted")
    events.append(accepted.copy())
    (d/"model.jsonl").write_text("\n".join(json.dumps(r) for r in events))
    reject("duplicate-accept","accepted command count",lambda:reader(d))
    d=a.out/"missing-retention-bypass"
    base=a.matrix/"recovery-missing-R-1"
    shutil.copytree(base,d)
    ev=tv(d)
    failure=next(r for r in ev if r["type"]=="GlobalFinished" and r["id"]==2)
    failure.update(success=True,reason="")
    (d/"model.jsonl").write_text("\n".join(json.dumps(r) for r in ev))
    reject("missing-retention-bypass","recovery eligibility",lambda:ingest(d,cases["recovery-missing"],images))
    # Live evidence already checks the two prerequisites independently. Both valid
    # schedules must satisfy the predicate; imposing ordering between them is wrong.
    for model,physical in [(6,8),(8,6)]:
        ordered(model,9,10); ordered(physical,9,10)
    save(a.out/"controls.json",dict(rejected=report,allowed_prerequisite_orders=2))


if __name__=="__main__":
    main()
