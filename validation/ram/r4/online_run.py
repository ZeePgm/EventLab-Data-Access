"""Record each live Host producer and replay only its own accepted logical inputs."""
import argparse
import csv
import json
from pathlib import Path

from matrix import execute, save, sha
from check_matrix import need, project, same_bytes, tsv


def link_check(build, libs, name, live):
    table=build/(name+".dir")/"Release"/(name+".tlog")
    path=table/"link.command.1.tlog"
    cmd=path.read_text(encoding="utf-16").upper()
    deps=[libs/"hbf_eventlab.lib",libs/"hbf_eventlab_workload_io.lib"]
    if live: deps.append(libs/"hbf_eventlab_data.lib")
    need(all(str(p.resolve()).upper() in cmd for p in deps),"wrong core/linker command")
    need(("HBF_EVENTLAB_DATA.LIB" in cmd)==live,"unexpected physical linkage")
    return dict(binary=name,command=str(path),command_sha256=sha(path),dependencies={str(p):sha(p) for p in deps})


def verify_stream(file):
    return [json.loads(r) for r in file.read_bytes().splitlines()]


def check_producer(rows,trace,output,source):
    need([r["event"] for r in rows].count("advance")==3,"known-arrival count")
    last=0
    for r in rows:
        if r["event"]=="advance":
            need(int(r["before"])==last and int(r["after"])==int(r["requested"]) and r["accepted_at_floor"]=="1",
                 "advance crossed known offer")
            last=int(r["after"])
    accepted=[r for r in rows if r["event"]=="accepted"]
    need([int(r["parent"]) for r in accepted]==[1,2,3,4],"accepted identity")
    refused=[(int(r["parent"]),int(r["offered"]),int(r["requested"])) for r in rows if r["event"]=="backpressured"]
    need(refused==[(3,2000000,2000000),(3,2000000,2500000),(4,2500000,2500000)],"admission backpressure/retry")
    acks=[int(r["parent"]) for r in rows if r["event"]=="ack"]
    need(acks==[2,3,4],"missing result feedback")
    # Slot capacity is one. Replay the actual release credits, including same-Tick order.
    owner=None
    for r in rows:
        event=r["event"]; parent=int(r["parent"])
        if parent==1: continue
        if event=="accepted":
            need(owner is None,"unreleased slot")
            owner=parent
        elif event=="backpressured": need(owner is not None,"unexpected empty-slot rejection")
        elif event=="ack":
            need(owner==parent,"early or wrong ACK")
            owner=None
    need(owner is None,"final slot leaked")
    inp=[r for r in trace if r["type"]=="InputRegistered"]
    for record,row in zip(inp,accepted,strict=True):
        need((record["id"],record["offered"],record["registered"])==tuple(int(row[k]) for k in ("parent","offered","requested")),
             "registered/offer Tick mismatch")
        if record["id"]>1:
            off=int(row["offset"])
            same_bytes((output/f"read-{record['id']}.bin").read_bytes(),source[off:off+64],"Host online bytes")
    need(int(accepted[-1]["offset"])==128+64*(source[8]%4),"missing data-dependent Host offer")
    need(len([r for r in trace if r["type"]=="GlobalFinished" and r["success"]])==4,"online terminal")


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ("build","libs","matrix","out"): p.add_argument(name,type=Path)
    args=p.parse_args()
    build=args.build.resolve()
    out=args.out.resolve()
    out.mkdir(parents=True)
    fixture=args.matrix.resolve()/"fixtures"
    source=(fixture/"F-BYTES/object-1-v17.bin").read_bytes()
    links=[link_check(build,args.libs,name,live) for name,live in
           (("ram_model",False),("ram_data",True),("ram_online",True),("ram_replay",False))]
    save(out/"links.json",links)
    for backend in ("host-ram","physical-ssd"):
        directory=out/backend
        directory.mkdir()
        for name in ("live","replay","missing-feedback"): (directory/name).mkdir()
        live=directory/"live"
        replay=directory/"replay"
        producer=live/"producer.tsv"
        run=build/"Release"
        execute(directory,"live-command",[run/"ram_online.exe",backend,fixture,live],0)
        execute(directory,"replay-command",[run/"ram_replay.exe",producer,fixture,replay],0)
        live_events=verify_stream(live/"online.jsonl")
        project(live_events,verify_stream(replay/"online.jsonl"))
        rows=tsv(producer)
        check_producer(rows,live_events,live,source)
        # Dropping the ACK that made the admitted retry possible must fail resource replay.
        def reject(name,call,expected):
            try: call()
            except ValueError as e:
                need(expected in str(e),name+" failed for unintended reason "+str(e))
                return str(e)
            raise ValueError(name+" accepted")
        omit=[r for r in rows if not (r["parent"]=="2" and r["event"]=="ack")]
        missing=reject("missing-ack",lambda:check_producer(omit,live_events,live,source),"missing result feedback")
        future=[dict(r) for r in rows]
        next(r for r in future if r["event"]=="advance")["after"]="2000001"
        crossed=reject("overrun",lambda:check_producer(future,live_events,live,source),"advance crossed")
        bad=directory/"missing-feedback"
        with (bad/"input.tsv").open("x",newline="",encoding="utf-8") as f:
            w=csv.DictWriter(f,rows[0].keys(),delimiter="\t")
            w.writeheader()
            w.writerows(r for r in rows if not (r["event"]=="accepted" and r["parent"]=="4"))
        execute(directory,"bad-replay-command",[run/"ram_replay.exe",bad/"input.tsv",fixture,bad],0)
        omitted=reject("omit-accepted",lambda:project(live_events,verify_stream(bad/"online.jsonl")),"model projection")
        save(directory/"result.json",dict(events=len(live_events),accepted=4,unaccepted_attempts=3,
             rejected_controls=[missing,crossed,omitted],producer_sha256=sha(producer)))


if __name__=="__main__":
    main()
