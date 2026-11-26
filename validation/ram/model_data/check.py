"""Reconstruct the model-to-RAM byte path from frozen F-BYTES and physical trace rows."""
import argparse
from collections import defaultdict
import csv
import hashlib
import json
from pathlib import Path
import struct
import sys


def require(ok, message):
    if not ok:
        raise ValueError(message)


def rows(path):
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream, delimiter="\t"))


def sha(data):
    return hashlib.sha256(data).hexdigest()


def image(obj, version):
    out = bytearray()
    for page in (0, 1):
        for offset in range(0, 4096, 64):
            key = struct.pack("<BBHI", obj, version, page, offset)
            out.extend(key + hashlib.shake_256(b"EventLab-R0.1/bytes/" + key).digest(56))
    return bytes(out)


def index(items, *fields):
    result = defaultdict(list)
    for row in items:
        result[tuple(row[field] for field in fields)].append(row)
    return result


def one(table, *key):
    values = table[tuple(map(str, key))]
    require(len(values) == 1, f"expected one record for {key}, found {len(values)}")
    return values[0]


def wall(row):
    return int(row.get("wall_ns", row.get("host_ns")))


REGIONS = ["InputRetention", "Pending", "Nand", "Cache", "IngressFill"]


def physical(path):
    ram = rows(path/"backing.memory.tsv")
    io = rows(path/"backing.io.tsv")
    ops = [r for r in ram if r["event"] in ("write", "read", "copy-source", "copy-destination")]
    native = index(ops, "session", "slot", "generation", "offset", "bytes")
    groups = index(io, "job", "action", "region")
    jobs = {}
    used = set()
    for key, sequence in groups.items():
        require([r["event"] for r in sequence] == ["submit", "complete", "terminal"], f"terminal count/order {key}")
        start, done, terminal = sequence
        same = ("session", "job", "job_slot", "action", "region", "extent", "generation", "offset", "expected_bytes")
        require(all(start[f] == done[f] == terminal[f] for f in same), f"changing identity {key}")
        require(all(r["status"] == "Ok" and r["system_error"] == "0" for r in sequence)
                and start["actual_bytes"] == "0" and done["actual_bytes"] == terminal["actual_bytes"] == done["expected_bytes"],
                f"unexpected physical terminal {key}")
        offset = int(done["offset"]) % 4096
        candidates = native[done["session"], done["extent"], done["generation"], str(offset), done["actual_bytes"]]
        kind = ("read", "copy-source") if done["action"] == "read" else ("write", "copy-destination")
        match = [r for r in candidates if r["event"] in kind and REGIONS[int(r["region"])] == done["region"]
                 and wall(start) <= wall(r) <= wall(done) <= wall(terminal)]
        require(len(match) == 1 and id(match[0]) not in used, f"RAM allocation action mismatch {key}")
        used.add(id(match[0]))
        jobs[key] = (done, match[0])
    require(len(used) == len(ops), "unmatched actual RAM operations")
    return ram, jobs


def object_review(out, obj, negative):
    path = out/f"object-{obj}"
    raw = {name: rows(path/name) for name in ("client.tsv", "results.tsv", "backing.model.tsv", "backing.read.tsv")}
    client = index(raw["client.tsv"], "id", "event")
    model = index(raw["backing.model.tsv"], "generation", "event")
    write_parent = index(raw["backing.model.tsv"], "parent", "event")
    reads = index(raw["backing.read.tsv"], "parent", "request_offset", "event")
    results = index(raw["results.tsv"], "id", "request_offset")
    ram, jobs = physical(path)
    expected = {v: image(obj, v) for v in (17, 18)}
    if negative == "stale-version":
        expected[18] = expected[17]
    if negative == "borrowed-caller":
        expected[17] = (path/"borrowed-after-overwrite.bin").read_bytes() + expected[17][4096:]
    require((path/"borrowed-after-overwrite.bin").read_bytes() == b"\xe3"*4096, "borrowed caller control")
    require(int(one(client, 1, "borrowed-rejected")["accepted"]) == 0, "foreign pointer admission")
    state_fields = ["tick", "extents", "jobs", "buffers", "working_pages", "outstanding", "accepted",
                    "captured_bytes", "result_slots", "result_bytes"]
    def same_state(r1, r2):
        return all(r1[k] == r2[k] for k in state_fields)
    full = one(client, 1, "capture-full")
    require(full["captured_bytes"] == "32768" and same_state(full, one(client, 1, "capture-backpressured")),
            "write rejection changed request or pool counts")
    join_data = []
    prog = {}
    cache = {}
    parents = []
    for version in (17, 18):
        base = 100*(version-17)+1
        for page in (0, 1):
            wid = base+page
            captured, freed, callback, release, committed = [one(client, wid, event) for event in
                ("capture-complete", "caller-freed", "model-callback", "release-actual-actions", "write-committed")]
            require(captured["captured_bytes"] == "4096" and freed["captured_bytes"] == "4096" and
                    wall(captured) <= wall(freed) <= wall(callback) <= wall(release) <= wall(committed),
                    f"capture source ownership {wid}")
            paused = [r for r in ram if r["event"] in ("read","write","copy-source","copy-destination") and
                      wall(captured) <= wall(r) < wall(release)]
            require(not paused, f"physical RAM access during held capture {wid}")
            ack = write_parent[str(wid), "accepted"]
            require(len(ack)==64 and [int(r["mask"]) for r in ack] == [(1<<n)-1 for n in range(1,65)]
                    and {r["dlu"] for r in ack} == {str(page)}, f"write sector mask {wid}")
            gen = ack[-1]["generation"]
            issued, copied, ready = [one(model, gen, ev) for ev in ("program-issued","program-copy","program-bytes-ready")]
            require(all(r["dlu"] == str(page) and r["epoch"] == str(version-16) and r["mask"] == str(2**64-1)
                        and r["operation"] == issued["operation"] and r["extent_offset"] == issued["extent_offset"]
                        for r in (issued,copied,ready)), f"program identity {wid}")
            require(copied["job"] == ready["job"], f"program job {wid}")
            source, src_memory = jobs[copied["job"],"read","Pending"]
            dest, dst_memory = jobs[copied["job"],"write","Nand"]
            pending = one(model, gen, "pending-write")
            previous, previous_memory = jobs[pending["job"], "write", "Pending"]
            staging, _ = jobs[pending["job"], "read", "InputRetention"]
            require(working_extent(previous) == working_extent(source) and
                    previous_memory["event"] == "copy-destination" and src_memory["event"] == "copy-source" and
                    dst_memory["event"] == "copy-destination" and
                    all(r["actual_bytes"] == "4096" for r in (staging, previous, source, dest)) and
                    dest["offset"] == issued["extent_offset"] and
                    wall(release) <= wall(previous) <= wall(src_memory) <= wall(dst_memory) <= wall(ready) <= wall(committed),
                    f"whole-page physical program {wid}")
            prog[version,page] = (issued, dest)
            join_data.append(dict(write=wid, generation=gen, epoch=issued["epoch"], operation=issued["operation"],
                                  copy_job=copied["job"], pending=working_extent(source), nand=working_extent(dest),
                                  actual_bytes=dest["actual_bytes"], source_ns=wall(src_memory), dest_ns=wall(dst_memory)))
        for suffix, address, length, kind in ((2,0,4096,"cold"),(20,0,4096,"warm"),(3,4096,4096,"cold"),
                (21,4096,4096,"warm"),(4,4032,128,"cross"),(5,4096,64,"one"),(6,4096,64,"held"),
                (7,4160,64,"overtake"),(8,4224,64,"retry")):
            rid = base+suffix
            actual = (path/f"read-{rid}.bin").read_bytes()
            want = expected[version][address:address+length]
            if negative=="swapped-parent" and kind=="cross":
                actual = actual[64:]+actual[:64]
            require(want == actual, f"object {obj} v{version} read {rid} {kind} byte mismatch")
            one(client, rid, "model-callback")
            consumed = one(client, rid, "consumed")
            require(int(consumed["address"]) == address and int(consumed["bytes"]) == length, "wrong parent range")
            ext_ready = one(reads,rid,0,"external-ready")
            model_done = one(reads,rid,0,"model-finished")
            require(wall(model_done) <= wall(ext_ready) <= wall(consumed), f"parent exposed before model {rid}")
            parents.append(dict(id=rid, version=version, address=address, bytes=length, kind=kind, sha256=sha(actual)))
            for offset in range(0,length,64):
                page, within = divmod(address+offset,4096)
                fixed = one(reads,rid,offset,"fixed")
                io = one(reads,rid,offset,"source-read")
                fragment = one(results,rid,offset)
                issued, dest = prog[version,page]
                region = "Nand" if kind == "cold" and offset == 0 else "Cache"
                require(fixed["source"] == io["source"] == region.lower() and
                        fixed["command"] == io["command"] == fragment["command"] and
                        fixed["generation"] == io["generation"] == fragment["generation"] == fixed["cache_generation"] and
                        fixed["epoch"] == io["epoch"] == issued["epoch"] == fragment["epoch"] and
                        fixed["nand_program"] == io["nand_program"] == issued["operation"] and
                        fixed["page_offset"] == io["page_offset"] == str(within) and
                        fixed["extent"] == io["extent"] == fragment["allocation_slot"] and
                        fixed["allocation_generation"] == io["allocation_generation"] == fragment["allocation_generation"] and
                        fragment["source"] == ("3" if region=="Nand" else "2"), f"fixed vs returned {rid}/{offset}")
                if negative=="stale-cache" and kind=="warm" and not offset:
                    io=dict(io,allocation_generation=str(int(io["allocation_generation"])+1))
                completed, actual_mem = jobs[io["job"], "read", region]
                require(completed["extent"] == io["extent"] and completed["generation"] == io["allocation_generation"]
                        and int(completed["offset"]) == int(io["file_offset"]) + (within if region=="Cache" else 0)
                        and completed["actual_bytes"] == ("4096" if region=="Nand" else "64") and
                        actual_mem["event"] == "read", f"physical source extent {rid}/{offset}")
                done = one(reads,rid,offset,"bytes-complete")
                delivered = one(reads,rid,offset,"delivered")
                require(wall(completed) <= wall(done) <= wall(ext_ready) and wall(delivered) <= wall(ext_ready),
                        f"early delivery {rid}/{offset}")
                if region == "Nand":
                    fill = one(reads,rid,offset,"cache-write")
                    filled, fill_mem = jobs[fill["job"],"write","Cache"]
                    require(working_extent(completed) == working_extent(dest) and filled["actual_bytes"] == "4096" and
                            filled["offset"] == fill["file_offset"] and fill_mem["event"] == "write" and
                            wall(completed) <= wall(fill_mem) <= wall(done), f"cache fill from NAND {rid}")
                    cache[version,page] = (filled,fill)
                    join_data.append(dict(cold_read=rid, generation=issued["generation"], nand_program=io["nand_program"],
                        read_job=io["job"], fill_job=fill["job"], nand=working_extent(completed), cache=working_extent(filled),
                        actual_fill_bytes=filled["actual_bytes"]))
                else:
                    filled,fill = cache[version,page]
                    require(working_extent(completed) == working_extent(filled) and wall(filled) <= wall(actual_mem)
                            and io["cache_slot"] == fill["cache_slot"] and io["cache_generation"] == fill["cache_generation"],
                            f"cache read before matching fill {rid}/{offset}")
        full=one(client,base+8,"result-full")
        refused=one(client,base+8,"result-backpressured")
        first,second,third = [one(client,base+n,"consumed") for n in (6,7,8)]
        recovered=one(client,base+8,"result-retry-registered")
        require(full["result_slots"] == "2" and full["result_bytes"]=="128" and same_state(full,refused) and
                wall(refused) < wall(second) < wall(recovered) < wall(first) < wall(third) and
                wall(one(reads,base+7,0,"external-ready")) < wall(one(reads,base+6,0,"external-ready")),
                "result backpressure, out-of-order parent, or retry")
    require(len(raw["results.tsv"]) == sum(p["bytes"]//64 for p in parents), "extra or missing returned fragments")
    require(len([r for r in raw["client.tsv"] if r["event"] == "model-callback"]) == len(parents)+4,
            "unexpected callback")
    drain=one(client,0,"request-drain")
    require(all(int(drain[k]) == 0 for k in ("result_slots","captured_bytes","result_bytes","jobs","working_pages",
                                             "buffers","outstanding")), "request drain")
    close=rows(path/"close.tsv")
    require(len(close) == 1 and all(int(v)==0 for k,v in close[0].items() if k!="peak_backing_bytes"), "live after close")
    require(ram[-1]["event"] == "close" and all(int(ram[-1][f]) == 0 for f in
            ("registered_bytes","reserved_bytes","backing_bytes","valid_bytes","staging_bytes")), "physical close")
    return dict(object=obj, parents=parents, program_and_cache_joins=join_data, fragments=len(raw["results.tsv"]),
                physical_actions=len(jobs), peak_backing=int(close[0]["peak_backing_bytes"]),
                peak_working_pages=max(int(r["working_pages"]) for r in raw["client.tsv"]),
                peak_staging=max(int(r["staging_bytes"]) for r in ram), raw_hashes={x.name:sha(x.read_bytes())
                           for x in path.iterdir() if x.is_file()})


def working_extent(row):
    return (row["session"], row["region"], row["extent"], row["generation"])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run",type=Path)
    parser.add_argument("--inject",choices=("borrowed-caller","stale-version","swapped-parent","stale-cache"))
    parser.add_argument("--out",type=Path,required=True)
    args=parser.parse_args()
    run=args.run.resolve(strict=True)
    freeze=json.loads((run/"freeze.json").read_bytes())
    require(freeze["backend"]=="ram", "RAM observation required")
    canon={p["path"]:p["sha256"] for p in json.loads((Path(__file__).resolve().parents[2]/"ram-r0/fixtures/manifest.json").read_bytes())}
    for entry in freeze["files"]:
        name = Path(entry["path"])
        if name.parent.name == "F-BYTES":
            obj,ver=map(int,name.stem.removeprefix("object-").split("-v"))
            require(entry["sha256"] == canon["F-BYTES/"+name.name] == sha(image(obj, ver)) == sha(name.read_bytes()),
                    f"changed fixture {name}")
    for cmd in ("configure","build","object-1","object-2"):
        record=json.loads((run/(cmd+".command.json")).read_bytes())
        require(record["exit_code"]==0 and not record["timed_out"] and record["log_sha256"] == sha((run/record["log"]).read_bytes()),
                f"failed command {cmd}")
    report=[object_review(run,obj,args.inject) for obj in (1,2)]
    with args.out.open("x",encoding="utf-8") as stream:
        json.dump(dict(run=str(run),sha256_self=sha(Path(__file__).read_bytes()),objects=report),stream,indent=2)
    print(f"matched {sum(len(r['parents']) for r in report)} read parents, {sum(r['fragments'] for r in report)} fragments and "
          f"{sum(r['physical_actions'] for r in report)} physical actions")


if __name__=="__main__":
    try:
        main()
    except ValueError as exc:
        sys.exit(str(exc))
