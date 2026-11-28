"""Independently replay one RAM22 owner history against its result files and medium log."""
import argparse
import csv
import hashlib
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
FROZEN = HERE.parents[1] / "ram-r0"
POSITIONS = ("before-queue", "issued", "ready-unpublished", "published-unclaimed", "consuming")


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def rows(path):
    with path.open(encoding="utf-8", newline="") as src:
        return list(csv.DictReader(src, delimiter="\t"))


def single(events, tag):
    hits = [r for r in events if r["event"] == tag]
    require(len(hits) == 1, "count " + tag)
    return hits[0]


def ordered(events, *names):
    seq = [int(single(events, name)["owner_sequence"]) for name in names]
    require(all(a < b for a, b in zip(seq, seq[1:])), "owner order " + "/".join(names))


def absent(events, *names):
    require(not any(r["event"] in names for r in events), "prohibited " + "/".join(names))


def check(raw, fixtures, backend, position, mutate=None, miss=False, local_file=False):
    fixture = fixtures / "F-BYTES/object-1-v17.bin"
    manifest = json.loads((FROZEN / "fixtures/manifest.json").read_bytes())
    digest = next(row["sha256"] for row in manifest if row["path"] == "F-BYTES/object-1-v17.bin")
    require(hashlib.sha256(fixture.read_bytes()).hexdigest() == digest, "wrong independent binary")
    oracle = fixture.read_bytes()[192:256]
    client = rows(raw / "client.tsv")
    events = rows(raw / "backing.read.tsv")
    write = rows(raw / "backing.model.tsv")
    io = rows(raw / "backing.io.tsv")
    close = rows(raw / "close.tsv")[0]
    require(all(int(close[k]) == 0 for k in ("extents","jobs","buffers","working","outstanding")) and
            0 <= int(close["close_ns"]) < 30_000_000_000, "close")
    drain = single(client, "request-drain")
    require(0 <= int(drain["wall_ns"])-int(single(client, "drain-start")["wall_ns"]) < 10_000_000_000 and
            all(int(drain[k]) == 0 for k in ("read_jobs", "parent_slots", "result_bytes")), "drain")
    for stream in (write, events):
        require([int(r["owner_sequence"]) for r in stream] == list(range(1, 1+len(stream))), "owner counter")
    w = [r for r in write if r["parent"] == "1"]
    r = [r for r in events if r["parent"] == "2"]
    reuse = [r for r in events if r["parent"] == "3"]
    if mutate == "publish-after-cancel":
        r.append(dict(single(r, "cancel-settled"), event="external-ready"))
    if mutate == "claim-after-cancel":
        single(r, "claimed")["owner_sequence"] = str(1+int(single(r, "cancel-too-late")["owner_sequence"]))
    if position == "before-queue":
        ordered(w, "registered", "cancel-accepted", "cancel-already", "global-model-finish", "cancel-settled")
        absent(w, "global-commit")
    else:
        ordered(w, "global-model-finish", "global-commit", "cancel-too-late")
    source, fill, hit = single(r, "source-read"), single(r, "cache-write"), single(reuse, "source-read")
    require(source["source"] == "nand" and hit["source"] == "cache" and
            (fill["extent"], fill["allocation_generation"], fill["cache_generation"]) ==
            (hit["extent"], hit["allocation_generation"], hit["cache_generation"]), "Cache version binding")
    expected_access = [(source, "Nand", "read", 4096), (fill, "Cache", "write", 4096),
                       (hit, "Cache", "read", 64 if backend == "host-ram" else 4096)]
    for action, region, op, size in expected_access:
        records = [e for e in io if e["job"] == action["job"]]
        if mutate == "wrong-extent" and action is source:
            records[1] = dict(records[1], generation=str(1+int(records[1]["generation"])))
        require([e["event"] for e in records] == ["submit", "complete", "terminal"] and
                all(e["region"] == region and e["action"] == op and e["extent"] == action["extent"] and
                    e["generation"] == action["allocation_generation"] and int(e["expected_bytes"]) == size and
                    e["status"] == "Ok" for e in records) and
                [int(e["actual_bytes"]) for e in records] == [0, size, size], "real action identity or completion")
    if position in POSITIONS[:3] or position == "medium-active":
        absent(r, "external-ready", "claimed", "claim-published")
        ordered(r, "cancel-accepted", "cancel-settled", "consumed")
        single(r, "cancel-already")
        require((raw / "cancelled.bin").read_bytes() == b"" and not (raw/"published.bin").exists(), "cancelled payload")
        if position == "before-queue":
            ordered(r, "cancel-accepted", "fixed", "source-read", "bytes-complete", "cancel-settled")
            require(single(client, "before-queue")["read_jobs"] == "0", "queued before cancel")
        elif position in ("issued","medium-active"):
            ordered(r, "source-read", "cancel-accepted", "bytes-complete", "cancel-settled")
            hold = single(client, "issued-still-owned")
            require(hold["read_jobs"] == "1" and hold["parent_slots"] == "1" and int(hold["result_bytes"]) >= 64,
                    "issued owner or result released")
            first=next(e for e in io if e["job"] == source["job"] and e["event"] == "submit")
            last=next(e for e in io if e["job"] == source["job"] and e["event"] == "terminal")
            release=single(client, "release-worker")
            if position=="issued":
                times=[single(client,"issued-held"),single(r,"cancel-accepted"),hold,release,first,last,single(r,"bytes-complete")]
            else:
                [native]=rows(raw/"medium.tsv")
                require(all(native[k]==first[n] for k,n in (("job","job"),("slot","job_slot"),("session","session"),
                            ("offset","offset"),("bytes","expected_bytes"))) and int(native["bytes"])==4096,
                        "in-medium identity")
                require(int(native["operation"],16) and int(native["destination"],16), "missing request or buffer")
                if mutate=="early-take":
                    native["job_taken"]="1"
                require(native["attempt_blocked"]=="1" and native["job_taken"]=="0", "premature reuse")
                times=[single(client,"issued-held"),first,{"wall_ns":native["pre_ns"]},single(r,"cancel-accepted"),
                       {"wall_ns":native["post_ns"]},hold,release,last,single(r,"bytes-complete")]
                if mutate=="before-physical-submit":
                    times[1]=dict(first,wall_ns=str(int(native["post_ns"])+1))
                if backend=="physical-ssd" and local_file and sys.platform.startswith("linux"):
                    require(native["observation"] == "linux-pread-returned" and not miss and
                            int(native["event"],16) == 0 and native["submit_error"] == "0" and
                            int(native["copied"]) == 4096, "synchronous pread completion")
                    require((raw/"pread-destination.bin").read_bytes() == fixture.read_bytes()[:4096],
                            "synchronous pread destination")
                elif backend=="physical-ssd":
                    if local_file:
                        require(native["observation"] == "windows-overlapped", "missing Windows event capability")
                    require(int(native["event"],16)!=0 and native["copied"]=="0", "SSD OVERLAPPED lifetime")
                    if mutate=="native-finished":
                        native["post_state"]="0"
                    real_pending=(native["submit_error"],native["pre_state"],native["post_state"])==("997","258","258")
                    require(real_pending!=miss and native["pre_state"] in ("0","258") and native["post_state"] in ("0","258")
                            and native["submit_error"] in ("0","997"), "SSD native pending")
                else:
                    if local_file:
                        require(native["observation"] == "ram-partial-copy", "missing RAM copy observation")
                    require(not miss and int(native["event"],16)==0 and native["copied"]=="2048", "RAM midpoint")
                    snapshot=(raw/"partial-destination.bin").read_bytes()
                    if mutate=="complete-before-cancel":
                        snapshot=fixture.read_bytes()[:4096]
                    require(snapshot==fixture.read_bytes()[:2048]+bytes([0xd3])*2048,"RAM destination not partial")
                require((raw/"completed-tail.bin").read_bytes()==fixture.read_bytes()[2048:4096],"post-release tail bytes")
            require(all(int(a["wall_ns"]) <= int(b["wall_ns"]) for a,b in zip(times,times[1:])), "worker gate chronology")
        else:
            ordered(r, "bytes-complete", "delivery-ready", "cancel-accepted", "cancel-settled")
            require(single(client, "ready-hidden")["external_ready"] == "0", "ready exposed")
    else:
        absent(r, "cancel-accepted", "cancel-settled")
        if position == "consuming":
            ordered(r, "delivery-ready", "external-ready", "claimed", "claim-published", "cancel-too-late", "consumed")
            require((raw/"during-consumption.bin").read_bytes() == oracle, "consumer bytes")
        else:
            ordered(r, "delivery-ready", "external-ready", "cancel-too-late", "consumed")
            absent(r, "claimed", "claim-published")
        held = single(client, "consumer-slot-held")
        require(held["parent_slots"] == "1" and int(held["result_bytes"]) >= 64 and held["external_ready"] == "1",
                "published owner released")
        require((raw/"published.bin").read_bytes() == oracle and not (raw/"cancelled.bin").exists(), "published bytes")
    require(int(single(r, "consumed")["owner_sequence"]) < int(single(reuse, "fixed")["owner_sequence"]), "premature reuse")
    ordered(reuse, "fixed", "source-read", "bytes-complete", "delivery-ready", "external-ready", "consumed")
    observed = (raw/"next-cache.bin").read_bytes()
    if mutate == "bad-byte":
        observed = bytes([observed[0] ^ 1]) + observed[1:]
    require(observed == oracle, "next Cache disagrees with F-BYTES")
    if backend == "physical-ssd":
        [direct] = rows(raw / "direct.tsv")
        backing = raw / "backing"
        stat = backing.stat()
        require(int(direct["bytes"]) == stat.st_size == 147456, "physical SSD handle size")
        if not local_file:
            frozen = json.loads((FROZEN/"run-profile.json").read_bytes())["physical_ssd"]
            require(frozen["volume_guid"] in direct["volume"].lower() and int(direct["logical_sector"]) == 512 and
                    int(direct["physical_sector"]) == 4096, "physical SSD handle")
        else:
            require(backing.samefile(direct["path"]), "observed a different SSD file")
            if sys.platform.startswith("linux"):
                require((int(direct["device_id"]), int(direct["inode"])) == (stat.st_dev, stat.st_ino),
                        "Linux file identity")
                alignments = ("memory_alignment_bytes", "offset_alignment_bytes")
            else:
                require(direct["volume"].lower().startswith("\\\\?\\volume{"), "missing volume GUID")
                alignments = ("logical_sector", "physical_sector", "alignment")
            require(all(int(direct[key]) > 0 and 4096 % int(direct[key]) == 0 for key in alignments),
                    "incompatible SSD alignment")
    else:
        medium = rows(raw/"backing.memory.tsv")
        require(not (raw/"backing").exists() and medium[-1]["event"] == "close", "RAM medium")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    parser.add_argument("fixtures", type=Path)
    parser.add_argument("backend", choices=("host-ram","physical-ssd"))
    parser.add_argument("position", choices=POSITIONS+("medium-active",))
    parser.add_argument("--miss",action="store_true")
    parser.add_argument("--local-file", action="store_true",
                        help="check this machine's backing file identity instead of the frozen Windows profile")
    parser.add_argument("--mutate", choices=("publish-after-cancel", "claim-after-cancel", "wrong-extent", "bad-byte",
                                            "early-take","native-finished","complete-before-cancel","before-physical-submit"))
    args = parser.parse_args()
    check(**vars(args))
