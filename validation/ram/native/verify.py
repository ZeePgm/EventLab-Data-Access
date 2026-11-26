"""Independent R1 check from fixed F-BYTES, raw bytes and Windows I/O transcripts."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / "acceptance"))
from io_audit import check_io_audit


def require(condition, why):
    if not condition:
        raise ValueError(why)


def tsv(path):
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream, delimiter="\t"))


def compare_bytes(actual, expected):
    require(len(actual) == len(expected), "length disagreement")
    for i, (observed, wanted) in enumerate(zip(actual, expected)):
        require(observed == wanted, f"byte mismatch at offset {i}: {observed} vs {wanted}")


def check_order(host, native):
    first, released, taken, reused = host
    require([r["event"] for r in host] == ["issued-both-owners-dropped-reuse-refused", "gate-release",
            "taken", "source-and-destination-reused-new-generations"], "incomplete reference witness")
    copies = [r for r in native if r["job"] == first["job"] and r["session"] == first["session"]]
    require([r["event"] for r in copies] == ["submit","complete","submit","complete","terminal","terminal"],
            "incomplete physical copy")
    for i, action, role in [(0, "read", "source"), (2, "write", "dest")]:
        for r in copies[i:i+2]:
            require(r["action"] == action and r["extent"] == first[role + "_slot"] and
                    r["generation"] == first[role + "_gen"], "wrong held generation")
    require(int(first["wall_ns"]) <= int(released["wall_ns"]) <= int(copies[0]["wall_ns"]) and
            int(copies[-1]["wall_ns"]) <= int(taken["wall_ns"]) <= int(reused["wall_ns"]),
            "action/release/reuse order")


def verify(run, fixtures, corrupt):
    profile = json.loads((run / "freeze.json").read_text())
    vol = json.loads((run/"volume.log").read_bytes().decode("utf-8-sig"))
    require(vol["media"] == "SSD" and vol["volume_guid_path"].lower() == profile["volume_guid"].lower(),
            "unadmitted SSD volume")
    require(Path(vol["root"]).samefile(run), "probe bound to another directory")
    wanted = b"".join((fixtures/f"object-{obj}-v{version}.bin").read_bytes()
                      for obj in (1,2) for version in (17,18))
    through = (run/"bytes/through-port.bin").read_bytes()
    compare_bytes(through, wanted)
    compare_bytes(through[4079:4176], (fixtures/"span.expected.bin").read_bytes())
    expected = wanted + wanted[-4096:]
    native = (run/"bytes/reopened.bin").read_bytes()
    if corrupt == "short-page":
        native = native[:-64]
    elif corrupt == "wrong-generation":
        native = wanted[8192:12288] + native[4096:]
    compare_bytes(native, expected)
    compare_bytes((run/"bytes/backing.bin").read_bytes(), expected)
    totals = {}
    for case in profile["cases"]:
        test = run/case
        meta, = tsv(test/"volume.tsv")
        require(meta["volume"].lower() == vol["volume_guid_path"].lower() and
                Path(meta["path"]).samefile(test/"backing.bin") and
                int(meta["capacity"]) == (test/"backing.bin").stat().st_size and
                int(meta["logical"]) == vol["logical_sector_bytes"] and
                int(meta["physical"]) == vol["physical_sector_bytes"], f"{case} file handle mismatch")
        if case == "locked-read":
            require("native_error=33 bytes_after_unlock=4096" in (run/"locked-read.log").read_text(errors="replace"),
                    "genuine Windows error/clear absent")
            continue
        audit = test/"backing.bin.io.tsv"
        counts = check_io_audit(audit, int(meta["capacity"]), int(meta["alignment"]))
        rows = tsv(audit) if corrupt != "shadow" else []
        require(rows, "physical evidence missing")
        totals[case] = counts
        if case == "bytes":
            require(counts["matched_native_transfers"] == 18, "8 writes, 8 reads and 2 copy legs required")
            host = tsv(test/"ownership.tsv")
            if corrupt == "early-reuse":
                host[-1]["wall_ns"] = host[0]["wall_ns"]
            check_order(host, rows)
            require("alignment_rejections=3" in (run/"bytes.log").read_text(), "unaligned operation accepted")
        else:
            injected, = [r for r in rows if r["event"] == "injected"]
            job_rows = [r for r in rows if r["job"] == injected["job"]]
            if corrupt == "model-error":
                injected["status"] = "ProgramFail"
            require(job_rows[-1]["event"] == "terminal" and
                    job_rows[-1]["status"] == injected["status"] and int(injected["system_error"]) != 0,
                    "wrong error class/terminal")
            if case == "error":
                require([r["event"] for r in job_rows] == ["injected","terminal"] and
                        injected["status"] == "Error" and injected["actual_bytes"] == "0", "error layer")
            else:
                require([r["event"] for r in job_rows] == ["submit","complete","injected","terminal"] and
                        injected["action"] == case.split("-")[1] and injected["status"] == "ShortIo" and
                        injected["actual_bytes"] == "2048" and job_rows[1]["status"] == "Ok" and
                        job_rows[1]["actual_bytes"] == "4096", "native vs injected short I/O")
    return dict(actual_readback_sha256=hashlib.sha256(native).hexdigest(), cases=totals,
                version_pages=8, reopen_bytes=len(native), native_lock_error=33, copy_order="verified")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("raw", type=Path)
    parser.add_argument("fixture_bytes", type=Path)
    parser.add_argument("--mutate", choices=["short-page","wrong-generation","early-reuse","model-error","shadow"])
    args = parser.parse_args()
    print(json.dumps(verify(args.raw, args.fixture_bytes, args.mutate), indent=2))
