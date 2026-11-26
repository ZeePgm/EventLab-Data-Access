"""Read-only review of new frontend physical I/O, binaries, test lists and JUnit."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import sys
import xml.etree.ElementTree as ET


def require(ok, message):
    if not ok:
        raise ValueError(str(message))


parser = argparse.ArgumentParser()
parser.add_argument("output", type=Path)
parser.add_argument("build", type=Path)
args = parser.parse_args()
out = args.output.resolve(strict=True)
build = args.build.resolve(strict=True)
root = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(root / "acceptance"))
from io_audit import check_io_audit, check_read_sources


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def record(path):
    with path.open("rb") as f:
        return dict(path=path.relative_to(out).as_posix(), bytes=path.stat().st_size,
                    sha256=hashlib.file_digest(f, "sha256").hexdigest())


volume = read_json(out/"ssd-volume.json")
ssd = (out/"ssd").resolve(strict=True)
require(volume["media"] == "SSD" and Path(volume["root"]).samefile(ssd), volume)
phys = []
for f in sorted(ssd.rglob("*.volume.tsv")):
    line = f.read_text(encoding="utf-8").splitlines()
    require(len(line) == 1, f)
    path, guid, size, logical, physical, handle_align, alignment, serial = line[0].split("\t")
    p = Path(path.removeprefix("\\\\?\\")).resolve(strict=True)
    require(p.is_relative_to(ssd) and p.samefile(f.with_suffix("").with_suffix("")), p)
    require(guid.lower() == volume["volume_guid_path"].lower(), f)
    require(int(logical)==volume["logical_sector_bytes"] and int(physical)==volume["physical_sector_bytes"], f)
    require(int(size)==p.stat().st_size and 0<int(alignment)<=int(size), f)
    io = check_io_audit(p.with_suffix(".bin.io.tsv"), int(size), int(alignment))
    sources = check_read_sources(p) if p.with_suffix(".bin.read.tsv").exists() else []
    phys.append(dict(file=p.relative_to(ssd).as_posix(), identity=record(f), io=io, read_sources=sources))
require(phys, "physical file-handle audit is empty")

front_names = {}
with (root/"validation/cases.tsv").open(encoding="utf-8") as f:
    for row in csv.DictReader(f, delimiter="\t"):
        if row["suite"] != "cpu-ssd":
            front_names.setdefault(row["suite"],set()).add(row["case"])
known = set()
cases_by_exe = {}
for suite, expected in front_names.items():
    discovered = read_json(out/(suite+"-discovery.log"))["tests"]
    cases = ET.parse(out/(suite+".xml")).findall(".//testcase")
    for group in ([t["name"] for t in discovered],[c.attrib["name"] for c in cases]):
        require(len(expected)==len(group) and expected==set(group), suite)
    require(not known.intersection(expected), f"duplicate selection in {suite}")
    known.update(expected)
    for t in discovered:
        for arg in t["command"]:
            p = Path(arg)
            if p.is_absolute() and p.is_relative_to(build) and p.suffix.lower()==".exe":
                cases_by_exe.setdefault(p,set()).add(t["name"])
    require(all(c.get("status")=="run" and not any(c.find(k) is not None for k in ("skipped","failure","error"))
                for c in cases), suite)
testable = [dict(**record(p), cases=sorted(names)) for p,names in sorted(cases_by_exe.items())]
require(testable and set.union(*cases_by_exe.values()) == known, "binary mapping incomplete")
receipt = dict(physical_files=phys, matched_native_transfers=sum(p["io"]["matched_native_transfers"] for p in phys),
               observed_cases=len(known), actual_binaries=testable,
               build_files=[record(build/name) for name in ("build.ninja","CMakeCache.txt","CTestTestfile.cmake",
                                                            "ptx_helper.ptx","async_ptx_helper.ptx","framework_weight_mul.ptx")])
print(json.dumps(receipt, ensure_ascii=False, indent=2))
