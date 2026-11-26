"""Run and independently verify RAM22 on two media; retain every attempted case."""
import argparse
import json
import shutil
import sys
from pathlib import Path

import psutil

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
from regression import REPO, Run, sha, write
from check_cancel import POSITIONS


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", type=Path)
    parser.add_argument("run_id")
    parser.add_argument("fixtures", type=Path)
    parser.add_argument("--build-run", required=True)
    args = parser.parse_args()
    stage = args.stage.resolve(strict=True)
    root = stage/"cancel"
    root.mkdir(exist_ok=True)
    stage_profile = json.loads((stage/"profile.json").read_bytes())
    if not (root/"profile.json").exists():
        write(root/"profile.json", {k: stage_profile[k] for k in ("mode","build","ssd","cuda","free_disk_min","free_host_min")} |
              {"command_log_bytes": 16*1024*1024})
    run = Run(root,args.run_id)
    run.admit()
    fixtures = args.fixtures.resolve(strict=True)
    frozen = json.loads((REPO/"validation/ram-r0/fixtures/manifest.json").read_bytes())
    if sha(fixtures/"manifest.json") != "c8e75b75ee188bff6c4d4dc791aa27eddca1e6e9352ae732c6fdb7c9372152a9":
        raise ValueError("wrong fixture package")
    for row in frozen:
        if sha(fixtures/row["path"]) != row["sha256"]:
            raise ValueError("fixture changed "+row["path"])
    build_run = stage/"runs"/args.build_run
    executable = run.build/"eventlab/hbf_ram_r3_cancel.exe"
    products = json.loads((build_run/"products.json").read_bytes())
    origin = json.loads((build_run/"source.json").read_bytes())
    if sha(executable) != products[str(executable.relative_to(run.build))]:
        raise ValueError("unbound build")
    for path, digest in origin["files"].items():
        if path.startswith(("src/","include/")) or path == "validation/ram/r3/cancel.cpp":
            if sha(REPO/path) != digest:
                raise ValueError("product source changed "+path)
    if shutil.disk_usage(run.ssd).free < run.config["free_disk_min"] or psutil.virtual_memory().available < run.config["free_host_min"]:
        raise ValueError("insufficient resources")
    physical = run.ssd/("ram22-"+args.run_id)
    physical.mkdir()
    locations = {}
    for backend in ("host-ram", "physical-ssd"):
        for pos in POSITIONS:
            slug = backend+"-"+pos
            locations[slug] = (physical if backend=="physical-ssd" else run.directory)/slug
    write(run.directory/"binding.json", {
        "build":str(build_run), "build_head":origin["head"], "products_sha256":sha(build_run/"products.json"),
        "binary_sha256":sha(executable), "fixtures":str(fixtures), "fixture_manifest_sha256":sha(fixtures/"manifest.json"),
        "case_s":120, "verifier_s":30, "drain_s":10, "close_s":30, "positions":POSITIONS,
        "cpu_publication":"first externally visible Ready or Committed on the serialized session owner",
        "request": {"write_address":0, "version":17, "write_bytes":4096, "read_address":192, "read_bytes":64,
                    "parents":1, "fragments":64, "region_pages":[8,8,16,2,2],"jobs":8,"buffers":8,"working_pages":8,
                    "max_backing":147456,"source":"new NAND sense then resident Cache re-read"},
        "raw":{k:str(v) for k,v in locations.items()}, "checker_sha256":sha(HERE/"check_cancel.py")})
    failures = []
    def call(name, argv, deadline, expected=(0,)):
        try:
            return run.call(name,argv,deadline,expected=expected)
        except RuntimeError as error:
            failures.append(str(error))
            return None
    for backend in ("host-ram","physical-ssd"):
        for pos in POSITIONS:
            slug = backend+"-"+pos
            raw = locations[slug]
            call("execute-"+slug, [executable,backend,pos,fixtures,raw],120)
            call("verify-"+slug, [sys.executable,"-B",HERE/"check_cancel.py",raw,fixtures,backend,pos],30)
    negatives = {"publish-after-cancel":("before-queue","prohibited external-ready"),
                 "claim-after-cancel":("consuming","owner order"),
                 "wrong-extent":("issued","real action identity"),
                 "bad-byte":("ready-unpublished","next Cache disagrees")}
    for backend in ("host-ram","physical-ssd"):
        for mutation,(pos,reason) in negatives.items():
            raw=locations[backend+"-"+pos]
            log=call("reject-"+backend+"-"+mutation,
                     [sys.executable,"-B",HERE/"check_cancel.py",raw,fixtures,backend,pos,"--mutate",mutation],30,(1,))
            if log and not log.read_text().strip().splitlines()[-1].startswith("ValueError: "+reason):
                failures.append("unexpected mutation rejection "+log.name)
    write(run.directory/"outcomes.json",{"failures":failures,"cases":10,"negative_cases":8})
    if failures:
        raise RuntimeError(" | ".join(failures))


if __name__=="__main__":
    main()
