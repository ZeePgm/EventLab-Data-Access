"""Execute the model/lifecycle/physical-media contracts in new per-backend directories."""
import argparse
import json
from pathlib import Path
import shutil
import sys
import psutil

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parents[1]))
from regression import Run, REPO, TOOLCHAIN, sha, write

CASES=("pending","cold","warm","dual","full","missing","stale","backend-error","write-error","mixed")
FIXTURE_SHA="c8e75b75ee188bff6c4d4dc791aa27eddca1e6e9352ae732c6fdb7c9372152a9"
NEGATIVES=("source","version","early","duplicate","failure-as-success","early-reuse","wrong-session","residual",
           "fragment","leaked-job","missing-release","temporary-page")

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("stage",type=Path)
    p.add_argument("run_id")
    p.add_argument("fixtures",type=Path)
    p.add_argument("core_build",type=Path)
    p.add_argument("core_receipt",type=Path)
    p.add_argument("--preflight",action="store_true")
    p.add_argument("--medium",choices=("both","ram","ssd"),default="both")
    args=p.parse_args()
    stage=args.stage.resolve(strict=True)
    fixture=args.fixtures.resolve(strict=True)
    root=stage/"native"
    root.mkdir(exist_ok=True)
    if not (root/"profile.json").exists():
        profile=json.loads((stage/"profile.json").read_bytes())
        write(root/"profile.json",{k:profile[k] for k in ("mode","cuda","build","ssd","free_disk_min","free_host_min","command_log_bytes")})
    run=Run(root,args.run_id)
    out=run.directory
    selected=("ram","ssd") if args.medium=="both" else (args.medium,)
    free_disk=shutil.disk_usage(out).free
    free_cpu=psutil.virtual_memory().available
    if free_disk<run.config["free_disk_min"] or free_cpu<run.config["free_host_min"]:
        raise ValueError("CPU resource headroom")
    write(out/"cpu-admission.json",dict(free_host_bytes=free_cpu,free_disk_bytes=free_disk))
    if "ssd" in selected:
        run.ssd=out
        run.admit()
    products=json.loads((args.core_receipt/"products.json").read_bytes())
    source=json.loads((args.core_receipt/"source.json").read_bytes())
    for name,expected in source["files"].items():
        if name.startswith("include/") and sha(REPO/name)!=expected:
            raise ValueError("header differs from linked candidate: "+name)
    libraries={}
    for leaf in ("hbf_eventlab.lib","hbf_eventlab_data.lib"):
        path=args.core_build/"eventlab"/leaf
        if sha(path)!=products[str(Path("eventlab")/leaf)]:
            raise ValueError("candidate library does not match its build receipt: "+leaf)
        libraries[str(path.resolve())]=sha(path)
    if sha(fixture/"manifest.json")!=FIXTURE_SHA:
        raise ValueError("wrong R0 fixture manifest")
    inputs={r["path"]:r["sha256"] for r in json.loads((fixture/"manifest.json").read_bytes())
            if r["path"].split("/")[0] in ("F-MODEL","F-LATE","F-FAIL","F-BYTES")}
    if any(sha(fixture/name)!=value for name,value in inputs.items()):
        raise ValueError("changed input fixture")
    write(out/"binding.json",dict(candidate_head=source["head"],libraries=libraries,fixture_manifest=FIXTURE_SHA,
          artifacts=inputs,source_files={p.name:sha(p) for p in HERE.iterdir() if p.is_file()},
          core_source_receipt=str((args.core_receipt/"source.json").resolve()),
          preflight=args.preflight,backends=selected,cases=CASES,negatives=NEGATIVES,
          limits=dict(store_region_pages=[8,8,16,2,2],ram_cap_bytes=147456,worker=1,lanes=8,buffers=8,
          working_pages=8,capture=32768,max_tickets=16,versions=2,descriptors=256,result_parents=2,
          fragments=128,retained_full=128,retained_missing=127,case_s=120,drain_s=10,close_s=30)))
    cmake=TOOLCHAIN/"CMake/bin/cmake.exe"
    build=out/"build"
    run.call("configure",[cmake,"-S",HERE,"-B",build,"-G","Visual Studio 17 2022","-A","x64",
             "-DHEADER_SOURCE="+REPO.as_posix(),"-DLIB_DIR="+(args.core_build/"eventlab").as_posix()],120)
    run.call("build",[cmake,"--build",build,"--config","Release","--parallel","2"],180)
    exe=build/"Release/hbf_r3_contract.exe"
    write(out/"binary.json",dict(path=str(exe),sha256=sha(exe)))
    errors=[]
    for medium in selected:
        for case in CASES:
            label=medium+"-"+case
            try:
                run.call(label,[exe,medium,case,fixture,out/label],120)
            except RuntimeError as error:
                errors.append(str(error))
    if not args.preflight:
        for medium in selected:
            try:
                run.call("check-"+medium,[sys.executable,"-B",HERE/"check.py",out,fixture,medium],60)
            except RuntimeError as error:
                errors.append(str(error))
            for negative in NEGATIVES:
                try:
                    log=run.call("reject-"+medium+"-"+negative,[sys.executable,"-B",HERE/"check.py",out,fixture,medium,
                                 "--negative",negative],60,expected=(1,))
                    if log.read_text().splitlines()[-1]!="ValueError: "+negative:
                        raise RuntimeError("wrong diagnostic "+str(log))
                except RuntimeError as error:
                    errors.append(str(error))
    write(out/"outcomes.json",dict(failures=errors))
    if errors: raise RuntimeError(" | ".join(errors))

if __name__=="__main__": main()
