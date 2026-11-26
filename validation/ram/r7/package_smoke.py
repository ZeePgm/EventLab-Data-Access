"""Export a local Git bundle of report B and compile and execute a real RAM case from that bundle."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import time
import xml.etree.ElementTree as ET


def verify_payload(actual_file, generated, frozen_manifest):
    canonical = {r["path"]:r["sha256"] for r in json.loads(frozen_manifest.read_bytes())}
    images = []
    inputs = {}
    for obj in (1,2):
        for version in (17,18):
            image = bytearray()
            for page in (0,1):
                for offset in range(0,4096,64):
                    header = struct.pack("<BBHI",obj,version,page,offset)
                    image.extend(header + hashlib.shake_256(b"EventLab-R0.1/bytes/"+header).digest(56))
            name = f"object-{obj}-v{version}.bin"
            inputs[name] = hashlib.sha256(image).hexdigest()
            if inputs[name] != canonical["F-BYTES/"+name] or (generated/name).read_bytes() != image:
                raise ValueError("bundle fixture disagrees with frozen independent image "+name)
            images.append(image)
    assembled = b"".join(images)
    expected = assembled + images[-1][4096:] + images[0][4079:4176]
    observed = actual_file.read_bytes()
    if observed != expected:
        pos = next((i for i,(a,b) in enumerate(zip(observed,expected)) if a!=b), min(len(observed),len(expected)))
        raise ValueError(f"observed byte mismatch at {pos}")
    return {"bytes":len(observed),"observed_sha256":hashlib.sha256(observed).hexdigest(),
            "expected_sha256":hashlib.sha256(expected).hexdigest(),"fixture_sha256":inputs,
            "layout_bytes":[len(assembled),4096,97]}


def main():
    if sys.argv[1:2]==["--check-bytes"]:
        check_parser=argparse.ArgumentParser(description="Verify a bundle-run byte stream using the fixed R0.4 formula")
        for field in ("actual","generated","manifest"):
            check_parser.add_argument(field,type=Path)
        fields=check_parser.parse_args(sys.argv[2:])
        try:
            result=verify_payload(fields.actual,fields.generated,fields.manifest)
        except ValueError as exc:
            sys.exit(str(exc))
        print(json.dumps(result))
        return
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repo",type=Path)
    parser.add_argument("source")
    parser.add_argument("report")
    parser.add_argument("output",type=Path)
    args=parser.parse_args()
    repo=args.repo.resolve(strict=True)
    out=args.output.resolve()
    out.mkdir(parents=True)
    if subprocess.check_output(["git","rev-parse","HEAD"],cwd=repo,text=True).strip()!=args.report:
        raise ValueError("report B must be checked out to export this release")
    branch=subprocess.check_output(["git","symbolic-ref","HEAD"],cwd=repo,text=True).strip()
    bundle=out/"EventLab-SSD-Access-RAM.bundle"
    clone=out/"source"
    build=out/"build"
    tools=Path(os.environ["ProgramFiles(x86)"])/"Microsoft Visual Studio/2022/BuildTools/Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin"
    receipts=[]
    def run(label,cmd,cwd=repo,expected=(0,)):
        argv=list(map(str,cmd)); log=out/(label+".log"); start=time.time_ns()
        with log.open("xb") as f:
            with subprocess.Popen(argv,cwd=cwd,stdout=f,stderr=subprocess.STDOUT,
                 env=os.environ|{"PYTHONUTF8":"1","PYTHONDONTWRITEBYTECODE":"1","MSBUILDDISABLENODEREUSE":"1"}) as proc:
                timedout=False
                try: rc=proc.wait(timeout=180)
                except subprocess.TimeoutExpired:
                    timedout=True
                    subprocess.run(["taskkill","/PID",str(proc.pid),"/T","/F"],stdout=f,stderr=subprocess.STDOUT,timeout=30)
                    rc=proc.wait(timeout=30)
        row=dict(argv=argv,cwd=str(cwd),pid=proc.pid,start=start,stop=time.time_ns(),exit_code=rc,timeout=timedout,
                 output=log.name,sha256=hashlib.sha256(log.read_bytes()).hexdigest())
        receipts.append(row)
        with (out/"commands.jsonl").open("a",encoding="utf-8") as f: f.write(json.dumps(row)+"\n")
        if rc not in expected or timedout: raise ValueError(label+" failed, see "+str(log))
        return log
    run("bundle",["git","bundle","create",bundle,branch])
    run("bundle-verify",["git","bundle","verify",bundle])
    run("clone",["git","clone","--no-local","--no-checkout",bundle,clone],out)
    run("checkout",["git","checkout","--detach",args.report],clone)
    run("source-ancestry",["git","merge-base","--is-ancestor",args.source,args.report],clone)
    run("configure",[tools/"cmake.exe","-S",clone,"-B",build,"-G","Visual Studio 17 2022","-A","x64",
                    "-DBUILD_TESTING=ON","-DPython3_EXECUTABLE="+sys.executable],clone)
    run("build",[tools/"cmake.exe","--build",build,"--config","Release","--target","hbf_ram_r2_resources","--parallel","2"],clone)
    junit=out/"bundle-ram.xml"
    run("ram-test",[tools/"ctest.exe","--test-dir",build,"-C","Release","-R","^ram_store_bytes$","--no-tests=error",
                    "--timeout","120","--output-on-failure","--output-junit",junit],clone)
    found=ET.parse(junit).findall(".//testcase")
    if len(found)!=1 or found[0].get("name")!="ram_store_bytes" or found[0].get("status")!="run" or any(found[0].find(k) is not None for k in ("failure","error","skipped")):
        raise ValueError("bundle did not run the complete RAM bytes test")
    actuals=list((build/"ram-tests").glob("bytes-*/observed/observed.bin"))
    if len(actuals)!=1: raise ValueError("bundle run did not leave a unique RAM byte stream")
    actual=actuals[0]
    generated=actual.parents[1]/"fixtures/F-BYTES"
    manifest=clone/"validation/ram-r0/fixtures/manifest.json"
    verifier=[sys.executable,"-B",clone/"validation/ram/r7/package_smoke.py","--check-bytes"]
    good=run("verify-bytes",verifier+[actual,generated,manifest],clone)
    proof=json.loads(good.read_bytes())
    bad=bytearray(actual.read_bytes())
    changed_offset=32768+4096+17
    bad[changed_offset]^=1
    control=out/"control-wrong-span.bin"
    with control.open("xb") as f: f.write(bad)
    rejected=run("reject-wrong-span",verifier+[control,generated,manifest],clone,expected=(1,))
    if rejected.read_text(encoding="utf-8").strip()!=f"observed byte mismatch at {changed_offset}":
        raise ValueError("wrong-span control failed for a different reason")
    with bundle.open("rb") as f: identity=hashlib.file_digest(f,"sha256").hexdigest()
    with (out/"result.json").open("x") as f:
        json.dump(dict(status="ACCEPTED",source=args.source,report=args.report,bundle=bundle.name,
                       bytes=bundle.stat().st_size,sha256=identity,case=found[0].get("name"),
                       observed=str(actual.relative_to(out)),verified_payload=proof,
                       negative={"offset":changed_offset,"exit_code":1,"sha256":hashlib.sha256(bad).hexdigest()}),f,indent=2)
    print("Verified bundle",identity)


if __name__=="__main__":
    main()
