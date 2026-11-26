"""R0 existing frontend baseline. All receipts and build products go outside the checkout."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
import xml.etree.ElementTree as ET

import psutil


parser = argparse.ArgumentParser()
parser.add_argument("phase", choices=["freeze", "admit", "build", "discover", "test", "verify"])
parser.add_argument("output", type=Path)
parser.add_argument("--suite")
parser.add_argument("--build-attempt", type=int, default=1)
args = parser.parse_args()
root = Path(__file__).resolve().parents[3]
out = args.output.resolve(strict=True)
attempt_suffix = "" if args.build_attempt == 1 else f"-{args.build_attempt:02d}"
build = out / ("build" + attempt_suffix)
ssd = out / "ssd"
vs = Path("C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools")
bin_dir = vs / "Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin"
cuda = Path("D:/HBF-Sim/HBFLab/tools/cuda-13.0.2-m0")
pwsh = shutil.which("pwsh")
ctest = bin_dir / "ctest.exe"
env = os.environ.copy()
env.update(CUDA_DEVICE_ORDER="PCI_BUS_ID", CUDA_VISIBLE_DEVICES="GPU-1db35d10-e07d-84ba-3646-9c7be020f183",
           PYTHONUTF8="1", PYTHONDONTWRITEBYTECODE="1", VSLANG="1033")
env["PATH"] = os.pathsep.join([str(cuda / "bin"), str(cuda / "bin/x64"), env["PATH"]])
filters = {"gpu130": ["-L", "^gpu$", "-LE", "^p6$"], "gpu-ssd6": ["-L", "^p6$"],
           "ptx17": ["-R", "^lab_(async_)?ptx_", "-LE", "^gpu$"],
           "frontend-physical": ["-R", "^data_lifecycle_(block_snapshot_epoch|frontend_read_spans)$"],
           "frontend-cpu": ["--tests-from-file", str(out / "frontend-cpu.txt")]}


def save(name, obj):
    with (out / name).open("x", encoding="utf-8") as stream:
        json.dump(obj, stream, indent=2, ensure_ascii=False)
        stream.write("\n")


def load(name):
    return json.loads((out / name).read_text(encoding="utf-8-sig"))


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def require(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def invoke(label, argv, allowed=(0,), limit=60):
    argv = list(map(str, argv))
    log = out / (label + ".log")
    t0 = time.perf_counter()
    start = time.time()
    with log.open("xb") as stream:
        proc = subprocess.Popen(argv, cwd=root, env=env, stdout=stream, stderr=subprocess.STDOUT)
        failure = ""
        while proc.poll() is None:
            if time.perf_counter() - t0 > limit or stream.tell() > (64 << 20):
                failure = "wall timeout / log limit"
                descendants = psutil.Process(proc.pid).children(recursive=True)
                for child in reversed(descendants):
                    try:
                        child.kill()
                    except psutil.NoSuchProcess:
                        pass
                proc.kill()
                proc.wait(timeout=30)
                _, alive = psutil.wait_procs(descendants, timeout=30)
                failure += f"; surviving descendants: {[p.pid for p in alive]}"
                break
            time.sleep(0.2)
    receipt = dict(label=label, cwd=str(root), argv=argv, env_changes={k: env[k] for k in
                   ("CUDA_DEVICE_ORDER","CUDA_VISIBLE_DEVICES","PYTHONUTF8","PYTHONDONTWRITEBYTECODE","VSLANG")},
                   path_prepend=[str(cuda/"bin"), str(cuda/"bin/x64")], started_unix=start,
                   host_elapsed_s=time.perf_counter()-t0, pid=proc.pid, exit_code=proc.returncode,
                   timeout_seconds=limit, expected_exit=list(allowed), failure=failure,
                   raw=log.name, sha256=digest(log))
    with (out / "commands.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(receipt, ensure_ascii=False) + "\n")
    print(f"{label}: exit={proc.returncode} seconds={receipt['host_elapsed_s']:.2f}", flush=True)
    require(not failure and proc.returncode in allowed, f"{label}: {proc.returncode}; {log}")
    return log


def suite_names(tests):
    names = [t["name"] for t in tests]
    require(names and len(set(names)) == len(names), "empty or duplicate discovery")
    return sorted(names)


def check_names(want, actual):
    require(want == actual, f"case mismatch; missing={set(want)-set(actual)} extra={set(actual)-set(want)}")


def guard(label):
    available = psutil.virtual_memory().available
    disk_free = shutil.disk_usage(out).free
    listing = invoke(label + "-device", ["nvidia-smi", "--query-gpu=uuid,compute_cap,memory.free",
                                          "--format=csv,noheader,nounits"])
    matching = [ln.split(", ") for ln in listing.read_text().splitlines()
                if ln.startswith(env["CUDA_VISIBLE_DEVICES"] + ", ")]
    require(len(matching) == 1 and matching[0][1] == "12.0", "GPU binding changed")
    cap = load("profile.json")["limits"]
    observed = dict(host_free_bytes=available, disk_free_bytes=disk_free, vram_free_mib=int(matching[0][2]))
    save(label + "-headroom.json", observed)
    require(available >= cap["minimum_host_free_bytes"] and disk_free >= cap["minimum_disk_free_bytes"]
            and observed["vram_free_mib"] >= cap["minimum_gpu_free_mib"], "resource headroom guard")


if args.phase == "freeze":
    ssd.mkdir()
    counts = {"gpu130":130, "gpu-ssd6":6, "ptx17":17, "frontend-cpu":75, "frontend-physical":2}
    with (root / "validation/cases.tsv").open(encoding="utf-8") as f:
        rows = list(csv.DictReader(f, delimiter="\t"))
    expected = {s: sorted(r["case"] for r in rows if r["suite"] == s) for s in filters}
    require(all(len(v)==len(set(v))==counts[s] for s,v in expected.items()), "invalid historical name list")
    save("expected.json", expected)
    (out / "frontend-cpu.txt").write_text("\n".join(expected["frontend-cpu"])+"\n", encoding="ascii")
    source = invoke("source", ["git","rev-parse","HEAD","HEAD^{tree}"]).read_text().splitlines()
    save("profile.json", dict(scope="original SSD frontend and CUDA/PTX baseline R0", source=source,
         checkout=str(root), build=str(build), ssd=str(ssd), cuda_root=str(cuda),
         gpu_uuid=env["CUDA_VISIBLE_DEVICES"], cuda_arch="120-real", ptx_arch="compute_120",
         configuration="Release/Ninja", existing_allocation_and_test_guards="unmodified source at pinned tree",
         selected_cases_sha256=digest(out/"expected.json"), historical_list_sha256=digest(root/"validation/cases.tsv"),
         native_limits_sources=["integrations/real_gpu/tests/gpu_ssd_live_fixture.hpp",
                                "tests/read_test_support.hpp","integrations/real_gpu/include/hbflab/async_runtime.hpp",
                                "integrations/real_gpu/CMakeLists.txt"],
         limits=dict(build_jobs=3, test_processes=1, minimum_host_free_bytes=2**31,
                     minimum_gpu_free_mib=1024, minimum_disk_free_bytes=8*2**30, build_timeout_s=1200,
                     suite_timeout_s=1200, ctest_default_timeout_s=120, child_exit_timeout_s=30,
                     case_log_limit_bytes=2**20, command_log_limit_bytes=64*2**20,
                     case_timeout_rule="existing explicit CTest TIMEOUT property first, otherwise default 120 s",
                     gpu_probe_device_bytes=4096, gpu_probe_mapped_host_bytes=4096),
         r5="R5 two-backend budgets, cases and instrumentation require a new profile before use"))
elif args.phase == "admit":
    guard("admit")
    invoke("driver",["nvidia-smi","--query-gpu=index,name,uuid,pci.bus_id,driver_version,compute_cap,memory.total,memory.free","--format=csv"])
    invoke("nvcc-version",[cuda/"bin/nvcc.exe","--version"])
    invoke("cmake-version",[bin_dir/"cmake.exe","--version"])
    invoke("ctest-version",[ctest,"--version"])
    invoke("cuda-probe",[sys.executable,"-B",Path(__file__).with_name("probe.py"),cuda/"bin/x64/cudart64_13.dll"])
elif args.phase == "build":
    if attempt_suffix:
        save("build-binding"+attempt_suffix+".json",dict(build=str(build), protocol=digest(out/"profile.json"),
             expected=digest(out/"expected.json"), script=digest(Path(__file__)),
             change="fresh build under normal MSVC PDB service access; identical source, flags, names and limits"))
    guard("build"+attempt_suffix)
    invoke("native-build"+attempt_suffix, [pwsh,"-NoProfile","-File",root/"integrations/real_gpu/build.ps1",
            "-Target","cuda","-CudaRoot",cuda,"-Jobs","3","-Python",sys.executable,
            "-CudaArchitectures","120-real","-PtxArchitecture","compute_120","-BuildDir",build,
            "-BackendSource",root,"-SsdAcceptanceRoot",ssd],limit=1200)
elif args.phase == "discover":
    test = [ctest,"--test-dir",build,"-C","Release"]
    invoke("all-discovery",[*test,"--show-only=json-v1"])
    for suite, flags in filters.items():
        p = invoke(suite+"-discovery",[*test,*flags,"--show-only=json-v1"])
        check_names(load("expected.json")[suite],suite_names(json.loads(p.read_bytes())["tests"]))
    invoke("empty-negative",[*test,"-R","^R0_absent_case_11626$","--no-tests=error"],allowed=(8,))
    try:
        check_names(load("expected.json")["gpu130"],load("expected.json")["gpu130"][1:])
    except RuntimeError as rejected:
        save("missing-negative.json", {"rejected":str(rejected)})
    else:
        raise RuntimeError("required-case negative accepted")
elif args.phase == "test":
    suite = args.suite
    guard(suite)
    check_names(load("expected.json")[suite],suite_names(load(suite+"-discovery.log")["tests"]))
    if suite in ("gpu-ssd6","frontend-physical"):
        meta = load("ssd-volume.json")
        require(meta["media"] == "SSD" and Path(meta["root"]).samefile(ssd), "physical SSD mapping unresolved")
    invoke(suite,[ctest,"--test-dir",build,"-C","Release",*filters[suite],"--no-tests=error",
                  "--parallel","1","--timeout","120","--verbose","--test-output-size-passed","1048576",
                  "--test-output-size-failed","1048576","--output-junit",out/(suite+".xml")],limit=1200)
elif args.phase == "verify":
    summary = {}
    for suite in filters:
        cases = ET.parse(out/(suite+".xml")).findall(".//testcase")
        check_names(load("expected.json")[suite], sorted(c.attrib["name"] for c in cases))
        failures = {c.attrib["name"]: c.findtext("system-out","") for c in cases if c.find("failure") is not None
                    or c.find("error") is not None}
        skips = [c.attrib["name"] for c in cases if c.get("status") != "run" or c.find("skipped") is not None]
        obs = {"discovered":len(cases),"executed":len(cases)-len(skips),"passed":len(cases)-len(skips)-len(failures),
               "failed":failures,"skipped":skips,"junit_sha256":digest(out/(suite+".xml"))}
        if suite == "gpu-ssd6":
            uuid = env["CUDA_VISIBLE_DEVICES"].removeprefix("GPU-").replace("-","")
            for c in cases:
                ids = re.findall(r"^gpu_uuid=([0-9a-fA-F]{32})\s*$", c.findtext("system-out",""), re.M)
                require(ids and all(x.lower()==uuid for x in ids), "native case did not observe bound GPU")
                if c.attrib["name"] == "data_lifecycle_gpu_returned_payload":
                    require(len(ids)>=2,"both entry points required")
        summary[suite]=obs
    save("baseline.json", summary)
    require(all(not v["failed"] and not v["skipped"] for v in summary.values()),"failures/skips remain")
