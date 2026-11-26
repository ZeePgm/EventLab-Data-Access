"""Freeze, build and run the original CPU/SSD/frontend suites on a candidate."""
import argparse
from collections import Counter
import csv
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import xml.etree.ElementTree as ET

import psutil

REPO = Path(__file__).resolve().parents[2]
R0 = REPO / "validation/ram-r0"
PROFILE = json.loads((R0 / "run-profile.json").read_text())
TOOLCHAIN = Path(os.environ.get("ProgramFiles(x86)", "C:/Program Files (x86)")) / "Microsoft Visual Studio/2022/BuildTools/Common7/IDE/CommonExtensions/Microsoft/CMake"


def write(path, obj):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(obj, stream, indent=2, ensure_ascii=False)
        stream.write("\n")


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def git(*args):
    return subprocess.check_output(["git", *args], cwd=REPO).decode("utf-8").strip()


def snapshot():
    paths = git("ls-files", "--cached", "--others", "--exclude-standard", "--", "CMakeLists.txt", "build.ps1",
                "cmake", "src", "include", "configs", "integrations", "tests", "examples", "experiments",
                "acceptance", "validation/ram").splitlines()
    contents = {p: sha(REPO/p) for p in paths if (REPO/p).is_file()}
    return {"head": git("rev-parse", "HEAD"), "tree": git("rev-parse", "HEAD^{tree}"), "files": contents,
            "files_digest": hashlib.sha256(json.dumps(contents, sort_keys=True).encode()).hexdigest()}


class Run:
    def __init__(self, root, run_id):
        self.root = root.resolve()
        self.directory = self.root / "runs" / run_id
        self.directory.mkdir(parents=True)
        self.config = json.loads((self.root / "profile.json").read_text(encoding="utf-8"))
        self.build = Path(self.config["build"])
        self.ssd = Path(self.config["ssd"])
        self.cuda = Path(self.config["cuda"])
        self.environment = {"VSLANG": "1033", "PYTHONDONTWRITEBYTECODE": "1", "PYTHONUTF8": "1",
                            "MSBUILDDISABLENODEREUSE": "1"}
        if self.config["mode"] == "cuda":
            self.environment.update(CUDA_VISIBLE_DEVICES=PROFILE["gpu"]["uuid"], CUDA_DEVICE_ORDER="PCI_BUS_ID")
        self.env = os.environ | self.environment
        self.env["PATH"] = os.pathsep.join([str(self.cuda/"bin"), str(self.cuda/"bin/x64"), self.env["PATH"]])
        write(self.directory/"source.json", snapshot())

    def call(self, name, argv, deadline, expected=(0,)):
        log = self.directory / (name + ".log")
        start = time.monotonic()
        wall = time.time()
        argv = list(map(str, argv))
        reason = ""
        with log.open("xb") as stream:
            process = subprocess.Popen(argv, cwd=REPO, env=self.env, stdout=stream, stderr=subprocess.STDOUT)
            while process.poll() is None:
                if time.monotonic() - start > deadline or log.stat().st_size > self.config["command_log_bytes"]:
                    reason = "timeout or output limit"
                    owned = psutil.Process(process.pid).children(recursive=True)
                    for child in reversed(owned):
                        try:
                            child.kill()
                        except psutil.NoSuchProcess:
                            pass
                    process.kill()
                    process.wait(timeout=30)
                    _, alive = psutil.wait_procs(owned, timeout=30)
                    if alive:
                        reason += " surviving children " + str([p.pid for p in alive])
                    break
                time.sleep(0.2)
        receipt = dict(name=name, argv=argv, cwd=str(REPO), env_changes=self.environment,
                       path_prefix=[str(self.cuda/"bin"), str(self.cuda/"bin/x64")], pid=process.pid,
                       started_unix=wall, elapsed_host_s=time.monotonic()-start, deadline_s=deadline,
                       exit_code=process.wait(timeout=30), reason=reason, log=log.name, sha256=sha(log))
        write(self.directory / (name + ".json"), receipt)
        print(f"{name} exit={receipt['exit_code']} time={receipt['elapsed_host_s']:.2f}s", flush=True)
        if reason or process.returncode not in expected or log.stat().st_size > self.config["command_log_bytes"]:
            raise RuntimeError(f"{name} failed: {reason}; see {log}")
        return log

    def admit(self):
        caps = self.config
        remaining = shutil.disk_usage(self.root).free
        available = psutil.virtual_memory().available
        if remaining < caps["free_disk_min"] or available < caps["free_host_min"]:
            raise RuntimeError("insufficient disk/host headroom")
        log = self.call("volume", ["powershell.exe", "-NoProfile", "-File", REPO / "acceptance/ssd_volume.ps1",
                                    "-Directory", self.ssd], 45)
        v = json.loads(log.read_bytes().decode("utf-8-sig"))
        frozen = PROFILE["physical_ssd"]
        if v["media"] != "SSD" or v["model"] != frozen["model"] or frozen["volume_guid"] not in v["volume_guid_path"].lower():
            raise ValueError(f"SSD does not match admission: {v}")
        if caps["mode"] == "cuda":
            listing = self.call("gpu", ["nvidia-smi", "--query-gpu=uuid,compute_cap,memory.free,driver_version",
                                        "--format=csv,noheader,nounits"], 30).read_text().splitlines()
            match, = [line.split(", ") for line in listing if line.startswith(PROFILE["gpu"]["uuid"])]
            if match[1] != PROFILE["gpu"]["compute_capability"] or int(match[2]) < caps["free_gpu_min_mib"] or match[3] != PROFILE["gpu"]["driver"]:
                raise RuntimeError(f"GPU identity or headroom changed: {match}")
        write(self.directory/"headroom.json", {"free_disk_bytes": remaining, "free_host_bytes": available})

    def build_all(self, target=None):
        args = [shutil.which("pwsh"), "-NoProfile", "-File", REPO/"integrations/real_gpu/build.ps1",
                "-Target", self.config["mode"], "-Jobs", self.config["jobs"], "-Python", sys.executable,
                "-BuildDir", self.build, "-BackendSource", REPO, "-SsdAcceptanceRoot", self.ssd]
        if self.config["mode"] == "cuda":
            args += ["-CudaRoot", self.cuda, "-CudaArchitectures", PROFILE["gpu"]["cuda_arch"],
                     "-PtxArchitecture", PROFILE["gpu"]["ptx_arch"]]
        if target:
            args += ["-BuildTarget",target]
        self.call("build", args, 1200)
        configuration = self.directory / "configuration"
        configuration.mkdir()
        for name in ("build.ninja", "CMakeCache.txt"):
            shutil.copyfile(self.build / name, configuration / name)
        products = {str(p.relative_to(self.build)): sha(p) for p in self.build.rglob("*")
                    if p.is_file() and (p.suffix.lower() in (".exe", ".lib", ".dll") or p.name in ("build.ninja","CMakeCache.txt"))}
        write(self.directory/"products.json", products)

    def ctest(self, extra, required_file=None):
        base = [TOOLCHAIN/"CMake/bin/ctest.exe", "--test-dir", self.build, "-C", "Release"]
        discovery = json.loads(self.call("discover", base+["--show-only=json-v1"], 120).read_bytes())["tests"]
        expected = self.config["expected"] + extra
        if required_file:
            expected = required_file.read_text(encoding="ascii").splitlines()
            write(self.directory/"selection.json", {"path":str(required_file.resolve()),
                  "sha256":sha(required_file),"selected":len(expected)})
        known = [t["name"] for t in discovery]
        missing = set(expected) - set(known)
        if not expected or missing or len(set(known)) != len(known) or len(set(expected)) != len(expected):
            raise ValueError(f"missing or duplicate required names: {sorted(missing)}")
        with (self.directory/"required.txt").open("x", encoding="ascii") as f:
            f.write("\n".join(expected)+"\n")
        xml = self.directory/"results.xml"
        self.call("ctest", base + ["--tests-from-file", self.directory/"required.txt", "--no-tests=error",
            "--parallel", "1", "--timeout", "120", "--output-on-failure", "--output-junit", xml], 1200)
        tests = ET.parse(xml).findall(".//testcase")
        if Counter(t.get("name") for t in tests) != Counter(expected):
            raise ValueError("CTest executed names differ from freeze")
        for t in tests:
            if t.get("status") != "run" or any(t.find(k) is not None for k in ("failure", "error", "skipped")):
                raise ValueError("unsuccessful required case: " + str(t.attrib))
        write(self.directory/"verified.json", {"executed": len(tests), "failed": 0, "skipped": 0,
                                              "junit_sha256": sha(xml), "discovery_count": len(known)})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["freeze","build","ctest"])
    parser.add_argument("stage_root", type=Path)
    parser.add_argument("--mode", choices=["cpu","cuda"], default="cuda")
    parser.add_argument("--extra", action="append", default=[])
    parser.add_argument("--id")
    parser.add_argument("--target",help="Named supplemental target in the same bound build tree.")
    parser.add_argument("--required-file",type=Path,
                        help="Run the names in a previously frozen scope for a targeted repair.")
    args = parser.parse_args()
    root = args.stage_root.resolve()
    if args.action == "freeze":
        root.mkdir(parents=True, exist_ok=True)
        ssd = root/"ssd"
        ssd.mkdir()
        with (REPO/"validation/cases.tsv").open(encoding="utf-8") as stream:
            required = [r["case"] for r in csv.DictReader(stream, delimiter="\t")
                        if args.mode == "cuda" or r["suite"] in ("cpu-ssd","frontend-cpu","frontend-physical","ptx17")]
        write(root/"profile.json", dict(mode=args.mode, cuda=PROFILE["gpu"]["toolkit"], build=str(root/"build"),
            ssd=str(ssd), expected=sorted(required+args.extra), jobs=3, command_log_bytes=64*1024**2,
            free_disk_min=8*1024**3, free_host_min=2*1024**3, free_gpu_min_mib=1024,
            suite_source=sha(REPO/"validation/cases.tsv"), inherited="R0 signed device, suite and resource policy"))
        return
    if not args.id or Path(args.id).name != args.id:
        parser.error("specify an unused run identifier")
    run = Run(root, args.id)
    run.admit()
    if args.action == "build":
        run.build_all(args.target)
    else:
        run.ctest(args.extra,args.required_file)


if __name__ == "__main__":
    main()
