"""Build and run the CPU, RAM and SSD portability checks on Windows or Linux."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET


ROOT = Path(__file__).resolve().parents[1]
FILTER = r"^(host_cli_normal|ram_store_.*|data_lifecycle_.*)$"
TARGETS = [
    "hbf_eventlab_cli", "hbf_ram_r2_resources", "hbf_ram_r3_cancel",
    "hbf_eventlab_data_lifecycle_tests", "hbf_eventlab_ssd_tests", "hbf_eventlab_write_tests",
    "hbf_eventlab_read_data_tests", "hbf_eventlab_recovery_data_tests", "hbf_eventlab_stress_tests",
]
# Require representatives of each path, then run every test matched by FILTER.
REQUIRED = {
    "host_cli_normal", "ram_store_sparse", "ram_store_bytes", "ram_store_quotas", "ram_store_cycles",
    "ram_store_cancel", "data_lifecycle_ram_ssd_cancel", "data_lifecycle_payload_capture",
    "data_lifecycle_ssd_round_trip", "data_lifecycle_ssd_alignment_short_io", "data_lifecycle_ssd_file_contract",
    "data_lifecycle_write_admission_trace", "data_lifecycle_sense_cache_origin",
    "data_lifecycle_parent_read_aggregate", "data_lifecycle_backend_error_completion",
    "data_lifecycle_bounded_pressure",
}


def planned_tests(path):
    plan = json.loads(path.read_bytes())
    names = [test["name"] for test in plan["tests"]]
    missing = REQUIRED.difference(names)
    if missing:
        raise ValueError("missing from CTest plan: " + ", ".join(sorted(missing)))
    if len(set(names)) != len(names) or any(not re.fullmatch(FILTER, name) for name in names):
        raise ValueError("duplicate or out-of-scope name in CTest plan")
    return names


def passed_tests(path, planned):
    suite = ET.parse(path).getroot()
    cases = suite.findall("testcase")
    names = [case.get("name", "") for case in cases]
    if suite.tag != "testsuite" or int(suite.get("tests", "-1")) != len(cases) or sorted(names) != sorted(planned):
        raise ValueError("CTest plan and JUnit test names/count disagree")
    bad = [case.get("name") for case in cases if case.get("status") != "run"
           or any(case.find(tag) is not None for tag in ("failure", "error", "skipped"))]
    if bad or any(int(suite.get(key, "0")) != 0 for key in ("failures", "errors", "skipped", "disabled")):
        raise ValueError("incomplete or failing JUnit suite: " + ", ".join(bad))
    return names


def main():
    system = platform.system()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ssd-root", required=True, type=Path, help="existing directory on the experiment SSD")
    parser.add_argument("--jobs", type=int, default=4, help="parallel build jobs (default: 4)")
    parser.add_argument("--build-dir", type=Path, default=ROOT/"build"/("port-" + system.lower()))
    args = parser.parse_args()
    if system not in ("Windows", "Linux") or args.jobs < 1 or not args.ssd_root.is_dir():
        parser.error("requires Windows or Linux, positive --jobs, and an existing --ssd-root directory")
    build = args.build_dir.resolve()
    ssd = args.ssd_root.resolve()
    parent = ROOT/"out"/"port"
    parent.mkdir(parents=True, exist_ok=True)
    started = datetime.now(timezone.utc)
    prefix = started.strftime("%Y%m%dT%H%M%SZ-") + system.lower() + "-"
    output = Path(tempfile.mkdtemp(prefix=prefix, dir=parent))
    print(f"evidence={output}", flush=True)
    record = dict(status="running", started_utc=started.isoformat(), platform=platform.platform(),
                  python=sys.version, repository=str(ROOT),
                  build=str(build), ssd_root=str(ssd), build_jobs=args.jobs, commands=[])

    def save():
        (output/"run.json").write_text(json.dumps(record, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    def run(label, argv, stdout_file=None):
        stdout = output/(stdout_file or label + ".log")
        stderr = output/(label + ".stderr.log")
        command = dict(argv=[str(arg) for arg in argv], stdout=stdout.name, stderr=stderr.name)
        record["commands"].append(command)
        save()
        print(label, flush=True)
        with stdout.open("wb") as out, stderr.open("wb") as err:
            result = subprocess.run(command["argv"], cwd=ROOT, stdout=out, stderr=err)
        command["exit_code"] = result.returncode
        save()
        if result.returncode != 0:
            raise RuntimeError(f"{label} exited {result.returncode}. See {stdout} and {stderr}")
        return stdout

    try:
        record["git_head"] = run("git-head", ["git", "rev-parse", "HEAD"]).read_text().strip()
        status = run("git-status", ["git", "status", "--porcelain=v1", "--untracked-files=all"])
        record["git_dirty"] = bool(status.stat().st_size)
        if system == "Windows":
            run("volume", ["powershell.exe", "-NoProfile", "-NonInteractive", "-File",
                           ROOT/"acceptance/ssd_volume.ps1", "-Directory", ssd], "volume.json")
            generator = ["-G", "Visual Studio 17 2022", "-A", "x64"]
        else:
            run("findmnt", ["findmnt", "--json", "--target", ssd, "--output",
                            "TARGET,SOURCE,MAJ:MIN,FSTYPE,OPTIONS"], "findmnt.json")
            run("lsblk", ["lsblk", "--json", "--bytes", "--output",
                          "NAME,PATH,TYPE,PKNAME,MAJ:MIN,MODEL,ROTA,LOG-SEC,PHY-SEC,MOUNTPOINTS"], "lsblk.json")
            generator = ["-G", "Unix Makefiles", "-DCMAKE_BUILD_TYPE=Release"]

        cmake = shutil.which("cmake")
        if not cmake and system == "Windows":
            vswhere = Path(os.environ["ProgramFiles(x86)"])/"Microsoft Visual Studio/Installer/vswhere.exe"
            found = run("locate-cmake", [vswhere, "-utf8", "-latest", "-version", "[17.0,18.0)",
                        "-products", "*", "-find",
                        r"Common7\IDE\CommonExtensions\Microsoft\CMake\CMake\bin\cmake.exe"])
            cmake = found.read_text(encoding="utf-8-sig").strip()
        if not cmake:
            raise ValueError("cmake executable not found")
        ctest = Path(cmake).with_name("ctest.exe" if system == "Windows" else "ctest")
        if not ctest.is_file():
            ctest = shutil.which("ctest") or "ctest"
        run("cmake-version", [cmake, "--version"])
        run("ctest-version", [ctest, "--version"])
        samples = ssd/output.name
        samples.mkdir()
        record["ssd_run"] = str(samples)
        run("configure", [cmake, "-S", ROOT, "-B", build, *generator, "-DBUILD_TESTING=ON",
                          f"-DPython3_EXECUTABLE={sys.executable}", f"-DHBF_EVENTLAB_SSD_ACCEPTANCE_ROOT={samples}"])
        shutil.copyfile(build/"CMakeCache.txt", output/"CMakeCache.txt")
        run("build", [cmake, "--build", build, "--config", "Release", "--parallel", args.jobs, "--target", *TARGETS])
        selection = [ctest, "--test-dir", build, "-C", "Release", "-R", FILTER, "--no-tests=error"]
        plan = run("plan", [*selection, "--show-only=json-v1"], "ctest-plan.json")
        record["planned"] = planned_tests(plan)
        junit = output/"junit.xml"
        run("ctest", [*selection, "--parallel", 1, "--verbose", "--output-on-failure", "--output-junit", junit])
        record["passed"] = passed_tests(junit, record["planned"])
        record["status"] = "passed"
        print(f"{len(record['passed'])} tests passed", flush=True)
        return 0
    except (OSError, ValueError, KeyError, RuntimeError, ET.ParseError) as error:
        record.update(status="failed", error=str(error))
        print(f"{error}\nevidence={output}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        record.update(status="interrupted")
        print(f"interrupted. evidence={output}", file=sys.stderr)
        return 130
    finally:
        record["ended_utc"] = datetime.now(timezone.utc).isoformat()
        save()


if __name__ == "__main__":
    sys.exit(main())
