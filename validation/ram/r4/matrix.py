"""Run the frozen finite workloads through separate M, R and S processes."""
import argparse
import hashlib
import json
import shutil
import subprocess
import sys
import time
from pathlib import Path


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def save(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2)
        stream.write("\n")


def execute(directory, name, argv, expected):
    log = directory / (name + ".log")
    start = time.monotonic_ns()
    args = list(map(str, argv))
    with log.open("xb") as stream:
        proc = subprocess.Popen(args, stdout=stream, stderr=subprocess.STDOUT)
        try:
            proc.wait(timeout=120)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=30)
    save(directory/(name+".json"), dict(argv=args, cwd=str(Path.cwd()), pid=proc.pid,
         elapsed_host_ns=time.monotonic_ns()-start, observed_exit=proc.returncode,
         expected_exit=expected, log_sha256=sha(log), terminal="wait returned"))
    if proc.returncode != expected or log.stat().st_size>16*1024**2:
        raise ValueError(f"{directory.name}/{name} returned {proc.returncode}, expected {expected}: {log}")


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ("repo","bin","libs","out"):
        parser.add_argument("--"+name, type=Path, required=True)
    parser.add_argument("--pilot", action="store_true")
    args=parser.parse_args()
    repo=args.repo.resolve(strict=True)
    exe=args.bin.resolve(strict=True)
    lib=args.libs.resolve(strict=True)
    out=args.out.resolve()
    out.mkdir(parents=True)
    if shutil.disk_usage(out).free < 8*1024**3:
        raise RuntimeError("insufficient disk headroom")
    fixture=out/"fixtures"
    frozen=repo/"validation/ram-r0/fixtures"
    execute(out,"generate",[sys.executable,"-B",frozen/"generate.py",fixture],0)
    inputs=json.loads((frozen/"manifest.json").read_bytes())
    for record in inputs:
        if sha(fixture/record["path"])!=record["sha256"]:
            raise ValueError("fixture differs: "+record["path"])
    model=fixture/"F-MODEL"
    defs=json.loads((model/"definition.json").read_bytes())["cases"]
    bindings={str(p):sha(p) for p in [exe/"ram_model.exe",exe/"ram_data.exe",
            lib/"hbf_eventlab.lib",lib/"hbf_eventlab_workload_io.lib",lib/"hbf_eventlab_data.lib",
            repo/"acceptance/p0/fixtures/observer.cpp",Path(__file__),Path(__file__).with_name("data_observer.cpp")]}
    names=["M","R","S"]
    repetitions=1 if args.pilot else 2
    save(out/"protocol.json",dict(core_and_observers=bindings,fixture_sha256=sha(fixture/"manifest.json"),
         scenarios=[c["name"] for c in defs],modes=names,repetitions=repetitions,
         source=subprocess.check_output(["git","-C",repo,"rev-parse","HEAD"],text=True).strip(),
         clock_domains=["model tick = 1 ps","steady_clock host ns"],
         limits=dict(pages=[8,8,16,2,2],ram_backing=147456,snapshot=32768,jobs=8,stage=8,
                     work=8,read_parents=16,fragment_descriptors=128,write_tickets=16,generations=2),
         initialization="Fresh process, store and model each run. Workload after/at dependencies fixed before admission; consumer actions occur after model drain.",
         identity="Same core and deterministic request, attempt, operation and generation IDs. Full ordered JSON events including all identity and time fields compared. Native extent/session/job IDs remain scoped to each run."))
    execute(out,"volume",["powershell.exe","-NoProfile","-File",repo/"acceptance/ssd_volume.ps1","-Directory",out],0)
    volume=json.loads((out/"volume.log").read_text(encoding="utf-8-sig"))
    physical=json.loads((repo/"validation/ram-r0/run-profile.json").read_bytes())["physical_ssd"]
    if volume["model"]!=physical["model"] or physical["volume_guid"] not in volume["volume_guid_path"].lower():
        raise ValueError("unexpected physical volume")
    for case in defs:
        scenario=case["name"]
        config=model/"small.ini"
        workload=model/(scenario+".txt")
        for mode in names:
            for repeat in range(1,repetitions+1):
                run=out/f"{scenario}-{mode}-{repeat}"
                run.mkdir()
                expected=2 if scenario in ("pending","recovery-missing") else 0
                program=exe/("ram_model.exe" if mode=="M" else "ram_data.exe")
                call=[program,config,workload,run/"model.jsonl",run/"effective.ini"] if mode=="M" else [
                      program,{"R":"host-ram","S":"physical-ssd"}[mode],fixture,scenario,run,config]
                save(run/"input.json",dict(scenario=scenario,mode=mode,repeat=repeat,expected_exit=expected,
                     workload=workload.read_text().splitlines(),workload_sha256=sha(workload),
                     config_sha256=sha(config),overrides=case["overrides"],binary_sha256=sha(program),
                     oracle_sha256=sha(model/(scenario+".expected.json"))))
                execute(run,"observe",call+case["overrides"],expected)
                print(run.name,flush=True)


if __name__=="__main__":
    main()
