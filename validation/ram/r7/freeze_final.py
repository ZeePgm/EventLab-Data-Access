"""Bind the final machine, device, original fixture recipe and clean-build scope to source A."""
import json
import platform
from pathlib import Path
import subprocess
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from regression import REPO, PROFILE, Run, sha, write


def main(stage,source):
    run=Run(stage,"admit-001")
    if (run.build.exists() or subprocess.check_output(["git","rev-parse","HEAD"],cwd=REPO,text=True).strip()!=source):
        raise ValueError("final build must start from A in an unused directory")
    run.admit()
    command="Get-CimInstance Win32_Processor | Select-Object Name,NumberOfLogicalProcessors,AddressWidth | ConvertTo-Json -Compress"
    raw=run.call("processor",["powershell.exe","-NoProfile","-Command",command],30)
    cpu=json.loads(raw.read_text(encoding="utf-8-sig"))
    if (cpu["Name"].strip()!=PROFILE["cpu"]["processor"] or cpu["NumberOfLogicalProcessors"]!=PROFILE["cpu"]["logical_processors"]
         or cpu["AddressWidth"]!=64):
        raise ValueError("different CPU")
    fixture=stage/"fixtures"
    recipe=REPO/"validation/ram-r0/fixtures"
    run.call("fixtures",[sys.executable,"-B",recipe/"generate.py",fixture],30)
    items=json.loads((recipe/"manifest.json").read_bytes())
    for r in items:
        if sha(fixture/r["path"])!=r["sha256"] or (fixture/r["path"]).stat().st_size!=r["size"]:
            raise ValueError("fixture payload drift: "+r["path"])
    device=json.loads((stage.parent/"r5/device-profile.json").read_bytes())
    if device["gpu"]!=PROFILE["gpu"]["uuid"] or device["cuda"]!=PROFILE["gpu"]["toolkit"]:
        raise ValueError("GPU client profile mismatch")
    device.update(scope="R7 final release, fresh GPU processes",fixture_raw=str(fixture))
    write(stage/"device-profile.json",device)
    def git(*args):
        return subprocess.check_output(["git",*args],cwd=REPO,text=True,encoding="utf-8").strip()
    heritage=[]
    for n in range(7):
        report="validation/ram-r0/acceptance.json" if n==0 else f"validation/ram/r{n}/acceptance.json"
        accepted=json.loads(git("show",source+":"+report))
        prior=accepted["source"]
        heritage.append(dict(stage=n,measured_candidate=prior,report=report,
            signed_report_sha256=sha(REPO/report),status=accepted["stage_status"],
            applicable_product_differences=git("diff","--name-only",prior,source,"--","CMakeLists.txt",
                "cmake","include","src","tests","integrations","experiments").splitlines()))
    write(stage/"inheritance.json",dict(source=source,tree=git("rev-parse",source+"^{tree}"),
        stages=heritage,final_suites="Every frozen name plus four RAM registrations on source A.",
        science="Old original runs retain their candidate identity. R7 independently re-reads them and repeats the final applicable hardware scope.",
        scope="Repository-local core, CPU data path, physical SSD and existing CUDA frontend. External repository revisions are provenance only."))
    write(stage/"hardware-input.json",dict(source=source,host_os=platform.platform(),cpu=cpu,
          hardware_admission="runs/admit-001",required="profile.json",fixture_manifest_sha256=sha(fixture/"manifest.json"),
          gpu_matrix="ssd/matrix-001",gpu_replay="replay-001",gpu_medium_fault="ssd/partial-001",
          gpu_fault_replay="partial-replay-001",bounds=device,
          impacted=["769 frozen legacy names","four RAM registrations","both actual in-flight holds",
                    "18 real GPU runs and one in-RAM-copy terminal failure, each with its own replay"],
          build="build",fresh_build_directory_absent=True,completion="PID wait and actual exit; JUnit name, skip and failure checks"))


if __name__=="__main__":
    main(Path(sys.argv[1]).resolve(strict=True),sys.argv[2])
