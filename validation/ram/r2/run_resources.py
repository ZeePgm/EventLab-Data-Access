"""Bind and run the four R2 memory scenarios. Each invocation has a new run ID."""
import argparse
import json
from pathlib import Path
import shutil
import sys

import psutil

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
from regression import Run, sha, write, REPO


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("stage",type=Path)
    p.add_argument("run_id")
    p.add_argument("fixtures",type=Path,help="frozen fixture-007 root")
    p.add_argument("--preflight",action="store_true")
    args=p.parse_args()
    stage=args.stage.resolve(strict=True)
    root=stage/"resources"
    root.mkdir(exist_ok=True)
    protocol=json.loads((HERE/"resources-protocol.json").read_bytes())
    if not (root/"profile.json").exists():
        stage_profile=json.loads((stage/"profile.json").read_bytes())
        write(root/"profile.json",{k:stage_profile[k] for k in ("build","cuda","mode","ssd","free_disk_min","free_host_min")} |
              {"command_log_bytes":protocol["outer_limits"]["log_per_child_bytes"]})
    run=Run(root,args.run_id)
    fixtures=args.fixtures.resolve(strict=True)
    manifest=fixtures/"manifest.json"
    if sha(manifest)!=protocol["fixture_manifest_sha256"]:
        raise ValueError("wrong fixture revision")
    for f in json.loads(manifest.read_bytes()):
        if f["path"].startswith("F-BYTES/") and sha(fixtures/f["path"])!=f["sha256"]:
            raise ValueError("fixture changed: "+f["path"])
    if shutil.disk_usage(root).free<run.config["free_disk_min"] or psutil.virtual_memory().available<run.config["free_host_min"]:
        raise ValueError("resource guard rejected")
    exe=run.build/"eventlab/hbf_ram_r2_resources.exe"
    cases=("sparse","bytes","quotas","cycles")
    mutations={"lost-stage":("quotas","staging mismatch"),"missing-release":("cycles","unregister lost backing release"),
               "logical-as-backing":("sparse","logical range presented as materialized"),
               "unmaterialized-valid":("sparse","unperformed write published valid bytes"),
               "shared-twice":("sparse","shared backing double counted"),
               "extra-result":("cycles","result overcommit/partial admission"),
               "over-budget":("sparse","cap refusal changed allocations"),
               "wrong-offset":("bytes","physical action offset or length mismatch"),
               "missing-sector":("bytes","observed byte mismatch at")}
    write(run.directory/"binding.json",dict(preflight=args.preflight, executable=str(exe), binary_sha256=sha(exe),
          fixture_manifest=sha(manifest), fixture_root=str(fixtures),protocol_sha256=sha(HERE/"resources-protocol.json"),
          sources={name:sha(HERE/name) for name in ("resources.cpp","run_resources.py","check_resources.py")},
          caps=run.config,cases=cases,borrowed_trial="borrowed caller changed captured bytes",negative=mutations,
          terminal="bounded child wait, retain every exit"))
    errors=[]
    for case in cases:
        try:
            run.call("case-"+case,[exe,case,run.directory/case,fixtures/"F-BYTES"],120)
        except RuntimeError as error:
            errors.append(str(error))
    if not args.preflight:
        try:
            run.call("case-borrowed",[exe,"borrowed",run.directory/"borrowed",fixtures/"F-BYTES"],120)
            log=run.call("reject-borrowed",[sys.executable,"-B",HERE/"check_resources.py",run.directory,
                        fixtures/"F-BYTES","borrowed"],30,expected=(1,))
            if log.read_text().splitlines()[-1]!="ValueError: borrowed caller changed captured bytes":
                raise RuntimeError("borrowed input returned an unexpected diagnostic")
        except RuntimeError as error:
            errors.append(str(error))
        for case in cases:
            try:
                run.call("verify-"+case,[sys.executable,"-B",HERE/"check_resources.py",run.directory,fixtures/"F-BYTES",case],30)
            except RuntimeError as error:
                errors.append(str(error))
        for mutation,(case,reason) in mutations.items():
            try:
                log=run.call("reject-"+mutation,[sys.executable,"-B",HERE/"check_resources.py",run.directory,
                            fixtures/"F-BYTES",case,"--mutate",mutation],30,expected=(1,))
                last=log.read_text().splitlines()[-1]
                if not last.startswith("ValueError: "+reason):
                    raise RuntimeError(f"wrong rejection for {mutation}: {last}")
            except RuntimeError as error:
                errors.append(str(error))
    write(run.directory/"outcomes.json",dict(failures=errors,executed=cases))
    if errors:
        raise RuntimeError(" | ".join(errors))


if __name__=="__main__":
    main()
