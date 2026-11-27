"""Restore a published science attachment to a new directory and verify its original observations."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import zipfile


ROOT = Path(__file__).resolve().parents[1]
PACKAGES = {
    "4e6f2b9eabbce33f390d1bfb7fe1aa1f814aa5beba5af3b9984037dc270c31d3": "waits",
    "b81b5bccbfb57697487bbbc58efcca45ef009e51ddfcd8bb6eeb6b39d3e1200f": "ram",
}


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def restore(archive, output):
    checksum = digest(archive)
    if checksum not in PACKAGES:
        raise ValueError("archive SHA-256 differs from both published payloads")
    output.mkdir(parents=True, exist_ok=False)
    with zipfile.ZipFile(archive) as source:
        inventory = json.loads(source.read("SCIENCE-MANIFEST.json"))
        names = [row["path"] for row in inventory]
        if len(set(names)) != len(names) or sorted(source.namelist()) != sorted(names + ["SCIENCE-MANIFEST.json"]):
            raise ValueError("archive member inventory differs")
        for row in inventory:
            path = (output / row["path"]).resolve()
            path.relative_to(output)
            source.extract(row["path"], output)
            if path.stat().st_size != row["bytes"] or digest(path) != row["sha256"]:
                raise ValueError("restored payload differs: " + row["path"])
        source.extract("SCIENCE-MANIFEST.json", output)
    return PACKAGES[checksum], len(inventory)


def historical(root):
    fixture = root / "r0/fixture-007"
    subprocess.run([sys.executable, "-B", str(ROOT / "validation/ram-r0/fixtures/verify.py"), str(fixture)], check=True)
    sys.path.insert(0, str(ROOT / "experiments/ram_gpu"))
    from verify import chain, model
    traced = 0
    for stage in ("r5", "r7"):
        for backend in ("host-ram", "physical-ssd"):
            for image, chains in (("base", 1), ("base", 16), ("alternate", 1)):
                name = f"{backend}-chain-{image}-{chains}"
                raw = root / stage / "ssd/matrix-001" / name
                second_address = chain(raw, fixture, image, chains, None)
                if second_address != (10240 if image == "alternate" else 5120):
                    raise ValueError("counterfactual address differs")
                model(raw, root / stage / "replay-001" / name, chains * 8)
                traced += chains * 8
    sys.path.insert(0, str(ROOT / "experiments/ram_ssd_dependent_waits"))
    from analyze import process
    profile = 0
    for medium in ("ram", "ssd"):
        for rep in (1, 2, 3):
            case = root / "r6/ssd/chain-001" / f"{medium}-W-CHAIN-{rep}"
            result, parents, actions, _ = process(case, fixture / "F-CHAIN/base.bin", medium, 16, False)
            if len(parents) != 128 or len(actions) != result["physical_action_count"]:
                raise ValueError("incomplete historical profile")
            profile += len(parents)
    return {"R5_R7_actual_steps_and_model_replay": traced, "R6_profile_requests": profile}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("new_directory", type=Path)
    args = parser.parse_args()
    output = args.new_directory.resolve()
    package, files = restore(args.archive, output)
    if package == "ram":
        checks = historical(output)
    else:
        tool = ROOT / "experiments/ram_ssd_dependent_waits/recompute.py"
        subprocess.run([sys.executable, "-B", str(tool), str(output / "raw"), str(output / "recomputed")], check=True)
        result = json.loads((output / "recomputed/verification.json").read_bytes())
        checks = {"formal_processes": result["processes"], "identical_tables": len(result["compared_tables"])}
    print(json.dumps({"status": "VERIFIED", "archive": package, "original_files": files, **checks}))


if __name__ == "__main__":
    main()
