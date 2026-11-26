"""Freeze actual source bytes, provenance objects and historical evidence. Read-only on inputs."""
import argparse
import csv
import hashlib
import json
import subprocess
import sys
from pathlib import Path
from xml.etree import ElementTree as ET


REPO = Path(__file__).resolve().parents[2]
WORK = REPO.parent
CANDIDATE = "ada0d24642afb6703f7097808d19401f0ca1970a"
TREE = "357878b02c3dfd2b755b39f004f41c79f8192084"
UPSTREAM = "c8f06ff2aaf056b1fb6977d936c8a1f99b988ab9"


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def record(path):
    return {"path": path.relative_to(WORK).as_posix(), "bytes": path.stat().st_size, "sha256": digest(path)}


def load(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def save(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2, ensure_ascii=False)
        stream.write("\n")


def freeze(out):
    out.mkdir(parents=True, exist_ok=False)
    commands = []

    def run(cwd, *args, success=True):
        proc = subprocess.run(args, cwd=cwd, capture_output=True, timeout=60)
        stdout = proc.stdout.decode("utf-8", "replace").strip()
        commands.append(dict(cwd=str(cwd), argv=args, exit_code=proc.returncode, stdout=stdout,
                             stderr=proc.stderr.decode("utf-8", "replace"), timeout_s=60))
        if success:
            proc.check_returncode()
        return stdout

    head = run(REPO, "git", "rev-parse", "HEAD")
    tree = run(REPO, "git", "rev-parse", "HEAD^{tree}")
    status = run(REPO, "git", "status", "--porcelain=v2", "--branch", "--untracked-files=normal")
    run(REPO, "git", "remote", "-v")
    run(REPO, "git", "worktree", "list", "--porcelain")
    entries = run(REPO, "git", "ls-tree", "-r", head)
    files = []
    drift = []
    for line in entries.splitlines():
        meta, name = line.split("\t", 1)
        _, kind, oid = meta.split()
        if kind != "blob":
            raise ValueError(f"unresolved non-blob dependency: {name}")
        data = (REPO / name).read_bytes()
        blob = hashlib.sha1(f"blob {len(data)}\0".encode() + data).hexdigest()
        files.append(dict(path=name, git_blob=oid, bytes=len(data), sha256=hashlib.sha256(data).hexdigest()))
        if blob != oid:
            drift.append(name)
    objects = {}
    for name, revision, locations in [
            ("vendored-core-upstream", UPSTREAM, [WORK / "HBF-EventLab"]),
            ("migration-snapshot", "1fd138d09267bbc281711f9c3bb8564744be0f20",
             [WORK / "EventLab-migration-backup/restore-check.git"]),
            ("frontend-original", "41b9f736164c8517c35aaafb6743a803bf656257",
             [REPO, WORK / "HBF-EventLab", WORK / "EventLab-migration-backup/GPU_RA.git"])]:
        locations_found = []
        for location in locations:
            run(location, "git", "cat-file", "-e", revision + "^{commit}", success=False)
            if commands[-1]["exit_code"] == 0:
                locations_found.append(str(location))
        objects[name] = dict(declared=revision, resolved_in=locations_found, role="historical origin only")
    run(REPO, "git", "cat-file", "-e", "0000000000000000000000000000000000000000^{commit}", success=False)
    missing_rejected = commands[-1]["exit_code"] != 0
    save(out / "source-manifest.json", dict(head=head, tree=tree, status=status, files=files, drift=drift,
        origins=objects, rules=[record(REPO/p) for p in ("README.md","validation/README.md","acceptance/ssd_volume.ps1",
        "THIRD_PARTY_NOTICES.md","docs/data-lifecycle.md","docs/gpu-and-experiment.md")],
        applicable_agents=[str(p) for p in [WORK.parent/"AGENTS.md", WORK/"AGENTS.md", *REPO.rglob("AGENTS.md")] if p.is_file()],
        plan=record(WORK/"EventLab_SSD_Access_RAM_Backend_Experiment_Plan.md"),
        source_sets={"core":"src/{runtime,host,architecture,configuration,policies,...} + include/hbf_eventlab",
        "data":"src/data + include/hbf_eventlab/data + interfaces/{model_data,data_binding}.hpp",
        "frontend_and_client":"integrations/real_gpu and experiments/gpu_dependent_access, in this Git tree"},
        missing_dependency_negative=missing_rejected))
    if (head, tree) != (CANDIDATE, TREE) or drift or not missing_rejected:
        save(out / "commands.json", commands)
        raise ValueError("source identity/bytes/negative witness failed")

    historical = WORK / "HBF-EventLab/artifacts"
    checkpoints = []
    for stage in range(8):
        path, = (historical / f"acceptance/P{stage}").glob("*/manifest.json")
        m = load(path)
        raw_types = {ext: len(list(path.parent.rglob("*" + ext))) for ext in (".xml", ".log", ".tsv", ".json")}
        checkpoints.append(dict(stage=f"P{stage}", manifest=record(path), archive_status=m.get("stage_status", m.get("status")),
                                payload_inventory=raw_types))
    published = load(REPO / "evidence/provenance.json")
    originals = []
    for name, expected in published["archive_sha256"].items():
        path = historical / name
        if path.is_file():
            actual = record(path)
            status = "MATCH" if actual["sha256"] == expected else "DRIFT"
        else:
            actual, status = None, "MISSING"
        originals.append(dict(entry=name, expected_sha256=expected, actual=actual, status=status))
    historical_verify = run(REPO, sys.executable, "evidence/verify.py")
    migration = load(REPO / "validation/migration.json")
    publication = WORK / "EventLab-publish-validation"
    cases = list(csv.DictReader((REPO/"validation/cases.tsv").read_text(encoding="utf-8-sig").splitlines(),delimiter="\t"))
    migration_results = []
    for suite, metrics in migration["suites"].items():
        path = publication / ("cpu-logs/results.xml" if suite == "cpu-ssd" else f"gpu-logs/{suite}.xml")
        junit = ET.parse(path).findall(".//testcase")
        names = [c["case"] for c in cases if c["suite"] == suite]
        migration_results.append(dict(suite=suite, receipt=record(path), sha_match=digest(path)==metrics["raw_junit_sha256"],
            names_match=sorted(names)==sorted(t.attrib["name"] for t in junit), count=len(junit),
            failed=[t.attrib["name"] for t in junit if t.find("failure") is not None or t.find("error") is not None],
            skipped=[t.attrib["name"] for t in junit if t.find("skipped") is not None]))
    joint = WORK/"experiments/v3-ssd-selected-weight-001"
    report = joint/"reports/v3-ssd-selected-weight-001/j6-committed-verification-001.json"
    seal = joint/load(report)["manifest"]
    manifest = load(seal)
    root = Path(load(joint/"data.local.json")["data_root"]).parent / manifest["storage"]["path"]
    checks = []
    for item in manifest["files"]:
        path = root/item["path"]
        ok = path.is_file() and path.stat().st_size == item["bytes"] and digest(path) == item["sha256"]
        checks.append(dict(path=item["path"], matches=ok))
    save(out / "inheritance.json", dict(checkpoints=checkpoints, original_hash_checks=originals,
        historical_verifier=historical_verify, migration_junit=migration_results,
        migration_native_commit=migration["native_build_source_commit"], joint_final_report=record(report),
        joint_final_manifest=record(seal), joint_final_manifest_matches=digest(seal)==load(report)["manifest_sha256"],
        joint_final_run_dir=str(root), joint_final_run_files=checks,
        scope="History only. Checked the final verification run payload; its references to earlier runs are historical."))
    save(out / "commands.json", commands)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("new_output_directory", type=Path)
    freeze(parser.parse_args().new_output_directory)
