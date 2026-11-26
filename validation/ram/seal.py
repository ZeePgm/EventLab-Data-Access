"""Hash the actual files of a stage, and verify a locally committed report against them."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess


REPO = Path(__file__).resolve().parents[2]


def record(root, path):
    with path.open("rb") as stream:
        checksum = hashlib.file_digest(stream, "sha256").hexdigest()
    return {"path": path.relative_to(root).as_posix(), "bytes": path.stat().st_size, "sha256": checksum}


def git(*argv):
    return subprocess.check_output(["git", *argv], cwd=REPO)


def inside(root, name):
    path = (root/name).resolve()
    path.relative_to(root)
    return path


def inventory(args):
    root = args.root.resolve(strict=True)
    manifest = args.manifest.resolve()
    if manifest.is_relative_to(root):
        raise ValueError("keep the detached manifest outside its measured directory")
    files = [record(root, path) for path in sorted(root.rglob("*")) if path.is_file()]
    if not files:
        raise ValueError("empty stage")
    source = git("rev-parse", args.source+"^{commit}").decode().strip()
    tree = git("rev-parse", source+"^{tree}").decode().strip()
    doc = {"schema": 1, "stage": args.stage, "source": source, "tree": tree, "files": files}
    manifest.parent.mkdir(parents=True, exist_ok=True)
    with manifest.open("x", encoding="utf-8") as stream:
        json.dump(doc, stream, indent=2)
        stream.write("\n")
    print(json.dumps(dict(stage=args.stage, files=len(files), manifest=record(manifest.parent, manifest))))


def verify(args):
    root = args.root.resolve(strict=True)
    manifest = args.manifest.resolve(strict=True)
    doc = json.loads(manifest.read_bytes())
    if not doc["files"] or len({r["path"] for r in doc["files"]}) != len(doc["files"]):
        raise ValueError("empty or duplicate file inventory")
    actual_paths = {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()}
    recorded_paths = {item["path"] for item in doc["files"]}
    if actual_paths != recorded_paths:
        raise ValueError(f"inventory mismatch: missing={sorted(recorded_paths-actual_paths)[:4]} extra={sorted(actual_paths-recorded_paths)[:4]}")
    if git("rev-parse", doc["source"]+"^{tree}").decode().strip() != doc["tree"]:
        raise ValueError("source/tree mismatch")
    if args.report:
        if not args.report_path:
            raise ValueError("committed report requires a repository-relative report path")
        report = json.loads(git("show", f"{args.report}:{args.report_path}"))
        if report["source"] != doc["source"] or report["manifest_sha256"] != record(manifest.parent, manifest)["sha256"]:
            raise ValueError("committed report does not bind this candidate and payload")
        git("merge-base", "--is-ancestor", doc["source"], args.report)
    for entry in doc["files"]:
        path = inside(root, entry["path"])
        if record(root, path) != entry:
            raise ValueError(f"payload mismatch: {entry['path']}")
    print(json.dumps(dict(verified_stage=doc["stage"], source=doc["source"], report=args.report,
                          files_read=len(doc["files"]), bytes_read=sum(p["bytes"] for p in doc["files"]))))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    create = commands.add_parser("inventory")
    create.add_argument("--stage", required=True)
    create.add_argument("--source", required=True)
    check = commands.add_parser("verify")
    check.add_argument("--report")
    check.add_argument("--report-path")
    for command in (create, check):
        command.add_argument("root", type=Path)
        command.add_argument("manifest", type=Path)
    options = parser.parse_args()
    (inventory if options.action == "inventory" else verify)(options)
