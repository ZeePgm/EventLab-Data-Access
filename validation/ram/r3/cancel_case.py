"""Run the portable cancellation cases against frozen bytes and owner traces."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile

from check_cancel import FROZEN, POSITIONS, check


def run_cases(executable, backend, directory, fixtures):
    results = {}
    for position in (*POSITIONS, "medium-active"):
        raw = directory / position
        result = subprocess.run([executable, backend, position, fixtures, raw], timeout=30)
        # Windows may complete the overlapped I/O before cancellation. Its
        # event evidence still has to describe that miss, and the deterministic
        # issued-worker case above must have passed on both media.
        miss = (sys.platform == "win32" and backend == "physical-ssd" and
                position == "medium-active" and result.returncode == 77)
        if not miss:
            result.check_returncode()
        check(raw, fixtures, backend, position, miss=miss, local_file=True)
        if miss:
            print("Windows native pending event was not observed during cancellation", flush=True)
        results[position] = {path.name: path.read_bytes() for path in raw.glob("*.bin")
                             if path.name not in ("pread-destination.bin", "partial-destination.bin")}
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=Path)
    parser.add_argument("evidence_root", type=Path)
    parser.add_argument("ssd_root", type=Path, nargs="?")
    args = parser.parse_args()
    args.evidence_root.mkdir(parents=True, exist_ok=True)
    run = Path(tempfile.mkdtemp(prefix="cancel-", dir=args.evidence_root))
    print(f"evidence={run}", flush=True)
    fixtures = run / "fixtures"
    source = FROZEN / "fixtures"
    subprocess.run([sys.executable, "-B", source/"generate.py", fixtures], check=True, timeout=30)
    if json.loads((fixtures/"manifest.json").read_bytes()) != json.loads((source/"manifest.json").read_bytes()):
        raise ValueError("generated cancellation fixtures differ from frozen manifest")
    ram = run / "host-ram"
    ram.mkdir()
    expected = run_cases(args.executable, "host-ram", ram, fixtures)
    if args.ssd_root is not None:
        args.ssd_root.mkdir(parents=True, exist_ok=True)
        physical = Path(tempfile.mkdtemp(prefix="cancel-", dir=args.ssd_root))
        print(f"ssd_evidence={physical}", flush=True)
        actual = run_cases(args.executable, "physical-ssd", physical, fixtures)
        if actual != expected:
            raise ValueError("RAM and SSD cancellation results returned different payloads")


if __name__ == "__main__":
    main()
