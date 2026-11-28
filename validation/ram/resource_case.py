"""Run one registered RAM store case with fresh fixture and evidence directories."""
from pathlib import Path
import json
import subprocess
import sys
import tempfile

from r2.check_resources import verify_case


def main():
    executable, scenario, parent = sys.argv[1:]
    parent = Path(parent)
    parent.mkdir(parents=True, exist_ok=True)
    run = Path(tempfile.mkdtemp(prefix=scenario+"-", dir=parent))
    print(f"evidence={run}", flush=True)
    fixture = Path(__file__).resolve().parents[1] / "ram-r0/fixtures"
    data = run / "fixtures"
    subprocess.run([sys.executable, "-B", fixture/"generate.py", data], check=True, timeout=30)
    if json.loads((data/"manifest.json").read_bytes()) != json.loads((fixture/"manifest.json").read_bytes()):
        raise ValueError("generated input does not match frozen R0 fixtures")
    observed = run/"observed"
    result = subprocess.run([executable, scenario, observed, data/"F-BYTES"], timeout=90)
    if result.returncode:
        return result.returncode
    verification = verify_case(observed, data/"F-BYTES", scenario)
    (run/"verification.json").write_text(json.dumps(verification, indent=2) + "\n", encoding="utf-8")
    print(f"verified {verification['checked_bytes']} bytes and {verification['ledger']['events']} ledger events")
    return 0


if __name__ == "__main__":
    sys.exit(main())
