"""Run one registered RAM store case with fresh fixture and evidence directories."""
from pathlib import Path
import json
import subprocess
import sys
import tempfile


def main():
    executable, scenario, parent = sys.argv[1:]
    parent = Path(parent)
    parent.mkdir(parents=True, exist_ok=True)
    run = Path(tempfile.mkdtemp(prefix=scenario+"-", dir=parent))
    fixture = Path(__file__).resolve().parents[1] / "ram-r0/fixtures"
    data = run / "fixtures"
    subprocess.run([sys.executable, "-B", fixture/"generate.py", data], check=True, timeout=30)
    if json.loads((data/"manifest.json").read_bytes()) != json.loads((fixture/"manifest.json").read_bytes()):
        raise ValueError("generated input does not match frozen R0 fixtures")
    result = subprocess.run([executable, scenario, run/"observed", data/"F-BYTES"], timeout=90)
    print(f"evidence={run}", flush=True)
    return result.returncode


if __name__ == "__main__":
    sys.exit(main())
