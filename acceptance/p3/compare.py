"""Run admission tests and the sealed four-scenario comparison with the SSD port installed."""
import argparse
from pathlib import Path
import re
import subprocess
import sys

if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--scenario", choices=("write_admission_trace", "parent_read_aggregate"),
                   default="write_admission_trace")
    for name in ("tests", "ssd-root", "oracle", "observer", "cli"):
        p.add_argument("--" + name, required=True, type=Path)
    args = p.parse_args()
    result = subprocess.run([args.tests, args.scenario, args.ssd_root, args.oracle],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    sys.stdout.buffer.write(result.stdout)
    sys.stdout.buffer.flush()
    if result.returncode:
        sys.exit(result.returncode)
    file = Path(re.search(rb"^backing=(.+)$", result.stdout, re.MULTILINE).group(1).strip().decode("utf-8"))
    out = file.parent / "traces"
    verifier = Path(__file__).resolve().parents[1] / "p0/fixtures/verify.py"
    sys.exit(subprocess.call([sys.executable, "-B", verifier, "--observer", args.observer,
                              "--cli", args.cli, "--out", out]))
