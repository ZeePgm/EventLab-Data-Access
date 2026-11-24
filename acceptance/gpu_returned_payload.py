"""Run the same frozen A/B comparison at both public CUDA entry points."""
import subprocess
import sys


if __name__ == "__main__":
    boundary, active, *arguments = sys.argv[1:]
    for executable in (boundary, active):
        print(f"cuda_entry={executable}", flush=True)
        result = subprocess.run([executable, *arguments])
        if result.returncode:
            sys.exit(result.returncode)
