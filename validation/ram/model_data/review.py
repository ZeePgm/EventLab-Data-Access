"""Archive one positive recomputation and the four required negative oracle controls."""
import argparse
from pathlib import Path
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent/"r1"))
from semantic_run import digest, save


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    run = args.run.resolve(strict=True)
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    tests = {"positive": (0,"matched "), "borrowed-caller": (1,"v17 read 3 cold byte mismatch"),
             "stale-version": (1,"v18 read 103 cold byte mismatch"), "swapped-parent": (1,"read 5 cross byte mismatch"),
             "stale-cache": (1,"physical source extent 21/0")}
    save(output/"freeze.json",dict(run=str(run), candidate=digest(run/"freeze.json"), oracle=digest(HERE/"check.py"),
         control_runner=digest(Path(__file__)), tests=tests, timeout_s=30))
    for name, (exit_code, phrase) in tests.items():
        argv = [sys.executable,"-B",str(HERE/"check.py"),str(run),"--out",str(output/(name+".json"))]
        if name != "positive":
            argv += ["--inject", name]
        begin = time.monotonic_ns()
        with (output/(name+".log")).open("xb") as stream:
            child = subprocess.Popen(argv,stdout=stream,stderr=subprocess.STDOUT)
            timed_out = False
            try:
                child.wait(timeout=30)
            except subprocess.TimeoutExpired:
                timed_out = True
                child.kill()
                child.wait(timeout=30)
        log = output/(name+".log")
        accepted = child.returncode == exit_code and phrase in log.read_text(encoding="utf-8") and not timed_out
        save(output/(name+".command.json"),dict(argv=argv, cwd=str(Path.cwd()), pid=child.pid, timeout_s=30,
             timed_out=timed_out, host_elapsed_ns=time.monotonic_ns()-begin, exit_code=child.returncode,
             expected_exit=exit_code, required_text=phrase, log_sha256=digest(log), checked=accepted))
        if not accepted:
            raise RuntimeError(f"control {name} exited {child.returncode}: {log.read_text()}")
        print(f"{name}: {child.returncode} {log.read_text().strip()}")


if __name__ == "__main__":
    main()
