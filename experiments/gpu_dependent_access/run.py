"""Run paired physical SSD/CUDA samples. Every sample gets a new physical file."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import struct
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.io import digest, write_json


CHAINS = (1, 4, 16)
STEPS = 8
DELAY_US = 2000
RECORD_BYTES = 64
SEED = b"EventLab-G7-dependent-access-20261123/"


def fixture_bytes():
    """16 disjoint 32-node cycles, each scattered over the same eight pages."""
    count = 512
    image = bytearray(count * RECORD_BYTES)
    for chain in range(16):
        remaining = range(chain + 16, count, 16)
        cycle = [chain, *sorted(remaining, key=lambda i: hashlib.sha256(
            SEED + b"order/" + str(i).encode("ascii")).digest())]
        for index, successor in zip(cycle, cycle[1:] + cycle[:1]):
            offset = index * RECORD_BYTES
            image[offset:offset + RECORD_BYTES] = hashlib.shake_256(
                SEED + b"record/" + str(index).encode("ascii")).digest(RECORD_BYTES)
            struct.pack_into("<I", image, offset, successor)
    alternate = bytearray(image)
    first_next, = struct.unpack_from("<I", image, 0)
    second_next, = struct.unpack_from("<I", image, first_next * RECORD_BYTES)
    struct.pack_into("<I", alternate, 0, second_next)
    return image, alternate


def run_sample(exe, root, name, image, chains, delay):
    directory = root / name
    directory.parent.mkdir(parents=True, exist_ok=True)
    log = root / "commands" / (directory.name + ".log")
    if directory.exists() or log.exists():
        raise FileExistsError(f"sample already exists: {name}")
    argv = [str(exe), str(image), str(directory), str(chains), str(STEPS), str(delay)]
    print(f"{name}: {chains} chains, {delay} us", flush=True)
    start = time.monotonic_ns()
    with log.open("xb") as stream:
        result = subprocess.run(argv, stdout=stream, stderr=subprocess.STDOUT)
    record = dict(sample=name, cwd=str(Path.cwd()), argv=argv, exit_code=result.returncode,
                  log=log.relative_to(root).as_posix(), process_wall_ns=time.monotonic_ns()-start)
    with (root / "commands.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(record) + "\n")
    if result.returncode:
        raise RuntimeError(f"{name} exit {result.returncode}: {log}")


def replay_samples(exe, root):
    """Keep all diagnostics, even when one input diverges."""
    out = root / "replay"
    out.mkdir()
    cases = [*sorted((root / "runs").iterdir()), root / "control" / "alternate"]
    records = []
    matched = adjusted = count = 0
    for sample in cases:
        detail = out / (sample.name + ".tsv")
        argv = [str(exe), str(sample), str(detail)]
        proc = subprocess.run(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        records.append(dict(argv=argv, exit_code=proc.returncode, output=proc.stdout))
        if detail.exists():
            with detail.open(encoding="utf-8", newline="") as stream:
                for row in csv.DictReader(stream, delimiter="\t"):
                    count += 1
                    matched += int(row["match"])
                    adjusted += row["arrival_ps"] != row["admitted_ps"]
    write_json(out / "commands.json", records)
    passed = sum(r["exit_code"] == 0 for r in records)
    summary = dict(samples=len(cases), successful_runs=passed, requests=count, matches=matched,
                   arrival_adjustments=adjusted, replay_exe_sha256=digest(exe))
    write_json(out / "summary.json", summary)
    print(json.dumps(summary))
    if passed != len(cases):
        raise RuntimeError(f"replay differences in {out}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--exe", type=Path, required=True)
    parser.add_argument("--root", type=Path, required=True, help="results directory on the physical SSD")
    parser.add_argument("--first-repeat", type=int, default=1)
    parser.add_argument("--last-repeat", type=int, default=3)
    parser.add_argument("--replay", action="store_true", help="replay saved model inputs using the CPU executable")
    args = parser.parse_args()
    if not 1 <= args.first_repeat <= args.last_repeat:
        parser.error("expected 1 <= first-repeat <= last-repeat")
    root = args.root.resolve()
    exe = args.exe.resolve(strict=True)
    if args.replay:
        replay_samples(exe, root)
        return
    root.mkdir(parents=True, exist_ok=True)
    (root / "commands").mkdir(exist_ok=True)
    for filename, image in zip(("records.bin", "alternate.bin"), fixture_bytes()):
        path = root / filename
        if not path.exists():
            with path.open("xb") as stream:
                stream.write(image)
        if path.read_bytes() != image:
            raise ValueError(f"input differs from fixed experiment: {path}")
    settings = dict(chain_counts=list(CHAINS), steps=STEPS, delays_us=[0, DELAY_US], records=512,
                    record_bytes=RECORD_BYTES, input_sha256=digest(root / "records.bin"),
                    alternate_sha256=digest(root / "alternate.bin"), exe_sha256=digest(exe),
                    pilot_repeats=3, variability_rule="Extend to 7 paired repeats if any pilot cell's "
                    "(max-min)/median host workload time exceeds 20 percent. Report dispersion.")
    design = root / "design.json"
    if not design.exists():
        write_json(design, settings)
    if json.loads(design.read_bytes()) != settings:
        raise ValueError("executable or fixed settings changed; use a fresh output directory")
    if args.first_repeat == 1:
        run_sample(exe, root, "control/alternate", root / "alternate.bin", 1, 0)
    for rep in range(args.first_repeat, args.last_repeat + 1):
        rotation = (rep-1) % len(CHAINS)
        for index, chains in enumerate(CHAINS[rotation:] + CHAINS[:rotation]):
            delays = (0, DELAY_US) if (rep+index) % 2 else (DELAY_US, 0)
            for delay in delays:
                run_sample(exe, root, f"runs/r{rep:02}-c{chains:02}-d{delay:04}",
                           root / "records.bin", chains, delay)


if __name__ == "__main__":
    main()
