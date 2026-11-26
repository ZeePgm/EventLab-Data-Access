"""Verify the frozen fixture files. All injections affect local copies only."""
import argparse
import csv
import hashlib
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent


def require(condition, message):
    if not condition:
        raise ValueError(message)


def compare_bytes(observed, expected, name):
    require(len(observed) == len(expected), f"{name}: size {len(observed)} != {len(expected)}")
    for offset, (actual, wanted) in enumerate(zip(observed, expected)):
        require(actual == wanted, f"{name}: byte {offset}, got 0x{actual:02x}, expected 0x{wanted:02x}")


def rows(path):
    with path.open(encoding="utf-8", newline="") as stream:
        return [tuple(int(n) for n in row) for row in list(csv.reader(stream, delimiter="\t"))[1:]]


def check_bytes(root, design, inject):
    images = {}
    sectors = set()
    for obj in (1, 2):
        for version in (17, 18):
            name = f"object-{obj}-v{version}.bin"
            data = (root / name).read_bytes()
            require(len(data) == 8192, name)
            images[obj, version] = data
            for sector in range(128):
                page, slot = divmod(sector, 64)
                key = bytes([obj, version]) + page.to_bytes(2, "little") + (slot*64).to_bytes(4, "little")
                digest = hashlib.shake_256(b"EventLab-R0.1/bytes/" + key).digest(56)
                result = data[64*sector:64*sector+64]
                compare_bytes(result, key + digest, f"{name}/page{page}/slot{slot}")
                sectors.add(result)
    require(len(sectors) == 512, "F-BYTES duplicate sector")
    span = dict(design["span"])
    if inject == "oracle-input":
        span["object"] = 2
    actual = bytearray((root / "span.expected.bin").read_bytes())
    if inject == "byte":
        actual[17] ^= 1
    image = images[span["object"], span["version"]]
    compare_bytes(actual, image[span["start"]:span["start"] + span["bytes"]], "F-BYTES/cross-page")


def check_gpu(root, inject):
    for which in ("A", "B"):
        data = (root / (which + ".bin")).read_bytes()
        if inject == "fallback" and which == "B":
            data = (root / "A.bin").read_bytes()
        expected = rows(root / (which + ".expected.tsv"))
        require(len(data) == 4096 and len(expected) == 1024, "F-GPU input/expected sizes")
        for parent in range(8):
            for lane in range(32):
                for word in range(4):
                    index = 128*parent + 4*lane + word
                    pos = 4*index
                    value = int.from_bytes(data[pos:pos+4], "little")
                    fixed = (4096 + index) if which == "A" else (73728 + 17*index)
                    require(value == fixed, f"F-GPU/{which} parent {parent} lane {lane} word {word}: {value} != {fixed}")
                    answer = (value ^ 0x9e3779b9) + lane
                    require(expected[index] == (parent, lane, pos, value, answer % 2**32),
                            f"F-GPU/{which} parent {parent} lane {lane} word {word} result")


def check_chains(root, inject):
    base = (root / "base.bin").read_bytes()
    alt = (root / "alternate.bin").read_bytes()
    require(len(base) == len(alt) == 32768 and base[4:] == alt[4:], "alternate changes another field")
    for which, count in (("base", 1), ("base", 16), ("alternate", 1)):
        data = bytearray(base if which == "base" else alt)
        if which == "base" and inject == "next":
            data[0] ^= 1
        expected = rows(root / f"{which}-{count}.expected.tsv")
        require(len(expected) == count * 8, "F-CHAIN step count")
        for chain in range(count):
            acc = 2166136261 ^ chain
            index = chain
            for step in range(8):
                address = index * 64
                next_index = int.from_bytes(data[address:address + 4], "little")
                value = int.from_bytes(data[address + 4:address + 8], "little")
                fixed_next = (index + (160 if which == "alternate" and index == 0 else 80)) % 512
                require(next_index == fixed_next,
                        f"F-CHAIN/{which} chain {chain} step {step} next {next_index} != {fixed_next}")
                require(value == 17 + 257*index, f"F-CHAIN/{which} chain {chain} step {step} value")
                acc = ((acc ^ value) * 16777619 + next_index) % 2**32
                require(expected[chain*8+step] == (chain, step, address, index, next_index, value, acc),
                        f"F-CHAIN/{which} chain {chain} step {step} trace")
                index = next_index
    require(rows(root/"base-1.expected.tsv")[1][2] == 5120, "base second address")
    require(rows(root/"alternate-1.expected.tsv")[1][2] == 10240, "alternate second address")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("--inject", choices=["byte", "next", "oracle-input", "fallback"])
    args = parser.parse_args()
    path = args.input
    design = json.loads((HERE / "design.json").read_bytes())
    check_bytes(path / "F-BYTES", design["F-BYTES"], args.inject)
    check_gpu(path / "F-GPU", args.inject)
    check_chains(path / "F-CHAIN", args.inject)
    pinned = json.loads((HERE / "manifest.json").read_bytes())
    require(json.loads((path / "manifest.json").read_bytes()) == pinned, "altered manifest")
    names = {item.relative_to(path).as_posix() for item in path.rglob("*") if item.is_file()}
    require(names == {"manifest.json"} | {item["path"] for item in pinned}, "fixture payload set changed")
    for item in pinned:
        blob = (path / item["path"]).read_bytes()
        require(len(blob) == item["size"] and hashlib.sha256(blob).hexdigest() == item["sha256"], item["path"])
    print(f"All {len(pinned)} payloads, 512 distinct sectors, 2048 GPU word results and 144 chain steps verified.")


if __name__ == "__main__":
    try:
        main()
    except ValueError as error:
        raise SystemExit(str(error))
