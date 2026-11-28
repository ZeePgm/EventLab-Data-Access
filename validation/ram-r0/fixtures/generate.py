"""Materialize the R0 fixture inputs and independent CPU expectations in a new directory."""
import argparse
import csv
import hashlib
import json
import struct
from pathlib import Path


HERE = Path(__file__).resolve().parent


def put_json(path, obj):
    path.write_bytes((json.dumps(obj, indent=2, ensure_ascii=False) + "\n").encode())


def table(path, header, rows):
    with path.open("x", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream, delimiter="\t", lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


def byte_images(out, settings):
    for obj in settings["objects"]:
        for version in settings["versions"]:
            blob = bytearray()
            for page in range(settings["pages_per_object"]):
                for offset in range(0, settings["page_bytes"], settings["sector_bytes"]):
                    header = struct.pack("<BBHI", obj, version, page, offset)
                    shake = hashlib.shake_256(settings["seed_ascii"].encode("ascii") + header)
                    blob.extend(header + shake.digest(settings["sector_bytes"] - len(header)))
            (out / f"object-{obj}-v{version}.bin").write_bytes(blob)
    span = settings["span"]
    image = (out / f"object-{span['object']}-v{span['version']}.bin").read_bytes()
    start = span["start"]
    (out / "span.expected.bin").write_bytes(image[start:start + span["bytes"]])


def gpu_images(out, settings):
    for label in ("A", "B"):
        blob = bytearray()
        rows = []
        for i in range(settings["content_bytes"] // 4):
            value = 4096 + i if label == "A" else 73728 + 17 * i
            offset = i * 4
            parent, within = divmod(offset, settings["parent_bytes"])
            lane = within // settings["lane_bytes"]
            blob.extend(struct.pack("<I", value))
            rows.append((parent, lane, offset, value, ((value ^ 0x9e3779b9) + lane) & 0xffffffff))
        (out / f"{label}.bin").write_bytes(blob)
        table(out / f"{label}.expected.tsv", ["parent", "lane", "offset", "uint32", "result"], rows)


def chain_images(out, settings):
    stride, count = settings["stride"], settings["records"]
    base = bytearray([settings["padding_byte"]]) * (stride * count)
    for index in range(count):
        struct.pack_into("<II", base, index * stride, (index + 80) % count, 17 + 257 * index)
    alternate = bytearray(base)
    struct.pack_into("<I", alternate, 0, 160)
    for name, image in (("base", base), ("alternate", alternate)):
        (out / f"{name}.bin").write_bytes(image)
        for chains in settings["counts"] if name == "base" else [1]:
            rows = []
            for chain in range(chains):
                index = chain
                acc = 2166136261 ^ chain
                for step in range(settings["steps"]):
                    offset = index * stride
                    next_index, value = struct.unpack_from("<II", image, offset)
                    acc = ((acc ^ value) * 16777619 + next_index) & 0xffffffff
                    rows.append((chain, step, offset, index, next_index, value, acc))
                    index = next_index
            table(out / f"{name}-{chains}.expected.tsv",
                  ["chain", "step", "offset", "index", "next", "value", "acc"], rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    design = json.loads((HERE / "design.json").read_bytes())
    (out / "design.json").write_bytes((HERE / "design.json").read_bytes())
    for name, definition in design.items():
        if name.startswith("F-"):
            (out / name).mkdir()
            put_json(out / name / "definition.json", definition)
    byte_images(out / "F-BYTES", design["F-BYTES"])
    gpu_images(out / "F-GPU", design["F-GPU"])
    chain_images(out / "F-CHAIN", design["F-CHAIN"])
    model = out / "F-MODEL"
    config = HERE.parents[2] / design["F-MODEL"]["config"]
    (model / "small.ini").write_bytes(config.read_bytes())
    for case in design["F-MODEL"]["cases"]:
        lines = ["HBF_EVENTLAB_WORKLOAD 1", *case["workload"]]
        (model / (case["name"] + ".txt")).write_bytes(("\n".join(lines) + "\n").encode("ascii"))
        put_json(model / (case["name"] + ".expected.json"), case["expected"])

    files = []
    for item in out.rglob("*"):
        if item.is_file():
            data = item.read_bytes()
            files.append({"path": item.relative_to(out).as_posix(), "size": len(data),
                          "sha256": hashlib.sha256(data).hexdigest()})
    # The frozen manifest orders relative names case-insensitively on every host.
    files.sort(key=lambda entry: entry["path"].casefold())
    put_json(out / "manifest.json", files)
    print(f"Generated {len(files)} payloads in {out}")


if __name__ == "__main__":
    main()
