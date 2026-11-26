"""Build the same external observer using headers and libraries from one candidate."""
import argparse
import io
from pathlib import Path
import subprocess
import sys
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from semantic_run import HERE, REPO, command, digest, save


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source", required=True)
    for opt in ("bin", "oracle", "cmake", "out"):
        p.add_argument("--"+opt, required=True, type=Path)
    args = p.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    archive_cmd = ["git","archive","--format=zip",args.source,"include","tests/ssd_test_support.hpp","tests/read_test_support.hpp"]
    archived = subprocess.run(archive_cmd,cwd=REPO,capture_output=True,timeout=60,check=True)
    (out/"headers.zip").write_bytes(archived.stdout)
    zipfile.ZipFile(io.BytesIO(archived.stdout)).extractall(out/"headers")
    libs = args.bin.resolve()
    oracle = args.oracle.resolve()
    save(out/"inputs.json", dict(headers_commit=args.source, archive_command=archive_cmd,
         header_sha256=digest(out/"headers.zip"), witness_sha256=digest(HERE/"semantic_refs.cpp"),
         library_sha256={p.name:digest(p) for p in (libs/"hbf_eventlab_data.lib",libs/"hbf_eventlab.lib")},
         oracle_sha256=digest(oracle/"page-0-v17.bin")))
    command(out,"configure",[args.cmake,"-S",HERE/"semantic_witness","-B",out/"build",
            "-G","Visual Studio 17 2022","-A","x64","-DHEADER_SOURCE="+(out/"headers").as_posix(),
            "-DLIB_DIR="+libs.as_posix()])
    command(out,"build",[args.cmake,"--build",out/"build","--config","Release","--parallel","2"])
    exe = out/"build/Release/hbf_ram_r1_reference_witness.exe"
    save(out/"binary.json",dict(path=str(exe),sha256=digest(exe)))
    command(out,"run",[exe,out/"actions",oracle])


if __name__=="__main__":
    main()
