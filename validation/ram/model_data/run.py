"""Build and run the R2 model/data observer against a frozen core/data library pair."""
import argparse
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/"r1"))
from semantic_run import REPO, command, digest, save


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("backend",choices=("ram","ssd"))
    for name in ("bin","source-dir","fixtures","cmake","out"):
        parser.add_argument("--"+name,required=True,type=Path)
    args=parser.parse_args()
    out=args.out.resolve()
    out.mkdir(parents=True,exist_ok=False)
    libs=args.bin.resolve(strict=True)
    fixture=args.fixtures.resolve(strict=True)
    src=args.source_dir.resolve(strict=True)
    files=[HERE/"observer.cpp",HERE/"CMakeLists.txt",HERE/"run.py",libs/"hbf_eventlab.lib",libs/"hbf_eventlab_data.lib",
           fixture/"F-MODEL/small.ini",*(fixture/"F-BYTES").glob("object-*.bin"),
           src/"include/hbf_eventlab/data/byte_store.hpp",src/"include/hbf_eventlab/data/read_lifecycle.hpp",
           src/"include/hbf_eventlab/data/write_lifecycle.hpp"]
    if args.backend=="ram":
        files.append(src/"include/hbf_eventlab/data/ram_store.hpp")
    save(out/"freeze.json",dict(backend=args.backend,bytes_per_region=[32768,32768,65536,8192,8192],
         max_backing_bytes=147456,staging_pages=8,working_pages=8,max_jobs=8,allowed_read_parents=2,
         max_read_fragments=128,max_snapshot_bytes=32768,retained_fragments=128,max_write_tickets=16,
         versions_per_page=2,max_attempt_descriptors=256,request_timeout_s=120,terminate_wait_s=30,
         cases=[1,2],versions=[17,18],zero_skips_required=True,
         files=[dict(path=str(p),bytes=p.stat().st_size,sha256=digest(p)) for p in files]))
    command(out,"configure",[args.cmake,"-S",HERE,"-B",out/"build","-G","Visual Studio 17 2022","-A","x64",
            "-DHEADER_SOURCE="+src.as_posix(),"-DLIB_DIR="+libs.as_posix(),
            "-DENABLE_RAM="+("ON" if args.backend=="ram" else "OFF")])
    command(out,"build",[args.cmake,"--build",out/"build","--config","Release","--parallel","2"])
    exe=out/"build/Release/hbf_ram_model_observer.exe"
    save(out/"binary.json",dict(path=str(exe),sha256=digest(exe)))
    for obj in (1,2):
        command(out,f"object-{obj}",[exe,args.backend,fixture,out/f"object-{obj}",obj])


if __name__=="__main__":
    main()
