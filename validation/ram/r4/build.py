"""Build the separate finite-model, media, Host-online and model-replay executables."""
import argparse
from pathlib import Path
import shutil
import subprocess
from matrix import execute, save, sha


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for name in ("repo","libs","cmake","out"): p.add_argument(name,type=Path)
    a=p.parse_args()
    repo=a.repo.resolve(strict=True)
    libs=a.libs.resolve(strict=True)
    cm=a.cmake.resolve(strict=True)
    here=Path(__file__).resolve().parent
    out=a.out.resolve()
    out.mkdir(parents=True)
    files=[cm,here/"data_observer.cpp",here/"online.cpp",here/"CMakeLists.txt",
           repo/"acceptance/p0/fixtures/observer.cpp",libs/"hbf_eventlab.lib",
           libs/"hbf_eventlab_workload_io.lib",libs/"hbf_eventlab_data.lib"]
    save(out/"source.json",dict(head=subprocess.check_output(["git","-C",repo,"rev-parse","HEAD"],text=True).strip(),
         files={str(f):sha(f) for f in files},free_bytes=shutil.disk_usage(out).free))
    execute(out,"configure",[cm,"-S",here,"-B",out/"build","-G","Visual Studio 17 2022","-A","x64",
                             "-DHEADER_SOURCE="+repo.as_posix(),"-DLIB_DIR="+libs.as_posix()],0)
    execute(out,"build-command",[cm,"--build",out/"build","--config","Release","--parallel","2"],0)
    save(out/"products.json",{p.name:sha(p) for p in (out/"build/Release").glob("*.exe")})
