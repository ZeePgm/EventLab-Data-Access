"""Export the actual native frontend build graph and hash the linked files."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys


parser = argparse.ArgumentParser()
parser.add_argument("build", type=Path)
parser.add_argument("cuda", type=Path)
parser.add_argument("--run-id", default="first")
args = parser.parse_args()
build = args.build.resolve(strict=True)
cuda = args.cuda.resolve(strict=True)
out = build.parent
vs = Path("C:/Program Files (x86)/Microsoft Visual Studio/2022/BuildTools")
ninja = vs/"Common7/IDE/CommonExtensions/Microsoft/CMake/Ninja/ninja.exe"
vc = vs/"VC/Tools/MSVC/14.44.35207/bin/Hostx64/x64"


def record(path):
    with path.open("rb") as source:
        return dict(path=str(path), bytes=path.stat().st_size, sha256=hashlib.file_digest(source,"sha256").hexdigest())


def run(name, argv):
    argv = list(map(str, argv))
    log = out/(name if args.run_id=="first" else f"{args.run_id}-{name}")
    with log.open("xb") as stream:
        rc = subprocess.run(argv,cwd=build,timeout=60,stdout=stream,stderr=subprocess.STDOUT).returncode
    if rc:
        raise RuntimeError((argv,rc))
    return dict(cwd=str(build), argv=argv, exit_code=rc, raw=record(log))


exe = sorted(build.glob("*.exe"))
exports = [run("ninja-compile-link.log",[ninja,"-t","commands"]),
           run("ninja-actual-headers.log",[ninja,"-t","deps"]),
           run("native-imports.log",[vc/"dumpbin.exe","/nologo","/dependents",*exe])]
native = sorted(p for p in build.rglob("*") if p.is_file() and p.suffix.lower() in {".exe",".dll",".lib"})
external = [cuda/"lib/x64/cudart_static.lib",cuda/"lib/x64/cuda.lib",cuda/"bin/x64/cudart64_13.dll",
            cuda/"bin/nvcc.exe",vc/"cl.exe",vc/"link.exe",ninja,Path(sys.executable)]
system_dir = Path("C:/Windows/System32")
external += [system_dir/n for n in ("nvcuda.dll","vcruntime140.dll","msvcp140.dll","vcruntime140_1.dll",
                                    "ucrtbase.dll","kernel32.dll")]
exports.append(run("cuda-runtime-mappings.log",[sys.executable,"-B","-c",
    "import ctypes as c,psutil,sys; rt=c.WinDLL(sys.argv[1]); n=c.c_int(); rc=rt.cudaGetDeviceCount(c.byref(n)); "
    "assert rc==0 and n.value>0; print('\\n'.join(sorted({m.path for m in psutil.Process().memory_maps() "
    "if 'cuda' in m.path.lower() and m.path.lower().endswith('.dll')})))", cuda/"bin/x64/cudart64_13.dll"]))
mapped = []
for line in Path(exports[-1]["raw"]["path"]).read_text(encoding="utf-8").splitlines():
    location = Path(line)
    # Some Windows psutil builds return volume-relative mapped object names.
    candidates = [location] if location.drive else [Path(drive) / location for drive in ("C:/","D:/","E:/")]
    hits = [p for p in candidates if p.is_file()]
    if len(hits) != 1:
        raise ValueError(f"ambiguous CUDA mapping: {location} -> {hits}")
    mapped.append(hits[0])
receipt = dict(build=str(build), exports=exports, native_build_outputs=[record(p) for p in native],
               external_native=[record(p) for p in external], observed_cuda_probe_dlls=[record(p) for p in mapped],
               cmake=record(build/"CMakeCache.txt"), ninja=record(build/"build.ninja"))
print(json.dumps(receipt,indent=2))
