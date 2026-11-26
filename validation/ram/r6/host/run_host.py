"""Freeze, build and run the W-PAGE/W-BULK host workload in dedicated process directories."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import statistics
import struct
import sys
import psutil

HERE=Path(__file__).resolve().parent
REPO=HERE.parents[3]
sys.path.insert(0,str(REPO/"validation/ram"))
from regression import Run, TOOLCHAIN, sha, write

def page_input(i):
    key=struct.pack("<I",i)
    return key+hashlib.shake_256(b"EventLab-R6/6MiB/page/"+key).digest(4092)

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    parser.add_argument("run_id")
    parser.add_argument("source",type=Path)
    parser.add_argument("core",type=Path)
    parser.add_argument("--formal-protocol",type=Path)
    parser.add_argument("--core-receipt",type=Path)
    p=parser.parse_args()
    root=p.root.resolve();root.mkdir(parents=True,exist_ok=True)
    template=json.loads((root.parent/"profile.json").read_bytes())
    host_profile={k:template[k] for k in ("cuda","build","ssd","free_disk_min","free_host_min","command_log_bytes")}
    host_profile["mode"]="cpu"
    if (root/"profile.json").exists():
        if json.loads((root/"profile.json").read_bytes())!=host_profile:
            raise ValueError("Host profile differs from this stage's resource admission")
    else:
        write(root/"profile.json",host_profile)
    run=Run(root,p.run_id);out=run.directory
    run.ssd=out
    run.admit()
    source=p.source.resolve(strict=True)
    core=p.core.resolve(strict=True)
    input_files={}
    for name,pages in (("W-PAGE",8),("W-BULK",1536)):
        path=out/(name+".bin")
        with path.open("xb") as f:
            for i in range(pages): f.write(page_input(i))
        input_files[name]={"file":str(path),"pages":pages,"sha256":sha(path)}
    if p.formal_protocol:
        if sha(p.formal_protocol)!="2a3ddcd2b1d2124a5726a1702ef5393094024dc259b62dfed96fa4b8f6bc2d85":
            raise ValueError("Host protocol differs from the preflight freeze")
        protocol=json.loads(p.formal_protocol.read_bytes())
        if protocol["state"]!="frozen": raise ValueError("formal protocol is not frozen")
        schedule=protocol["schedule"]
        if not p.core_receipt: raise ValueError("bind the candidate core build receipt before collecting formal data")
        core_source=json.loads((p.core_receipt/"source.json").read_bytes())
        core_artifacts=json.loads((p.core_receipt/"products.json").read_bytes())
        for name,signature in core_source["files"].items():
            if name.startswith(("include/","src/data/")) and sha(source/name)!=signature:
                raise ValueError("core header/source differs from linked build: "+name)
        for leaf in ("hbf_eventlab.lib","hbf_eventlab_data.lib"):
            if sha(core/leaf)!=core_artifacts[str(Path("eventlab")/leaf)]:
                raise ValueError("different linked library "+leaf)
    else:
        schedule=[[medium,load,1] for medium,load in (("ram","W-PAGE"),("ssd","W-PAGE"),("ram","W-BULK"),("ssd","W-BULK"))]
    source_files=[source/n for n in ("src/data/ram_store.cpp","src/data/ssd_store.cpp","src/data/byte_store.cpp",
                    "src/data/direct_file.cpp","include/hbf_eventlab/data/byte_store.hpp","include/hbf_eventlab/data/direct_file.hpp")]
    source_files+=list((source/"include").rglob("*.hpp"))
    source_files+=[core/leaf for leaf in ("hbf_eventlab.lib","hbf_eventlab_data.lib")]
    source_files+=[HERE/name for name in ("run_host.py","profile.cpp","CMakeLists.txt")]
    if (HERE/"check_host.py").exists(): source_files.append(HERE/"check_host.py")
    write(out/"freeze.json",dict(preflight=not p.formal_protocol,input=input_files,schedule=schedule,
        protocol_hash=sha(p.formal_protocol) if p.formal_protocol else None,sources={str(x):sha(x) for x in source_files},
        core_source=str(p.core_receipt/"source.json") if p.core_receipt else None,
        compiler_mode="direct candidate library link" if p.formal_protocol else "isolated preflight observer overlay",
        targets=dict(W_PAGE_single_page_bytes=4096,W_PAGE_iterations=8,W_BULK_input_bytes=6291456,
        W_BULK_destination_bytes=6291456,W_BULK_pages=1536,W_BULK_iterations=1,jobs=1,buffers=1,working_pages=1,
        pause=False,worker_count=1,audit_payload_copy=False,warmups=0,disk_headroom=8589934592,CPU_headroom=2147483648),
        endpoints="source preparation outside; store open outside; measured start->register->write/copy/read every page->request-drain; unregister/close separate",
        clock="C++ std::chrono::steady_clock nanoseconds in one process"))
    cmake=TOOLCHAIN/"CMake/bin/cmake.exe"
    build=out/"build"
    run.call("configure",[cmake,"-S",HERE,"-B",build,"-G","Visual Studio 17 2022","-A","x64",
             "-DHEADER_SOURCE="+source.as_posix(),"-DLIB_DIR="+core.as_posix(),
             "-DPREP_OVERLAY="+("OFF" if p.formal_protocol else "ON")],120)
    run.call("build",[cmake,"--build",build,"--config","Release","--parallel","2"],180)
    exe=build/"Release/hbf_r6_host_profile.exe"
    write(out/"binary.json",dict(path=str(exe),sha256=sha(exe)))
    for medium,load,repeat in schedule:
        name=f"{medium}-{load}-{repeat}"
        if shutil.disk_usage(out).free<run.config["free_disk_min"] or psutil.virtual_memory().available<run.config["free_host_min"]:
            raise RuntimeError("process resource headroom")
        run.call(name,[exe,medium,load,input_files[load]["file"],out/name],120)
    summary={}
    for medium in ("ram","ssd"):
        report=run.call("analyze-"+medium,[sys.executable,"-B",HERE/"check_host.py",out,"--medium",medium],120)
        reviewed=json.loads(report.read_bytes())
        for load in ("W-PAGE","W-BULK"):
            samples=[r["end_to_end_ns"] for r in reviewed if r["case"].startswith(medium+"-"+load+"-")]
            summary[medium+"-"+load]=dict(process_samples_ns=samples,median_ns=statistics.median(samples),
                    min_ns=min(samples),max_ns=max(samples))
        for neg in ("cross-clock","post-ready-as-media","hidden-copy","unmaterialized","overlap","missing-release","wrong-byte"):
            log=run.call("reject-"+medium+"-"+neg,[sys.executable,"-B",HERE/"check_host.py",out,
                         "--medium",medium,"--negative",neg],120,expected=(1,))
            if log.read_text().splitlines()[-1]!="ValueError: "+neg:
                raise RuntimeError("wrong negative rejection: "+str(log))
    write(out/"outcomes.json",dict(executed=len(schedule),process_receipts=[f"{m}-{l}-{i}.json" for m,l,i in schedule],
         end_to_end_host_ns=summary,scope="Serialized Host page service, including source/destination registration and request drain."))
    print(str(out))

if __name__=="__main__": main()
