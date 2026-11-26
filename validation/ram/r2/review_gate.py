"""Independent GR2 replay. Reads the fixture specification, native events and result bytes."""
import argparse
import csv
import hashlib
import json
import struct
import subprocess
from bisect import bisect_right
from collections import Counter, defaultdict
from pathlib import Path
import sys
import xml.etree.ElementTree as ET


REPO = Path(__file__).resolve().parents[3]
WORK = REPO.parent
BASE = WORK / "experiments/ram-plan/r2"
FIXTURE = WORK / "experiments/ram-r0-20261126/fixtures/fixture-007"
P = 4096
DIGESTS = {}
NEG = {}
FACTS = {}


def test(ok, what):
    if not ok:
        raise ValueError(what)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def raw(path):
    data = path.read_bytes()
    DIGESTS[str(path.relative_to(WORK))] = sha(data)
    return data


def js(path):
    return json.loads(raw(path).decode("utf-8-sig"))


def read_table(path):
    rows = csv.DictReader(raw(path).decode().splitlines(), delimiter="\t")
    return [{k: int(v) if v.isdecimal() else v for k, v in r.items()} for r in rows]


def reject(label, fn):
    try:
        fn()
    except ValueError as exc:
        NEG[label] = str(exc)
        return
    raise ValueError(f"mutation survived: {label}")


def same_bytes(data, expected, name):
    if data == expected:
        return
    first = next((i for i,(a,b) in enumerate(zip(data, expected)) if a != b), min(len(data),len(expected)))
    raise ValueError(f"{name}: first difference {first}, lengths {len(data)}/{len(expected)}")


def fixture():
    pages = []
    for obj in (1,2):
        for ver in (17,18):
            pair = []
            for page in (0,1):
                buf = bytearray()
                for off in range(0,P,64):
                    tag = struct.pack("<BBHI",obj,ver,page,off)
                    buf.extend(tag + hashlib.shake_256(b"EventLab-R0.1/bytes/"+tag).digest(56))
                pair.append(bytes(buf))
            same_bytes(raw(FIXTURE / f"F-BYTES/object-{obj}-v{ver}.bin"), b"".join(pair), "frozen input")
            pages.extend(pair)
    return pages


def receipt(path):
    r = js(path)
    test(r["exit_code"] == 0 and r["pid"] > 0 and not r.get("reason") and not r.get("timed_out"), str(path))
    test(sha(raw(path.parent/r["log"])) == r.get("sha256",r.get("log_sha256")), f"receipt log {path}")
    return r["argv"]


def replay(rows, cap, guaranteed):
    live, gens, backed, credit, bits = set(), {}, set(), set(), {}
    timeline, states = [], []
    stage = alloc = free = high = stage_high = rd = wr = copies = 0
    events = Counter(r["event"] for r in rows)
    test(events["open"] == events["close"] == 1, "single medium lifetime")
    test(rows[0]["event"] == "open", "open before use")
    for r in rows:
        kind, off, n = r["event"], r["offset"], r["bytes"]
        key = (r["session"],r["slot"])
        gen = r["generation"]
        if kind == "register":
            test(key not in live and gen>gens.get(key,0) and n==P, "duplicate or stale registration")
            live.add(key)
            gens[key] = gen
            if guaranteed:
                credit.add(key)
        elif kind in ("allocate-staging", "release-staging"):
            test(n==P, "staging unit")
            stage += n if kind=="allocate-staging" else -n
        elif kind not in ("open","close"):
            test(key in live, f"{kind} without register {key}")
            if kind == "renew":
                test(gen>gens[key], "renew reuses generation")
                gens[key] = gen
                bits[key] = 0
            else:
                test(gens[key]==gen, f"{kind} stale generation")
                if kind == "allocate-backing":
                    test(key not in backed and n==P, "duplicate allocation")
                    backed.add(key)
                    credit.add(key)
                    bits[key] = 0
                    alloc += 1
                elif kind == "release-backing":
                    test(key in backed and n==P, "release without backing")
                    backed.remove(key)
                    bits.pop(key)
                    free += 1
                elif kind == "unregister":
                    test(key not in backed, "unregister before last backing release")
                    live.remove(key)
                    credit.discard(key)
                else:
                    test(key in backed and 0<n<=P-off and off>=0, "unbacked/outside range")
                    mask = ((1<<n)-1)<<off
                    if kind in ("read","copy-source"):
                        test(bits[key]&mask == mask, f"{kind} touches undefined bytes {key}/{gen} {off}+{n}")
                        rd += n if kind=="read" else 0
                    elif kind in ("write","copy-destination"):
                        bits[key] |= mask
                        if kind == "write":
                            wr += n
                        else:
                            copies += n
                    else:
                        raise ValueError(f"unknown event {kind}")
        current = len(backed)*P
        high = max(high,current)
        stage_high = max(stage_high,stage)
        test(0<=stage and current<=len(credit)*P<=cap, "staging underflow or backing budget exceeded")
        state = dict(registered=len(live)*P,reserved=len(credit)*P,backing=current,
                     valid=sum(v.bit_count() for v in bits.values()),staging=stage)
        for k,v in state.items():
            test(r[k+"_bytes"]==v, f"{kind} {k} expected {v}, saw {r[k+'_bytes']}")
        test((rd,wr,copies)==(r["read_bytes"],r["write_bytes"],r["copy_bytes"]+r["zero_bytes"]), "actual byte counters")
        timeline.append(r["wall_ns"])
        states.append(dict(**state,allocations=alloc,releases=free,peak_backing=high,peak_staging=stage_high))
    test(timeline==sorted(timeline), "clock reversal")
    test(not live and not backed and not credit and not stage and alloc==free, "final outstanding reference or stage")
    return timeline, states


def occupancy(before, after):
    ignore = {"event","wall_ns","host_ns","rss","private_commit"}
    test({k:v for k,v in before.items() if k not in ignore} ==
         {k:v for k,v in after.items() if k not in ignore}, f"non-atomic refusal {after['event']}")


def snapshots(rows, timeline, states):
    for r in rows:
        pos = bisect_right(timeline,r["wall_ns"])-1
        test(pos>=0,"sample before open")
        for k,v in states[pos].items():
            test(v==r[k], f"{r['event']} {k}: recomputed {v} measured {r[k]}")
        test(r["rss"]>0 and r["private_commit"]>0, "missing OS working set/private commit")


def resource_cases(path, pages):
    tables, mem = {}, {}
    caps = dict(sparse=2*P,bytes=9*P,quotas=5*P,cycles=36*P)
    for case, cap in caps.items():
        argv = receipt(path/f"case-{case}.json")
        test(argv[1]==case and Path(argv[2])==path/case and Path(argv[3])==FIXTURE/"F-BYTES","resource command")
        r = tables[case] = read_table(path/case/"resources.tsv")
        m = mem[case] = read_table(path/case/"medium.memory.tsv")
        timeline, states = replay(m,cap,case=="cycles")
        snapshots(r,timeline,states)
        trace = read_table(path/case/"medium.io.tsv")
        terminals(trace)
    sparse = {r["event"]:r for r in tables["sparse"]}
    for label,reg,phys,valid in (("logical-only",4*P,0,0),("allocated-before-first-payload-write",4*P,P,0),
          ("one-partial",4*P,P,64),("two-live-aliases",4*P,P,64),("shared-alias",4*P,P,64),("cap-full",4*P,2*P,P+64),
          ("last-reference",3*P,P,P),("same-input-retried",3*P,2*P,2*P)):
        s = sparse[label]
        test((s["registered"],s["backing"],s["valid"])==(reg,phys,valid), f"sparse {label}")
    occupancy(sparse["cap-full"],sparse["cap-refused"])
    test(sparse["allocated-before-first-payload-write"]["inflight"]==1,"no issued job at pre-copy barrier")
    same_bytes(raw(path/"sparse/observed.bin"),pages[0][128:192],"sparse valid range")
    ledger = mem["sparse"]
    pos = next(i for i,r in enumerate(ledger) if r["event"]=="read")
    reject("uninitialized byte accepted",lambda:replay(ledger[:pos]+[dict(ledger[pos],offset=192)]+ledger[pos+1:],2*P,False))
    reject("silent physical overcommit",lambda:replay(ledger,P,False))
    a,b = replay(ledger,2*P,False)
    reject("promise substituted for backing",lambda:snapshots([dict(sparse["logical-only"],backing=4*P)],a,b))
    reject("shared reference charged twice",lambda:snapshots([dict(sparse["shared-alias"],backing=2*P)],a,b))
    index = next(i for i,r in enumerate(ledger) if r["event"]=="allocate-staging")
    reject("omitted staging allocation",lambda:replay(ledger[:index]+ledger[index+1:],2*P,False))
    FACTS["RAM13"] = dict(logical_bytes=4*P,backing_limit=2*P,pre_copy_valid_bytes=0,
                          first_written_range=[128,192],cap_actual_bytes=2*P,retry_actual_bytes=2*P)
    observed = raw(path/"bytes/observed.bin")
    byte_oracle = b"".join(pages)+pages[-1]+pages[0][4079:]+pages[1][:80]
    same_bytes(observed,byte_oracle,"two objects two versions, page copy and span")
    reads = [r for r in mem["bytes"] if r["event"]=="read"]
    for i,r in enumerate(reads[:512]):
        j=(i*37)%512
        test((r["slot"],r["offset"],r["bytes"])==(j//64,64*(j%64),64), "physical sector join")
    test(len(reads)==515 and [(r["slot"],r["offset"],r["bytes"]) for r in reads[-3:]]==
         [(8,0,4096),(0,4079,17),(1,0,80)], "copy and split span actions")
    reject("one offset changed",lambda:same_bytes(observed,byte_oracle[1:]+byte_oracle[:1],"offset"))
    reject("one 64-byte fragment missing",lambda:same_bytes(observed[:2048]+observed[2112:],byte_oracle,"short parent"))
    FACTS["RAM14"] = dict(raw_byte_scene_bytes=len(observed),out_of_order_sectors=512,cross_page_bytes=[17,80])
    q = {r["event"]:r for r in tables["quotas"]}
    for kind,field,full,retried in (("region","extents",1,1),("job","jobs",1,0),
                                      ("working","working_pages",1,1),("capture","capture",P,P)):
        occupancy(q[kind+"-full"],q[kind+"-refused"])
        test(q[kind+"-full"][field]==full and q[kind+"-retried"][field]==retried, f"{kind} exhaustion/retry")
    test(q["job-retried"]["valid"]==P, "retried job did not write")
    reject("refused operation leaked a handle",lambda:occupancy(q["region-full"],dict(q["region-refused"],extents=2)))
    facts = {}
    for name, records in tables.items():
        facts[name]={"allocations":records[-1]["allocations"],"releases":records[-1]["releases"],
                     "peak_backing":records[-1]["peak_backing"],"peak_staging":records[-1]["peak_staging"],
                     "working_set_range":[min(r["rss"] for r in records),max(r["rss"] for r in records)],
                     "private_commit_range":[min(r["private_commit"] for r in records),max(r["private_commit"] for r in records)]}
    FACTS["RAM16"]=dict(allocation_replays=facts,unit_bytes=P,sparse_read_back=64)
    FACTS["RAM17"]=dict(resources=["region","backing","job","working page","capture","read result"])
    cyc=tables["cycles"]
    test([r["cycle"] for r in cyc if r["event"]=="request-drain"]==list(range(32)), "missing 32 ordered drains")
    out=raw(path/"cycles/observed.bin")
    same_bytes(out,b"".join(pages[i%8][i*64:i*64+128] for i in range(32)),"32 cycles read and retry")
    for i in range(32):
        full, refused, drain = [r for r in cyc if r["cycle"]==i and r["event"] in ("result-full","result-refused","request-drain")]
        occupancy(full,refused)
        test((full["results"],full["result_bytes"])==(1,64), "result held")
        test(all(drain[k]==0 for k in ("jobs","inflight","working_pages","capture","result_bytes","results")), "request resources leaked")
        test((drain["extents"],drain["registered"],drain["backing"],drain["valid"],drain["staging"])==
              (3,3*P,2*P,2*P,8*P) and drain["allocations"]-drain["releases"]==2, "per-cycle retained balance")
        test((drain["stage_input_copy"], drain["stage_result_copy"])==((i+1)*2*P,(i+1)*(P+64)), "staging copy tally")
    unreg, closed = cyc[-2:]
    test(unreg["event"]=="unregistered" and unreg["backing"]==0 and unreg["staging"]==8*P,"unregister boundary")
    test(closed["event"]=="closed" and all(closed[k]==0 for k in ("registered","reserved","backing","valid","staging","extents",
              "jobs","inflight","working_pages","capture","results","result_bytes")), "close outstanding allocations")
    test((q["close-held"]["backing"],q["close-held"]["extents"],q["closed"]["backing"])==(P,1,0), "retained reference not located")
    reject("limit bypassed by second result",lambda:occupancy(full,dict(refused,results=2,result_bytes=128)))
    ledger=mem["quotas"]
    reject("last retained reference not released",lambda:replay(ledger[:-2],5*P,False))
    FACTS["RAM18"]=dict(cycles=32,request_drain_retained_backing=2*P,request_drain_staging=8*P,
                        allocations=closed["allocations"],releases=closed["releases"],close_backing=0,
                        intentionally_held_reference=dict(backing_at_close=P,after_release=0))
    receipt(path/"case-borrowed.json")
    borrow=path/"borrowed"
    rb=read_table(borrow/"resources.tsv")
    mb=read_table(borrow/"medium.memory.tsv")
    snapshots(rb,*replay(mb,P,False))
    actual=raw(borrow/"observed.bin")
    same_bytes(actual,bytes([0xea])*P,"real borrowed pointer after overwrite")
    test([r["event"] for r in rb]==["borrow-caller-address","overwrite-before-submission","read-borrowed-input","closed"],
         "borrowed mutation sequence")
    tk=[r["wall_ns"] for r in mb if r["event"] in ("write","read")]
    test(len(tk)==2 and rb[1]["wall_ns"]<tk[0]<=tk[1]<rb[2]["wall_ns"],"borrowed real action order")
    reject("borrowed pointer produced overwritten B",lambda:same_bytes(actual,pages[0],"borrowed address"))
    actions = [r for r in mem["bytes"] if r["event"]=="write"]
    for r in actions:
        idx=r["slot"]
        barrier=[v for v in tables["bytes"] if v["cycle"]==idx and v["event"] in ("issued-capture-held","source-overwritten-worker-paused")]
        test(len(barrier)==2 and all(v["jobs"]==v["inflight"]==1 for v in barrier) and
             barrier[0]["wall_ns"]<=barrier[1]["wall_ns"]<r["wall_ns"], "positive frozen snapshot/overwrite/real write order")
    test(len(actions)==8,"eight independent held writes")
    FACTS["RAM15"]=dict(resource_snapshot_writes=8,borrowed_input_0xea_bytes=P,
                        normal_result_matches_frozen_A=True,wrong_caller_result_rejected=True)


def terminals(rows):
    records = defaultdict(list)
    for r in rows:
        key = tuple(r[k] for k in ("session","job","action","extent","generation","offset","expected_bytes"))
        records[key].append(r)
    for key,rr in records.items():
        test([r["event"] for r in rr]==["submit","complete","terminal"],f"unpaired I/O {key}")
        test(all(r["status"]=="Ok" and r["system_error"]==0 and r["actual_bytes"]==r["expected_bytes"] for r in rr[1:]),"short physical I/O")
    return [r for r in rows if r["event"]=="complete"]


def model_cases(path, pages):
    totals=Counter()
    for obj in (1,2):
        cmd=receipt(path/f"object-{obj}.command.json")
        directory=path/f"object-{obj}"
        test(cmd[1]=="ram" and Path(cmd[2])==FIXTURE and Path(cmd[3])==directory and int(cmd[4])==obj,"real observer command")
        mt=read_table(directory/"backing.memory.tsv")
        replay(mt,36*P,True)
        physical=terminals(read_table(directory/"backing.io.tsv"))
        reg={0:"InputRetention",1:"Pending",2:"Nand",3:"Cache",4:"Temporary"}
        native=Counter((r["session"],r["slot"],r["generation"],r["offset"],r["bytes"],reg[r["region"]],
                        "read" if r["event"] in ("read","copy-source") else "write")
                       for r in mt if r["event"] in ("write","read","copy-source","copy-destination"))
        declared=Counter((r["session"],r["extent"],r["generation"],r["offset"]%P,r["actual_bytes"],r["region"],r["action"])
                         for r in physical)
        test(native==declared,"medium operations differ from physical completions")
        client=read_table(directory/"client.tsv")
        model=read_table(directory/"backing.model.tsv")
        read=read_table(directory/"backing.read.tsv")
        fragments=read_table(directory/"results.tsv")
        test(all(r["jobs"]<=8 and r["working_pages"]<=8 and r["captured_bytes"]<=8*P and
                 r["result_slots"]<=2 and r["result_bytes"]<=2*P for r in client), "model occupancy cap")
        saved_poison=raw(directory/"borrowed-after-overwrite.bin")
        same_bytes(saved_poison,bytes([0xe3])*P,"model caller poison")
        for version in (17,18):
            base=100*(version-17)
            idx=(obj-1)*4+(version-17)*2
            expected=b"".join(pages[idx:idx+2])
            for page in (0,1):
                seq=[r for r in client if r["id"]==base+page+1 and r["event"] in
                     ("capture-complete","caller-freed","release-actual-actions","write-committed")]
                test([r["event"] for r in seq]==["capture-complete","caller-freed","release-actual-actions","write-committed"],
                     "missing capture/release order")
                test(seq[0]["captured_bytes"]==seq[1]["captured_bytes"]==P and seq[2]["outstanding"]>0, "capture reservation/wait")
                real=[r for r in mt if seq[2]["host_ns"]<r["wall_ns"]<seq[3]["host_ns"] and
                      r["event"]=="write" and r["region"]==0 and r["offset"]==0 and r["bytes"]==P]
                test(len(real)==1 and seq[0]["host_ns"]<=seq[1]["host_ns"]<seq[2]["host_ns"], "actual model capture after caller free")
                totals["captured_pages"]+=1
            for suffix,(offset,size) in {3:(0,P),21:(0,P),4:(P,P),22:(P,P),5:(4032,128),6:(P,64),
                                         7:(P,64),8:(4160,64),9:(4224,64)}.items():
                rid=base+suffix
                same_bytes(raw(directory/f"read-{rid}.bin"),expected[offset:offset+size],f"obj {obj} version {version} id {rid}")
                frags=[r for r in fragments if r["id"]==rid]
                test(sorted(r["request_offset"] for r in frags)==list(range(0,size,64)), "parent offset coverage")
                for f in frags:
                    fixed=[r for r in read if r["command"]==f["command"] and r["event"]=="fixed"]
                    test(len(fixed)==1 and (fixed[0]["parent"],fixed[0]["request_offset"],fixed[0]["extent"],fixed[0]["allocation_generation"])==
                         (rid,f["request_offset"],f["allocation_slot"],f["allocation_generation"]), "parent fragment identity")
                totals["parent_reads"]+=1
                totals["parent_bytes"]+=size
            ooo=[(r["id"],r["event"]) for r in client if base+7<=r["id"]<=base+9 and
                 r["event"] in ("result-full","result-backpressured","consumed","result-retry-registered")]
            test(ooo==[(base+9,"result-full"),(base+9,"result-backpressured"),(base+8,"consumed"),
                       (base+9,"result-retry-registered"),(base+7,"consumed"),(base+9,"consumed")],"two parent result slot retry order")
        complete={(r["job"],r["action"],r["region"]):r for r in physical}
        for r in model:
            if r["event"]=="program-copy":
                actual=complete[r["job"],"write","Nand"]
                test(actual["offset"]==r["extent_offset"] and actual["actual_bytes"]==P,"program page physical bytes")
                totals["program_pages"]+=1
        for r in read:
            if r["event"]=="cache-write":
                actual=complete[r["job"],"write","Cache"]
                test((actual["extent"],actual["generation"],actual["actual_bytes"])==(r["extent"],r["allocation_generation"],P),
                     "cache fill page physical bytes")
                totals["cache_pages"]+=1
        close=read_table(directory/"close.tsv")[0]
        test(all(v==0 for k,v in close.items() if k!="peak_backing_bytes") and close["peak_backing_bytes"]<=36*P,"model close")
    test(totals["program_pages"]==totals["cache_pages"]==totals["captured_pages"]==8,"page program/fill coverage")
    FACTS["RAM14"].update(totals)
    FACTS["RAM15"]["cpu_model_capture_free_actual_write_pages"]=totals["captured_pages"]


def source_and_commands(resource, model, build, ctest, candidate):
    b=BASE/"runs"/build
    c=BASE/"runs"/ctest
    argv=receipt(b/"build.json")
    test(argv and str(BASE/"build").lower() in " ".join(argv).replace("/","\\").lower(), "bound build directory")
    final=js(b/"source.json")
    source=js(resource/"source.json")
    fields=("src/","include/","cmake/","experiments/","examples/","tests/","configs/","acceptance/","integrations/")
    compiled={k:v for k,v in final["files"].items() if k.startswith(fields) or k=="CMakeLists.txt"}
    test(final["head"]==candidate==source["head"],"formal resource source")
    for name in ("runs/build-001","runs/build-002","runs/"+ctest):
        old=js(BASE/name/"source.json")["files"]
        test(all(old.get(k)==v for k,v in compiled.items()),f"compiler or CTest source changed {name}")
    expected=compiled|{"validation/ram/r2/resources.cpp":source["files"]["validation/ram/r2/resources.cpp"]}
    test(final["files"]["validation/ram/r2/resources.cpp"]==expected["validation/ram/r2/resources.cpp"],"resource harness mismatch")
    paths=subprocess.check_output(["git","ls-tree","-r","--name-only",candidate],cwd=REPO).decode().splitlines()
    test(set(compiled)=={p for p in paths if p.startswith(fields) or p=="CMakeLists.txt"},"missing product/test source file")
    proc=subprocess.Popen(["git","cat-file","--batch"],cwd=REPO,stdin=subprocess.PIPE,stdout=subprocess.PIPE)
    for p,h in expected.items():
        proc.stdin.write(f"{candidate}:{p}\n".encode())
        proc.stdin.flush()
        header=proc.stdout.readline().split()
        test(header[1]==b"blob" and sha(proc.stdout.read(int(header[2])))==h,"snapshot/commit "+p)
        test(proc.stdout.read(1)==b"\n","Git batch")
    proc.stdin.close()
    test(proc.wait(timeout=10)==0,"Git terminal")
    products=js(b/"products.json")
    bind=js(resource/"binding.json")
    test(not bind["preflight"] and bind["fixture_manifest"]==sha(raw(FIXTURE/"manifest.json"))==
         "c8e75b75ee188bff6c4d4dc791aa27eddca1e6e9352ae732c6fdb7c9372152a9", "official R0 fixture or preflight")
    for n,h in bind["sources"].items():
        test(source["files"]["validation/ram/r2/"+n]==h, "resource execution source "+n)
    test(bind["protocol_sha256"]==source["files"]["validation/ram/r2/resources-protocol.json"],"resource protocol binding")
    exe=Path(bind["executable"])
    test(products[str(exe.relative_to(BASE/"build"))]==bind["binary_sha256"]==sha(raw(exe)),"resource binary identity")
    freeze=js(model/"freeze.json")
    test(freeze["backend"]=="ram" and freeze["max_backing_bytes"]==36*P,"model backend/cap")
    libs={}
    for f in freeze["files"]:
        p=Path(f["path"])
        if p.suffix==".lib":
            test(products[str(p.relative_to(BASE/"build"))]==f["sha256"]==sha(raw(p)), f"model link library {p}")
            libs[p.name]=f["sha256"]
        elif p.is_relative_to(REPO):
            test(final["files"][p.relative_to(REPO).as_posix()]==f["sha256"],"frozen model observer/source "+p.name)
        else:
            test(sha(raw(p))==f["sha256"],"model data reference "+p.name)
    test(set(libs)=={"hbf_eventlab.lib","hbf_eventlab_data.lib"},"model and adapter library binding")
    model_binary=js(model/"binary.json")
    test(sha(raw(Path(model_binary["path"])))==model_binary["sha256"],"observer binary digest")
    for op in ("configure","build","object-1","object-2"):
        cmd=receipt(model/f"{op}.command.json")
        if op.startswith("object-"):
            test(Path(cmd[0])==Path(model_binary["path"]), "wrong observer execution binary")
    receipt(c/"ctest.json")
    profile=js(BASE/"profile.json")
    planned=set(raw(c/"required.txt").decode().splitlines())
    cases=ET.fromstring(raw(c/"results.xml")).findall("testcase")
    test(planned==set(profile["expected"])=={r.get("name") for r in cases} and len(cases)==len(planned),"CPU CTest roster")
    test(all(r.get("status")=="run" and not any(r.find(k) is not None for k in ("skipped","failure","error")) for r in cases),
         "CPU tests unavailable, skipped or failed")
    return dict(candidate=candidate,prior_gr1="dcbbcaf0dbc100680e862b7a5e22477348db8291",
                native_build=b.name,resource_run=resource.name,model_run=model.name,ctest_run=c.name,cpu_ctest=len(cases),
                bound_product_test_files=len(compiled),native_harness_sha256=expected["validation/ram/r2/resources.cpp"],
                model_linked_libraries=libs,model_observer_sha256=model_binary["sha256"],
                resource_witness_sha256=bind["binary_sha256"])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("new_output",type=Path)
    parser.add_argument("--candidate",default="e7c44c7166327e0179cbcf188c1e557d4b6b67ef")
    parser.add_argument("--resources",default="formal-001")
    parser.add_argument("--model",default="ram-001")
    parser.add_argument("--build",default="build-003")
    parser.add_argument("--ctest",default="ctest-001")
    args=parser.parse_args()
    test(not args.new_output.exists(),"new report path required")
    resource=BASE/"resources/runs"/args.resources
    model=BASE/"model_data"/args.model
    report={"gate":"GR2","invocation":[sys.executable,"-B",str(Path(__file__).resolve()),*sys.argv[1:]],
            "reviewer_sha256":sha(Path(__file__).read_bytes())}
    try:
        pages=fixture()
        report["sources"]=source_and_commands(resource,model,args.build,args.ctest,args.candidate)
        resource_cases(resource,pages)
        model_cases(model,pages)
        test(len(FACTS)==6 and len(NEG)>=9,"incomplete review")
        report["status"]="ACCEPTED"
    except Exception as exc:
        report["status"]="INCOMPLETE"
        report["error"]=f"{type(exc).__name__}: {exc}"
    report.update(items={k:{"status":"ACCEPTED" if report["status"]=="ACCEPTED" else "observed pending review",
                            **v} for k,v in sorted(FACTS.items())},negatives=NEG,raw_input_sha256=DIGESTS)
    with args.new_output.open("x",encoding="utf-8") as f:
        json.dump(report,f,ensure_ascii=False,indent=2)
        f.write("\n")
    print(report["status"],report.get("error",""))
    return int(report["status"]!="ACCEPTED")


if __name__=="__main__":
    raise SystemExit(main())
