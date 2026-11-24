"""Validate the dependent GPU chains against the input bytes and summarize paired runs."""

import argparse
import csv
import hashlib
import json
import re
import statistics
import struct
import sys
from collections import Counter, defaultdict
from pathlib import Path, PureWindowsPath

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "acceptance"))
from stage_tests import check_io_audit, check_read_sources


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_rows(path):
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream, delimiter="\t"))


def write_rows(path, rows):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, delimiter="\t", fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow({key: round(value, 6) if isinstance(value, float) else value
                             for key, value in row.items()})


def reference(image, chains, steps):
    """Interpret the little-endian input as 64-byte records, independent of the GPU runtime."""
    require(len(image) == 8 * 4096, "expected eight input pages")
    visits = {}
    final = {}
    for chain in range(chains):
        index = chain
        acc = 2166136261 ^ chain
        for step in range(steps):
            require(0 <= index < len(image) // 64, f"invalid CPU reference index {index}")
            next_index, value = struct.unpack_from("<II", image, index * 64)
            acc = ((acc ^ value) * 16777619 + next_index) & 0xffffffff
            visits[chain, step] = (index, next_index, value, acc)
            index = next_index
        final[chain] = (index, acc)
    return visits, final


def occupancy(intervals):
    """Time-weighted outstanding and peak over first interval start through last finish."""
    require(all(end >= start for start, end in intervals), "inverted interval")
    span = max(end for _, end in intervals) - min(start for start, _ in intervals)
    edges = Counter()
    for start, end in intervals:
        edges[start] += 1
        edges[end] -= 1
    active = peak = 0
    for key in sorted(edges):
        active += edges[key]
        peak = max(peak, active)
    require(active == 0 and span > 0, "invalid observation horizon")
    return sum(end - start for start, end in intervals) / span, peak


def access_metrics(folder, image, meta):
    chains, steps = int(meta["chains"]), int(meta["steps"])
    delay_ns = int(meta["delay_us"]) * 1000
    visits, final = reference(image, chains, steps)
    rows = read_rows(folder / "accesses.tsv")
    require(len(rows) == len(visits), "wrong number of GPU observations")
    samples = defaultdict(list)
    gpu_intervals, model_intervals = [], []
    host_times = []
    order = {}
    consumed_by_chain = {}
    for row in sorted(rows, key=lambda r: (int(r["chain"]), int(r["step"]))):
        def v(key):
            return int(row[key])

        chain, step = v("chain"), v("step")
        actual = tuple(v(key) for key in ("record", "next", "value", "acc"))
        require(visits.pop((chain, step), None) == actual, f"CPU disagrees at chain {chain} step {step}")
        require(v("host_record") == actual[0] and v("record_bytes") == 8 and
                v("producer") == chain and v("ticket") == step+1,
                "runtime address or GPU request identity disagrees with CPU chain")
        require(v("dispatch") not in order, "repeated model dispatch")
        order[v("dispatch")] = (chain, step, actual[0])

        wanted, grant, arrival, seen, resumed = (
            v(key) for key in ("wanted_ns", "granted_ns", "arrival_ns", "completion_seen_ns", "resumed_ns"))
        require(wanted <= grant <= arrival <= seen <= resumed <= v("consumed_ns"), "inverted GPU clock stages")
        if step:
            require(wanted >= consumed_by_chain[chain], "next dependent request precedes previous consumption")
            samples["gpu_between_steps_us"].append((wanted - consumed_by_chain[chain]) / 1000)
        consumed_by_chain[chain] = v("consumed_ns")
        gpu_intervals.append((arrival, resumed))
        samples["gpu_grant_us"].append((grant-wanted)/1000)
        samples["gpu_floor_us"].append((arrival-grant)/1000)
        samples["gpu_completion_wait_us"].append((seen-arrival)/1000)
        samples["gpu_consume_tail_us"].append((resumed-seen)/1000)
        samples["gpu_response_us"].append((resumed-arrival)/1000)

        admitted, ready, published = (v(key) for key in ("admitted_wall_ns","ready_wall_ns","published_wall_ns"))
        require(0 < admitted <= ready <= published and published-ready >= delay_ns,
                "invalid host admission, data-ready or publication timing")
        host_times.append((admitted,ready))
        samples["host_to_ready_us"].append((ready-admitted)/1000)
        samples["host_publish_us"].append((published-ready)/1000)
        samples["host_publish_excess_us"].append((published-ready-delay_ns)/1000)

        arrival_ps, admitted_ps, end_ps = (v(key) for key in ("arrival_ps","admitted_ps","end_ps"))
        require(arrival_ps <= admitted_ps <= end_ps and v("modeled_ps") == end_ps-admitted_ps and
                resumed-arrival >= v("delay_ns"), "model duration or GPU target wait mismatch")
        model_intervals.append((admitted_ps, end_ps))
        samples["model_arrival_ps"].append(arrival_ps)
        samples["model_service_us"].append((end_ps-admitted_ps)/1_000_000)
        samples["model_admission_queue_us"].append((admitted_ps-arrival_ps)/1_000_000)

    require(not visits, "missing chain steps")
    results = read_rows(folder / "results.tsv")
    for row in results:
        require(final.pop(int(row["chain"]), None) == (int(row["record"]), int(row["acc"])), "wrong GPU final result")
        require(int(row["started_ns"]) <= consumed_by_chain[int(row["chain"])] <= int(row["finished_ns"]),
                "invalid chain finish on the device clock")
    require(not final, "missing GPU final results")
    require(sorted(order) == list(range(1,len(rows)+1)), "missing dispatch sequence")
    arrivals = sorted(samples.pop("model_arrival_ps"))
    observed = {f"{key}_mean": statistics.mean(values) for key, values in samples.items()}
    if "gpu_between_steps_us_mean" not in observed:
        observed["gpu_between_steps_us_mean"] = 0
    observed["model_arrival_gap_us_mean"] = (arrivals[-1]-arrivals[0])/max(1,len(rows)-1)/1_000_000
    observed["model_input_span_ps"] = arrivals[-1]-arrivals[0]
    observed["model_end_ps"] = max(end for _, end in model_intervals)
    observed["gpu_walk_ms"] = (max(int(r["finished_ns"]) for r in results)-
                               min(int(r["started_ns"]) for r in results))/1_000_000
    observed["model_inflight_avg"], observed["model_inflight_peak"] = occupancy(model_intervals)
    observed["gpu_inflight_avg"], observed["gpu_inflight_peak"] = occupancy(gpu_intervals)
    # Count distinct events, even when several other results' hold windows overlap.
    holds = [(ready, ready+delay_ns) for _,ready in host_times]
    observed["admissions_during_other_hold"] = sum(
        any(left < admitted < right for left,right in holds) for admitted,_ in host_times)
    observed["ready_events_during_other_hold"] = sum(
        any(left < ready < right for left,right in holds) for _,ready in host_times)
    require(observed["gpu_inflight_peak"] <= chains, "more GPU reads than independent chains")
    return observed, order, Counter(end for _, end in model_intervals)


def covered_ns(intervals, start, end):
    """Length of the interval union intersected with [start,end)."""
    right, covered = start, 0
    for left, finish in sorted(intervals):
        finish = min(end, finish)
        covered += max(0, finish-max(right,left))
        right = max(right,finish)
    return covered


def storage_metrics(folder, model_ends, meta):
    backing = folder / "backing.bin"
    check_io_audit(backing.with_suffix(".bin.io.tsv"), backing.stat().st_size, 4096)
    check_read_sources(backing)
    reads = read_rows(backing.with_suffix(".bin.read.tsv"))
    by_parent = defaultdict(dict)
    jobs = {}
    sources = Counter()
    for row in reads:
        event = row["event"]
        if event in ("model-finished","external-ready","source-read"):
            parent = by_parent[row["parent"]]
            require(event not in parent, "duplicate parent event for a one-sector read")
            parent[event] = row
        if event in ("source-read","cache-write"):
            action = "read" if event == "source-read" else "write"
            key = (row["job"],action,row["extent"],row["allocation_generation"],row["file_offset"])
            require(key not in jobs, "duplicate physical read action")
            jobs[key] = row["parent"]
        if event == "source-read":
            sources[row["source"]] += 1
    require(Counter(int(p["model-finished"]["tick"]) for p in by_parent.values()) == model_ends,
            "model finish ticks disagree between read parents and GPU runtime")
    require(set(sources) <= {"nand","cache"}, "unexpected source for committed input")
    start, end = int(meta["kernel_wall_start_ns"]), int(meta["kernel_wall_end_ns"])
    totals = Counter()
    pending = {}
    measured_native = []
    per_parent_native = defaultdict(list)
    for row in read_rows(backing.with_suffix(".bin.io.tsv")):
        event, action = row["event"], row["action"]
        key = (row["job"],action,row["extent"],row["generation"],row["offset"])
        timestamp = int(row["wall_ns"])
        if event == "submit":
            pending[key] = timestamp
        elif event == "complete":
            submitted = pending.pop(key)
            require(row["status"] == "Ok" and int(row["system_error"]) == 0, "native I/O failed")
            phase = "read_phase" if key in jobs else "init"
            if phase == "read_phase":
                require(start <= submitted <= timestamp <= end, "workload I/O outside measured wall window")
                measured_native.append((submitted,timestamp))
                per_parent_native[jobs[key]].append((submitted,timestamp))
            else:
                require(timestamp <= start, "unattributed I/O during or after workload")
            totals[f"{phase}_{action}_B"] += int(row["actual_bytes"])
            totals[f"{phase}_{action}_ops"] += 1
            totals[f"{phase}_{action}_ns"] += timestamp-submitted
    require(not pending and totals["read_phase_read_ops"] == len(by_parent) and
            len(jobs) == totals["read_phase_read_ops"]+totals["read_phase_write_ops"],
            "unmatched selected physical source actions")
    wait_parts = Counter()
    parents = []
    for parent, events in by_parent.items():
        begin = int(events["model-finished"]["wall_ns"])
        ready = int(events["external-ready"]["wall_ns"])
        window = ready-begin
        own = per_parent_native[parent]
        require(window >= 0 and own, "missing data-ready window or physical actions")
        first_submit = min(left for left,_ in own)
        before_own = max(0,min(ready,first_submit)-begin)
        own_active = covered_ns(own,begin,ready)
        remaining = window-before_own-own_active
        other_active = covered_ns(measured_native,begin,ready)-own_active
        require(remaining >= 0 and 0 <= other_active <= window-own_active, "native overlap inconsistent")
        wait_parts.update(total=window,before_first_own=before_own,own_io=own_active,
                          remaining=remaining,other_io=other_active)
        parents.append({"run":folder.name,"parent":int(parent),"source":events["source-read"]["source"],
                        "model_finish_wall_ns":begin,"external_ready_wall_ns":ready,
                        "first_own_native_submit_ns":first_submit,"post_model_window_ns":window,
                        "before_first_own_ns":before_own,"own_io_overlap_ns":own_active,"remaining_ns":remaining,
                        "other_io_overlap_ns":other_active})
    busy = covered_ns(measured_native,start,end)
    return {
        "read_model_done_to_bytes_us_mean":wait_parts["total"]/len(by_parent)/1000,
        **{f"post_model_{key}_us_mean":wait_parts[key]/len(by_parent)/1000
           for key in ("before_first_own","own_io","remaining","other_io")},
        "native_active_pct":100*busy/(end-start),
        "native_service_us_per_request":(totals["read_phase_read_ns"]+totals["read_phase_write_ns"])/len(by_parent)/1000,
        "nand_reads": sources["nand"], "cache_reads": sources["cache"],
        **{key: totals[key] for phase in ("init","read_phase") for action in ("read","write")
           for key in (f"{phase}_{action}_B", f"{phase}_{action}_ops", f"{phase}_{action}_ns")},
    }, parents


def analyze_run(folder, image, rep):
    meta, = read_rows(folder / "metrics.tsv")
    chains, steps, delay = (int(meta[key]) for key in ("chains","steps","delay_us"))
    requests = chains*steps
    require(int(meta["active_results"]) == int(meta["fence_reclaims"]) == 0 and
            int(meta["submitted"]) == int(meta["completed"]) == int(meta["result_acks"]) == requests,
            "incomplete GPU requests or consumer acknowledgements")
    duration = int(meta["kernel_wall_ns"])
    require(duration == int(meta["kernel_wall_end_ns"])-int(meta["kernel_wall_start_ns"]) > 0,
            "invalid workload wall clock")
    access, order, model_ends = access_metrics(folder, image, meta)
    storage, parents = storage_metrics(folder, model_ends, meta)
    row = {"run":folder.name,"rep":rep,"chains":chains,"steps":steps,"delay_us":delay,"requests":requests,
           "wall_ms":duration/1_000_000,"krequests_s":requests*1_000_000/duration,
           "requested_B":requests*8, **access, **storage}
    for key in ("peak_inflight","peak_results","peak_outstanding_jobs_sampled","owner_polls","result_acks",
                "init_programs","store_lifetime_peak_extents","store_lifetime_peak_jobs","store_lifetime_peak_buffers",
                "store_lifetime_peak_working_pages","model_final_ps"):
        row[key] = int(meta[key])
    require(row["init_programs"] == len(image)//4096, "missing initialized pages")
    require(storage["nand_reads"] == int(meta["physical_nand_reads"]) == int(meta["model_senses"])
            and storage["cache_reads"] == int(meta["physical_cache_reads"]) == int(meta["model_cache_hits"]),
            "physical/model source counters disagree")
    return row, order, parents


def check_inputs(folder, root, volume, design, command, alternate=False):
    meta, = read_rows(folder/"metrics.tsv")
    relative = folder.relative_to(root)
    recorded_root = PureWindowsPath(volume["root"])
    args = command["argv"]
    expected_input = "alternate.bin" if alternate else "records.bin"
    require(len(args) == 6 and PureWindowsPath(args[1]) == recorded_root / expected_input and
            PureWindowsPath(args[2]) == recorded_root / relative.as_posix() and
            tuple(map(int,args[3:])) == tuple(int(meta[k]) for k in ("chains","steps","delay_us")) and
            int(meta["steps"]) == design["steps"] and (root/command["log"]).is_file(),
            f"input or command differs from registered configuration: {folder}")
    file = folder/"backing.bin"
    path,guid,size,logical,physical,handle,align,serial = file.with_suffix(".bin.volume.tsv").read_text(
        encoding="utf-8").strip().split("\t")
    require(PureWindowsPath(path.removeprefix("\\\\?\\")) == recorded_root / relative.as_posix() / file.name and
            guid.casefold() == volume["volume_guid_path"].casefold() and
            int(size) == file.stat().st_size and int(logical) == volume["logical_sector_bytes"] and
            int(physical) == volume["physical_sector_bytes"] and int(align) == 4096 and int(serial) > 0,
            f"physical backing volume differs from the audited SSD: {folder}")
    return meta


def summarize(root):
    image = (root / "records.bin").read_bytes()
    design = json.loads((root / "design.json").read_bytes())
    volume = json.loads((root/"volume.json").read_text(encoding="utf-8-sig"))
    require(volume["media"] == "SSD" and volume["filesystem"] == "NTFS" and volume["bus"],
            "experiment volume identity missing")
    require(hashlib.sha256(image).hexdigest() == design["input_sha256"] and
            len(image) == design["record_bytes"]*design["records"], "input differs from frozen design")
    commands = {}
    for line in (root / "commands.jsonl").read_text(encoding="utf-8").splitlines():
        command = json.loads(line)
        require(command["sample"] not in commands and command["exit_code"] == 0, "duplicate or failed measured sample")
        commands[command["sample"]] = command
    common = None
    settings = ("gpu_uuid","time_scale","producer_slots","result_slots","native_lanes","sense_ps",
                "program_ps","erase_ps","cache_access_ps","read_window_ps","model_epoch_ps")
    dirs = sorted((root/"runs").iterdir())
    require(set(commands) == {"control/alternate",*("runs/"+d.name for d in dirs)} and
            len({c["argv"][0] for c in commands.values()}) == 1, "unexpected measured commands")
    runs, orders, parent_details = [], {}, []
    for folder in dirs:
        name = re.fullmatch(r"r(\d+)-c(\d+)-d(\d+)",folder.name)
        require(folder.is_dir() and name, f"unexpected run path {folder}")
        rep,chains,delay = map(int,name.groups())
        try:
            row, order, parents = analyze_run(folder,image,rep)
            meta = check_inputs(folder,root,volume,design,commands["runs/"+folder.name])
        except (KeyError, ValueError, OSError) as error:
            raise ValueError(f"{folder}: {error}") from error
        require((row["chains"],row["delay_us"]) == (chains,delay), f"run label disagrees with {folder}")
        current = {key:meta[key] for key in settings}
        require(common is None or common == current, "GPU, model timing or capacity changed between measurements")
        common = current
        row["process_wall_ms"] = commands["runs/"+folder.name]["process_wall_ns"]/1_000_000
        orders[folder.name] = order
        runs.append(row)
        parent_details.extend(parents)
    groups = defaultdict(list)
    pairs = defaultdict(dict)
    for row in runs:
        groups[row["chains"],row["delay_us"]].append(row)
        pair = pairs[row["chains"],row["rep"]]
        require(row["delay_us"] not in pair, "duplicate paired sample")
        pair[row["delay_us"]] = row
    require(set(groups) == {(n,d) for n in design["chain_counts"] for d in design["delays_us"]}
            == {(n,d) for n in (1,4,16) for d in (0,2000)}, "incomplete comparison matrix")
    decision = root/"pilot-decision.json"
    repeat_count = json.loads(decision.read_bytes())["extend_to"] if decision.is_file() else design["pilot_repeats"]
    require(all({r["rep"] for r in rows} == set(range(1,repeat_count+1)) for rows in groups.values()),
            "missing or extra measured repetitions")
    require(len({r["steps"] for r in runs}) == 1, "steps differ across matrix")
    keys = [k for k in runs[0] if k not in ("run","rep","chains","steps","delay_us")]
    summary = []
    for (chains,delay), rows in sorted(groups.items()):
        times = [r["wall_ms"] for r in rows]
        med = statistics.median(times)
        summary.append({"chains":chains,"delay_us":delay,"repeats":len(rows),
                        "wall_min_ms":min(times),"wall_max_ms":max(times),
                        "wall_range_pct":100*(max(times)-min(times))/med,
                        "wall_mad_pct":100*statistics.median(abs(t-med) for t in times)/med,
                        **{k:statistics.median(r[k] for r in rows) for k in keys}})
    differences = []
    for (chains,rep), pair in sorted(pairs.items()):
        require(set(pair) == {0,2000}, f"unpaired repetition {rep} for {chains} chains")
        normal, delayed = pair[0], pair[2000]
        a, b = orders[normal["run"]], orders[delayed["run"]]
        differences.append({"chains":chains,"rep":rep,"normal":normal["run"],"delayed":delayed["run"],
                            "dispatch_positions_changed":sum(a[k]!=b[k] for k in a),
                            **{f"delta_{k}":delayed[k]-normal[k] for k in (
                                "wall_ms","krequests_s","gpu_inflight_avg","model_inflight_avg",
                                "model_arrival_gap_us_mean","model_service_us_mean","host_to_ready_us_mean",
                                "host_publish_us_mean","gpu_response_us_mean")}})
    control = root / "control/alternate"
    require(control.is_dir(), "counterfactual sample missing")
    alternate = (root/"alternate.bin").read_bytes()
    require(hashlib.sha256(alternate).hexdigest() == design["alternate_sha256"] and
            len(alternate)==len(image) and alternate[:4]!=image[:4] and alternate[4:]==image[4:],
            "counterfactual must change only record zero's next field")
    observed, order, _ = analyze_run(control,alternate,0)
    meta = check_inputs(control,root,volume,design,commands["control/alternate"],True)
    require(common == {key:meta[key] for key in settings}, "control uses different timing or capacity")
    base = groups[1,0][0]
    require(observed["steps"] == base["steps"] and observed["chains"]==1 and observed["delay_us"]==0,
            "counterfactual setting changed")
    a = [v[2] for _,v in sorted(orders[base["run"]].items())]
    b = [v[2] for _,v in sorted(order.items())]
    require(a[0]==b[0]==0 and a[1]!=b[1], "changing first next did not redirect second model input")
    control_result = {"baseline_records":a,"alternate_records":b,
                      "alternate_sha256":hashlib.sha256(alternate).hexdigest()}
    write_rows(root/"runs.tsv",runs)
    write_rows(root/"parent_waits.tsv",parent_details)
    write_rows(root/"summary.tsv",summary)
    write_rows(root/"paired.tsv",differences)
    result = {"fixture_sha256":hashlib.sha256(image).hexdigest(), "runs_verified":len(runs),
              "steps_verified":sum(r["requests"] for r in runs), "counterfactual":control_result,
              "group_statistic":"median of per-run values; MAD is median absolute deviation",
              "paired_delta":"delayed minus normal in the same chain-count/repetition pair",
              "fixed_fields":common, "groups":summary}
    (root/"summary.json").write_text(json.dumps(result,indent=2)+"\n",encoding="utf-8")
    print(f"verified {len(runs)} runs, {result['steps_verified']} measured accesses; counterfactual={bool(control_result)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=["summarize"])
    parser.add_argument("--root",type=Path,required=True)
    summarize(parser.parse_args().root.resolve(strict=True))
