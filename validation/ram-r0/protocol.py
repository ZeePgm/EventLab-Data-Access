"""Check the frozen R0 protocol at admission, including deliberately invalid profiles."""
import argparse
import copy
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent


def require(value, why):
    if not value:
        raise ValueError(why)


def positive_fields(fields, names):
    for key in names:
        value = fields.get(key)
        require(type(value) is int and value > 0, "missing or unbounded " + key)


def admit(version, backend, location, budgets):
    require(version == 1, "unsupported contract version")
    require(location == "Host", "unsupported payload location")
    require(backend == "physical-ssd", "host-ram not implemented" if backend == "host-ram" else "unknown backend")
    working = budgets["working_profile"]
    positive_fields(working, ("jobs_including_queued_and_issued", "workers", "read_parent_slots", "read_fragment_descriptors",
                "working_pages", "aligned_stage_pages", "audit_buffer_bytes", "extent_handles_live_generations",
                "snapshot_bytes", "retention_fragment_bindings", "write_tickets", "version_descriptors",
                "region_backing_bytes", "host_result_bytes", "host_payload_and_audit_ceiling_bytes"))
    steady = budgets["steady_state"]
    retained = steady.get("allowed_resident")
    require(isinstance(retained, list) and set(retained) == {"declared allocator/worker pool",
            "registered live ranges and initialized NAND generation", "current bank cache", "retention entries named by model"},
            "resident pool not declared")
    for phase, fields in [("request_drain", ("outstanding_jobs", "request_references", "unconsumed_results")),
                          ("unregister_close", ("session_references", "backing_bytes", "jobs", "return_slots_in_use"))]:
        for key in fields:
            value = steady[phase].get(key)
            require(type(value) is int and value == 0, f"invalid steady-state bound {phase}.{key}")
    gpu_bytes = working.get("gpu_delivery_bytes_in_cpu_worked_case")
    require(type(gpu_bytes) is int and gpu_bytes == 0, "unexpected CPU-only GPU allocation")
    times = budgets["timeouts"]
    positive_fields(times, ("protocol_check_s", "source_subcommand_s", "request_drain_s", "unregister_close_s"))
    require(times["request_drain_s"] <= times["unregister_close_s"], "drain deadline exceeds close deadline")
    g = budgets["geometry"]
    positive_fields(g, ("host_channels", "dies_per_channel", "banks_per_die", "logical_blocks_per_bank",
                    "spare_blocks_per_bank", "pages_per_block", "page_bytes", "sector_bytes", "tick_ps", "zone_size_dlus"))
    page = g["page_bytes"]
    require((page, g["sector_bytes"], g["tick_ps"]) == (4096, 64, 1), "incompatible core geometry or Tick")
    capacity = page * g["pages_per_block"] * g["logical_blocks_per_bank"] * g["host_channels"] * g["dies_per_channel"] * g["banks_per_die"]
    logical = budgets["logical"]
    positive_fields(logical, ("modeled_bytes", "maximum_registered_range_bytes", "maximum_registration_count"))
    require(logical["modeled_bytes"] == capacity, "logical capacity")
    range_bytes = logical["maximum_registered_range_bytes"]
    require(range_bytes * logical["maximum_registration_count"] <= capacity and range_bytes % g["sector_bytes"] == 0,
            "registration envelope exceeds logical capacity or alignment")
    require(working["workers"] <= working["jobs_including_queued_and_issued"], "worker exceeds job budget")
    require(working["read_parent_slots"] <= working["read_fragment_descriptors"], "parent exceeds descriptor budget")
    fixture = budgets["fixture_artifacts"]
    positive_fields(fixture, ("byte_input_bytes", "gpu_A_bytes", "gpu_B_bytes", "chain_bytes_each", "chain_images"))
    require(max(fixture["chain_bytes_each"], fixture["gpu_A_bytes"], fixture["gpu_B_bytes"]) <= range_bytes,
            "fixture exceeds registration limit")
    regions = working["regions_bytes"]
    require(set(regions) == {"InputRetention", "Pending", "Nand", "Cache", "Temporary"}, "missing region budget")
    require(all(type(v) is int and v > 0 and v % page == 0 for v in regions.values()), "invalid region budget")
    require(sum(regions.values()) == working["region_backing_bytes"] == page * working["extent_handles_live_generations"], "backing accounting")
    total = sum(regions.values()) + page * (working["working_pages"] + working["aligned_stage_pages"])
    total += working["snapshot_bytes"] + working["host_result_bytes"] + working["audit_buffer_bytes"]
    require(total == working["host_payload_and_audit_ceiling_bytes"], "missing or double-counted payload allocation")
    return total


def elapsed(start_domain, start, end_domain, end):
    require(start_domain == end_domain, "cross-domain interval")
    require(end >= start, "reversed interval")
    return end - start


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", default="physical-ssd")
    parser.add_argument("--location", default="Host")
    parser.add_argument("--version", type=int, default=1)
    args = parser.parse_args()
    budgets = json.loads((HERE / "budgets.json").read_text(encoding="utf-8"))
    schema = json.loads((HERE / "clock-schema.json").read_text(encoding="utf-8"))
    total = admit(args.version, args.backend, args.location, budgets)
    example = schema["worked_example"]
    result = {}
    for name, domain, start, end in [
            ("model_service_from_accept_ps", "model", "accepted", "logical_terminal"),
            ("host_queue_ns", "host", "enqueue", "action_begin"),
            ("host_action_ns", "host", "action_begin", "action_end"),
            ("host_eligible_to_publish_ns", "host", "eligible", "publish"),
            ("host_publish_to_ack_ns", "host", "publish", "ack_observed")]:
        stamps = example[domain]
        result[name] = elapsed(domain, stamps[start], domain, stamps[end])
    require(result == example["expected"], "hand interval disagreement")
    mutations = []
    for version, backend, location, why in [(2, "physical-ssd", "Host", "unsupported contract version"),
            (1, "unknown", "Host", "unknown backend"), (1, "physical-ssd", "Device", "unsupported payload location"),
            (1, "host-ram", "Host", "host-ram not implemented")]:
        mutations.append((why, lambda v=version,b=backend,l=location: admit(v,b,l,budgets)))
    for key, value, why in [("jobs_including_queued_and_issued", 0, "missing or unbounded jobs_including_queued_and_issued"),
                            ("working_pages", None, "missing or unbounded working_pages")]:
        altered = copy.deepcopy(budgets)
        altered["working_profile"][key] = value
        mutations.append((why, lambda a=altered: admit(1,"physical-ssd","Host",a)))
    altered = copy.deepcopy(budgets)
    del altered["steady_state"]["allowed_resident"]
    mutations.append(("resident pool not declared", lambda: admit(1,"physical-ssd","Host",altered)))
    for section, field, value, reason in [
            ("logical", "maximum_registered_range_bytes", None, "missing or unbounded maximum_registered_range_bytes"),
            ("logical", "maximum_registration_count", 0, "missing or unbounded maximum_registration_count"),
            ("logical", "maximum_registered_range_bytes", 65536, "registration envelope exceeds logical capacity or alignment"),
            ("working_profile", "host_result_bytes", -64, "missing or unbounded host_result_bytes"),
            ("timeouts", "request_drain_s", None, "missing or unbounded request_drain_s"),
            ("timeouts", "unregister_close_s", 1, "drain deadline exceeds close deadline"),
            ("fixture_artifacts", "chain_images", False, "missing or unbounded chain_images")]:
        edited = copy.deepcopy(budgets)
        if value is None:
            del edited[section][field]
        else:
            edited[section][field] = value
        mutations.append((reason, lambda e=edited: admit(1, "physical-ssd", "Host", e)))
    mutations.append(("cross-domain interval", lambda: elapsed("Tick", 100, "Host", 200)))
    rejected = []
    for expected, operation in mutations:
        try:
            operation()
        except ValueError as error:
            require(str(error) == expected, "unexpected rejection " + str(error))
            rejected.append(str(error))
        else:
            raise ValueError("invalid input accepted: " + expected)
    print(json.dumps(dict(payload_ceiling_bytes=total, hand_intervals=result, negative_rejections=rejected), indent=2))


if __name__ == "__main__":
    main()
