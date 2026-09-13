"""Parse capture.py observations without changing primary files or running the app.

Run this script again while capture.py progresses. Only prompt-terminated responses
are treated as complete while a run is active. Every extracted observation keeps
its exact response text and source byte range. Missing values are never inferred.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import datetime as dt
import hashlib
import json
from pathlib import Path
import re
import statistics

OUT = Path(__file__).resolve().parent
PROMPT = re.compile(rb"(?m)^\[(?:next: set \d+, \d+ commands|no sets left)\] > ")
NUMBER = r"[-+]?(?:\d+(?:\.\d*)?|\.\d+)"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def save_json(name, data):
    # Atomic replacement keeps consumers from reading a half-written result.
    target = OUT / name
    temporary = OUT / (name + ".tmp")
    temporary.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.replace(target)


def metric_fields(text, patterns):
    values = {}
    for keys, pattern in patterns:
        match = re.search(pattern, text, re.M)
        if match:
            for key, raw in zip(keys.split(), match.groups()):
                values[key] = float(raw) if "." in raw else int(raw)
    return values


def performance(text):
    if "Performance (" not in text:
        return None
    block = text[text.index("Performance ("):]
    return {"raw_text": block, "metrics": metric_fields(block, [
        ("transactions_submitted", r"transactions submitted\s*:\s*(\d+)"),
        ("replies_received", r"replies received\s*:\s*(\d+)"),
        ("committed", r"^\s*committed\s*:\s*(\d+)"),
        ("wall_seconds", rf"wall time\s*:\s*({NUMBER})\s*s"),
        ("throughput_committed_txn_per_second", rf"throughput\s*:\s*({NUMBER})\s*committed txn/s"),
        ("latency_mean_ms latency_median_ms", rf"latency\s+mean/median\s*:\s*({NUMBER}) ms / ({NUMBER}) ms"),
        ("latency_p99_ms latency_max_ms", rf"latency\s+p99/max\s*:\s*({NUMBER}) ms / ({NUMBER}) ms"),
    ])}


def transaction_outcomes(text):
    rows = []
    counts = {"transfer": Counter(), "read": Counter()}
    pattern = re.compile(r"^\s*(\([^\r\n)]+\))\s*->\s*(.+)$", re.M)
    for match in pattern.finditer(text):
        request, result = match.groups()
        parts = [v.strip() for v in request.strip("()").split(",")]
        kind = "read" if len(parts) == 1 else "transfer"
        numeric_read = re.fullmatch(r"-?\d+", result.strip()) if kind == "read" else None
        outcome = "value" if numeric_read else re.sub(r"\s+\([^()]*\)\s*$", "", result).strip()
        row = {"request": request, "kind": kind, "outcome": outcome, "raw_result": result,
               "raw_text": match.group(0)}
        if numeric_read:
            row["value"] = int(numeric_read.group())
        tail = re.search(rf"\(({NUMBER})ms, ([^)]+)\)$", result)
        if tail:
            row["latency_ms"] = float(tail[1])
            row["reply_node"] = tail[2]
        rows.append(row)
        counts[kind][outcome] += 1
    return {"source": "next command response only; printall replay is excluded",
            "rows": rows, "count": len(rows),
            "counts_by_kind": {k: dict(v) for k, v in counts.items()},
            "set_reported": metric_fields(text, [
                ("wall_seconds committed submitted", rf"set wall time ({NUMBER})s, (\d+)/(\d+) committed")])}


def new_views(text):
    declared = re.search(r"PrintView: (\d+) new-view message\(s\)", text)
    if not declared:
        return None
    start = declared.start()
    end = text.find("Performance (", start)
    block = text[start:end if end >= 0 else len(text)]
    starts = list(re.finditer(r"(?m)^\s*<NEW-VIEW[^\r\n]*", block))
    messages = []
    for index, match in enumerate(starts):
        raw = block[match.start():starts[index + 1].start() if index + 1 < len(starts) else len(block)]
        message = {"raw_text": raw, "header": match.group(0).strip()}
        header = re.search(r"ballot=\((\d+),(\d+)\), cluster=(c\d+), leader=(n\d+), entries=(\d+)> received by ([^\r\n]*)", raw)
        if header:
            message.update({"ballot": [int(header[1]), int(header[2])], "cluster": header[3],
                            "leader": header[4], "entries": int(header[5]),
                            "received_by": [v.strip() for v in header[6].split(",") if v.strip()]})
        upto = re.search(r"commit-upto=(\d+)", raw)
        if upto:
            message["commit_upto"] = int(upto[1])
        message["accept_lines"] = [line.strip() for line in raw.splitlines() if line.strip().startswith("ACCEPT ")]
        messages.append(message)
    return {"declared_count": int(declared[1]), "parsed_count": len(messages), "messages": messages, "raw_text": block}


def print_db(text):
    match = re.search(r"PrintDB: (\d+) modified item\(s\)", text)
    if not match:
        return None
    end = text.find("PrintView:", match.start())
    raw = text[match.start():end if end >= 0 else len(text)]
    nodes = {}
    for node, rest in re.findall(r"(?m)^\s*(n\d+): ([^\r\n]*)", raw):
        items = {}
        for item, value in re.findall(r"(\d+): (-?\d+|unchanged)(?=,|$)", rest):
            items[item] = int(value) if value != "unchanged" else value
        nodes[node] = {"reported_items": items, "raw_text": rest}
    return {"modified_items_count": int(match[1]), "nodes": nodes, "raw_text": raw,
            "totals": metric_fields(raw, [("observed expected", r"system total: (-?\d+) \(expected (-?\d+)\)")])}


def reshard(text):
    values = metric_fields(text, [
        ("transactions touched_items cross_shard_before cross_shard_after", r"PrintReshard: (\d+) transactions, (\d+) touched items, cross-shard (\d+) -> (\d+)"),
        ("relocated_records", r"(\d+) record\(s\) relocated"),
    ])
    relocations = [{"item": int(item), "from": old, "to": new}
                   for item, old, new in re.findall(r"\((\d+), (c\d+), (c\d+)\)", text)]
    return {"raw_text": text, "metrics": values, "relocations": relocations}


def benchmark(text):
    values = metric_fields(text, [
        ("n read_percent cross_percent skew window", rf"Benchmark: n=(\d+) read=(\d+)% cross=(\d+)% skew=({NUMBER}) window=(\d+)"),
        ("generated_read_only generated_intra_shard generated_cross_shard", r"generated mix: (\d+) read-only, (\d+) intra-shard, (\d+) cross-shard"),
        ("committed read aborted insufficient_funds no_reply", r"outcomes: (\d+) committed, (\d+) read, (\d+) aborted, (\d+) insufficient funds, (\d+) no reply"),
        ("accepted_before_consensus", r"accepted before consensus: (\d+), final outcome"),
        ("wall_seconds", rf"wall time ({NUMBER}) s"),
        ("throughput_txn_per_second replies_per_second throughput_per_cluster", rf"throughput ({NUMBER}) (?:committed|completed) txn/s \(({NUMBER}) replies/s, ({NUMBER}) per cluster\)"),
        ("latency_mean_ms latency_median_ms latency_p99_ms latency_max_ms", rf"latency mean ({NUMBER}) ms, median ({NUMBER}) ms, p99 ({NUMBER}) ms, max ({NUMBER}) ms"),
    ])
    consistency = re.search(r"consistency=(\S+)", text)
    result = {"raw_text": text, "metrics": values}
    throughput_basis = re.search(r"throughput " + NUMBER + r" (committed|completed) txn/s", text)
    if throughput_basis:
        result["throughput_basis"] = throughput_basis[1]
    final = re.search(r"accepted before consensus: \d+, final outcome ([^\r\n]+)", text)
    if final:
        result["final_outcomes_for_accepted"] = {outcome.strip(): int(count)
            for count, outcome in re.findall(r"(\d+) ([^,]+)(?:,|$)", final[1])}
        result["accepted_outcome_note"] = "Only explicitly printed final outcomes are included; absent outcome labels are not inferred."
    if consistency:
        result["reported_consistency"] = consistency[1]
    return result


def parse_run(folder):
    commands = json.loads((folder / "commands.json").read_text(encoding="utf-8"))
    manifest_path = folder / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else {}
    raw = (folder / "stdout.txt").read_bytes()
    finished = "end_utc" in manifest
    prompts = list(PROMPT.finditer(raw))
    warnings = []
    if finished and len(prompts) != len(commands):
        warnings.append(f"Command/prompt count mismatch: {len(commands)} commands, {len(prompts)} prompts")
    if not finished:
        warnings.append("Capture is still running; final response and unstarted commands are not treated as complete")
    if manifest.get("stdout_sha256") and digest(raw) != manifest["stdout_sha256"]:
        warnings.append("stdout SHA-256 does not match completed capture manifest")
    stdin_path = folder / "stdin.txt"
    if stdin_path.exists() and stdin_path.read_bytes() != "".join(c["command"] + "\n" for c in commands).encode():
        warnings.append("stdin does not match exact command metadata")
    responses = []
    cases = {}
    for index, metadata in enumerate(commands):
        response = {**metadata, "command_index": index, "response_complete": False}
        if index >= len(prompts):
            response["state"] = "no_prompt_observed"
            responses.append(response)
            continue
        prompt = prompts[index]
        start = prompt.end()
        end = prompts[index + 1].start() if index + 1 < len(prompts) else len(raw)
        content = raw[start:end]
        text = content.decode("utf-8", errors="replace")
        complete = index + 1 < len(prompts) or finished
        response.update({"prompt": prompt.group().decode(), "response_byte_start": start,
                         "response_byte_end_exclusive": end, "source_line": raw[:start].count(b"\n") + 1,
                         "raw_text": text, "response_complete": complete,
                         "state": "complete" if complete else "partial"})
        if "\ufffd" in text:
            warnings.append(f"Command {index}: invalid UTF-8 replaced in JSON; primary bytes remain unchanged")
        responses.append(response)
        if metadata["case"] is None:
            if complete and text.strip():
                warnings.append(f"Command {index}: unexpected output for quit")
            continue
        case = cases.setdefault(str(metadata["case"]), {"case": metadata["case"], "command_indices": [],
            "printbalance": [], "benchmarks": []})
        case["command_indices"].append(index)
        if not complete:
            continue
        verb = metadata["command"].split()[0]
        if verb == "next":
            case["next_text"] = text
            case["transaction_outcomes"] = transaction_outcomes(text)
            actual_set = re.search(r"=== set (\d+) ===", text)
            if not actual_set or int(actual_set[1]) != metadata["case"]:
                warnings.append(f"Command {index}: next response set does not match case {metadata['case']}")
        elif verb == "printall":
            case["printall_text"] = text
            case["performance"] = performance(text)
            case["new_views"] = new_views(text)
            case["printdb"] = print_db(text)
            if not case["performance"] or not case["new_views"] or not case["printdb"]:
                warnings.append(f"Command {index}: incomplete printall sections")
            elif case["new_views"]["parsed_count"] != case["new_views"]["declared_count"]:
                warnings.append(f"Command {index}: NEW-VIEW count mismatch")
        elif verb == "printbalance":
            pairs = re.findall(r"\b(n\d+):\s*(-?\d+)\b", text)
            values = {node: int(value) for node, value in pairs}
            balance = {"item": metadata["item"], "phase": metadata.get("phase"), "values": values,
                       "raw_text": text, "command_index": index,
                       "source_line": response["source_line"]}
            case["printbalance"].append(balance)
            if not pairs or len(values) != len(pairs) or re.sub(r"\b(n\d+):\s*-?\d+\b", "", text).strip(" ,\r\n\t"):
                warnings.append(f"Command {index}: unexpected PrintBalance response for item {metadata['item']}")
        elif verb == "status":
            case["status_text"] = text
            if not re.search(r"n\d+: failed=", text):
                warnings.append(f"Command {index}: status response missing node status")
        elif verb == "printreshard":
            case.setdefault("reshard", []).append({"phase": metadata.get("phase"), "command_index": index, **reshard(text)})
            if "PrintReshard:" not in text:
                warnings.append(f"Command {index}: PrintReshard response header not found")
        elif verb == "verify":
            case.setdefault("verify", []).append({"phase": metadata.get("phase"), "command_index": index, "raw_text": text})
            if not text.strip():
                warnings.append(f"Command {index}: empty verify response")
        elif verb == "bench":
            parsed = {"repeat": metadata["repeat"], "consistency": metadata["consistency"],
                      "command_index": index, "command": metadata["command"], **benchmark(text)}
            case["benchmarks"].append(parsed)
            required = {"n", "read_percent", "cross_percent", "skew", "window", "generated_read_only",
                        "generated_intra_shard", "generated_cross_shard", "committed", "read", "aborted",
                        "insufficient_funds", "no_reply", "wall_seconds", "throughput_txn_per_second",
                        "replies_per_second", "throughput_per_cluster", "latency_mean_ms", "latency_median_ms",
                        "latency_p99_ms", "latency_max_ms"}
            if not required.issubset(parsed["metrics"]) or parsed.get("reported_consistency") != metadata["consistency"]:
                warnings.append(f"Command {index}: benchmark metrics incomplete or consistency mismatch ({len(parsed['metrics'])} fields)")
            m = parsed["metrics"]
            if all(k in m for k in ("n", "committed", "read", "aborted", "insufficient_funds", "no_reply")):
                if m["n"] != sum(m[k] for k in ("committed", "read", "aborted", "insufficient_funds", "no_reply")) + m.get("accepted_before_consensus", 0):
                    warnings.append(f"Command {index}: benchmark outcome total differs from n")
            if "accepted_before_consensus" in m:
                if sum(parsed.get("final_outcomes_for_accepted", {}).values()) != m["accepted_before_consensus"]:
                    warnings.append(f"Command {index}: accepted count differs from printed final outcomes")
    for case in cases.values():
        indices = [i for i, c in enumerate(commands) if c["case"] == case["case"]]
        case["complete"] = all(responses[i]["response_complete"] for i in indices)
        case["table_balances"] = {str(row["item"]): row["values"] for row in case["printbalance"] if row["phase"] == "table"}
        case["after_reshard_balances"] = {str(row["item"]): row["values"] for row in case["printbalance"] if row["phase"] == "after-reshard"}
    return {"name": folder.name, "language": manifest.get("language", folder.name.split("_")[0]),
            "group": manifest.get("group"), "finished": finished, "manifest": manifest,
            "source_stdout": str(folder / "stdout.txt"), "source_stdout_sha256": digest(raw),
            "source_commands_sha256": digest((folder / "commands.json").read_bytes()),
            "stdout_bytes_parsed": len(raw), "command_count": len(commands), "prompt_count": len(prompts),
            "preamble_text": raw[:prompts[0].start() if prompts else len(raw)].decode("utf-8", errors="replace"),
            "warnings": warnings, "cases": cases, "responses": responses}


def benchmark_summary(runs):
    groups = defaultdict(list)
    for run in runs.values():
        for case in run["cases"].values():
            for bench in case["benchmarks"]:
                groups[(run["language"], case["case"], bench["consistency"])].append(bench)
    summaries = []
    for (language, case, consistency), rows in sorted(groups.items()):
        common_keys = set.intersection(*(set(row["metrics"]) for row in rows))
        medians = {key: statistics.median(row["metrics"][key] for row in rows) for key in sorted(common_keys)}
        summaries.append({"language": language, "case": case, "consistency": consistency,
                          "observed_repeats": len(rows), "complete_three_repeats": len(rows) == 3,
                          "throughput_bases": sorted({row.get("throughput_basis", "missing") for row in rows}),
                          "individual_runs": rows, "medians": medians,
                          "median_definition": "Median of the separately printed per-repeat metric; latency median is the median of each run's printed median, not a pooled latency median."})
    return summaries


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", help="Optional comma-separated capture directory names")
    args = parser.parse_args()
    selected = set(args.runs.split(",")) if args.runs else None
    runs = {}
    for commands in sorted(OUT.glob("*/commands.json")):
        folder = commands.parent
        if selected and folder.name not in selected:
            continue
        if (folder / "stdout.txt").exists():
            runs[folder.name] = parse_run(folder)
    stamp = dt.datetime.now(dt.timezone.utc).isoformat()
    metadata = {"generated_utc": stamp, "parser_sha256": digest(Path(__file__).read_bytes()),
                "notes": ["Primary stdin/stdout/stderr and capture metadata remain unmodified.",
                          "REPL responses are aligned in order to exact commands.json metadata; stdin is not echoed.",
                          "Explicit PrintBalance values alone populate table_balances; PrintDB 'unchanged' is retained as text.",
                          "Case 9 table balances precede the explicit printreshard command; after_reshard_balances are separate.",
                          "Incomplete responses are retained in responses but excluded from extracted observations."]}
    save_json("parsed_capture.json", {**metadata, "runs": runs})
    functional = defaultdict(dict)
    for run in runs.values():
        if run["group"] in ("functional", "case15"):
            for number, case in run["cases"].items():
                functional[run["language"]][number] = {"source_run": run["name"], **case}
    save_json("functional.json", {**metadata, "languages": functional,
                                 "warnings_by_run": {k: v["warnings"] for k, v in runs.items() if v["group"] in ("functional", "case15")}})
    save_json("benchmark_summary.json", {**metadata, "benchmarks": benchmark_summary(runs),
                                        "warnings_by_run": {k: v["warnings"] for k, v in runs.items() if v["group"] not in ("functional", "case15")}})
    print(json.dumps({"runs": {k: {"finished": v["finished"], "cases": list(v["cases"]), "warnings": v["warnings"]} for k, v in runs.items()}}, indent=2))


if __name__ == "__main__":
    main()
