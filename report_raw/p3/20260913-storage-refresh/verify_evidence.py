"""Independently verify capture files, table coverage, and expected observed cells."""
import hashlib
import json
from pathlib import Path
import xml.etree.ElementTree as ET
import zipfile

out = Path(__file__).resolve().parent
root = out.parents[2]
ns = {"w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main"}
functional = json.loads((out / "functional.json").read_text(encoding="utf-8"))
template = json.loads((out / "template_columns.json").read_text(encoding="utf-8"))
with zipfile.ZipFile(root / "CSE535-F25-Project-3-Report.docx") as z:
    document = ET.fromstring(z.read("word/document.xml"))
tables = document.findall(".//w:tbl", ns)

def text(cell):
    return "".join(t.text or "" for t in cell.findall(".//w:t", ns)).strip()

def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

errors = []
checks = []
for path in sorted(out.glob("*/manifest.json")):
    manifest = json.loads(path.read_text(encoding="utf-8"))
    if 'argv' not in manifest:
        continue  # Separate repeated-trial aggregate, verified by verify_trials.py.
    folder = path.parent
    file_checks = {name: digest(folder / f"{name}.txt") == manifest[f"{name}_sha256"]
                   for name in ("stdin", "stdout", "stderr")}
    binary_match = digest(manifest["argv"][0]) == manifest["binary_sha256"] == manifest["binary_sha256_after"]
    good = manifest["exit_code"] == 0 and not manifest["timed_out"] and all(file_checks.values()) and binary_match
    check = {"run": folder.name, "exit_code": manifest["exit_code"], "timed_out": manifest["timed_out"],
             "file_hashes_match": file_checks, "binary_hash_matches_before_and_after": binary_match,
             "stderr_bytes": (folder / "stderr.txt").stat().st_size, "pass": good}
    checks.append(check)
    if not good:
        errors.append(f"Capture validation failed: {folder.name}")

expected = []
for case_number, indices in template["case_tables"].items():
    for table_index in indices:
        table = tables[table_index]
        rows = table.findall("w:tr", ns)
        original_headers = [text(c) for c in rows[0].findall("w:tc", ns)]
        ids = [int(x) for x in original_headers[1:] if x.isdecimal()]
        if case_number == "2":
            ids = template["case_ids"]["2"]
        nodes = [text(row.findall("w:tc", ns)[0]) for row in rows[1:]]
        record = {"case": int(case_number), "original_table_index": table_index,
                  "original_headers": original_headers, "effective_item_columns": ids,
                  "node_rows": nodes, "languages": {},
                  "null_definition": "No explicit PrintBalance observation on this node; do not replace with 10 or infer a balance."}
        for language in ("go", "cpp"):
            case = functional["languages"][language][case_number]
            balances = case["table_balances"]
            for item in ids:
                if str(item) not in balances:
                    errors.append(f"Missing explicit PrintBalance: {language} case {case_number} item {item}")
            matrix = [[balances.get(str(item), {}).get(node) for item in ids] for node in nodes]
            record["languages"][language] = {"row_major_values": matrix,
                                               "observed_cells": sum(v is not None for row in matrix for v in row)}
        expected.append(record)

for language in ("go", "cpp"):
    for case_number, ids in template["case_ids"].items():
        case = functional["languages"][language][case_number]
        observed = set(case["table_balances"])
        if observed != {str(item) for item in ids}:
            errors.append(f"Unexpected/missing item columns: {language} case {case_number}")

(out / "expected_report_tables.json").write_text(json.dumps({"tables": expected}, indent=2) + "\n", encoding="utf-8")
audit = {"all_pass": not errors, "capture_run_count": len(checks), "run_checks": checks,
         "original_template_table_count": len(tables), "expected_report_table_count": len(expected),
         "errors": errors}
(out / "evidence_verification.json").write_text(json.dumps(audit, indent=2) + "\n", encoding="utf-8")
print(json.dumps({"all_pass": audit["all_pass"], "runs": len(checks), "tables": len(expected),
                  "stderr_nonempty": [c["run"] for c in checks if c["stderr_bytes"]], "errors": errors}, indent=2))
