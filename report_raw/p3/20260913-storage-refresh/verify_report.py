"""Read-only semantic verification of the refreshed report against primary evidence."""
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import xml.etree.ElementTree as ET
import zipfile

OUT = Path(__file__).resolve().parent
ROOT = OUT.parents[2]
WORK = ROOT / "tmp/pdfs/p3-storage-refresh-20260913"
REPORT = WORK / "CSE535-F25-Project-3-Report-filled.docx"
NS = {"w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main"}

def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def norm(value):
    return re.sub(r"\s+", " ", str(value)).strip()

def xmltext(element):
    return "".join(t.text or "" for t in element.findall(".//w:t", NS))

def load(name):
    return json.loads((OUT / name).read_text(encoding="utf-8"))

before = sha(REPORT)
with zipfile.ZipFile(REPORT) as z:
    document = ET.fromstring(z.read("word/document.xml"))
body = document.find("w:body", NS)
tables = body.findall("w:tbl", NS)
paras = [xmltext(p) for p in body.findall("w:p", NS)]
doc_prose = norm("\n".join(paras))
manifest = json.loads((WORK / "authoring_manifest.json").read_text(encoding="utf-8"))
functional = load("functional.json")["languages"]
expected_tables = load("expected_report_tables.json")["tables"]
parsed = load("parsed_capture.json")["runs"]
errors = []
table_checks = []
quote_checks = []

if len(tables) != 12:
    errors.append(f"Expected 12 original matrices; found {len(tables)}")
headings = [p for p in paras if re.fullmatch(r"Test case \d+", p.strip())]
if headings != [f"Test case {n}" for n in range(1, 16)]:
    errors.append(f"Case headings differ: {headings}")

for expected in expected_tables:
    ti, case = expected["original_table_index"], str(expected["case"])
    observed_rows = [[xmltext(c) for c in row.findall("w:tc", NS)]
                     for row in tables[ti].findall("w:tr", NS)]
    errors_here = []
    item_columns = expected["effective_item_columns"]
    headers = ["Node"] + [str(v) for v in item_columns]
    if case == "2":
        headers += ["-"] * 4
    if observed_rows[0] != headers:
        errors_here.append({"row": 0, "expected": headers, "actual": observed_rows[0]})
    cells = 0
    for ri, node in enumerate(expected["node_rows"], start=1):
        expected_row = [node]
        for ci, item in enumerate(item_columns):
            pb = expected["languages"]["go"]["row_major_values"][ri - 1][ci]
            value = "-" if pb is None else str(pb)
            if case == "2":
                # Check PrintDB literal state and validate conversion of unchanged
                # against a separately captured PrintBalance on this same node.
                printdb = functional["go"][case]["printdb"]["nodes"][node]["reported_items"].get(str(item), "-")
                if printdb == "unchanged":
                    if pb != 10:
                        errors_here.append({"node": node, "item": item,
                                            "error": "PrintDB unchanged converted to 10 without matching explicit PrintBalance"})
                    printdb = "10"
                if str(printdb) != value:
                    errors_here.append({"node": node, "item": item, "printdb": printdb, "printbalance": pb})
            expected_row.append(value)
            cells += 1
        if case == "2":
            expected_row += ["-"] * 4
        if observed_rows[ri] != expected_row:
            errors_here.append({"row": ri, "expected": expected_row, "actual": observed_rows[ri]})
    table_checks.append({"case": int(case), "table_index": ti, "checked_balance_cells": cells,
                         "rows": len(observed_rows), "pass": not errors_here, "errors": errors_here})
    errors.extend({"table_index": ti, **e} for e in errors_here)

# Derive required output blocks independently from parsed primary responses.
expected_quotes = []
def add(source, text, category, **extra):
    expected_quotes.append({"source": source.replace("\\", "/"), "text": text, "category": category, **extra})

def fsource(language, case):
    group = "case15" if case == 15 else "functional"
    return f"report_raw/p3/20260913-storage-refresh/{language}_{group}/stdout.txt"

for case in list(range(1, 10)) + [15]:
    add(fsource("go", case), functional["go"][str(case)]["next_text"], "functional", case=case, language="go")
for case in [4, 7, 15]:
    add(fsource("cpp", case), functional["cpp"][str(case)]["next_text"], "functional", case=case, language="cpp")
for case in [3, 7, 8]:
    for language in ["go", "cpp"]:
        add(fsource(language, case), functional[language][str(case)]["new_views"]["raw_text"], "new_view", case=case, language=language)
for language in ["go", "cpp"]:
    case9 = functional[language]["9"]
    add(fsource(language, 9), case9["reshard"][0]["raw_text"], "reshard", case=9, language=language)
    pb = next(item for item in case9["printbalance"] if item["phase"] == "after-reshard")
    add(fsource(language, 9), pb["raw_text"], "after_reshard_balance", case=9, language=language)
    add(fsource(language, 10), functional[language]["10"]["performance"]["raw_text"], "performance", case=10, language=language)
for case in range(11, 15):
    for language in ["go", "cpp"]:
        source = f"report_raw/p3/20260913-storage-refresh/{language}_case{case}/stdout.txt"
        item = parsed[f"{language}_case{case}"]["cases"][str(case)]
        for benchmark in item["benchmarks"]:
            add(source, benchmark["raw_text"], "benchmark", case=case, language=language,
                consistency=benchmark["consistency"], repeat=benchmark["repeat"])
        if case == 13:
            add(source, item["reshard"][0]["raw_text"], "reshard", case=case, language=language)

claimed_quotes = manifest["quotations"]
expected_counter = Counter((q["source"], norm(q["text"])) for q in expected_quotes)
claimed_counter = Counter((q["source"].replace("\\", "/"), norm(q["text"])) for q in claimed_quotes)
if expected_counter != claimed_counter:
    errors.append({"error": "Authoring quote collection does not match independently derived raw blocks",
                   "missing": list((expected_counter - claimed_counter).elements()),
                   "extra": list((claimed_counter - expected_counter).elements())})
for index, q in enumerate(expected_quotes):
    normalized = norm(q["text"])
    # Removing REPL prompts preserves the printed application text.
    raw = (ROOT / q["source"]).read_text(encoding="utf-8-sig")
    raw = re.sub(r"\[(?:next: set[^\]]*|no sets left)\] > ?", "", raw)
    in_raw = normalized in norm(raw)
    in_doc = normalized in doc_prose
    qc = {k: v for k, v in q.items() if k != "text"}
    qc.update({"block_index": index, "matches_primary_raw": in_raw, "present_in_docx": in_doc})
    quote_checks.append(qc)
    if not in_raw or not in_doc:
        errors.append({"error": "Required output block mismatch", **qc})

# Every discrepancy between the Go and C++ observed balances must be explicit.
difference_checks = []
for case in list(range(1, 10)) + [15]:
    go, cpp = functional["go"][str(case)], functional["cpp"][str(case)]
    grouped = {}
    for item, values in go["table_balances"].items():
        for node, value in values.items():
            cv = cpp["table_balances"].get(item, {}).get(node)
            if cv != value:
                grouped.setdefault((item, value, cv), []).append(node)
    for (item, go_value, cpp_value), nodes in grouped.items():
        phrase = f"Record {item}, {', '.join(nodes)}: Go {go_value}; C++ {cpp_value}."
        present = norm(phrase) in doc_prose
        difference_checks.append({"case": case, "item": item, "nodes": nodes,
                                  "go": go_value, "cpp": cpp_value, "present": present})
        if not present:
            errors.append({"error": "Missing Go/C++ balance discrepancy", "phrase": phrase})

if before != sha(REPORT):
    errors.append("Report changed during verification; rerun is needed")
if manifest["docx_sha256"] != before:
    errors.append("DOCX does not match authoring manifest hash")
audit = {"generated_utc": datetime.now(timezone.utc).isoformat(), "report": str(REPORT),
         "report_sha256": before, "all_mechanical_checks_pass": not errors,
         "scope": "Read-only semantic checking; PDF rendering and visual layout are owned by root.",
         "case_headings": headings, "table_checks": table_checks, "output_block_count": len(expected_quotes),
         "benchmark_repetition_count": sum(q["category"] == "benchmark" for q in expected_quotes),
         "output_block_checks": quote_checks, "explicit_cpp_differences": difference_checks,
         "errors": errors}
(OUT / "report_semantic_verification.json").write_text(json.dumps(audit, indent=2) + "\n", encoding="utf-8")
print(json.dumps({"pass": not errors, "docx_sha256": before, "tables": len(table_checks),
                  "balance_cells": sum(t["checked_balance_cells"] for t in table_checks),
                  "output_blocks": len(expected_quotes), "benchmark_repetitions": audit["benchmark_repetition_count"],
                  "cpp_difference_groups": len(difference_checks), "errors": errors}, indent=2))
