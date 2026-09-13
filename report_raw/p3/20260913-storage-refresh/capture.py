"""Fresh, serial report observations from the installed final Project 3 binaries.

No application or testcase content is changed. stdout/stderr are exact bytes;
command meaning is recorded separately because the REPL does not echo stdin.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time
import xml.etree.ElementTree as ET
import zipfile

ROOT = Path(__file__).resolve().parents[3]
OUT = Path(__file__).resolve().parent
NS = {"w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main"}
CONFIG = {
    "go": {"cwd": ROOT / "project3", "binary": ROOT / "project3/bin/shardbank.exe",
           "expected_sha256": "63a4c6580264e8d6381e27e9c9b264ebe4b40e97c205990b92babb8e5b04d506",
           "build_manifest": OUT / "go_provenance.json"},
    "cpp": {"cwd": ROOT / "cpp/project3", "binary": ROOT / "cpp/project3/build/shardbank_cpp.exe",
            "expected_sha256": "7c6407326b0259e3f3f7e053ad019b52cd433d7cbd00660b13476f58daf5fbc6",
            "build_manifest": OUT / "cpp_provenance.json"},
}


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def utc():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def save_json(path, data):
    Path(path).write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def columns():
    with zipfile.ZipFile(ROOT / "CSE535-F25-Project-3-Report.docx") as z:
        doc = ET.fromstring(z.read("word/document.xml"))
    tables = doc.findall(".//w:tbl", NS)
    assert len(tables) == 12
    headers = [["".join(t.text or "" for t in c.findall(".//w:t", NS)).strip()
                for c in table.findall("w:tr", NS)[0].findall("w:tc", NS)] for table in tables]
    table_map = {1: [0], 2: [1], 3: [2], 4: [3], 5: [4], 6: [5, 6, 7], 7: [8], 8: [9], 9: [10], 15: [11]}
    ids = {case: [int(v) for idx in indices for v in headers[idx][1:] if v.isdecimal()]
           for case, indices in table_map.items()}
    ids[2] = [1001, 1002, 1003, 1004, 3001, 3002]
    save_json(OUT / "template_columns.json", {"table_headers": headers, "case_tables": table_map, "case_ids": ids})
    return ids


def commands_for(group, ids):
    cmds = []
    def add(case, command, **extra):
        cmds.append({"case": case, "command": command, **extra})
    if group == "functional":
        for case in range(1, 11):
            add(case, "next")
            add(case, "printall")
            for item in ids.get(case, []):
                add(case, f"printbalance {item}", item=item, phase="table")
            add(case, "status")
            if case == 9:
                add(case, "printreshard", phase="after-table")
                add(case, "printbalance 4001", item=4001, phase="after-reshard")
                add(case, "verify", phase="after-reshard")
    elif group == "case15":
        add(15, "next")
        add(15, "printall")
        for item in ids[15]:
            add(15, f"printbalance {item}", item=item, phase="table")
        add(15, "verify")
        add(15, "status")
    else:
        case = int(group.removeprefix("case"))
        n, read, cross, skew = {11: (200, 20, 20, "0"), 12: (2000, 70, 20, "0.5"),
                               13: (2000, 10, 20, "0.99"), 14: (30000, 0, 0, "0")}[case]
        levels = ["linearizable", "sequential", "eventual"] if case == 12 else [None]
        for level in levels:
            for repeat in range(1, 4):
                cmd = f"bench --n {n} --read {read} --cross {cross} --skew {skew} --window 64 --seed 20250906"
                if level:
                    cmd += f" --consistency {level}"
                add(case, cmd, repeat=repeat, consistency=level or "unspecified")
        if case == 13:
            add(case, "printreshard", phase="after-third-benchmark")
        add(case, "verify", phase="after-benchmarks")
    add(None, "quit")
    return cmds


def run(lang, group, ids):
    cfg = CONFIG[lang]
    name = f"{lang}_{group}"
    folder = OUT / name
    folder.mkdir(exist_ok=False)
    data = folder / "data"
    cmds = commands_for(group, ids)
    stdin = "".join(c["command"] + "\n" for c in cmds).encode("utf-8")
    (folder / "stdin.txt").write_bytes(stdin)
    save_json(folder / "commands.json", cmds)
    args = [str(cfg["binary"]), "run", "--tests", "tests/testcases_new.csv", "--data", str(data)]
    if group == "functional":
        args += ["--sets", "1,2,3,4,5,6,7,8,9,10", "--window", "16"]
    elif group == "case15":
        args += ["--clusters", "5", "--per-cluster", "5", "--sets", "15", "--window", "16"]
    manifest = {"name": name, "language": lang, "group": group, "argv": args,
                "cwd": str(cfg["cwd"]), "start_utc": utc(), "timeout_seconds": 900,
                "binary_sha256": sha(cfg["binary"]), "build_manifest": str(cfg["build_manifest"]),
                "build_manifest_sha256": sha(cfg["build_manifest"]), "stdin_sha256": sha(folder / "stdin.txt"),
                "testcase_sha256": sha(cfg["cwd"] / "tests/testcases_new.csv"),
                "retry_locked": "application default 0 (flag omitted)", "serial": False, "auto": False,
                "data_directory": str(data), "stdout": str(folder / "stdout.txt"), "stderr": str(folder / "stderr.txt")}
    assert manifest["binary_sha256"] == cfg["expected_sha256"], "Installed production binary changed"
    save_json(folder / "manifest.json", manifest)
    print(f"START {name} {manifest['start_utc']}", flush=True)
    started = time.monotonic()
    with (folder / "stdout.txt").open("wb") as out, (folder / "stderr.txt").open("wb") as err:
        p = subprocess.Popen(args, cwd=cfg["cwd"], stdin=subprocess.PIPE, stdout=out, stderr=err,
                             creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
        manifest["pid"] = p.pid
        save_json(folder / "manifest.json", manifest)
        try:
            p.communicate(stdin, timeout=900)
            manifest["timed_out"] = False
        except subprocess.TimeoutExpired:
            manifest["timed_out"] = True
            if os.name == "nt":
                subprocess.run(["taskkill", "/PID", str(p.pid), "/T", "/F"], capture_output=True,
                               creationflags=subprocess.CREATE_NO_WINDOW)
            else:
                p.kill()
            p.communicate()
        manifest["exit_code"] = p.returncode
    manifest.update({"end_utc": utc(), "elapsed_seconds": time.monotonic() - started,
                     "stdout_sha256": sha(folder / "stdout.txt"), "stderr_sha256": sha(folder / "stderr.txt"),
                     "binary_sha256_after": sha(cfg["binary"])})
    save_json(folder / "manifest.json", manifest)
    print(f"DONE {name} exit={p.returncode} elapsed={manifest['elapsed_seconds']:.3f}s", flush=True)
    return manifest


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--groups", default="functional,case15,case11,case12,case13,case14")
    parser.add_argument("--languages", default="go,cpp")
    args = parser.parse_args()
    lock = OUT / "capture.lock"
    with lock.open("x") as f:
        f.write(str(os.getpid()))
    try:
        ids = columns()
        results = json.loads((OUT / "manifest.json").read_text())["runs"] if (OUT / "manifest.json").exists() else []
        for group in args.groups.split(","):
            for lang in args.languages.split(","):
                results.append(run(lang, group, ids))
                save_json(OUT / "manifest.json", {"capture_script_sha256": sha(__file__), "runs": results})
    finally:
        lock.unlink()


if __name__ == "__main__":
    main()
