"""Compile time of HiPy (LingoDB) for the prepared differential cases of /data-ssd/lukas/lingodb-hipy/harness/difftests.

Per case, in a fresh process (LingoDB ends the process on an SQL error): a new database with the table rows, then
  create_ms: CREATE FUNCTION ... LANGUAGE hipy (HiPy compiles the Python module to MLIR),
  query_ms:  the first query that calls the UDF, over no rows (`where id < 0`): LingoDB compiles the query with the UDF,
             nothing runs,
  query2_ms: the same query again (does LingoDB keep the compiled query?).
Runs in the lingodb-dev image (docker_run.sh of the difftests harness), with the hipy venv's Python.

    hipy_compile_time.py WORK_DIR OUT.jsonl ID...      driver: one child process per case, appends a JSON line per case
    hipy_compile_time.py --case CASE_DIR               child: prints one JSON line
"""
import json
import os
import shutil
import subprocess
import sys
import time


def child(case_dir):
    import lingodb
    import pyarrow as pa

    meta = json.load(open(os.path.join(case_dir, "meta.json"), encoding="utf-8"))
    db = os.path.join(case_dir, "dbtime")
    shutil.rmtree(db, ignore_errors=True)
    con = lingodb.connect_to_db(db)
    rows = [json.loads(line) for line in open(os.path.join(case_dir, "rows.jsonl"), encoding="utf-8")]
    arrow = {"TEXT": pa.string(), "BIGINT": pa.int64(), "float8": pa.float64()}
    columns = {"id": pa.array(range(len(rows)), pa.int64())}
    for i, (kind, t) in enumerate(zip(meta["args"], meta["sql_args"])):
        columns[f"a{i}"] = pa.array([int(r[i]) if kind == "BOOLEAN" else r[i] for r in rows], arrow[t])
    con.sql_stmt("create table rows (id bigint not null, " +
                 ", ".join(f"a{i} {t} not null" for i, t in enumerate(meta["sql_args"])) + ");")
    con.append_table("rows", pa.table(columns))
    started = time.perf_counter()
    con.sql_stmt(meta["create"])
    create_ms = (time.perf_counter() - started) * 1000
    call = f"{meta['function']}({', '.join(f'a{i}' for i in range(len(meta['args'])))})"
    times = []
    for _ in range(2):
        started = time.perf_counter()
        con.sql(f"select {call} as r from rows where id < 0")
        times.append((time.perf_counter() - started) * 1000)
    print(json.dumps({"create_ms": round(create_ms, 1), "query_ms": round(times[0], 1), "query2_ms": round(times[1], 1)}),
          flush=True)
    shutil.rmtree(db, ignore_errors=True)
    os._exit(0)


def driver(work, out, ids):
    with open(out, "a") as sink:
        for case_id in ids:
            case_dir = os.path.join(work, case_id)
            record = {"id": case_id, "case": json.load(open(os.path.join(case_dir, "meta.json")))["case"], "compiler": "HiPy"}
            try:
                done = subprocess.run([sys.executable, os.path.abspath(__file__), "--case", case_dir], capture_output=True,
                                      text=True, errors="replace", timeout=300)
                lines = [line for line in done.stdout.splitlines() if line.startswith("{")]
                record |= json.loads(lines[-1]) if lines else {"error": (done.stdout + done.stderr)[-800:], "rc": done.returncode}
            except subprocess.TimeoutExpired:
                record["error"] = "timeout"
            sink.write(json.dumps(record) + "\n")
            sink.flush()
            print(json.dumps(record), flush=True)


if __name__ == "__main__":
    if sys.argv[1] == "--case":
        child(sys.argv[2])
    else:
        driver(sys.argv[1], sys.argv[2], sys.argv[3:])
