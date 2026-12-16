# /// script
# dependencies = ["openpyxl"]
# ///
"""Writes udf_inventory.xlsx from udf_inventory.csv: sheets UDFs, Sets, Duplicates, Legend."""
import csv
import sys
from collections import defaultdict

from openpyxl import Workbook
from openpyxl.formatting.rule import FormulaRule
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.datavalidation import DataValidation
from openpyxl.worksheet.table import Table, TableStyleInfo

src, out = sys.argv[1], sys.argv[2]
rows = list(csv.DictReader(open(src)))
SYSTEMS = ["Codon", "Numba", "LPython", "Babelfish", "GraalPy", "PyPy", "HiPy", "CPython_out_of_process"]
COLS = ["uid", "set", "group", "name", "has_case", *SYSTEMS, "deps_stdlib", "deps_third_party", "perf_experiments",
        "compile_time_experiments", "dup_group", "duplicate_of", "similar_to", "label", "keep", "notes", "source",
        "origin_url", "license", "kind", "tags", "python_features", "level", "stage", "file", "entry", "args", "returns",
        "loc", "deps_local", "code_hash"]
WIDTH = {"uid": 34, "set": 10, "group": 18, "name": 30, "has_case": 9, "deps_stdlib": 18, "deps_third_party": 18,
         "perf_experiments": 40, "compile_time_experiments": 30, "dup_group": 10, "duplicate_of": 34, "similar_to": 34,
         "label": 16, "keep": 10, "notes": 40, "source": 34, "origin_url": 30, "file": 40, "python_features": 30, "tags": 24}

wb = Workbook()
ws = wb.active
ws.title = "UDFs"
ws.append(COLS)
for r in rows:
    if r["set"] != "real":
        r["has_case"] = "yes" if r["file"] else "no"
    vals = []
    for c in COLS:
        v = r.get(c, "")
        vals.append(int(v) if c == "loc" and v.isdigit() else v)
    ws.append(vals)
n = len(rows) + 1
last = get_column_letter(len(COLS))
t = Table(displayName="UDFs", ref=f"A1:{last}{n}")
t.tableStyleInfo = TableStyleInfo(name="TableStyleLight1", showRowStripes=False)
ws.add_table(t)
ws.freeze_panes = "B2"
for i, c in enumerate(COLS, 1):
    ws.column_dimensions[get_column_letter(i)].width = WIDTH.get(c, 11)
for cell in ws[1]:
    cell.font = Font(bold=True)
    cell.fill = PatternFill("solid", fgColor="F3F3F3")
# statuses
first_sys, last_sys = get_column_letter(COLS.index("Codon") + 1), get_column_letter(COLS.index("CPython_out_of_process") + 1)
rng = f"{first_sys}2:{last_sys}{n}"
c0 = f"{first_sys}2"
ws.conditional_formatting.add(rng, FormulaRule(formula=[f'LEFT({c0},2)="ok"'], fill=PatternFill("solid", fgColor="D9F2D9")))
ws.conditional_formatting.add(rng, FormulaRule(formula=[f'{c0}="diff"'], fill=PatternFill("solid", fgColor="FFF2CC")))
ws.conditional_formatting.add(rng, FormulaRule(formula=[f'AND({c0}<>"",LEFT({c0},2)<>"ok",{c0}<>"diff")'],
                                               fill=PatternFill("solid", fgColor="F8D7D7")))
# label and keep: editable
keep_col = get_column_letter(COLS.index("keep") + 1)
dv = DataValidation(type="list", formula1='"keep,drop,merge,check"', allow_blank=True)
ws.add_data_validation(dv)
dv.add(f"{keep_col}2:{keep_col}{n}")

# Sets
DESC = [
    ("micro", "Micro UDFs of the PythonUdf*.test benchmarks (x+1, upper, lcg, chunks)",
     "Codon (E154 regression)", "E01–E59, E105–E108 (execution modes, transport)"),
    ("udfbench", "UDFBench scalar UDFs (25) and our pandas versions (8)",
     "all compilers: Codon, Numba E66, LPython E80, Babelfish E81, GraalPy E186, PyPy E187, HiPy E188",
     "E67–E83, E87, E151–E154, E178–E180, E186–E189"),
    ("synthetic", "Differential cases: 222 generated builtin expressions + 80 programs",
     "Codon E154, Numba E152, LPython E85, Babelfish/GraalPy/PyPy E185, HiPy",
     "compile time only: E150, E184, E189"),
    ("repro", "Codon bug repros (45 of them also in the differential set)", "Codon E154; the 45 also in all others", "none"),
    ("numerics", "Numeric micro kernels (Python vs C numerics)", "none", "E83, E87, E151–E153 (Codon)"),
    ("real", "Real UDFs from papers, PySpark projects, databases, stream processors (511 found, 258 with a case)",
     "Codon E154, CPython out of process E89, HiPy E102", "E101 (HiPy, cmsspark only)"),
    ("ml", "ML pre/post processing: 28 models × port/verbatim × pre/post", "Codon E152",
     "E129–E153 Codon vs CPython, NES modes; E181–E183 PyFlink/eKuiper on 4 models"),
    ("kaggle", "Kaggle NFL helmet query: UDF entry points", "none recorded", "E155–E177"),
    ("systest", "Functional systest UDFs not in a set above", "none", "none"),
]
ss = wb.create_sheet("Sets")
ss.append(["set", "description", "UDFs", "with code", "exact duplicates", "coverage runs", "performance runs"])
for i, (s, d, cov, perf) in enumerate(DESC, 2):
    ss.append([s, d, f'=COUNTIF(UDFs[set],A{i})', f'=COUNTIFS(UDFs[set],A{i},UDFs[has_case],"yes")',
               f'=COUNTIFS(UDFs[set],A{i},UDFs[dup_group],"D*")', cov, perf])
k = len(DESC) + 2
ss.append(["Total", "", f"=SUM(C2:C{k-1})", f"=SUM(D2:D{k-1})", f"=SUM(E2:E{k-1})", "", ""])
ss.add_table(Table(displayName="Sets", ref=f"A1:G{k-1}", tableStyleInfo=TableStyleInfo(name="TableStyleLight1")))
for c, w in zip("ABCDEFG", [11, 60, 8, 10, 10, 50, 50]):
    ss.column_dimensions[c].width = w
for row in ss.iter_rows(min_row=2):
    for cell in row:
        cell.alignment = Alignment(wrap_text=True, vertical="top")
ss[f"A{k}"].font = Font(bold=True)

# Duplicates
ds = wb.create_sheet("Duplicates")
ds.append(["dup_group", "count", "members", "sets"])
groups = defaultdict(list)
for r in rows:
    if r["dup_group"]:
        groups[r["dup_group"]].append(r)
for g in sorted(groups):
    ds.append([g, len(groups[g]), "\n".join(x["uid"] for x in groups[g]), ", ".join(sorted({x["set"] for x in groups[g]}))])
ds.add_table(Table(displayName="Duplicates", ref=f"A1:D{len(groups)+1}", tableStyleInfo=TableStyleInfo(name="TableStyleLight1")))
for c, w in zip("ABCD", [11, 8, 60, 20]):
    ds.column_dimensions[c].width = w
for row in ds.iter_rows(min_row=2):
    for cell in row:
        cell.alignment = Alignment(wrap_text=True, vertical="top")

# Legend
lg = wb.create_sheet("Legend")
LEG = [
    ("column", "meaning"),
    ("uid", "set:name, unique"),
    ("group", "subgroup: origin of a real UDF (literature, github_spark, databases, streaming), ML area, Kaggle module, ..."),
    ("has_case", "a runnable case file exists (real UDFs without a permissive license have none)"),
    ("Codon … HiPy", "latest coverage status, equal to CPython? ok / diff (other result) / reject (does not compile) / "
                     "crash / timeout / reference-error (CPython itself fails on the sample rows) / blank = never run"),
    ("Codon", "E154 regression (real, synthetic, repros, urllib, benchmark), E152 (ML)"),
    ("Numba", "E152 (synthetic), E66 (UDFBench)"),
    ("LPython", "E85 (synthetic), E80 (UDFBench)"),
    ("Babelfish", "E185 (synthetic), E81 (UDFBench)"),
    ("GraalPy", "E185 (synthetic), E186 (UDFBench)"),
    ("PyPy", "E185/E86 (synthetic), E187 (UDFBench)"),
    ("HiPy", "difftests (synthetic, E184), scan/results E102 (real), E188 (UDFBench)"),
    ("CPython_out_of_process", "E89: real UDFs with only stdlib imports ran in NES out of process (derived from imports)"),
    ("deps_stdlib / deps_third_party", "modules imported by the entry function and the module code it reaches"),
    ("deps_local", "our own modules it imports (wrappers, shared helpers)"),
    ("perf_experiments", "experiments that measured per-row time or throughput"),
    ("compile_time_experiments", "experiments that measured compile time"),
    ("code_hash / dup_group", "same normalised code (function name and docstring ignored) = same dup_group"),
    ("similar_to", "token overlap >= 0.75 with a UDF of another group (near duplicates)"),
    ("label, keep, notes", "free for you: keep has a dropdown keep / drop / merge / check"),
    ("source data", "build_inventory.py in /data-ssd/lukas/udf-inventory, from branch claude/cow-module-state"),
]
for r in LEG:
    lg.append(list(r))
lg.column_dimensions["A"].width = 30
lg.column_dimensions["B"].width = 110
lg["A1"].font = lg["B1"].font = Font(bold=True)
wb.save(out)
print("wrote", out, n - 1, "rows", len(groups), "groups")
