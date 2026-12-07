"""Reads the statistics of Codon compiles that NES writes with worker.python_udf.compile_stats_path (runner: --compile-stats).

Each line of the file is one compile of an INLINE Codon UDF (CodonCompileStats in nes-python-udf/compiler): its symbol, its position in
the process (process_index), whether it came from the compile cache, the time of each phase in order (phases_ms; the phases do not
overlap, and their sum plus unlisted_ms is total_ms), the LLVM module after each step (module_sizes), the base state (base_bitcode_bytes,
base_cells, needed_base_cells, modules_added_to_base) and the bitcode sizes.
"""
import json

# Groups of phases for charts and for the fields of older records (parse, compile, LLVM optimize of the former log line).
GROUPS = {
    "prepare": ["prepare", "write debug source"],
    "stdlib load": ["stdlib load"],
    "parse + type check": ["parse + type check"],
    "Codon IR passes": ["Codon IR passes"],
    "LLVM IR + link": ["LLVM IR", "link base", "link other"],
    "LLVM optimize": ["remove unused", "LLVM O1", "strip debug info"],
    "bitcode write + read": ["Codon bitcode write", "read bitcode", "bitcode write"],
    "restore": ["restore"],
    "NES cleanup": ["NES cleanup"],
    "extend base": ["extend base"],
    "cache load": ["cache load"],
}


def read(path):
    """The records of the file, in the order of the compiles."""
    with open(path) as file:
        return [json.loads(line) for line in file if line.strip()]


def group(record, name):
    """The time of a group of phases (GROUPS) in ms."""
    return sum(record["phases_ms"].get(phase, 0.0) for phase in GROUPS[name])


def module_size(record, stage):
    """(functions, instructions) of the module after a stage: cell, linked, used, optimized; None without that stage."""
    for size in record["module_sizes"]:
        if size["stage"] == stage:
            return size["functions"], size["instructions"]
    return None


def legacy_fields(record):
    """The fields that the regression records had before the statistics file: compile_ms, parse_ms, typecheck_ms (Codon's IR passes,
    LLVM IR and link) and llvm_optimize_ms."""
    return {"compile_ms": record["total_ms"], "parse_ms": group(record, "parse + type check"),
            "typecheck_ms": group(record, "Codon IR passes") + group(record, "LLVM IR + link"), "llvm_optimize_ms": group(record, "LLVM optimize")}
