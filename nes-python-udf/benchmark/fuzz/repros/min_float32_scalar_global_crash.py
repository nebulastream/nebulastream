# codon-fuzz: entry=f args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0]]
# A module global float32 array divided by a np.float32 scalar: the runner crashed (SIGSEGV) in LLVM's instruction
# selection (SelectionDAGBuilder::resolveDanglingDebugInfo, from visitInsertValue) while it compiled
# numpy.routines.asarray[float32,str,NoneType]. Cause: Codon emitted a debug variable for `shape` of type Tuple[] (the
# shape of a 0-d array, an empty LLVM struct); after inlining, a #dbg_value({} zeroinitializer) and an insertvalue with
# the same constant make LLVM 22's SelectionDAG crash (llvm-reduce: 3 instructions, reproducible with llc-22). Fixed in
# the Codon fork: no debug variables for zero-size types. Found 2026-11-26 with an Undo recording.
import numpy as np

B = (np.arange(60, dtype=np.float32) / np.float32(7)).reshape(3, 4, 5)


def f(op):
    return str(B.ravel().tolist()[:3])
