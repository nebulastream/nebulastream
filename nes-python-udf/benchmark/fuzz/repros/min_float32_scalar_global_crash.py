# codon-fuzz: entry=f args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0]]
# A module global float32 array divided by a np.float32 scalar: the runner crashes (SIGSEGV) in LLVM's instruction
# selection (SelectionDAGBuilder::resolveDanglingDebugInfo, from visitInsertValue) while it compiles
# numpy.routines.asarray[float32,str,NoneType] (2026-11-26, Undo recording; Codon fork 508544f + the take fast path, which
# does not touch asarray). The same division inside a function compiles (vision port_pre files divide by np.float32(255)).
import numpy as np

B = (np.arange(60, dtype=np.float32) / np.float32(7)).reshape(3, 4, 5)


def f(op):
    return str(B.ravel().tolist()[:3])
