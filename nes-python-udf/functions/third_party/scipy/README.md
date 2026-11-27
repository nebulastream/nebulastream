# SciPy's linear sum assignment solver (vendored)

`rectangular_lsap.cpp` and `rectangular_lsap.h` from SciPy (see `VERSION`, `scipy/optimize/rectangular_lsap/`), unchanged:
the shortest augmenting path method of Crouse for the rectangular assignment problem, which
`scipy.optimize.linear_sum_assignment` calls. NES compiles it into the Python UDF runtime as `nes_linear_sum_assignment`,
which the SciPy shim of Codon UDFs (`codon-plugins/compat/codon/scipy/optimize.codon`) calls: the same assignments as
SciPy, also at ties, without a Codon port to compile. Licensed under the BSD 3-clause license in `LICENSE.txt`.
