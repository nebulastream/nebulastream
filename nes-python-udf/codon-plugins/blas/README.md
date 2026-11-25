# BLAS Codon compatibility plugin

This native-only plugin exposes the BLAS functions that Codon's numpy module calls (`numpy/linalg/blas.codon`: dot, gemv, gemm, syrk and copy for the four element types). It links OpenBLAS and places the addresses of OpenBLAS's implementations in its plugin descriptor without exporting the functions process-wide.
