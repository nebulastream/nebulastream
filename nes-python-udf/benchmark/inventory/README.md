# UDF inventory

One table of every Python UDF in the NES UDF case sets: attributes, dependencies, the result per system, the experiments
that measured it, and duplicate groups. The Claude sheet "UDF inventory" is made from it.

| File | Content |
|---|---|
| `build_inventory.py REPO OUT.csv` | Builds `udf_inventory.csv` from a checkout of claude/cow-module-state. Reads E185 and E187/E188 with git show, HiPy results from /data-ssd/lukas/lingodb-hipy/harness. |
| `make_xlsx.py` | Makes an .xlsx workbook from the CSV. |
| `make_wordclouds.py`, `make_real_domain_cloud.py` | Word clouds of the libraries in the ML (with Kaggle) and real-world UDFs, in `charts/`. |
| `builtins/`, `micro/` | Small UDF cases that the inventory lists. |

The E196 columns (Codon compile result and reason) come from `../results/E196/compile-survey-classes.csv`.
