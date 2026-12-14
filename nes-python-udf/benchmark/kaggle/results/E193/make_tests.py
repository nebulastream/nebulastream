"""E193: systest files for cold Codon compiles of the Python UDFs of the Kaggle M5 query (queries/m5/ensemble_nes.sql).

isolated/<udf>.test: one CREATE FUNCTION per file (each UDF compiled alone in a fresh process: stdlib load + its imports).
all_in_order.test: all UDFs in the order of the query, in one process (the order the worker compiles them in).
The query of each file reads one row and calls no UDF: the compile happens at CREATE FUNCTION.
"""
import os
import re

HERE = os.path.dirname(os.path.abspath(__file__))
SQL = os.path.join(HERE, "..", "..", "queries", "m5", "ensemble_nes.sql")
HEADER = """# name: {name}
# description: E193, cold Codon compile of Kaggle M5 UDFs: {what}
# groups: [PythonUDF]

CREATE LOGICAL SOURCE e193(x INT64 NOT NULL);
CREATE PHYSICAL SOURCE FOR e193 TYPE File;
ATTACH INLINE
1

"""
FOOTER = """
SELECT x AS r FROM e193
INTO file();
----
1
"""

statements = [line.strip() for line in open(SQL) if re.match(r"CREATE (AGGREGATE )?FUNCTION", line.strip())]
os.makedirs(os.path.join(HERE, "isolated"), exist_ok=True)
for statement in statements:
    name = re.match(r"CREATE (?:AGGREGATE )?FUNCTION (\w+)", statement).group(1)
    with open(os.path.join(HERE, "isolated", f"{name}.test"), "w") as out:
        out.write(HEADER.format(name=f"E193/{name}.test", what=name) + statement + "\n" + FOOTER)
with open(os.path.join(HERE, "all_in_order.test"), "w") as out:
    out.write(HEADER.format(name="E193/all_in_order.test", what="all in the order of the query") + "\n".join(statements) + "\n" + FOOTER)
print(len(statements), "UDFs")
