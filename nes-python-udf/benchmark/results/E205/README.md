E205: format specs and printf formats parsed on bytes in the Codon fork (ls-1801/codon nebulastream c55b17597a,
parent 8cfb1f0a). Old and new nes-python-udf-runner were linked with libcodonc.a of each commit (/tmp/E205-runners/{old,new}).

- cases/format_specs.py: 72 fields of format specs and printf formats; format_specs_{old,new}.jsonl (codon_diff.py
  --max-diffs 100000): same output except field 27 ('{:★^12.2f}'), which raised ValueError before and matches CPython now.
- regression_cases.txt / regression_{old,new}.jsonl: 101 real-UDF and fuzz cases that format: same status and diffs.
- tuplex_new.jsonl: the 40 Tuplex cases, all ok.
- parts_{old,new}.jsonl: E204's parts.py on CPUs 36-39, membind node 2; time_str_repeat.txt: 3 repeats of the one
  unchanged part that moved (82-89 ns in both).
