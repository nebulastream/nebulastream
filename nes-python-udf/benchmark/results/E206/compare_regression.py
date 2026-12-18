import json, sys, glob, os
d, a, b = sys.argv[1:4]
for part in ['real-udfs-codon','diff-codon-compat','repros-codon','urllib-codon','benchmark-codon']:
    def load(p):
        r = {}
        for l in open(f'{d}/{p}-{part}.jsonl'):
            x = json.loads(l); r[x['case'].split('/')[-1]] = x
        return r
    A, B = load(a), load(b)
    ch = [(k, A[k]['status'], B.get(k, {}).get('status')) for k in A if A[k]['status'] != B.get(k, {}).get('status')]
    same_out = sum(1 for k in A if k in B and A[k]['status']==B[k]['status']=='diff' and A[k].get('detail')!=B[k].get('detail'))
    print(part, len(A), 'changed', len(ch), ch[:20], 'diff-detail-changed', same_out)
