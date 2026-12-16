# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
import math, random, re

def p_split_noarg(s):
    return len(s.split())
def p_split_arg(s):
    return len(s.split(' '))
def p_dict_in(s):
    d = {'a': 1, 'b': 2}
    return s in d
def p_dict_get(s):
    d = {'a': 1.0, 'b': 2.0}
    return d[s]
def p_list_append(s):
    out = []
    for w in s.split(' '):
        if len(w) > 2:
            out.append(w)
    return ' '.join(out)
def p_listcomp(s):
    return ' '.join([w for w in s.split(' ') if len(w) > 2])
def p_list_sort(s):
    l = s.split(' ')
    l.sort()
    return ' '.join(l)
def p_sorted(s):
    return ' '.join(sorted(s.split(' ')))
def p_str_lt(s):
    return s < 'm'
def p_while(s):
    i = 0
    n = 0
    while i < len(s):
        if s[i] == 'a':
            n += 1
        i += 1
    return n
def p_slice(s):
    return s[1:3] + s[s.find('-')+1:]
def p_int(s):
    return int(s[:2])
def p_raise_index(s):
    return s.split('::')[2]
def p_isinstance(s):
    return isinstance(s, str)
def p_min(s):
    return min(len(s), 3)
def p_random_gauss(x):
    return random.gauss(0, 2)
def p_re_search(s):
    m = re.search(r'[0-9]{6}', s)
    return m.group(0) if m else ''
def p_ord(s):
    return ord(s[0])
def p_str_eq_loop_list_of_lists(s):
    rows = [['a', 'b'], ['c']]
    return len(rows)
def p_list_index_assign(s):
    l = s.split(' ')
    l[0] = 'x'
    return ' '.join(l)
def p_dict_set(s):
    d = {}
    for w in s.split(' '):
        d[w] = 1
    return len(d)
def p_global_dict(s):
    return s in STOP
STOP = {'the': 1, 'a': 1}
def p_lower_idx(s):
    return s[0].lower() + s[1:]
def p_float_div(x):
    return float(x) / 1.09
def p_math_log10(x):
    return math.log10(x)
def p_tuple_return(s):
    return (s, 1)
def p_listcomp_noif(s):
    return ' '.join([w.lower() for w in s.split(' ')])
def p_list_append2(s):
    out = ['']
    for w in s.split(' '):
        out.append(w)
    return ' '.join(out)
def p_str_accum(s):
    out = ''
    for w in s.split(' '):
        if len(w) > 2:
            out = out + ' ' + w if out != '' else w
    return out
def p_resolve_target(s):
    return s.split('::')[1]
def p_for_range(s):
    n = 0
    for i in range(len(s)):
        n += i
    return n
def p_str_in(s):
    return '-' in s
def p_count(s):
    return s.count('-')
def p_none_return(s):
    if '-' in s:
        return s
    return None
STOPSTR = ' the a of '
def p_global_str(s):
    return (' ' + s.split(' ')[0] + ' ') in STOPSTR
def p_str_accum2(s):
    out = ''
    first = True
    for w in s.split(' '):
        if len(w) > 2:
            if first:
                out = w
                first = False
            else:
                out = out + ' ' + w
    return out
def p_re_group_end(s):
    m = re.search(r'([\d.]+\b|\w+)', s)
    if m:
        return m.group(0) + '|' + s[m.end():]
    return ''
def p_re_lookbehind(s):
    m = re.search(r"(?<!\d)[0-9]{6}(?!\d)", s)
    if m:
        return m.group(0)
    return ''
def p_self_none(self, s):
    return s.split('::')[1]
