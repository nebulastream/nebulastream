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
"""Tuplex rewrite of nes-systests/udf/pyudfs/StreamUDFBench/scalar/extractprojectid.py (E200).

Changes against the original:
1. The try/except is removed: Tuplex 0.3.6 has no syntax tree node for try and crashes in its parser (E199: 18 of
   25 UDFBench UDFs). The except branch is the function EXCEPT below. tuplex_case.py attaches it with
   .resolve(Exception, EXCEPT), so a row that raises gets the same value as in the original.
2. The type annotations are removed. The parser refuses the return annotation "-> str" ("no support for
   error annotations", ASTBuilderVisitor.cc:790). It accepts the parameter annotations, but the query then fails
   with "not yet supported" (probe/annotations.py).
3. re.findall(PATTERN, input)[0] is re.search(PATTERN, input).group(0): Tuplex's re module has only search and sub
   (StandardModules.cc). For a pattern without groups, the first findall result is the search match. Where the
   original raises IndexError (no match) and returns '' from its except branch, the rewrite returns '' without an
   exception.
Everything else is the original code.
"""

import re

def extractprojectid(self,input):
    if input:
        m = re.search(r"(?<!\d)[0-9]{6}(?!\d)",input)
        if m:
            return m.group(0)
        return ''
    else:
        return None


def EXCEPT(self, input):
    return ''
