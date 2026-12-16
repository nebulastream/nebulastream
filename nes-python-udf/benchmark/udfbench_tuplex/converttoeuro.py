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
"""Tuplex rewrite of nes-systests/udf/pyudfs/StreamUDFBench/scalar/converttoeuro.py (E200).

Changes against the original:
1. The try/except is removed: Tuplex 0.3.6 has no syntax tree node for try and crashes in its parser (E199: 18 of
   25 UDFBench UDFs). The except branch is the function EXCEPT below. tuplex_case.py attaches it with
   .resolve(Exception, EXCEPT), so a row that raises gets the same value as in the original.
2. The type annotations are removed. The parser refuses the return annotation "-> float" ("no support for
   error annotations", ASTBuilderVisitor.cc:790). It accepts the parameter annotations, but the query then fails
   with "not yet supported" (probe/annotations.py).
Everything else is the original code.
"""


def converttoeuro(self,x,y):

    euro_equals ={
    'EUR':1.00,
    '':1.00,
    'NOK':11.59,
    'AUD':1.63,
    'CAD':1.44,
    '$':1.09,
    'USD':1.09,
    'GBP':0.85,
    'CHF':0.98,
    'ZAR':20.41,
    'SGD':1.47,
    'INR':89.61,

    }
    if x is not None and y is not None:
        return float(x)/euro_equals[y]
    else:
        return None


def EXCEPT(self, x, y):
    return 0.0
