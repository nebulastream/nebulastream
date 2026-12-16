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
S = ' the a of '
def fsw(self,words):
    if words:
        out = ''
        first = True
        for k in words.split(' '):
            if k!='' and (' ' + k[0].lower()+k[1:] + ' ') not in S:
                if first:
                    out = k
                    first = False
                else:
                    out = out + ' ' + k
        return out
    else:
        return None
def fsw_noand(self,words):
    out = ''
    first = True
    for k in words.split(' '):
        if k!='':
            if (' ' + k[0].lower()+k[1:] + ' ') not in S:
                if first:
                    out = k
                    first = False
                else:
                    out = out + ' ' + k
    return out
def fsw_nofirst(self,words):
    out = ''
    for k in words.split(' '):
        if k!='':
            if (' ' + k + ' ') not in S:
                out = out + ' ' + k
    return out
