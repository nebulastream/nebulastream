# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Reads the target graph of a configured CMake build directory through the CMake File API (codemodel-v2).

Before configuring, create <build>/.cmake/api/v1/query/codemodel-v2 (an empty file); CMake then writes the reply.
The migration scripts in this directory use it to write BUILD files from the CMake build.
"""
import glob
import json
import os


def load(build):
    """(paths, targets by id) of the build directory's reply."""
    reply = os.path.join(build, ".cmake/api/v1/reply")
    index = sorted(glob.glob(os.path.join(reply, "codemodel-v2-*.json")))[-1]
    model = json.load(open(index))
    targets = {}
    for target in model["configurations"][0]["targets"]:
        data = json.load(open(os.path.join(reply, target["jsonFile"])))
        targets[data["id"]] = data
    return model["paths"], targets


def by_name(targets):
    return {t["name"]: t for t in targets.values()}


def closure(targets, name):
    """The ids of the target and of everything it depends on."""
    ids = {t["name"]: i for i, t in targets.items()}
    seen, todo = set(), [ids[name]]
    while todo:
        i = todo.pop()
        if i not in seen:
            seen.add(i)
            todo += [d["id"] for d in targets[i].get("dependencies", [])]
    return seen


def link_names(target, interface=False):
    """The names of the target's direct link dependencies (targets, imported targets, or plain flags/files)."""
    names = []
    for entry in target.get("interfaceLinkLibraries" if interface else "linkLibraries", []):
        names.append(entry["id"].split("::@")[0] if "id" in entry else entry.get("fragment", ""))
    return names
