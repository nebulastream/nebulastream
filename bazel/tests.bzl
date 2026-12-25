# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The test rules of the build, with the lists of bazel/test_list.bzl applied (skipped, slow, flaky tests). BUILD files
and macros load the test rules from here instead of from their rule sets."""

load("@bazel_skylib//rules:native_binary.bzl", _native_test = "native_test")
load("@rules_cc//cc:cc_test.bzl", _cc_test = "cc_test")
load("@rules_python//python:py_test.bzl", _py_test = "py_test")
load("@rules_rust//rust:defs.bzl", _rust_test = "rust_test")
load("@rules_shell//shell:sh_test.bzl", _sh_test = "sh_test")
load(":test_list.bzl", "CONFIGS", "FLAKY", "SHARDS", "SKIP", "SLOW")

def _matches(entry, label):
    return entry == label or (entry.endswith("*") and label.startswith(entry[:-1]))

def _listed(entries, label):
    for entry in entries:
        if _matches(entry, label):
            return True
    return False

def test_policy(name, kwargs):
    """The attributes of the test `name` of this package with its lists' effects."""
    label = "//%s:%s" % (native.package_name(), name)
    kwargs = dict(kwargs)
    tags = list(kwargs.get("tags", []))
    for entry, (configs, _reason) in SKIP.items():
        if not _matches(entry, label):
            continue
        if not configs:
            tags += [t for t in ["manual", "skipped"] if t not in tags]
        for config in configs:
            if config not in CONFIGS:
                fail("bazel/test_list.bzl: SKIP of %s names the config %s, not one of %s" % (entry, config, CONFIGS))
            tags += [] if "no_" + config in tags else ["no_" + config]
    if _listed(SLOW, label):
        tags += [] if "slow" in tags else ["slow"]
        kwargs["timeout"] = "eternal"
    if _listed(FLAKY, label):
        kwargs["flaky"] = True
    for entry, (shards, _reason) in SHARDS.items():
        if _matches(entry, label):
            kwargs["shard_count"] = shards
    kwargs["tags"] = tags
    return kwargs

def cc_test(name, **kwargs):
    _cc_test(name = name, **test_policy(name, kwargs))

def sh_test(name, **kwargs):
    _sh_test(name = name, **test_policy(name, kwargs))

def rust_test(name, **kwargs):
    _rust_test(name = name, **test_policy(name, kwargs))

def py_test(name, **kwargs):
    _py_test(name = name, **test_policy(name, kwargs))

def native_test(name, **kwargs):
    _native_test(name = name, **test_policy(name, kwargs))
