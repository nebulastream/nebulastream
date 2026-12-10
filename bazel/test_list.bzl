# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The tests with a known problem, applied where the tests are defined (bazel/tests.bzl). An entry is a label, or a
prefix of labels ending in *. These are properties of the tests ("too slow under TSan", "flaky"), so they apply to every
bazel test, locally too; which configs the CI runs, and which tests for reasons of CI time, is the test plan's decision
(bazel/ci/test_plan.yaml).

- SKIP: (configs, reason). In the configs listed (debug, release, relwithdebinfo, asan, tsan, ubsan), the test gets the
  tag no_<config>, which that config's --test_tag_filters leaves out (.bazelrc). An empty list: in no config; the test
  is manual (tag skipped), //... leaves it out, naming it still runs it.
- SLOW: reason. Tag slow and the longest timeout (eternal): --test_tag_filters=-slow leaves the slow tests out.
- FLAKY: reason. flaky = True: Bazel runs a failed test up to three times; a pass after a failure is reported as FLAKY.

Remove an entry once its reason is gone.
"""

# The configs of the no_<config> tags (.bazelrc: test:<config> --test_tag_filters).
CONFIGS = ["debug", "release", "relwithdebinfo", "asan", "tsan", "ubsan"]

# For example: "//nes-foo/tests:bar": (["tsan"], "longer than its timeout under TSan").
SKIP = {
}

SLOW = {
    "//nes-nautilus/tests:chained-hashmap-unit-tests": "about 11 minutes under TSan",
    "//nes-systests:benchmark/*": "large systests, 23.7 GB of data; more than 30 minutes unoptimized",
    "//nes-systests:formatter/JSON/SIMDJSON": "large systest",
    "//nes-systests:sources/OutofOrder": "large systest",
}

FLAKY = {
    "//nes-systests:sources/OutofOrder": "heap corruption in some runs of the large systests (known, not yet found)",
    "//nes-frontend/nebucli:distributed-cli-test": "timing-sensitive cases under load (19 jobs in one VM): a stop " +
                                                   "or a query state is not reached in time",
}
