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
prefix of labels ending in *, and the reason; a sanitizer variant has its own label (<test>-asan, -tsan, -ubsan).

- SKIP: the test is manual (tag skipped): //... leaves it out, naming it still runs it.
- SLOW: tag slow and the longest timeout (eternal): --test_tag_filters=-slow leaves the slow tests out.
- FLAKY: flaky = True: Bazel runs a failed test up to three times; a pass after a failure is reported as FLAKY.

Remove an entry once its reason is gone.
"""

SKIP = {
    "//nes-systests:regression/2026-07-23_BenchmarkModeIgnoresGlobalConfiguration-tsan": "its query does not finish within systest's query timeout of 300 s under TSan in an unoptimized build; the CI's TSan build is RelWithDebInfo",
}

SLOW = {
    "//nes-nautilus/tests:chained-hashmap-unit-tests-tsan": "about 11 minutes under TSan",
    "//nes-systests:benchmark/*": "large systests, 23.7 GB of data; more than 30 minutes unoptimized",
    "//nes-systests:formatter/JSON/SIMDJSON": "large systest",
    "//nes-systests:sources/OutofOrder": "large systest",
}

FLAKY = {
    "//nes-systests:sources/OutofOrder": "heap corruption in some runs of the large systests (known, not yet found)",
}
