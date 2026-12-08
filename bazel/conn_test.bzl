# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The connection tests of a connector, as add_conn_test of the CMake build (cmake/macros.cmake), called in the plugin's
package (nes-plugins/<Sources|Sinks>/<Name>):

- conntest-<Name>-configs: the connector's committed configs bind (conntest-config-test). No external service: it runs
  wherever the tests run, on the Buildbarn workers too.
- conntest-<Name>: the battery against the real service, in Docker Compose (nes-conn-test/runner/conntest run). Manual
  and local, like the Docker bats tests: bazel test --test_tag_filters=docker //...; it needs NES_DEV_IMAGE (the
  development image of the runner container), as the CMake build outside a development container.
- conntest-<Name>-vm: the battery in a Firecracker VM (--config=remote), without the runner container: pytest runs in the
  VM with Bazel's Python and packages (bazel/conntest/run_conntest.py), the services' images are tarballs
  (SERVICE_IMAGES). Manual: bazel test --config=remote --test_tag_filters=docker-vm //...; bazel run //:coverage --
  --docker includes it."""

load("@bazel_skylib//rules:native_binary.bzl", "native_test")
load("@rules_shell//shell:sh_test.bzl", "sh_test")
load("//bazel:bats.bzl", "FIRECRACKER")

HARNESS = "//nes-conn-test:conntest-harness"

# The images of the services of the -vm variants, which cannot pull: the connector's conn-test/compose.yaml and the fault
# proxy (nes-conn-test/runner/toxiproxy.compose.yaml), which run_conntest.py starts if a scenario needs it.
TOXIPROXY = "//docker:toxiproxy_tarball"
SERVICE_IMAGES = {
    "KafkaSink": ["//docker:apache-kafka_tarball"],
    "MQTTSink": ["//docker:eclipse-mosquitto_tarball"],
    "MQTTSource": ["//docker:eclipse-mosquitto_tarball"],
}

def nes_conn_test(name):
    """The connection tests of the connector `name`, whose conn-test/ directory is in this package.

    Args:
        name: the connector, the plugin of this package (add_conn_test's PLUGIN).
    """
    package = native.package_name()
    kind = "sink" if "/Sinks/" in package else "source"

    # The loader, configs and scenarios: also for the runner's tests (//nes-conn-test), which load every connector.
    native.filegroup(
        name = "conn-test",
        srcs = native.glob(["conn-test/**"]),
        visibility = ["//visibility:public"],
    )
    native_test(
        name = "conntest-%s-configs" % name,
        src = "//nes-conn-test:conntest-config-test",
        out = "conntest-%s-configs" % name,
        data = [":conn-test"],
        env = {
            "CONNTEST_CONFIG_DIR": package + "/conn-test/configs",
            "CONNTEST_KIND": kind,
        },
    )
    sh_test(
        name = "conntest-" + name,
        srcs = ["//nes-conn-test:runner/conntest"],
        args = [
            "run",
            "--plugin",
            name,
            "--harness",
            "$(rootpath %s)" % HARNESS,
        ],
        data = [
            ":conn-test",
            HARNESS,
            "//nes-conn-test:runner",
        ],
        # The host's Docker and the development image, as the CMake build (nes-conn-test/README.md).
        env_inherit = ["DOCKER_HOST", "HOME", "HOST_NEBULASTREAM_ROOT", "NES_DEV_IMAGE"],
        tags = ["docker", "manual", "local", "requires-network"],
    )
    images = SERVICE_IMAGES.get(name, []) + [TOXIPROXY]
    sh_test(
        name = "conntest-%s-vm" % name,
        srcs = ["//bazel:in_vm.sh"],
        args = [
            "$(rootpath //bazel/conntest:run_conntest)",
            "--plugin",
            name,
            "--harness",
            "$(rootpath %s)" % HARNESS,
        ] + ["--image=$(rootpath %s)" % image for image in images],
        data = [
            ":conn-test",
            HARNESS,
            "//bazel/conntest:run_conntest",
            "//nes-conn-test:runner",
        ] + images,
        exec_properties = FIRECRACKER,
        tags = ["docker", "docker-vm", "manual"],
    )
