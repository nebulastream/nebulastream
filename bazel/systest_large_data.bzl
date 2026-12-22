# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The data of the large systests (the group "large"): the files that nes-systests/testdata/large references by MD5
(*.md5, CMake's ExternalData), from the same server, verified by SHA-256.

One repository per file (http_file); the hub @systest_large_data has a target per path, e.g.
@systest_large_data//:large/ysb/ysb_1k_data_474M.csv. The repositories are reproducible: with --config=remote, Bazel
keeps them in Buildbarn's cache (--experimental_remote_repo_contents_cache) and downloads a file only for a local
action, so tests on Buildbarn read the 23.7 GB from Buildbarn, fetched once.

A new or changed file: its MD5 is in its *.md5 file; its SHA-256 and size come from the file (sha256sum, stat -c %s)."""

load("@bazel_tools//tools/build_defs/repo:http.bzl", "http_file")

# CMake's ExternalData_URL_TEMPLATES (nes-systests/systest/CMakeLists.txt).
URL_TEMPLATE = "https://tubcloud.tu-berlin.de/s/28Tr2wTd73Ggeed/download?files=MD5_{md5}"

# Path in nes-systests/testdata -> (MD5, SHA-256, size in bytes).
LARGE_FILES = {
    "large/cluster_monitoring/google-cluster-data-lightsaber_1M.csv": ("7fd1cd1f53d49eef5ffe0c12c8c55ae8", "261a737b768744fe2d7ba3f014c51012b8faea9a93164dc6d91d9b32378770df", 1084158),
    "large/cluster_monitoring/google-cluster-data-original_1G.csv": ("1543213c4f95ade501aee5b931d92c44", "102862d64345c1901c94409ee9b21955bf7713d6adf8b07a696e9ec7a8fe762f", 1527761977),
    "large/debs/CONSUMERS_TOPIC_1G.csv": ("b43bff7780bb940f1d5c94f37c7fed40", "e63212e9c97f5d55c96f858e6443f75e91d8818de7ebe4ac832dbbf2f918e153", 1711076058),
    "large/debs/SOLAR_PANELS_TOPIC_1G.csv": ("06234572c1d20836c6d7f912646ede7a", "2d8c195aa7b6de9ca18c552fc50431024ea2aa9dbbbc4d384f3afb63aebc3a5e", 1489260482),
    "large/debs/WIND_TURBINES_TOPIC_5M.csv": ("fca92decf143bacf1163ca2cfc637c78", "2dbd55bcf592d265f1b918d641648212f9e54251da458e72710f266d0c8720b7", 5278962),
    "large/debs/WIND_TURBINES_TOPIC_5M.json": ("f9519d2516344bf05edc71be1ab5ef1c", "ce45faf2c7dc1760c4e8196d0729e66f3d3aa82667a8eaba631891a7ed9b6891", 15679014),
    "large/lrb/linear_road_benchmark_560K.csv": ("d7e6113eb67d79644947ac6bc32a80bf", "5375ddce419521c0eff2edd716bc5b060e6c32c79ad1f1da89998d67ba18eafc", 573560),
    "large/manufacturing/manufacturing_1G.csv": ("5502e64656322a12f39b0023bd266853", "4b9efa63b2f392ecc181d3ad1a59e97f366c91d7f87515e90345a2a747ce8f06", 1430850438),
    "large/nexmark/auction_707MB.csv": ("9bb7f6443a4b901a6f9525196eb0d271", "d58b0850cc4ae0cb621a6c99a07e6a9638b7d340a96cddc04c2b840e4bc981fc", 741852154),
    "large/nexmark/auction_modified_74M.csv": ("a4a6f973820d43ca27c8d92fc58e1091", "a2c9db46f7140d02029ed2deab8d843933c96aaaa49c76cc283f94ddea72076b", 77652584),
    "large/nexmark/bid_653M.csv": ("fafb6ed3648772eedd5c7c80acb2ad70", "b7f6e5642437a43978ebe43bec9385e556afd6ce1d6c6b1d1409b80bb9d9b92d", 684845159),
    "large/nexmark/bid_6GB.csv": ("ddbb9c35f48b41bb0b9d43ea471f782b", "969ab7c7c0af494eedf810be7b5577fea15e9eb681fa5554d1352425d7abb4a9", 6678514674),
    "large/nexmark/person_840MB.csv": ("198a2ff21b9b89c8b440d343c14010e8", "09c2ab646e679c5702d053f58875725f099305bf17df8d01982aa9e89aaf806b", 880941057),
    "large/smartgrid/smartgrid-data_974K.csv": ("e1d116c2a90992cd132649b22e396c9b", "bd6fe9d830cd8a8722bc99454b4871cdfb8c121029d20844c38f60c366d88761", 997393),
    "large/ysb/ysb10k_with_varsized_3GB.csv": ("6af43fad18874b63b8d372a4b152e4a8", "8873594e06bbb096305bde758650d145d75cd35c5f99827b514266c20c332d53", 3713333331),
    "large/ysb/ysb1k_with_varsized_3GB.csv": ("071c8f5f9b0062ffcf5dc378a262c7bf", "bf90bd8baf480a3634caa24e044ad4fbd6bd0da2ebf4efd12ee43db99d6fca00", 3713333331),
    "large/ysb/ysb_10k_data_479M.csv": ("4e56e866e3d7ae6ed3ba43ef7c9450c8", "c4b63c70ddad9f48fab12f9ad9963092debc609a2630b7641bb00f96862c13de", 502209125),
    "large/ysb/ysb_1k_data_474M.csv": ("5efe90254a4107665cb57224e9965787", "ca12930167b319e12e6c965a0fdc0e90362d4f9cfe7a990a190cf5556bf9269b", 497214231),
}

def _repository_name(path):
    return "systest_large_" + "".join([c if c.isalnum() else "_" for c in path.elems()])

def _hub_impl(rctx):
    lines = ['package(default_visibility = ["//visibility:public"])', ""]
    for path, repository in rctx.attr.files.items():
        lines.append('alias(name = "{}", actual = "@{}//file")'.format(path, repository))
    rctx.file("BUILD.bazel", "\n".join(lines) + "\n")
    return rctx.repo_metadata(reproducible = True)

_hub = repository_rule(
    implementation = _hub_impl,
    attrs = {"files": attr.string_dict()},
)

def _systest_large_data_impl(module_ctx):
    files = {}
    for path, (md5, sha256, _) in LARGE_FILES.items():
        name = _repository_name(path)
        http_file(
            name = name,
            urls = [URL_TEMPLATE.format(md5 = md5)],
            sha256 = sha256,
            downloaded_file_path = path.split("/")[-1],
        )
        files[path] = name
    _hub(name = "systest_large_data", files = files)
    return module_ctx.extension_metadata(reproducible = True)

systest_large_data = module_extension(
    implementation = _systest_large_data_impl,
    doc = "The data of the large systests (see the file's documentation).",
)
