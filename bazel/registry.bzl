# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Plugin registries, as cmake/RuntimeRegistrationUtil.cmake: a registry per component, an entry per plugin.

nes_registry (create_runtime_registry) declares a registry of a component: the glue library <owner>-<name>-<suffix>
with the registry's provision and all entries. nes_registry_entry (add_registry_entry) adds a plugin to a registry. Both
generate the same C++ as the CMake functions; the registries' templates are in registries.bzl. A binary links a
registry's glue library (CMake links it into the owner, which a Bazel target cannot do without a cycle).
"""

load("@bazel_skylib//rules:write_file.bzl", "write_file")
load("@rules_cc//cc:cc_library.bzl", "cc_library")
load(":registries.bzl", "REGISTRIES")

def _identifier(text):
    return "".join([c if c.isalnum() or c == "_" else "_" for c in text.elems()])

def _unique(labels):
    """The labels without duplicates, also when written differently (":x" and "//pkg:x")."""
    seen, result = {}, []
    for label in labels:
        key = str(native.package_relative_label(label))
        if key not in seen:
            seen[key] = True
            result.append(label)
    return result

def nes_registry(name, owner, entries, deps = []):
    """The glue library of registry `name` of component `owner`, with the given entries (labels of nes_registry_entry)."""
    registry = REGISTRIES[name]
    glue = "%s-%s-%s" % (owner.removeprefix(":"), name, registry["suffix"])
    write_file(
        name = glue + "_provision",
        out = "registry/generated/%s_registry_provision.cpp" % name,
        content = [
            "/// Auto-generated provision of %s for the plugin system." % registry["class"],
            "/// Static initialization only collects the describe function; loadBuiltinPlugins() assembles",
            "/// the descriptor and the PluginLoader performs the registration.",
            "#include <Plugins/BuiltinPlugins.hpp>",
            "#include <%s>" % registry["header"],
            "",
            "namespace NES",
            "{",
            "namespace",
            "{",
            "void describeRegistry(PluginDescriptor& descriptor)",
            "{",
            "    descriptor.registries.push_back(provideRegistry<%s>(\"%s\"));" % (registry["class"], registry["class"]),
            "}",
            "/// Static registration is the purpose of this initializer; it only stores a function pointer.",
            "/// NOLINTNEXTLINE(bugprone-throwing-static-initialization)",
            "const auto collected%sRegistry = [] {" % name,
            "    BuiltinPlugins::instance().addDescriber(&describeRegistry);",
            "    return 0;",
            "}();",
            "}",
            "}",
            "",
        ],
    )
    cc_library(
        name = glue,
        srcs = [":%s_provision" % glue],
        alwayslink = True,
        visibility = ["//visibility:public"],
        deps = _unique([owner] + deps + entries),
    )

def nes_registry_entry(registry, plugin, key = None, header = "", header_dir = "", optional = False, deps = []):
    """Adds `plugin` to `registry` (its key: `key`, else the plugin's name); `header`: the plugin's header include path.

    `header_dir`: a directory of this package from which the header is included (when no library provides it).
    """
    r = REGISTRIES[registry]
    key = key or plugin
    includes = ["#include <%s>" % r["header"]] + ["#include <%s>" % i for i in r["extra_includes"]]
    if header:
        includes.append("#include <%s>" % header)

    def render(text):
        return text.replace("${PLUGIN_NAME}", plugin).replace("${KEY}", key).replace("${REGISTRY_CLASS}", r["class"]).replace("${REGISTRY}", registry)

    name = "%s%s_registration" % (_identifier(key), registry)
    write_file(
        name = name + "_source",
        out = "registry/generated/%s.cpp" % name,
        content = [
            "/// Auto-generated entry provision for %s::%s." % (registry, key),
            "/// Static initialization only collects the describe function; loadBuiltinPlugins() assembles",
            "/// the descriptor and the PluginLoader performs the registration.",
            "#include <any>",
            "#include <Plugins/BuiltinPlugins.hpp>",
        ] + includes + [
            "",
            "namespace NES",
            "{",
            "namespace",
            "{",
            "void describeEntry(PluginDescriptor& descriptor)",
            "{",
            "    descriptor.entries.push_back(EntryProvision{",
            "        .registryClassName = \"%s\"," % r["class"],
            "        .key = \"%s\"," % key,
            "        .entry = std::any{%s::EntryType{%s}}," % (r["class"], render(r["entry_template"])),
            "        .optional = %s});" % ("true" if optional else "false"),
            "}",
            "/// Static registration is the purpose of this initializer; it only stores a function pointer.",
            "/// NOLINTNEXTLINE(bugprone-throwing-static-initialization)",
            "const auto collected_%s_%s = [] {" % (_identifier(key), registry),
            "    BuiltinPlugins::instance().addDescriber(&describeEntry);",
            "    return 0;",
            "}();",
            "}",
            "}",
            "",
        ],
    )
    if header_dir:
        cc_library(
            name = name + "_header",
            hdrs = native.glob([header_dir + "/*.hpp"]),
            strip_include_prefix = header_dir,
        )
        deps = deps + [":%s_header" % name]
    cc_library(
        name = name,
        srcs = [":%s_source" % name],
        alwayslink = True,
        visibility = ["//visibility:public"],
        deps = _unique(deps + [r["owner"]]),
    )
