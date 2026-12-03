# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Generic CMake helpers for runtime registries (see nes-common/include/Util/RuntimeRegistry.hpp).
#
# Plugins only DESCRIBE what they provide — registries (RegistryProvision) and entries
# (EntryProvision), see nes-common/include/Plugins/PluginDescriptor.hpp. The host's
# PluginLoader performs the actual registration and owns all policy (duplicate keys,
# missing registries, optional entries, type checks).
#
# Each registry/entry gets a generated glue translation-units (TUs) whose static initializer merely COLLECTS a
# provision-producing function pointer in BuiltinPlugins (trivial, order-independent
# bookkeeping). loadBuiltinPlugins() assembles the descriptor and hands it to the PluginLoader.
# Glue TUs live in a per-registry static glue sub-library
# (e.g. nes-sources-Source-registration) that the parent target's INTERFACE link line wraps
# with $<LINK_LIBRARY:WHOLE_ARCHIVE,...>, so the linker keeps the otherwise-unreferenced
# collector TUs alive.
#
# create_runtime_registry must run AFTER add_library(<target>) so that the parent target exists.
# add_registry_entry calls that run before the registry is declared (possible across top-level
# components, which configure in alphabetical order) are deferred to the end of configuration.
#
# create_runtime_registry(<name> <target>
#     ENTRY_TEMPLATE <expr>
#     [TYPE_CONSTRUCTOR_TEMPLATE <expr>]       # optional NESTypeConstructor expression wrapping ENTRY_TEMPLATE
#     [REGISTRY_CLASS <class>]        # defaults to ${name}Registry
#     [REGISTRY_HEADER <header>]      # defaults to ${REGISTRY_CLASS}.hpp
#     [HEADER_TEMPLATE <header>]      # per-plugin header to #include; supports ${PLUGIN_NAME}
#     [EXTRA_INCLUDES <header>...]    # additional #includes emitted into every glue TU
#     [INCLUDE_DIRS <dir>...]         # additional include dirs for the glue sub-library
#     [GLUE_SUFFIX <suffix>]          # glue sub-library suffix, defaults to "registration"
# )
#   name           : registry name (e.g. Source); drives generated symbol/property names.
#   target         : parent CMake target that owns the registry. Must already exist. The
#                    registry's hand-written header dir (<component>/registry/include) is exposed
#                    on this target.
#   ENTRY_TEMPLATE : C++ expression for the registry entry; it is coerced to the registry's
#                    EntryType inside the generated EntryProvision. Supports ${PLUGIN_NAME} and
#                    ${KEY} placeholders; reference the plugin's type (declared by the header
#                    from HEADER_TEMPLATE) rather than TU-local symbols.
function(create_runtime_registry name target)
    # PARSE_ARGV (not ${ARGN}) so that ENTRY_TEMPLATE values containing semicolons
    # (C++ statements) survive argument parsing without being split as lists.
    cmake_parse_arguments(PARSE_ARGV 2 ARG "" "ENTRY_TEMPLATE;TYPE_CONSTRUCTOR_TEMPLATE;REGISTRY_CLASS;REGISTRY_HEADER;HEADER_TEMPLATE;GLUE_SUFFIX" "EXTRA_INCLUDES;INCLUDE_DIRS")

    if(NOT TARGET ${target})
        message(FATAL_ERROR "create_runtime_registry(${name} ${target}): target '${target}' does not exist. Call add_library(${target}) before create_runtime_registry().")
    endif()
    if(NOT ARG_ENTRY_TEMPLATE)
        message(FATAL_ERROR "create_runtime_registry(${name}): ENTRY_TEMPLATE must be provided.")
    endif()
    get_property(existing_glue_lib GLOBAL PROPERTY "${name}_RUNTIME_REGISTRY_GLUE_LIB")
    if(existing_glue_lib)
        message(FATAL_ERROR "create_runtime_registry(${name}): a registry named '${name}' already exists (glue library '${existing_glue_lib}'). Registry names must be unique across the build.")
    endif()

    if(NOT ARG_REGISTRY_CLASS)
        set(ARG_REGISTRY_CLASS "${name}Registry")
    endif()
    if(NOT ARG_REGISTRY_HEADER)
        set(ARG_REGISTRY_HEADER "${ARG_REGISTRY_CLASS}.hpp")
    endif()
    if(NOT ARG_GLUE_SUFFIX)
        set(ARG_GLUE_SUFFIX "registration")
    endif()

    set(glue_lib "${target}-${name}-${ARG_GLUE_SUFFIX}")
    add_library(${glue_lib} STATIC)
    set_target_properties(${glue_lib} PROPERTIES LINKER_LANGUAGE CXX)
    target_include_directories(${glue_lib} PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/registry/include
            ${ARG_INCLUDE_DIRS}
    )

    # Expose the whole <component>/registry/include directory on the parent's PUBLIC include
    # path so consumers can #include the registry header (idempotent across a component's
    # registries).
    target_include_directories(${target} PUBLIC
            $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/registry/include>
    )

    # Wrap the glue sub-library with WHOLE_ARCHIVE so the linker keeps all glue TUs alive:
    # without this, the collector static initializers in unreferenced TUs would be stripped and
    # loadBuiltinPlugins() would silently see an empty collection. For libraries the link goes on
    # the INTERFACE line (the final consumer — the executable — pulls the glue in); an
    # executable owning a registry is its own final consumer, so it links the glue directly
    # (INTERFACE links of executables only reach targets linking against them, which requires
    # ENABLE_EXPORTS anyway).
    get_target_property(owner_type ${target} TYPE)
    if(owner_type STREQUAL "EXECUTABLE")
        # The glue takes the executable's usage requirements compile-only: a real link edge
        # would form a glue <-> executable cycle, which CMake only allows among static libraries.
        target_link_libraries(${glue_lib} PRIVATE $<COMPILE_ONLY:${target}>)
        target_link_libraries(${target} PRIVATE
                $<LINK_LIBRARY:WHOLE_ARCHIVE,${glue_lib}>
        )
    else()
        # COMPILE_ONLY for the same reason as the executable branch above: a real link edge here
        # would form a glue <-> owner cycle. CMake tolerates cycles among static libraries by
        # repeating the whole cyclic group on the link line (LINK_INTERFACE_MULTIPLICITY), which is
        # harmless for a plain archive but makes WHOLE_ARCHIVE instantiate every collector TU twice
        # and the PluginLoader then rejects the build with "duplicate registration". The glue only
        # needs the owner's usage requirements to compile; the final consumer links the owner.
        target_link_libraries(${glue_lib} PRIVATE $<COMPILE_ONLY:${target}>)
        # COMPILE_ONLY carries the owner's usage requirements but creates no dependency edge, so it
        # does not order the glue TUs after the owner's generated sources (cxxbridge, gRPC, ANTLR).
        # Without this the glue can be compiled before those headers exist. add_dependencies chains
        # the glue's object-order phony to the owner's, which is not a link edge and so does not
        # reintroduce the cycle.
        add_dependencies(${glue_lib} ${target})
        target_link_libraries(${target} INTERFACE
                $<LINK_LIBRARY:WHOLE_ARCHIVE,${glue_lib}>
        )
    endif()

    # Provide the registry to the plugin system: a collector TU feeds the built-in descriptor
    # of loadBuiltinPlugins().
    set(provision_path "${CMAKE_CURRENT_BINARY_DIR}/registry/generated/${name}_registry_provision.cpp")
    file(WRITE ${provision_path}
"/// Auto-generated provision of ${ARG_REGISTRY_CLASS} for the plugin system.
/// Static initialization only collects the describe function; loadBuiltinPlugins() assembles
/// the descriptor and the PluginLoader performs the registration.
#include <Plugins/BuiltinPlugins.hpp>
#include <${ARG_REGISTRY_HEADER}>

namespace NES
{
namespace
{
void describeRegistry(PluginDescriptor& descriptor)
{
    descriptor.registries.push_back(provideRegistry<${ARG_REGISTRY_CLASS}>(\"${ARG_REGISTRY_CLASS}\"));
}
/// Static registration is the purpose of this initializer; it only stores a function pointer.
/// NOLINTNEXTLINE(bugprone-throwing-static-initialization)
const auto collected${name}Registry = [] {
    BuiltinPlugins::instance().addDescriber(&describeRegistry);
    return 0;
}();
}
}
")
    target_sources(${glue_lib} PRIVATE ${provision_path})

    set_property(GLOBAL PROPERTY "${name}_RUNTIME_REGISTRY_GLUE_LIB" "${glue_lib}")
    set_property(GLOBAL PROPERTY "${name}_RUNTIME_REGISTRY_CLASS" "${ARG_REGISTRY_CLASS}")
    set_property(GLOBAL PROPERTY "${name}_RUNTIME_REGISTRY_HEADER" "${ARG_REGISTRY_HEADER}")
    set_property(GLOBAL PROPERTY "${name}_RUNTIME_REGISTRY_ENTRY_TEMPLATE" "${ARG_ENTRY_TEMPLATE}")
    set_property(GLOBAL PROPERTY "${name}_RUNTIME_REGISTRY_TYPE_CONSTRUCTOR_TEMPLATE" "${ARG_TYPE_CONSTRUCTOR_TEMPLATE}")
    set_property(GLOBAL PROPERTY "${name}_RUNTIME_REGISTRY_HEADER_TEMPLATE" "${ARG_HEADER_TEMPLATE}")
    set_property(GLOBAL PROPERTY "${name}_RUNTIME_REGISTRY_EXTRA_INCLUDES" "${ARG_EXTRA_INCLUDES}")
endfunction()

# Defers a function call to the end of top-level configuration, when all components, targets and
# registries exist (top-level directories configure in alphabetical order, so e.g. nes-plugins
# runs before nes-sources has declared its registries). The nested EVAL expands the arguments
# NOW while deferring the CALL itself; each argument is wrapped in [[...]] bracket quoting so
# values containing spaces or semicolons survive re-parsing.
function(_defer_to_end_of_configure fn)
    list(JOIN ARGN "]] [[" deferred_args)
    cmake_language(EVAL CODE "
            cmake_language(DEFER DIRECTORY [[${PROJECT_SOURCE_DIR}]] CALL ${fn} [[${deferred_args}]])
    ")
endfunction()

# add_registry_entry(<registry> <plugin_name> [KEY <key>] [HEADER <include-path>] [OPTIONAL])
#   plugin_name : substituted into ${PLUGIN_NAME} in the registry's entry/header templates.
#                 By convention also the registry key.
#   KEY         : registry lookup key. Defaults to plugin_name. Use when the registered name
#                 differs from the C++ type basename, e.g. plugin_name "Absolute" / KEY "Abs".
#   HEADER      : per-entry include path override. Use when the plugin's header does not follow
#                 the derived convention, e.g. HEADER "Sources/NetworkSource.hpp".
#   OPTIONAL    : the entry is skipped when the loading host does not know the registry;
#                 without it, a missing registry fails the load.
# The caller's source directory is added to the glue sub-library's include path so headers living
# next to the plugin sources (nes-plugins layout) resolve without extra wiring.
#
# Top-level components are configured in alphabetical order, so a plugin (e.g. under nes-plugins)
# may call add_registry_entry before the owning component declared the registry. In that case the
# entry is deferred to the end of top-level configuration, when all registries exist.
function(add_registry_entry registry plugin_name)
    cmake_parse_arguments(PARSE_ARGV 2 ARG "OPTIONAL" "KEY;HEADER" "")

    if(ARG_KEY)
        set(registry_key "${ARG_KEY}")
    else()
        set(registry_key "${plugin_name}")
    endif()
    if(ARG_OPTIONAL)
        set(optional_literal "true")
    else()
        set(optional_literal "false")
    endif()

    get_property(glue_lib GLOBAL PROPERTY "${registry}_RUNTIME_REGISTRY_GLUE_LIB")
    if(glue_lib)
        _add_registry_entry_impl("${registry}" "${plugin_name}" "${registry_key}" "${ARG_HEADER}" "${optional_literal}"
                "${CMAKE_CURRENT_SOURCE_DIR}" "${CMAKE_CURRENT_BINARY_DIR}" "${CMAKE_CURRENT_LIST_DIR}")
    else()
        _defer_to_end_of_configure(_add_registry_entry_impl "${registry}" "${plugin_name}" "${registry_key}" "${ARG_HEADER}"
                "${optional_literal}" "${CMAKE_CURRENT_SOURCE_DIR}" "${CMAKE_CURRENT_BINARY_DIR}" "${CMAKE_CURRENT_LIST_DIR}")
    endif()
endfunction()

# link_plugin_library(<component> <plugin_library>)
# Links a plugin implementation library into the component that owns the registries so that the
# generated glue TUs (which reference the plugin's symbols) resolve at final link time. Defers
# until the component target exists, since top-level components configure in alphabetical order.
function(link_plugin_library component plugin_library)
    if(TARGET ${component})
        target_link_libraries(${component} INTERFACE ${plugin_library})
    else()
        _defer_to_end_of_configure(target_link_libraries "${component}" INTERFACE "${plugin_library}")
    endif()
endfunction()

# Derives the per-plugin include path relative to the component's src/ root (mirrors the
# include tree convention: <component>/include/<rel-dir>/<header_basename>).
function(_runtime_registry_derive_plugin_header out_var header_override header_template plugin_name src_dir list_dir)
    set(include_path "")
    if(header_override)
        set(include_path "${header_override}")
    elseif(header_template)
        string(REPLACE "\${PLUGIN_NAME}" "${plugin_name}" header_basename "${header_template}")
        set(search_dir "${list_dir}")
        set(component_src_dir "")
        while(NOT component_src_dir)
            get_filename_component(parent_dir "${search_dir}" DIRECTORY)
            get_filename_component(dir_name "${search_dir}" NAME)
            # Ensures to never treat the repository root (or anything
            # above it) as a component src/ root — a checkout under a directory that happens
            # to be named "src" (e.g. ~/src/nebulastream or a /src container mount) must not
            # match, or the derived include path silently breaks the build.
            if(search_dir STREQUAL CMAKE_SOURCE_DIR OR search_dir STREQUAL parent_dir)
                set(component_src_dir "${list_dir}")
                break()
            elseif(dir_name STREQUAL "src")
                set(component_src_dir "${search_dir}")
            else()
                set(search_dir "${parent_dir}")
            endif()
        endwhile()
        file(RELATIVE_PATH rel_dir "${component_src_dir}" "${src_dir}")
        if(rel_dir STREQUAL "" OR rel_dir STREQUAL ".")
            set(include_path "${header_basename}")
        else()
            set(include_path "${rel_dir}/${header_basename}")
        endif()
    endif()
    set(${out_var} "${include_path}" PARENT_SCOPE)
endfunction()

# Renders the EntryProvision expression shared by the built-in and dynamic glue shapes.
# Placeholders (${REGISTRY_CLASS}, ${KEY}, ${PLUGIN_NAME}) are substituted by the caller;
# ${indent} is prepended to the continuation lines.
function(_runtime_registry_render_entry_provision out_var entry_template type_constructor_template optional_literal indent)
    if(type_constructor_template)
        set(type_constructor_expr "${type_constructor_template}")
    else()
        set(type_constructor_expr "makeDefaultNullaryRegistryTypeConstructor<\${REGISTRY_CLASS}>(\${REGISTRY_CLASS}::EntryType{${entry_template}})")
    endif()
    set(${out_var}
"EntryProvision{
${indent}    .correspondingTypeConstructor = NamedNESTypeConstructor{QualifiedIdentifier::parse(\"\${KEY}\"), ${type_constructor_expr}},
${indent}    .registryName = QualifiedIdentifier::parse(\"\${REGISTRY_CLASS}\"),
${indent}    .optional = ${optional_literal}}" PARENT_SCOPE)
endfunction()

function(_add_registry_entry_impl registry plugin_name registry_key header_override optional_literal src_dir bin_dir list_dir)
    get_property(glue_lib GLOBAL PROPERTY "${registry}_RUNTIME_REGISTRY_GLUE_LIB")
    if(NOT glue_lib)
        message(FATAL_ERROR "add_registry_entry(${registry} ${plugin_name}): registry '${registry}' has not been declared with create_runtime_registry()")
    endif()
    get_property(registry_class GLOBAL PROPERTY "${registry}_RUNTIME_REGISTRY_CLASS")
    get_property(registry_header GLOBAL PROPERTY "${registry}_RUNTIME_REGISTRY_HEADER")
    get_property(entry_template GLOBAL PROPERTY "${registry}_RUNTIME_REGISTRY_ENTRY_TEMPLATE")
    get_property(type_constructor_template GLOBAL PROPERTY "${registry}_RUNTIME_REGISTRY_TYPE_CONSTRUCTOR_TEMPLATE")
    get_property(header_template GLOBAL PROPERTY "${registry}_RUNTIME_REGISTRY_HEADER_TEMPLATE")
    get_property(extra_includes GLOBAL PROPERTY "${registry}_RUNTIME_REGISTRY_EXTRA_INCLUDES")

    target_include_directories(${glue_lib} PRIVATE ${src_dir})

    # Include block: the registry header, registry-declared extras, and the plugin's own header.
    _runtime_registry_derive_plugin_header(include_path "${header_override}" "${header_template}"
            "${plugin_name}" "${src_dir}" "${list_dir}")
    set(includes "#include <${registry_header}>")
    foreach(extra_include IN LISTS extra_includes)
        string(APPEND includes "\n#include <${extra_include}>")
    endforeach()
    if(include_path)
        string(APPEND includes "\n#include <${include_path}>")
    endif()

    _runtime_registry_render_entry_provision(entry_provision "${entry_template}" "${type_constructor_template}" "${optional_literal}" "    ")

    # Disambiguate the generated TU and its collector symbol by the registry key rather than
    # the plugin name: the key is unique within a registry, which lets a single C++ type
    # register under several keys (e.g. ExtractFromTimestamp as Day_Of, Month_Of, Year_Of).
    # For the common case where KEY is omitted, registry_key == plugin_name.
    string(MAKE_C_IDENTIFIER "${registry_key}" registry_key_identifier)

    set(glue_content
"/// Auto-generated entry provision for \${REGISTRY}::\${KEY}.
/// Static initialization only collects the describe function; loadBuiltinPlugins() assembles
/// the descriptor and the PluginLoader performs the registration.
#include <any>
#include <Plugins/BuiltinPlugins.hpp>
${includes}

namespace NES
{
namespace
{
void describeEntry(PluginDescriptor& descriptor)
{
    descriptor.entries.push_back(${entry_provision});
}
/// Static registration is the purpose of this initializer; it only stores a function pointer.
/// NOLINTNEXTLINE(bugprone-throwing-static-initialization)
const auto collected_${registry_key_identifier}_\${REGISTRY} = [] {
    BuiltinPlugins::instance().addDescriber(&describeEntry);
    return 0;
}();
}
}
")

    string(REPLACE "\${PLUGIN_NAME}" "${plugin_name}" glue_content "${glue_content}")
    string(REPLACE "\${KEY}" "${registry_key}" glue_content "${glue_content}")
    string(REPLACE "\${REGISTRY_CLASS}" "${registry_class}" glue_content "${glue_content}")
    string(REPLACE "\${REGISTRY}" "${registry}" glue_content "${glue_content}")

    set(glue_path "${bin_dir}/registry/generated/${registry_key_identifier}${registry}_registration.cpp")
    file(WRITE ${glue_path} "${glue_content}")
    target_sources(${glue_lib} PRIVATE "${glue_path}")
endfunction()

# Attaches a hand-written plugin describer source file (which registers external TypeTraits,
# derived trait rules, or custom provisions into BuiltinPlugins) to `target` using the same
# WHOLE_ARCHIVE + COMPILE_ONLY glue pattern as create_runtime_registry, so static linkers keep
# its collector TU alive without creating link cycles.
#
# add_plugin_describer(<name> <target> SOURCES <file>...)
function(add_plugin_describer name target)
    cmake_parse_arguments(PARSE_ARGV 2 ARG "" "" "SOURCES;INCLUDE_DIRS")

    if(NOT TARGET ${target})
        message(FATAL_ERROR "add_plugin_describer(${name} ${target}): target '${target}' does not exist.")
    endif()
    if(NOT ARG_SOURCES)
        message(FATAL_ERROR "add_plugin_describer(${name} ${target}): SOURCES must be provided.")
    endif()

    set(glue_lib "${target}-${name}-describer")
    add_library(${glue_lib} STATIC ${ARG_SOURCES})
    set_target_properties(${glue_lib} PROPERTIES LINKER_LANGUAGE CXX)
    if(ARG_INCLUDE_DIRS)
        target_include_directories(${glue_lib} PRIVATE ${ARG_INCLUDE_DIRS})
    endif()

    get_target_property(owner_type ${target} TYPE)
    if(owner_type STREQUAL "EXECUTABLE")
        target_link_libraries(${glue_lib} PRIVATE $<COMPILE_ONLY:${target}> $<COMPILE_ONLY:nes-common>)
        target_link_libraries(${target} PRIVATE $<LINK_LIBRARY:WHOLE_ARCHIVE,${glue_lib}>)
    else()
        target_link_libraries(${glue_lib} PRIVATE $<COMPILE_ONLY:${target}> $<COMPILE_ONLY:nes-common>)
        add_dependencies(${glue_lib} ${target})
        target_link_libraries(${target} INTERFACE $<LINK_LIBRARY:WHOLE_ARCHIVE,${glue_lib}>)
    endif()
endfunction()

