# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Fetches libtpu, the PJRT plugin of Cloud TPUs, which models on the TPU load at runtime with dlopen (CREATE MODEL ... SET ('TPU' AS
# DEVICE)), once per machine. The build does not link it. It comes from Google's Python wheel of libtpu, which CMake only unpacks: of
# it, only libtpu.so is kept. It needs nothing but glibc.
#
# Sets NES_TPU_LIBRARY_DIR to its directory, or leaves it empty if it is not fetched, and NES_PJRT_PLUGIN to the plugin that NES loads.

set(NES_LIBTPU_VERSION "0.0.54")
set(NES_LIBTPU_URL
        "https://files.pythonhosted.org/packages/f5/4f/984a1c1e4bd7e9e90e2d99a68a91931d0258ba2fd173c5defb91e4fb6c4f/libtpu-${NES_LIBTPU_VERSION}-cp312-cp312-manylinux_2_31_x86_64.whl")
set(NES_LIBTPU_SHA256 "e8820de5b569c6b2bb39b5737d17b4d17e8498fc78d76bab1771ed52c375a906")

# A TPU VM is the only machine that can use libtpu, and it has no device file that tells it apart reliably, so the fetch is opt-in.
option(NES_FETCH_TPU_LIBRARIES "Fetch libtpu ${NES_LIBTPU_VERSION}, the PJRT plugin for models on Cloud TPUs (a 140 MB download, once per machine)" OFF)
if (DEFINED ENV{XDG_CACHE_HOME} AND NOT "$ENV{XDG_CACHE_HOME}" STREQUAL "")
    set(NES_TPU_LIBRARY_CACHE_DEFAULT "$ENV{XDG_CACHE_HOME}/nes/tpu-libraries")
else ()
    set(NES_TPU_LIBRARY_CACHE_DEFAULT "$ENV{HOME}/.cache/nes/tpu-libraries")
endif ()
set(NES_TPU_LIBRARY_CACHE "${NES_TPU_LIBRARY_CACHE_DEFAULT}"
        CACHE PATH "Where NES_FETCH_TPU_LIBRARIES puts libtpu, one directory per version; shared by all builds of the machine")

set(NES_TPU_LIBRARY_DIR "")
if (NES_FETCH_TPU_LIBRARIES)
    if (NOT (CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64)$"))
        message(FATAL_ERROR "NES_FETCH_TPU_LIBRARIES: libtpu exists for Linux on x86_64 only, not for ${CMAKE_SYSTEM_NAME} on ${CMAKE_SYSTEM_PROCESSOR}")
    endif ()
    set(directory "${NES_TPU_LIBRARY_CACHE}/libtpu-${NES_LIBTPU_VERSION}")
    if (NOT EXISTS "${directory}/.complete")
        file(MAKE_DIRECTORY "${directory}")
        file(LOCK "${directory}.lock" TIMEOUT 3600)
        if (NOT EXISTS "${directory}/.complete")
            set(work "${directory}/.fetch")
            file(REMOVE_RECURSE "${work}")
            message(STATUS "Fetching libtpu ${NES_LIBTPU_VERSION} for models on the TPU into ${directory}")
            file(DOWNLOAD "${NES_LIBTPU_URL}" "${work}/libtpu.whl" EXPECTED_HASH SHA256=${NES_LIBTPU_SHA256} STATUS status)
            list(GET status 0 code)
            if (NOT code EQUAL 0)
                file(REMOVE_RECURSE "${work}")
                message(FATAL_ERROR "Could not fetch ${NES_LIBTPU_URL}: ${status}. Configure with -DNES_FETCH_TPU_LIBRARIES=OFF to build without it.")
            endif ()
            # A wheel is a zip archive.
            file(ARCHIVE_EXTRACT INPUT "${work}/libtpu.whl" DESTINATION "${work}/wheel" PATTERNS "libtpu/libtpu.so")
            file(RENAME "${work}/wheel/libtpu/libtpu.so" "${directory}/libtpu.so")
            file(REMOVE_RECURSE "${work}")
            file(TOUCH "${directory}/.complete")
        endif ()
        file(LOCK "${directory}.lock" RELEASE)
    endif ()
    set(NES_TPU_LIBRARY_DIR "${directory}")
endif ()

# The plugin that NES loads for models on the TPU. Another PJRT plugin, e.g. XLA's for NVIDIA GPUs (xla_cuda_plugin.so), runs the same
# models, for tests without a TPU.
if (NES_TPU_LIBRARY_DIR)
    set(NES_PJRT_PLUGIN_DEFAULT "${NES_TPU_LIBRARY_DIR}/libtpu.so")
else ()
    set(NES_PJRT_PLUGIN_DEFAULT "libtpu.so")
endif ()
set(NES_PJRT_PLUGIN "" CACHE FILEPATH "The PJRT plugin for models on the TPU; empty for libtpu (fetched, else from the library path)")
if (NOT NES_PJRT_PLUGIN)
    set(NES_PJRT_PLUGIN_PATH "${NES_PJRT_PLUGIN_DEFAULT}")
else ()
    set(NES_PJRT_PLUGIN_PATH "${NES_PJRT_PLUGIN}")
endif ()
