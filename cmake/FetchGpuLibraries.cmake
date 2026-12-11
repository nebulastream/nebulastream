# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Fetches the libraries that models on the GPU load at runtime with dlopen (TensorRT and the CUDA runtime), once per machine. The build
# does not link them, and only the NVIDIA driver must be installed. They come from the Debian packages of NVIDIA's CUDA repository, of
# which only the four libraries are kept, in one directory under their sonames.
#
# libnvinfer opens its builder resource by name and has no RPATH of its own. patchelf gives it the RUNPATH $ORIGIN, so that it finds the
# resource next to itself. The builder resource of TensorRT 10.4 asks for an executable stack, which glibc 2.41 and later refuse for a
# library that is opened with dlopen. It is a data blob (the kernels that the builder chooses from), so patchelf clears that flag.
# patchelf is taken from the system, or else its static release binary is fetched for this step only.
#
# NES_TENSORRT_VERSION selects the TensorRT release: its API headers in nes-inference/runtime/thirdparty and its packages here.
#
# Sets NES_GPU_LIBRARY_DIR to that directory, or leaves it empty if the libraries are not fetched. NES opens the libraries there by their
# full path (nes-inference/runtime/src/GpuLibraries.hpp). Sets NES_TENSORRT_INCLUDE_DIR to the headers of the TensorRT release.

set(NES_GPU_PACKAGE_REPOSITORY "https://developer.download.nvidia.com/compute/cuda/repos/ubuntu2404/x86_64")
set(NES_TENSORRT_VERSION "10.9" CACHE STRING
        "TensorRT release for models on the GPU: 10.9, or 10.4, the last release that supports Volta GPUs (SM 7.0, e.g. V100)")
set_property(CACHE NES_TENSORRT_VERSION PROPERTY STRINGS 10.9 10.4)
# Per release: the full version, the CUDA version of its packages, the CUDA runtime of that CUDA version, and the SHA-256 of the packages
# libnvinfer10, libnvonnxparsers10 and cuda-cudart (from the Packages index of the repository).
if (NES_TENSORRT_VERSION STREQUAL "10.9")
    set(NES_TENSORRT_FULL_VERSION "10.9.0.34")
    set(NES_TENSORRT_CUDA "12.8")
    set(NES_CUDA_RUNTIME_VERSION "12.9.79")
    set(NES_TENSORRT_PACKAGE_SHA256 085d7d9412860aaeba2a06877c7ac8227bec5edb21c1d03f295e0ff25a80a5bd)
    set(NES_ONNX_PARSER_PACKAGE_SHA256 67fe25d4447c4b0faadfe501e6b0669dc4cd6014d60290e8ab96ed9ca0a16c0d)
    set(NES_CUDA_RUNTIME_PACKAGE_SHA256 2649df5457dcf9a741f979b5c71e09aba563a11ef1c84a0725c3fe7a37625e6e)
elseif (NES_TENSORRT_VERSION STREQUAL "10.4")
    set(NES_TENSORRT_FULL_VERSION "10.4.0.26")
    set(NES_TENSORRT_CUDA "12.6")
    set(NES_CUDA_RUNTIME_VERSION "12.6.77")
    set(NES_TENSORRT_PACKAGE_SHA256 3c59c3f185e32298f3c9394cfac5ad71457931a37af0ae4dd94c9ace5caf4b31)
    set(NES_ONNX_PARSER_PACKAGE_SHA256 a0fa02db1e9e4b421b4622b6b71433f7b51b272d5810bb7ee3d2c8438c5cb9e6)
    set(NES_CUDA_RUNTIME_PACKAGE_SHA256 3720e62761586b00d3991fcdc7b5aa32c6e45c19f1b344d335301b9570907c2e)
else ()
    message(FATAL_ERROR "NES_TENSORRT_VERSION must be 10.9 or 10.4, not ${NES_TENSORRT_VERSION}")
endif ()
set(NES_TENSORRT_INCLUDE_DIR "${PROJECT_SOURCE_DIR}/nes-inference/runtime/thirdparty/tensorrt-${NES_TENSORRT_VERSION}")
# libnvinfer.so.10.9.0, from 10.9.0.34
string(REGEX MATCH "^[0-9]+\\.[0-9]+\\.[0-9]+" NES_TENSORRT_LIBRARY_VERSION "${NES_TENSORRT_FULL_VERSION}")
string(REGEX MATCH "^[0-9]+\\.[0-9]+" NES_CUDA_VERSION "${NES_CUDA_RUNTIME_VERSION}")
string(REPLACE "." "-" NES_CUDA_PACKAGE_VERSION "${NES_CUDA_VERSION}")
set(NES_PATCHELF_VERSION "0.18.0")
set(NES_PATCHELF_URL "https://github.com/NixOS/patchelf/releases/download/${NES_PATCHELF_VERSION}/patchelf-${NES_PATCHELF_VERSION}-x86_64.tar.gz")
set(NES_PATCHELF_SHA256 "ce84f2447fb7a8679e58bc54a20dc2b01b37b5802e12c57eece772a6f14bf3f0")

# The packages exist for Linux on x86_64 only. A machine without the NVIDIA driver cannot use them, so it does not fetch them.
set(NES_GPU_PACKAGES_AVAILABLE OFF)
if (CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64)$")
    set(NES_GPU_PACKAGES_AVAILABLE ON)
endif ()
set(NES_FETCH_GPU_LIBRARIES_DEFAULT OFF)
if (NES_GPU_PACKAGES_AVAILABLE AND EXISTS "/dev/nvidiactl")
    set(NES_FETCH_GPU_LIBRARIES_DEFAULT ON)
endif ()
option(NES_FETCH_GPU_LIBRARIES
        "Fetch TensorRT ${NES_TENSORRT_FULL_VERSION} and the CUDA runtime ${NES_CUDA_RUNTIME_VERSION} for models on the GPU (a 1-2 GB download, once per machine)"
        ${NES_FETCH_GPU_LIBRARIES_DEFAULT})

if (DEFINED ENV{XDG_CACHE_HOME} AND NOT "$ENV{XDG_CACHE_HOME}" STREQUAL "")
    set(NES_GPU_LIBRARY_CACHE_DEFAULT "$ENV{XDG_CACHE_HOME}/nes/gpu-libraries")
else ()
    set(NES_GPU_LIBRARY_CACHE_DEFAULT "$ENV{HOME}/.cache/nes/gpu-libraries")
endif ()
set(NES_GPU_LIBRARY_CACHE "${NES_GPU_LIBRARY_CACHE_DEFAULT}"
        CACHE PATH "Where NES_FETCH_GPU_LIBRARIES puts TensorRT and the CUDA runtime, one directory per release; shared by all builds of the machine")
set(NES_GPU_LIBRARY_FETCH_DIR "${NES_GPU_LIBRARY_CACHE}/tensorrt-${NES_TENSORRT_FULL_VERSION}-cudart-${NES_CUDA_RUNTIME_VERSION}")

# Downloads the Debian package `package`, checks its hash and moves each of its files `<path in the package>=<name>` into `destination`
# under that name. A package is an ar archive with the files in data.tar.*.
function(nes_fetch_deb package sha256 destination files)
    set(work "${destination}/.fetch-${package}")
    file(REMOVE_RECURSE "${work}")
    message(STATUS "Fetching ${package} for models on the GPU into ${destination}")
    file(DOWNLOAD "${NES_GPU_PACKAGE_REPOSITORY}/${package}" "${work}/package.deb" EXPECTED_HASH SHA256=${sha256} STATUS status)
    list(GET status 0 code)
    if (NOT code EQUAL 0)
        file(REMOVE_RECURSE "${work}")
        message(FATAL_ERROR "Could not fetch ${package}: ${status}. Configure with -DNES_FETCH_GPU_LIBRARIES=OFF to build without it.")
    endif ()
    file(ARCHIVE_EXTRACT INPUT "${work}/package.deb" DESTINATION "${work}/package" PATTERNS "data.tar.*")
    file(GLOB data "${work}/package/data.tar.*")
    set(patterns "")
    foreach (file IN LISTS files)
        string(REGEX REPLACE "=.*$" "" path "${file}")
        list(APPEND patterns "./${path}")
    endforeach ()
    file(ARCHIVE_EXTRACT INPUT "${data}" DESTINATION "${work}/data" PATTERNS ${patterns})
    foreach (file IN LISTS files)
        string(REGEX REPLACE "=.*$" "" path "${file}")
        string(REGEX REPLACE "^.*=" "" name "${file}")
        file(RENAME "${work}/data/${path}" "${destination}/${name}")
    endforeach ()
    file(REMOVE_RECURSE "${work}")
endfunction()

# Gives libnvinfer the RUNPATH $ORIGIN and clears the executable stack of the builder resource, see above.
function(nes_patch_gpu_libraries directory resource work)
    find_program(NES_PATCHELF patchelf)
    set(patchelf "${NES_PATCHELF}")
    if (NOT patchelf)
        message(STATUS "Fetching patchelf ${NES_PATCHELF_VERSION} to patch the libraries in ${directory}")
        file(DOWNLOAD "${NES_PATCHELF_URL}" "${work}/patchelf.tar.gz" EXPECTED_HASH SHA256=${NES_PATCHELF_SHA256} STATUS status)
        list(GET status 0 code)
        if (NOT code EQUAL 0)
            message(FATAL_ERROR "Could not fetch ${NES_PATCHELF_URL}: ${status}. Install patchelf, or configure with -DNES_FETCH_GPU_LIBRARIES=OFF.")
        endif ()
        file(ARCHIVE_EXTRACT INPUT "${work}/patchelf.tar.gz" DESTINATION "${work}/patchelf" PATTERNS "./bin/patchelf")
        set(patchelf "${work}/patchelf/bin/patchelf")
    endif ()
    execute_process(COMMAND "${patchelf}" --set-rpath "$ORIGIN" "${directory}/libnvinfer.so.10" RESULT_VARIABLE result ERROR_VARIABLE error)
    if (NOT result EQUAL 0)
        message(FATAL_ERROR "Could not set the RUNPATH of ${directory}/libnvinfer.so.10: ${error}")
    endif ()
    execute_process(COMMAND "${patchelf}" --clear-execstack "${directory}/${resource}" RESULT_VARIABLE result ERROR_VARIABLE error)
    if (NOT result EQUAL 0)
        message(FATAL_ERROR "Could not clear the executable stack of ${directory}/${resource} (patchelf 0.18 or later can): ${error}")
    endif ()
endfunction()

set(NES_GPU_LIBRARY_DIR "")
if (NES_FETCH_GPU_LIBRARIES AND NOT NES_GPU_PACKAGES_AVAILABLE)
    message(FATAL_ERROR "NES_FETCH_GPU_LIBRARIES: the packages of TensorRT and the CUDA runtime exist for Linux on x86_64 only, not for "
            "${CMAKE_SYSTEM_NAME} on ${CMAKE_SYSTEM_PROCESSOR}")
endif ()
if (NES_FETCH_GPU_LIBRARIES)
    set(complete "${NES_GPU_LIBRARY_FETCH_DIR}/.complete")
    if (NOT EXISTS "${complete}")
        # Several builds (worktrees) of a machine may configure at the same time.
        file(MAKE_DIRECTORY "${NES_GPU_LIBRARY_FETCH_DIR}")
        file(LOCK "${NES_GPU_LIBRARY_FETCH_DIR}.lock" TIMEOUT 3600)
        if (NOT EXISTS "${complete}")
            set(libraries "usr/lib/x86_64-linux-gnu")
            set(resource "libnvinfer_builder_resource.so.${NES_TENSORRT_LIBRARY_VERSION}")
            nes_fetch_deb(
                    "libnvinfer10_${NES_TENSORRT_FULL_VERSION}-1+cuda${NES_TENSORRT_CUDA}_amd64.deb"
                    ${NES_TENSORRT_PACKAGE_SHA256}
                    "${NES_GPU_LIBRARY_FETCH_DIR}"
                    "${libraries}/libnvinfer.so.${NES_TENSORRT_LIBRARY_VERSION}=libnvinfer.so.10;${libraries}/${resource}=${resource}")
            nes_fetch_deb(
                    "libnvonnxparsers10_${NES_TENSORRT_FULL_VERSION}-1+cuda${NES_TENSORRT_CUDA}_amd64.deb"
                    ${NES_ONNX_PARSER_PACKAGE_SHA256}
                    "${NES_GPU_LIBRARY_FETCH_DIR}"
                    "${libraries}/libnvonnxparser.so.${NES_TENSORRT_LIBRARY_VERSION}=libnvonnxparser.so.10")
            nes_fetch_deb(
                    "cuda-cudart-${NES_CUDA_PACKAGE_VERSION}_${NES_CUDA_RUNTIME_VERSION}-1_amd64.deb"
                    ${NES_CUDA_RUNTIME_PACKAGE_SHA256}
                    "${NES_GPU_LIBRARY_FETCH_DIR}"
                    "usr/local/cuda-${NES_CUDA_VERSION}/targets/x86_64-linux/lib/libcudart.so.${NES_CUDA_RUNTIME_VERSION}=libcudart.so.12")
            nes_patch_gpu_libraries("${NES_GPU_LIBRARY_FETCH_DIR}" "${resource}" "${NES_GPU_LIBRARY_FETCH_DIR}/.fetch-patchelf")
            file(REMOVE_RECURSE "${NES_GPU_LIBRARY_FETCH_DIR}/.fetch-patchelf")
            file(TOUCH "${complete}")
        endif ()
        file(LOCK "${NES_GPU_LIBRARY_FETCH_DIR}.lock" RELEASE)
    endif ()
    set(NES_GPU_LIBRARY_DIR "${NES_GPU_LIBRARY_FETCH_DIR}")
endif ()
