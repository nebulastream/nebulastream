# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

vcpkg_from_github(
        OUT_SOURCE_PATH SOURCE_PATH
        REPO nebulastream/nautilus
		REF afd05d018f780bf072c66fed017f17a6b42c298d
        SHA512 af024ea1f88cd43850ccbfb6a90023b355006a39b4ac2b09819eb8795035dab6d97fe249edf6da8d9e0aef2fd96c9ebd1da36e0458d38d7eccc5d6ef26eb9037
)

set(ADDITIONAL_CMAKE_OPTIONS "")
if (NOT "mlir" IN_LIST FEATURES)
    if($ENV{MLIR_DIR})
	    set(ADDITIONAL_CMAKE_OPTIONS "${ADDITIONAL_CMAKE_OPTIONS}-DMLIR_DIR=$ENV{MLIR_DIR} ")
    endif ()
endif ()

vcpkg_cmake_configure(
    SOURCE_PATH "${SOURCE_PATH}"
		OPTIONS
		-DENABLE_TESTS=OFF
		-DENABLE_MLIR_BACKEND=ON
		-DENABLE_LOGGING=OFF
		-DENABLE_C_BACKEND=OFF
		-DENABLE_ASMJIT_BACKEND=ON
		-DENABLE_TBC_BACKEND=ON
		-DENABLE_TBC_JIT=ON
		-DENABLE_BUILTIN_PLUGIN=ON
		-DENABLE_PROFILING_PLUGIN=ON
		-DENABLE_SIMD_PLUGIN=ON
		-DENABLE_STD_PLUGIN=ON
		-DENABLE_SPECIALIZATION_PLUGIN=ON
		-DENABLE_INLINING_PLUGIN=ON
		-DENABLE_CACHE_PLUGIN=ON
		-DENABLE_GPU_PLUGIN=OFF
		-DENABLE_STACKTRACE=OFF
		-DUSE_EXTERNAL_MLIR=ON
		-DUSE_EXTERNAL_SPDLOG=ON
		-DUSE_EXTERNAL_FMT=ON
		${ADDITIONAL_CMAKE_OPTIONS}
)

vcpkg_cmake_install()
vcpkg_copy_pdbs()
vcpkg_cmake_config_fixup(CONFIG_PATH "lib/cmake/nautilus")
file(REMOVE_RECURSE "${CURRENT_PACKAGES_DIR}/debug/include")

file(INSTALL ${SOURCE_PATH}/LICENSE DESTINATION ${CURRENT_PACKAGES_DIR}/share/${PORT} RENAME copyright)

# The guides and the Claude Code skills for code that uses nautilus, in the version that we build against.
# The skills refer to the guides as docs/<name>.md, so both folders are next to each other.
file(INSTALL "${SOURCE_PATH}/docs" "${SOURCE_PATH}/tools/claude-plugin/skills" DESTINATION "${CURRENT_PACKAGES_DIR}/share/${PORT}")
