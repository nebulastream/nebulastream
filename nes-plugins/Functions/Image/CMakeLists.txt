# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

include(${PROJECT_SOURCE_DIR}/cmake/RuntimeRegistrationUtil.cmake)
include(${PROJECT_SOURCE_DIR}/cmake/UnreflectionRegistrationUtil.cmake)

find_package(reflectcpp CONFIG REQUIRED)
# OpenCV core + imgproc from vcpkg (feature "image").
find_package(OpenCV CONFIG REQUIRED COMPONENTS core imgproc)

# The SQL names; one logical and one physical function class serve all of them (Image/ImageFunction.hpp).
set(IMAGE_FUNCTION_NAMES IMAGE_FROM_RAW IMAGE_CROP IMAGE_BGR2HSV IMAGE_IN_RANGE IMAGE_MORPH_OPEN IMAGE_LARGEST_BLOB IMAGE_READ_7SEG)

# The native image operations, free of NES types so that they can be tested on their own.
add_library(image_ops_library STATIC ImageOps.cpp)
target_include_directories(image_ops_library PUBLIC include)
target_link_libraries(image_ops_library PRIVATE opencv_core opencv_imgproc)

add_library(image_logical_function_plugin_library STATIC ImageLogicalFunction.cpp)
target_link_libraries(image_logical_function_plugin_library PRIVATE nes-logical-operators reflectcpp::reflectcpp)
target_include_directories(image_logical_function_plugin_library PUBLIC include)
link_plugin_library(nes-logical-operators image_logical_function_plugin_library)

add_library(image_physical_function_plugin_library STATIC ImagePhysicalFunction.cpp)
target_link_libraries(image_physical_function_plugin_library PRIVATE nes-physical-operators image_ops_library)
target_include_directories(image_physical_function_plugin_library PUBLIC include)
link_plugin_library(nes-physical-operators image_physical_function_plugin_library)

foreach (name IN LISTS IMAGE_FUNCTION_NAMES)
    add_registry_entry(LogicalFunction Image KEY ${name})
    add_unreflection_entry(LogicalFunction Image KEY ${name})
    add_registry_entry(PhysicalFunction Image KEY ${name})
endforeach ()

# Each generated glue translation unit includes the plugin header by basename, and the headers of
# this plugin sit one directory deeper than the plugin root that the glue picks up by itself.
foreach (registry IN ITEMS LogicalFunction LogicalFunctionUnreflection PhysicalFunction)
    get_property(glue_lib GLOBAL PROPERTY "${registry}_RUNTIME_REGISTRY_GLUE_LIB")
    target_include_directories(${glue_lib} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include/Functions ${CMAKE_CURRENT_SOURCE_DIR}/include)
endforeach ()

if (NES_ENABLES_TESTS)
    find_package(ZLIB REQUIRED)
    add_nes_unit_test(image-ops-test ImageOpsTest.cpp)
    target_link_libraries(image-ops-test image_ops_library opencv_core opencv_imgproc ZLIB::ZLIB)
    # The golden frames are rendered by the Pong demo (`pong.py golden`).
    target_compile_definitions(image-ops-test PRIVATE PONG_GOLDEN_DIR="${PROJECT_SOURCE_DIR}/demo/pong/testdata")

    add_nes_unit_test(image-logical-function-test ImageLogicalFunctionTest.cpp)
    target_link_libraries(image-logical-function-test image_logical_function_plugin_library nes-logical-operators nes-test-util reflectcpp::reflectcpp)
endif ()
