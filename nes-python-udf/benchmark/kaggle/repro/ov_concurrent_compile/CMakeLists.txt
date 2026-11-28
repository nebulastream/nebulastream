# Build against the OpenVINO of a NES build tree (vcpkg_installed), with the compiler of that build:
#   cmake -S . -B BUILD -G Ninja -DCMAKE_CXX_COMPILER=clang++-22 -DCMAKE_BUILD_TYPE=RelWithDebInfo \
#         -DCMAKE_PREFIX_PATH=<nes-build>/vcpkg_installed/x64-linux-none-local
cmake_minimum_required(VERSION 3.25)
project(ov_concurrent_compile CXX)
set(CMAKE_CXX_STANDARD 23)
find_package(OpenVINO REQUIRED COMPONENTS Runtime)
add_executable(ov_concurrent_compile main.cpp)
target_link_libraries(ov_concurrent_compile PRIVATE openvino::runtime)
