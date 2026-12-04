/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/

#pragma once

#include <cstddef>
#include <type_traits>

#include <dlfcn.h>

#include <ErrorHandling.hpp>

namespace NES::Gpu
{

/// The few functions of the CUDA runtime that the inferences on the GPU need (streams, events, copies, pinned memory, graphs). They are
/// loaded with dlopen from libcudart.so.12 on the library path at the first use, so NES neither links CUDA nor needs it without a GPU.
struct CudaRuntime
{
    static constexpr int SUCCESS = 0;
    static constexpr int NOT_READY = 600;
    static constexpr unsigned STREAM_NON_BLOCKING = 1;
    static constexpr unsigned EVENT_DEFAULT = 0;
    static constexpr int STREAM_CAPTURE_MODE_THREAD_LOCAL = 1;
    static constexpr int MEMCPY_HOST_TO_DEVICE = 1;
    static constexpr int MEMCPY_DEVICE_TO_HOST = 2;

    int (*getDeviceCount)(int*) = nullptr;
    int (*setDevice)(int) = nullptr;
    int (*streamCreateWithFlags)(void**, unsigned) = nullptr;
    int (*streamDestroy)(void*) = nullptr;
    int (*eventCreateWithFlags)(void**, unsigned) = nullptr;
    int (*eventDestroy)(void*) = nullptr;
    int (*eventRecord)(void*, void*) = nullptr;
    int (*eventQuery)(void*) = nullptr;
    int (*eventElapsedTime)(float*, void*, void*) = nullptr;
    int (*memcpyAsync)(void*, const void*, size_t, int, void*) = nullptr;
    int (*mallocHost)(void**, size_t) = nullptr;
    int (*freeHost)(void*) = nullptr;
    int (*malloc)(void**, size_t) = nullptr;
    int (*free)(void*) = nullptr;
    int (*streamSynchronize)(void*) = nullptr;
    int (*streamBeginCapture)(void*, int) = nullptr;
    int (*streamEndCapture)(void*, void**) = nullptr;
    int (*graphInstantiate)(void**, void*, unsigned long long) = nullptr;
    int (*graphLaunch)(void*, void*) = nullptr;
    int (*graphDestroy)(void*) = nullptr;
    int (*graphExecDestroy)(void*) = nullptr;
    const char* (*getErrorString)(int) = nullptr;

    static const CudaRuntime& get()
    {
        static const CudaRuntime runtime = []
        {
            constexpr auto* library = "libcudart.so.12";
            void* handle = dlopen(library, RTLD_NOW | RTLD_GLOBAL);
            if (handle == nullptr)
            {
                throw CannotLoadModel("Cannot load the CUDA runtime from '{}': {}", library, dlerror()); /// NOLINT(concurrency-mt-unsafe)
            }
            CudaRuntime loaded;
            const auto bind = [&](auto& function, const char* name)
            {
                function = reinterpret_cast<std::remove_reference_t<decltype(function)>>(dlsym(handle, name)); /// NOLINT
                if (function == nullptr)
                {
                    throw CannotLoadModel("'{}' has no {}", library, name);
                }
            };
            bind(loaded.getDeviceCount, "cudaGetDeviceCount");
            bind(loaded.setDevice, "cudaSetDevice");
            bind(loaded.streamCreateWithFlags, "cudaStreamCreateWithFlags");
            bind(loaded.streamDestroy, "cudaStreamDestroy");
            bind(loaded.eventCreateWithFlags, "cudaEventCreateWithFlags");
            bind(loaded.eventDestroy, "cudaEventDestroy");
            bind(loaded.eventRecord, "cudaEventRecord");
            bind(loaded.eventQuery, "cudaEventQuery");
            bind(loaded.eventElapsedTime, "cudaEventElapsedTime");
            bind(loaded.memcpyAsync, "cudaMemcpyAsync");
            bind(loaded.mallocHost, "cudaMallocHost");
            bind(loaded.freeHost, "cudaFreeHost");
            bind(loaded.malloc, "cudaMalloc");
            bind(loaded.free, "cudaFree");
            bind(loaded.streamSynchronize, "cudaStreamSynchronize");
            bind(loaded.streamBeginCapture, "cudaStreamBeginCapture");
            bind(loaded.streamEndCapture, "cudaStreamEndCapture");
            bind(loaded.graphInstantiate, "cudaGraphInstantiate");
            bind(loaded.graphLaunch, "cudaGraphLaunch");
            bind(loaded.graphDestroy, "cudaGraphDestroy");
            bind(loaded.graphExecDestroy, "cudaGraphExecDestroy");
            bind(loaded.getErrorString, "cudaGetErrorString");
            return loaded;
        }();
        return runtime;
    }

    void check(const int error, const char* what) const
    {
        if (error != SUCCESS)
        {
            throw InferenceRuntimeFailure("CUDA {} failed: {}", what, getErrorString(error));
        }
    }
};

}
