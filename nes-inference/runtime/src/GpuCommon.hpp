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

/// Prototype: what the GPU backends (ONNX Runtime, TensorRT) share: the CUDA runtime loaded with dlopen, the GPUs to use, and the
/// per-GPU launch mutex.
#pragma once

#include <array>
#include <cstddef>
#include <cstdlib>
#include <mutex>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include <dlfcn.h>

#include <ErrorHandling.hpp>

namespace NES::Gpu
{

/// A number from the environment, or `fallback` if the variable is not set or no number.
inline size_t environmentNumber(const char* name, const size_t fallback)
{
    const char* value = std::getenv(name); /// NOLINT(concurrency-mt-unsafe)
    if (value == nullptr)
    {
        return fallback;
    }
    char* end = nullptr;
    const auto parsed = std::strtoull(value, &end, 10);
    return end != value ? static_cast<size_t>(parsed) : fallback;
}

/// Prototype: the GPUs that the session pools spread over, NES_ONNXRUNTIME_DEVICES (e.g. "0,1"; default "0"). The k-th
/// session of a model's pool runs on the (k mod n)-th device.
inline const std::vector<std::string>& gpuDevices()
{
    static const std::vector<std::string> devices = []
    {
        std::vector<std::string> parsed;
        const char* configured = std::getenv("NES_ONNXRUNTIME_DEVICES"); /// NOLINT(concurrency-mt-unsafe)
        std::string_view rest = configured != nullptr ? configured : "0";
        while (!rest.empty())
        {
            const auto comma = rest.find(',');
            const auto item = rest.substr(0, comma);
            if (!item.empty())
            {
                parsed.emplace_back(item);
            }
            rest = comma == std::string_view::npos ? std::string_view{} : rest.substr(comma + 1);
        }
        if (parsed.empty())
        {
            parsed.emplace_back("0");
        }
        return parsed;
    }();
    return devices;
}

/// The few functions of the CUDA runtime that the asynchronous inferences need (streams, events, copies, pinned memory), loaded with
/// dlopen like ONNX Runtime (NES_CUDART_LIBRARY, default libcudart.so.12, which ONNX Runtime's CUDA provider loads as well).
struct CudaRuntime
{
    static constexpr int SUCCESS = 0;
    static constexpr int NOT_READY = 600;
    static constexpr unsigned STREAM_NON_BLOCKING = 1;
    static constexpr unsigned EVENT_DISABLE_TIMING = 2;
    static constexpr int STREAM_CAPTURE_MODE_THREAD_LOCAL = 1;
    static constexpr int MEMCPY_HOST_TO_DEVICE = 1;
    static constexpr int MEMCPY_DEVICE_TO_HOST = 2;

    int (*setDevice)(int) = nullptr;
    int (*streamCreateWithFlags)(void**, unsigned) = nullptr;
    int (*streamDestroy)(void*) = nullptr;
    int (*eventCreateWithFlags)(void**, unsigned) = nullptr;
    int (*eventDestroy)(void*) = nullptr;
    int (*eventRecord)(void*, void*) = nullptr;
    int (*eventQuery)(void*) = nullptr;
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
            const char* configured = std::getenv("NES_CUDART_LIBRARY"); /// NOLINT(concurrency-mt-unsafe)
            const std::string library = configured != nullptr ? configured : "libcudart.so.12";
            void* handle = dlopen(library.c_str(), RTLD_NOW | RTLD_GLOBAL);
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
            bind(loaded.setDevice, "cudaSetDevice");
            bind(loaded.streamCreateWithFlags, "cudaStreamCreateWithFlags");
            bind(loaded.streamDestroy, "cudaStreamDestroy");
            bind(loaded.eventCreateWithFlags, "cudaEventCreateWithFlags");
            bind(loaded.eventDestroy, "cudaEventDestroy");
            bind(loaded.eventRecord, "cudaEventRecord");
            bind(loaded.eventQuery, "cudaEventQuery");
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

/// Prototype: with NES_INFERENCE_DEVICE_LOCK=1, one asynchronous inference at a time enqueues its work per GPU. TensorRT sets kernel
/// attributes (cuFuncSetAttribute) during each enqueue, which takes a lock of the GPU's CUDA context exclusively, while each launch
/// takes it shared: with several threads launching on one GPU, they wait for each other in the driver, and the throughput falls
/// (mapper on one GPU, 2 to 7 sessions: 154 to 109 calls/s). With this mutex, the threads take turns instead (124 calls/s with 7).
inline std::mutex& deviceLaunchMutex(const int device)
{
    static std::array<std::mutex, 64> mutexes;
    return mutexes.at(static_cast<size_t>(device));
}

inline bool deviceLaunchLock()
{
    static const bool enabled = environmentNumber("NES_INFERENCE_DEVICE_LOCK", 0) != 0;
    return enabled;
}

}
