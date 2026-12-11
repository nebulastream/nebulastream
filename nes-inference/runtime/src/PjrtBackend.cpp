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

/// Asynchronous inferences with a PJRT plugin, by default libtpu (Cloud TPU). PJRT is the C API with which XLA's backends (TPU, GPU,
/// CPU) run compiled programs. Only its header is in the tree (thirdparty/pjrt, Apache 2.0). The plugin is loaded with dlopen at the
/// first use, and every struct carries its size, so a plugin of another minor API version works as long as it has the functions used.
///
/// A model is a StableHLO module, which the plugin compiles once as a portable executable, so that a call can run on any device. A call
/// copies its inputs to the device of its slot, executes, and copies the outputs back to host memory of the slot. All of that is
/// asynchronous: the caller polls the events of the copies back.

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <dlfcn.h>

#include <pjrt_c_api.h>

#include <Util/Logger/Logger.hpp>
#include <ErrorHandling.hpp>
#include <InferenceRuntime.hpp>
#include <Model.hpp>
#include <StableHlo.hpp>

namespace NES
{

namespace
{
/// The plugin of a TPU, fetched by cmake/FetchTpuLibraries.cmake, else from the library path. NES_PJRT_PLUGIN can name another plugin,
/// e.g. that of XLA for NVIDIA GPUs, for tests without a TPU.
#ifdef NES_PJRT_PLUGIN
constexpr const char* PLUGIN = NES_PJRT_PLUGIN;
#else
constexpr const char* PLUGIN = "libtpu.so";
#endif

/// CompileOptionsProto{executable_build_options{num_replicas: 1, num_partitions: 1}, compile_portable_executable: true}, serialized
/// (xla/pjrt/proto/compile_options.proto): one replica, one partition, and executable on any device of the client.
constexpr char COMPILE_OPTIONS[] = {0x1a, 0x04, 0x20, 0x01, 0x28, 0x01, 0x20, 0x01};

PJRT_Buffer_Type bufferType(const TensorElementType type)
{
    switch (type)
    {
        case TensorElementType::F32:
            return PJRT_Buffer_Type_F32;
        case TensorElementType::F64:
            return PJRT_Buffer_Type_F64;
        case TensorElementType::F16:
            return PJRT_Buffer_Type_F16;
        case TensorElementType::BF16:
            return PJRT_Buffer_Type_BF16;
        case TensorElementType::I8:
            return PJRT_Buffer_Type_S8;
        case TensorElementType::I16:
            return PJRT_Buffer_Type_S16;
        case TensorElementType::I32:
            return PJRT_Buffer_Type_S32;
        case TensorElementType::I64:
            return PJRT_Buffer_Type_S64;
        case TensorElementType::U8:
            return PJRT_Buffer_Type_U8;
        case TensorElementType::U16:
            return PJRT_Buffer_Type_U16;
        case TensorElementType::U32:
            return PJRT_Buffer_Type_U32;
        case TensorElementType::U64:
            return PJRT_Buffer_Type_U64;
        case TensorElementType::BOOLEAN:
            return PJRT_Buffer_Type_PRED;
    }
    std::unreachable();
}

/// The plugin and its client, one per process: a TPU accepts one client at a time. They stay alive until the process ends.
class Pjrt
{
public:
    static Pjrt& get()
    {
        static Pjrt pjrt;
        return pjrt;
    }

    const PJRT_Api& api() const { return *pjrtApi; }

    PJRT_Client* client() const { return pjrtClient; }

    const std::vector<PJRT_Device*>& devices() const { return pjrtDevices; }

    /// Throws for an error of a PJRT function, and destroys it.
    void check(PJRT_Error* error, const std::string_view what) const
    {
        if (error == nullptr)
        {
            return;
        }
        PJRT_Error_Message_Args message{};
        message.struct_size = PJRT_Error_Message_Args_STRUCT_SIZE;
        message.error = error;
        pjrtApi->PJRT_Error_Message(&message);
        std::string text(message.message, message.message_size);
        PJRT_Error_Destroy_Args destroy{};
        destroy.struct_size = PJRT_Error_Destroy_Args_STRUCT_SIZE;
        destroy.error = error;
        pjrtApi->PJRT_Error_Destroy(&destroy);
        throw InferenceRuntimeFailure("PJRT {} failed: {}", what, text);
    }

    void destroy(PJRT_Event* event) const
    {
        if (event != nullptr)
        {
            PJRT_Event_Destroy_Args args{};
            args.struct_size = PJRT_Event_Destroy_Args_STRUCT_SIZE;
            args.event = event;
            check(pjrtApi->PJRT_Event_Destroy(&args), "PJRT_Event_Destroy");
        }
    }

    void destroy(PJRT_Buffer* buffer) const
    {
        if (buffer != nullptr)
        {
            PJRT_Buffer_Destroy_Args args{};
            args.struct_size = PJRT_Buffer_Destroy_Args_STRUCT_SIZE;
            args.buffer = buffer;
            check(pjrtApi->PJRT_Buffer_Destroy(&args), "PJRT_Buffer_Destroy");
        }
    }

    void await(PJRT_Event* event) const
    {
        if (event != nullptr)
        {
            PJRT_Event_Await_Args args{};
            args.struct_size = PJRT_Event_Await_Args_STRUCT_SIZE;
            args.event = event;
            check(pjrtApi->PJRT_Event_Await(&args), "PJRT_Event_Await");
        }
    }

    Pjrt(const Pjrt&) = delete;
    Pjrt& operator=(const Pjrt&) = delete;
    Pjrt(Pjrt&&) = delete;
    Pjrt& operator=(Pjrt&&) = delete;
    ~Pjrt() = default;

private:
    Pjrt()
    {
        void* plugin = dlopen(PLUGIN, RTLD_NOW | RTLD_LOCAL);
        if (plugin == nullptr && std::string_view(PLUGIN) != "libtpu.so")
        {
            NES_WARNING("Cannot load the PJRT plugin {}: {}. Trying libtpu.so from the library path.", PLUGIN, dlerror()); /// NOLINT
            plugin = dlopen("libtpu.so", RTLD_NOW | RTLD_LOCAL);
        }
        if (plugin == nullptr)
        {
            throw CannotLoadModel("Cannot load the PJRT plugin: {}", dlerror()); /// NOLINT(concurrency-mt-unsafe)
        }
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) dlsym returns an untyped address
        auto* const getApi = reinterpret_cast<const PJRT_Api* (*)()>(dlsym(plugin, "GetPjrtApi"));
        if (getApi == nullptr || (pjrtApi = getApi()) == nullptr)
        {
            throw CannotLoadModel("The PJRT plugin {} has no GetPjrtApi", PLUGIN);
        }
        if (pjrtApi->pjrt_api_version.major_version != PJRT_API_MAJOR)
        {
            throw CannotLoadModel(
                "The PJRT plugin {} has the API version {}.{}, NES needs {}.x",
                PLUGIN,
                pjrtApi->pjrt_api_version.major_version,
                pjrtApi->pjrt_api_version.minor_version,
                PJRT_API_MAJOR);
        }
        if (pjrtApi->struct_size < PJRT_Api_STRUCT_SIZE)
        {
            NES_INFO(
                "The PJRT plugin {} has the API version {}.{}, older than the header of NES ({}.{})",
                PLUGIN,
                pjrtApi->pjrt_api_version.major_version,
                pjrtApi->pjrt_api_version.minor_version,
                PJRT_API_MAJOR,
                PJRT_API_MINOR);
        }
        PJRT_Plugin_Initialize_Args initialize{};
        initialize.struct_size = PJRT_Plugin_Initialize_Args_STRUCT_SIZE;
        check(pjrtApi->PJRT_Plugin_Initialize(&initialize), "PJRT_Plugin_Initialize");

        PJRT_Client_Create_Args create{};
        create.struct_size = PJRT_Client_Create_Args_STRUCT_SIZE;
        check(pjrtApi->PJRT_Client_Create(&create), "PJRT_Client_Create");
        pjrtClient = create.client;

        PJRT_Client_AddressableDevices_Args devices{};
        devices.struct_size = PJRT_Client_AddressableDevices_Args_STRUCT_SIZE;
        devices.client = pjrtClient;
        check(pjrtApi->PJRT_Client_AddressableDevices(&devices), "PJRT_Client_AddressableDevices");
        pjrtDevices.assign(devices.addressable_devices, devices.addressable_devices + devices.num_addressable_devices);
        if (pjrtDevices.empty())
        {
            throw CannotLoadModel("The PJRT plugin {} has no devices", PLUGIN);
        }
        NES_INFO(
            "PJRT plugin {}: API version {}.{}, {} devices",
            PLUGIN,
            pjrtApi->pjrt_api_version.major_version,
            pjrtApi->pjrt_api_version.minor_version,
            pjrtDevices.size());
    }

    const PJRT_Api* pjrtApi = nullptr;
    PJRT_Client* pjrtClient = nullptr;
    std::vector<PJRT_Device*> pjrtDevices;
};

size_t byteSize(const TensorSpec& tensor)
{
    return elementSize(tensor.type) * tensor.elementCount();
}

/// See the file comment.
class PjrtAsyncInference final : public AsyncInference
{
public:
    PjrtAsyncInference(
        const std::filesystem::path& model, std::vector<TensorSpec> inputs, std::vector<TensorSpec> outputs, const size_t calls)
        : pjrt(Pjrt::get()), inputs(std::move(inputs)), outputs(std::move(outputs))
    {
        std::string code = readStableHloModule(model);
        PJRT_Program program{};
        program.struct_size = PJRT_Program_STRUCT_SIZE;
        program.code = code.data();
        program.code_size = code.size();
        constexpr std::string_view Format = "mlir";
        program.format = Format.data();
        program.format_size = Format.size();
        PJRT_Client_Compile_Args compile{};
        compile.struct_size = PJRT_Client_Compile_Args_STRUCT_SIZE;
        compile.client = pjrt.client();
        compile.program = &program;
        compile.compile_options = COMPILE_OPTIONS;
        compile.compile_options_size = sizeof(COMPILE_OPTIONS);
        pjrt.check(pjrt.api().PJRT_Client_Compile(&compile), "PJRT_Client_Compile");
        executable = compile.executable;

        slots.resize(std::max<size_t>(calls, 1));
        for (size_t index = 0; index < slots.size(); ++index)
        {
            auto& slot = slots[index];
            slot.device = pjrt.devices()[index % pjrt.devices().size()];
            slot.inputs.resize(this->inputs.size(), nullptr);
            slot.inputsCopied.resize(this->inputs.size(), nullptr);
            slot.outputs.resize(this->outputs.size(), nullptr);
            slot.outputsCopied.resize(this->outputs.size(), nullptr);
            for (const auto& output : this->outputs)
            {
                slot.hostOutputs.emplace_back(byteSize(output));
            }
        }
        NES_INFO("PJRT executable {}: {} call slots on {} devices", model.filename(), slots.size(), pjrt.devices().size());
    }

    PjrtAsyncInference(const PjrtAsyncInference&) = delete;
    PjrtAsyncInference& operator=(const PjrtAsyncInference&) = delete;
    PjrtAsyncInference(PjrtAsyncInference&&) = delete;
    PjrtAsyncInference& operator=(PjrtAsyncInference&&) = delete;

    ~PjrtAsyncInference() override
    {
        try
        {
            for (size_t index = 0; index < slots.size(); ++index)
            {
                if (slots[index].busy)
                {
                    for (auto* event : slots[index].outputsCopied)
                    {
                        pjrt.await(event);
                    }
                    finish(index);
                }
            }
            PJRT_LoadedExecutable_Destroy_Args destroy{};
            destroy.struct_size = PJRT_LoadedExecutable_Destroy_Args_STRUCT_SIZE;
            destroy.executable = executable;
            pjrt.check(pjrt.api().PJRT_LoadedExecutable_Destroy(&destroy), "PJRT_LoadedExecutable_Destroy");
        }
        catch (...)
        {
            tryLogCurrentException();
        }
    }

    std::optional<size_t> trySubmit(const std::span<const std::span<const std::byte>> data) override
    {
        PRECONDITION(data.size() == inputs.size(), "A call needs {} inputs, not {}", inputs.size(), data.size());
        const auto free = std::ranges::find_if(slots, [](const Slot& slot) { return !slot.busy; });
        if (free == slots.end())
        {
            return std::nullopt;
        }
        const auto id = static_cast<size_t>(std::ranges::distance(slots.begin(), free));
        auto& slot = *free;
        for (size_t index = 0; index < inputs.size(); ++index)
        {
            const auto& input = inputs[index];
            if (data[index].size() != byteSize(input))
            {
                throw InferenceRuntimeFailure(
                    "Input {} of the model has {} bytes, not {}: {}", index, data[index].size(), byteSize(input), input.toString());
            }
            PJRT_Client_BufferFromHostBuffer_Args copy{};
            copy.struct_size = PJRT_Client_BufferFromHostBuffer_Args_STRUCT_SIZE;
            copy.client = pjrt.client();
            copy.data = data[index].data();
            copy.type = bufferType(input.type);
            copy.dims = input.shape.data();
            copy.num_dims = input.shape.size();
            /// The caller keeps the data until the call is ready, so PJRT copies it asynchronously.
            copy.host_buffer_semantics = PJRT_HostBufferSemantics_kImmutableUntilTransferCompletes;
            copy.device = slot.device;
            pjrt.check(pjrt.api().PJRT_Client_BufferFromHostBuffer(&copy), "PJRT_Client_BufferFromHostBuffer");
            slot.inputs[index] = copy.buffer;
            slot.inputsCopied[index] = copy.done_with_host_buffer;
        }

        PJRT_ExecuteOptions options{};
        options.struct_size = PJRT_ExecuteOptions_STRUCT_SIZE;
        PJRT_Buffer* const* argumentList = slot.inputs.data();
        PJRT_Buffer** outputList = slot.outputs.data();
        PJRT_Execute_Args execute{};
        execute.struct_size = PJRT_LoadedExecutable_Execute_Args_STRUCT_SIZE;
        execute.executable = executable;
        execute.options = &options;
        execute.argument_lists = &argumentList;
        execute.num_devices = 1;
        execute.num_args = inputs.size();
        execute.output_lists = &outputList;
        execute.device_complete_events = &slot.executed;
        execute.execute_device = slot.device;
        pjrt.check(pjrt.api().PJRT_LoadedExecutable_Execute(&execute), "PJRT_LoadedExecutable_Execute");

        for (size_t index = 0; index < outputs.size(); ++index)
        {
            /// The default is the device layout, which a TPU chooses itself (for f32[1,3600,4] the axis of 3600 is the minor one).
            /// NES reads row-major, so the copy asks for it: the last dimension is the minor one, without tiles.
            std::vector<int64_t> minorToMajor(outputs[index].shape.size());
            for (size_t dim = 0; dim < minorToMajor.size(); ++dim)
            {
                minorToMajor[dim] = static_cast<int64_t>(minorToMajor.size() - 1 - dim);
            }
            PJRT_Buffer_MemoryLayout hostLayout{};
            hostLayout.struct_size = PJRT_Buffer_MemoryLayout_STRUCT_SIZE;
            hostLayout.type = PJRT_Buffer_MemoryLayout_Type_Tiled;
            hostLayout.tiled.struct_size = PJRT_Buffer_MemoryLayout_Tiled_STRUCT_SIZE;
            hostLayout.tiled.minor_to_major = minorToMajor.data();
            hostLayout.tiled.minor_to_major_size = minorToMajor.size();
            PJRT_Buffer_ToHostBuffer_Args copy{};
            copy.struct_size = PJRT_Buffer_ToHostBuffer_Args_STRUCT_SIZE;
            copy.host_layout = &hostLayout;
            copy.src = slot.outputs[index];
            copy.dst = slot.hostOutputs[index].data();
            copy.dst_size = slot.hostOutputs[index].size();
            pjrt.check(pjrt.api().PJRT_Buffer_ToHostBuffer(&copy), "PJRT_Buffer_ToHostBuffer");
            slot.outputsCopied[index] = copy.event;
        }
        slot.busy = true;
        return id;
    }

    bool ready(const size_t call) override
    {
        auto& slot = slots.at(call);
        for (auto* event : slot.outputsCopied)
        {
            PJRT_Event_IsReady_Args isReady{};
            isReady.struct_size = PJRT_Event_IsReady_Args_STRUCT_SIZE;
            isReady.event = event;
            pjrt.check(pjrt.api().PJRT_Event_IsReady(&isReady), "PJRT_Event_IsReady");
            if (!isReady.is_ready)
            {
                return false;
            }
        }
        for (auto* event : slot.outputsCopied)
        {
            PJRT_Event_Error_Args error{};
            error.struct_size = PJRT_Event_Error_Args_STRUCT_SIZE;
            error.event = event;
            pjrt.check(pjrt.api().PJRT_Event_Error(&error), "execution of the model");
        }
        return true;
    }

    std::span<const std::byte> output(const size_t call, const size_t index) override { return slots.at(call).hostOutputs.at(index); }

    void finish(const size_t call) override
    {
        auto& slot = slots.at(call);
        for (auto*& event : slot.inputsCopied)
        {
            pjrt.destroy(std::exchange(event, nullptr));
        }
        for (auto*& event : slot.outputsCopied)
        {
            pjrt.destroy(std::exchange(event, nullptr));
        }
        pjrt.destroy(std::exchange(slot.executed, nullptr));
        for (auto*& buffer : slot.inputs)
        {
            pjrt.destroy(std::exchange(buffer, nullptr));
        }
        for (auto*& buffer : slot.outputs)
        {
            pjrt.destroy(std::exchange(buffer, nullptr));
        }
        slot.busy = false;
    }

private:
    using PJRT_Execute_Args = PJRT_LoadedExecutable_Execute_Args;

    struct Slot
    {
        PJRT_Device* device = nullptr;
        bool busy = false;
        std::vector<PJRT_Buffer*> inputs;
        /// When PJRT no longer reads the host data of an input.
        std::vector<PJRT_Event*> inputsCopied;
        std::vector<PJRT_Buffer*> outputs;
        PJRT_Event* executed = nullptr;
        std::vector<std::vector<std::byte>> hostOutputs;
        std::vector<PJRT_Event*> outputsCopied;
    };

    const Pjrt& pjrt;
    std::vector<TensorSpec> inputs;
    std::vector<TensorSpec> outputs;
    PJRT_LoadedExecutable* executable = nullptr;
    std::vector<Slot> slots;
};
}

std::unique_ptr<AsyncInference> AsyncInference::createPjrt(
    const std::filesystem::path& model, const std::vector<TensorSpec>& inputs, const std::vector<TensorSpec>& outputs, const size_t calls)
{
    return std::make_unique<PjrtAsyncInference>(model, inputs, outputs, calls);
}

}
