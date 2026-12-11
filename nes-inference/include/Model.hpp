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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <functional>
#include <memory>
#include <numeric>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <DataTypes/UnboundField.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/Reflection.hpp>

namespace NES
{
namespace detail
{
struct ModelAccess;

/// Ref-counted byte buffer shared by all `Model<Tag>` instances. Copying a
/// `Model` is cheap — it's just a shared_ptr bump.
struct RefCountedByteBuffer
{
    /// NOLINTNEXTLINE(modernize-avoid-c-arrays) dynamic byte buffer requires array form
    std::shared_ptr<const std::byte[]> buffer;
    size_t size = 0;

    /// Allocate a new ref-counted byte buffer and copy `bytes` into it.
    static RefCountedByteBuffer fromBytes(std::span<const std::byte> bytes)
    {
        /// NOLINTNEXTLINE(modernize-avoid-c-arrays) dynamic byte buffer requires array form
        auto buf = std::make_shared<std::byte[]>(bytes.size());
        std::ranges::copy(bytes, buf.get());
        return {.buffer = std::move(buf), .size = bytes.size()};
    }

    friend bool operator==(const RefCountedByteBuffer& lhs, const RefCountedByteBuffer& rhs)
    {
        if (lhs.size != rhs.size)
        {
            return false;
        }
        if (lhs.size == 0)
        {
            return true;
        }
        if (!lhs.buffer || !rhs.buffer)
        {
            return lhs.buffer == rhs.buffer;
        }
        return std::ranges::equal(std::span{lhs.buffer.get(), lhs.size}, std::span{rhs.buffer.get(), rhs.size});
    }

    [[nodiscard]] std::span<const std::byte> view() const
    {
        if (!buffer)
        {
            return {};
        }
        return {buffer.get(), size};
    }
};

/// The complete OpenVINO representation of a model: the IR topology (XML) and the weights (BIN),
/// the pair `ov::Core::read_model` needs to reconstruct it. The type names the backend the payload
/// belongs to, so it cannot be fed to a backend that did not produce it.
struct OpenVinoModel
{
    RefCountedByteBuffer modelGraph; /// .xml
    RefCountedByteBuffer modelWeights; /// .bin

    [[nodiscard]] std::span<const std::byte> modelGraphView() const { return modelGraph.view(); }

    [[nodiscard]] std::span<const std::byte> modelWeightsView() const { return modelWeights.view(); }

    friend bool operator==(const OpenVinoModel&, const OpenVinoModel&) = default;
};

}

/// The element types of model tensors that inference supports. A VARSIZED field carries a tensor's raw bytes in this type.
enum class TensorElementType : uint8_t
{
    F32,
    F64,
    F16,
    BF16,
    I8,
    I16,
    I32,
    I64,
    U8,
    U16,
    U32,
    U64,
    BOOLEAN,
};

/// The size of one element in bytes.
[[nodiscard]] size_t elementSize(TensorElementType type);
/// The name of the type as OpenVINO writes it, e.g. "f32" or "i64".
[[nodiscard]] std::string_view elementTypeName(TensorElementType type);

/// A dimension whose extent is only known per inference call: it follows from the size of the tensor's data.
inline constexpr int64_t DynamicDimension = -1;

/// An input or output tensor of a model: its name in the model, element type and shape. A dynamic batch dimension is
/// already resolved to 1; another dynamic dimension is DynamicDimension (at most one per input, so that the size of the
/// data a call passes determines it).
struct TensorSpec
{
    std::string name;
    TensorElementType type{TensorElementType::F32};
    std::vector<int64_t> shape;

    [[nodiscard]] bool isStatic() const
    {
        return std::ranges::none_of(shape, [](int64_t dim) { return dim == DynamicDimension; });
    }

    /// The number of elements of a static tensor.
    [[nodiscard]] size_t elementCount() const
    {
        return std::accumulate(
            shape.begin(), shape.end(), size_t{1}, [](size_t acc, int64_t dim) { return acc * static_cast<size_t>(dim); });
    }

    [[nodiscard]] std::string toString() const;

    bool operator==(const TensorSpec&) const = default;
};

template <typename Tag>
class Model;

using ImportedModel = Model<struct Imported_>;
using CompiledModel = Model<struct Compiled_>;

/// A model at a particular lifecycle stage: imported after import, compiled after
/// compile. The payload is a backend-tagged `detail::OpenVinoModel` (IR graph + weights);
/// the signature (function name, shapes) scraped at import time flows unchanged through
/// compile.
template <typename Tag>
class Model
{
    detail::OpenVinoModel backendModel;
    std::string functionName;
    std::vector<TensorSpec> inputs;
    std::vector<TensorSpec> outputs;

    template <typename OtherTag>
    friend class Model;

    friend struct detail::ModelAccess;
    friend struct Reflector<Model<Imported_>>;
    friend struct Unreflector<Model<Imported_>>;

    Model(detail::OpenVinoModel model, std::string fnName, std::vector<TensorSpec> inputs, std::vector<TensorSpec> outputs)
        : backendModel(std::move(model)), functionName(std::move(fnName)), inputs(std::move(inputs)), outputs(std::move(outputs))
    {
    }

    /// Cross-tag conversion: carry the payload and signature from `other` unchanged — used
    /// when compiling turns one lifecycle stage into the next. OpenVINO compile is a
    /// passthrough, so the ref-counted payload is shared.
    template <typename OtherTag>
    explicit Model(Model<OtherTag> other)
        : backendModel(std::move(other.backendModel))
        , functionName(std::move(other.functionName))
        , inputs(std::move(other.inputs))
        , outputs(std::move(other.outputs))
    {
    }

public:
    Model() = delete;

    Model(const Model&) = default;

    Model(Model&&) noexcept = default;

    Model& operator=(const Model&) = default;

    Model& operator=(Model&&) noexcept = default;

    ~Model() = default;

    [[nodiscard]] const detail::OpenVinoModel& getBackendModel() const { return backendModel; }

    [[nodiscard]] size_t size() const { return backendModel.modelGraph.size; }

    [[nodiscard]] bool empty() const { return backendModel.modelGraph.size == 0; }

    [[nodiscard]] const std::string& getFunctionName() const { return functionName; }

    [[nodiscard]] const std::vector<TensorSpec>& getInputs() const { return inputs; }

    [[nodiscard]] const std::vector<TensorSpec>& getOutputs() const { return outputs; }

    /// The shape of the first input/output tensor (a model with FLOAT32 fields has exactly one static one).
    [[nodiscard]] std::vector<size_t> getInputShape() const { return staticShape(inputs.front()); }

    [[nodiscard]] std::vector<size_t> getOutputShape() const { return staticShape(outputs.front()); }

    /// The byte size of the first input/output tensor, if it is static.
    [[nodiscard]] size_t inputSize() const { return elementSize(inputs.front().type) * inputs.front().elementCount(); }

    [[nodiscard]] size_t outputSize() const { return elementSize(outputs.front().type) * outputs.front().elementCount(); }

    bool operator==(const Model&) const = default;

private:
    static std::vector<size_t> staticShape(const TensorSpec& tensor)
    {
        return tensor.shape | std::views::transform([](int64_t dim) { return static_cast<size_t>(dim); }) | std::ranges::to<std::vector>();
    }
};

template <>
struct Reflector<ImportedModel>
{
    Reflected operator()(const ImportedModel& model, const ReflectionContext& context) const;
};

template <>
struct Unreflector<ImportedModel>
{
    ImportedModel operator()(const Reflected& rfl, const ReflectionContext& context) const;
};

/// User-declared input and output field schemas of a model. Not a property of
/// the MLIR/bytecode — it's catalog-side metadata, declared alongside the model
/// in `CREATE MODEL` and passed through to the logical operator for schema
/// inference.
struct
    ModelSchema /// NOLINT(bugprone-exception-escape) defaulted special members on a struct holding Schema (vector) trip the check; no real escape
{
    /// Ordered because the runtime indexes inputs/outputs positionally by tensor slot.
    Schema<UnqualifiedUnboundField, Ordered> inputs;
    Schema<UnqualifiedUnboundField, Ordered> outputs;

    bool operator==(const ModelSchema&) const = default;
};

/// The smallest, the typical and the largest shape of a model input. TensorRT builds an engine for that range.
struct ShapeRange
{
    std::string tensor;
    std::vector<int64_t> smallest;
    std::vector<int64_t> typical;
    std::vector<int64_t> largest;

    bool operator==(const ShapeRange&) const = default;
};

/// Parses "tensor:smallest,typical,largest;...", with extents separated by x, e.g. "boxes:1x1x4,1x22x4,1x128x4". Returns an error message
/// for other texts, and if an extent does not grow from the smallest to the largest shape.
std::expected<std::vector<ShapeRange>, std::string> parseShapeRanges(std::string_view text);

/// Where a model runs (CREATE MODEL ... SET (... AS DEVICE, ...)). On the CPU, the model operator runs in its pipeline, on the worker
/// threads (OpenVINO). On the GPU or the TPU, the plan is cut at the operator into an `Inference` sink and source, and the source runs the
/// model with TensorRT (GPU) or PJRT (TPU, a StableHLO module).
struct ModelExecution
{
    static constexpr uint64_t DEFAULT_CONCURRENT_CALLS = 4;

    std::string device = "CPU";
    /// On the GPU or TPU: the most inferences on the device at the same time (call slots), spread over the devices.
    uint64_t concurrentCalls = DEFAULT_CONCURRENT_CALLS;
    /// For the TensorRT engine that NES builds from an .onnx file: "FP32", or "FP16", which is faster, but values can overflow or
    /// underflow.
    std::string precision = "FP32";
    /// For the same engine: the shapes of the inputs with a dynamic extent (see parseShapeRanges).
    std::string shapes{};

    [[nodiscard]] bool onGpu() const { return device == "GPU"; }

    [[nodiscard]] bool onTpu() const { return device == "TPU"; }

    /// The model runs in an `Inference` source, on a device of its own.
    [[nodiscard]] bool onAccelerator() const { return onGpu() || onTpu(); }

    bool operator==(const ModelExecution&) const = default;
};

/// A catalog entry: the user-given name and source path together with the
/// imported model and the validated schema.
///
/// Constructible only through the factory below, which imports and validates the
/// model, or through reflection, which trusts the checks the coordinator already
/// made. There is no public constructor, so neither path can be bypassed.
class RegisteredModel
{
    std::string name;
    std::filesystem::path path;
    ImportedModel imported;
    ModelSchema schema;
    ModelExecution execution;

    RegisteredModel(
        std::string name, std::filesystem::path path, ImportedModel importedModel, ModelSchema modelSchema, ModelExecution execution)
        : name(std::move(name))
        , path(std::move(path))
        , imported(std::move(importedModel))
        , schema(std::move(modelSchema))
        , execution(std::move(execution))
    {
    }

    friend struct Reflector<RegisteredModel>;
    friend struct Unreflector<RegisteredModel>;

public:
    static RegisteredModel create(std::string name, std::filesystem::path path, ModelSchema schema, ModelExecution execution = {});

private:
    static RegisteredModel createTpuModel(std::string name, std::filesystem::path path, ModelSchema schema, ModelExecution execution);

public:
    [[nodiscard]] const std::string& getName() const { return name; }

    [[nodiscard]] const std::filesystem::path& getPath() const { return path; }

    [[nodiscard]] const ImportedModel& getImported() const { return imported; }

    [[nodiscard]] const ModelSchema& getSchema() const { return schema; }

    [[nodiscard]] const ModelExecution& getExecution() const { return execution; }

    bool operator==(const RegisteredModel&) const = default;
};

template <>
struct Reflector<RegisteredModel>
{
    Reflected operator()(const RegisteredModel& model, const ReflectionContext& context) const;
};

template <>
struct Unreflector<RegisteredModel>
{
    RegisteredModel operator()(const Reflected& rfl, const ReflectionContext& context) const;
};
}
