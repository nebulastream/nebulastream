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

#include <Model.hpp>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <functional>
#include <limits>
#include <numeric>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <openssl/evp.h>

#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/Reflection.hpp>
#include <Util/Strings.hpp>
#include <ErrorHandling.hpp>
#include <Inference.hpp>
#include <ModelAccess.hpp>
#include <StableHlo.hpp>

namespace NES
{

namespace detail
{
struct ReflectedTensorSpec
{
    std::string name;
    std::string type;
    std::vector<int64_t> shape;
};

struct ReflectedImportedModel
{
    std::optional<std::string> modelGraph;
    std::optional<std::string> modelWeights;
    std::optional<std::string> functionName;
    std::optional<std::vector<ReflectedTensorSpec>> inputs;
    std::optional<std::vector<ReflectedTensorSpec>> outputs;
};

struct
    ReflectedRegisteredModel /// NOLINT(bugprone-exception-escape) defaulted special members on a struct holding optionals of vector-backed types trip the check; no real escape
{
    std::optional<std::string> name;
    std::optional<std::string> path;
    std::optional<Reflected> imported;
    std::optional<Schema<UnqualifiedUnboundField, Ordered>> inputs;
    std::optional<Schema<UnqualifiedUnboundField, Ordered>> outputs;
    std::optional<std::string> device;
    std::optional<uint64_t> concurrentCalls;
    std::optional<std::string> precision;
    std::optional<std::string> shapes;
};
}

namespace
{

std::string bytesToBase64(std::span<const std::byte> data)
{
    if (data.empty())
    {
        return {};
    }
    constexpr auto maxEncodableInputSize = static_cast<size_t>(std::numeric_limits<int>::max() / 4) * 3;
    if (data.size() > maxEncodableInputSize)
    {
        throw CannotSerialize("Model payload is too large for OpenSSL base64 encoding");
    }

    std::string encoded(((data.size() + 2) / 3) * 4, '\0');
    const auto encodedLen = EVP_EncodeBlock(
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) OpenSSL EVP API requires unsigned char*
        reinterpret_cast<unsigned char*>(encoded.data()),
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) OpenSSL EVP API requires unsigned char*
        reinterpret_cast<const unsigned char*>(data.data()),
        static_cast<int>(data.size()));
    encoded.resize(static_cast<size_t>(encodedLen));
    return encoded;
}

detail::RefCountedByteBuffer base64ToBytes(std::string_view data)
{
    if (data.empty())
    {
        return {};
    }
    if (data.size() % 4 != 0)
    {
        throw CannotDeserialize("Invalid base64 model payload length");
    }
    if (data.size() > static_cast<size_t>(std::numeric_limits<int>::max()))
    {
        throw CannotDeserialize("Base64 model payload is too large for OpenSSL decoding");
    }

    const auto thirdIsPadding = data[data.size() - 2] == '=';
    const auto fourthIsPadding = data[data.size() - 1] == '=';
    if (thirdIsPadding && !fourthIsPadding)
    {
        throw CannotDeserialize("Invalid base64 model payload padding");
    }

    std::vector<std::byte> decoded((data.size() / 4) * 3);
    const auto decodedLen = EVP_DecodeBlock(
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) OpenSSL EVP API requires unsigned char*
        reinterpret_cast<unsigned char*>(decoded.data()),
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) OpenSSL EVP API requires unsigned char*
        reinterpret_cast<const unsigned char*>(data.data()),
        static_cast<int>(data.size()));
    if (decodedLen < 0)
    {
        throw CannotDeserialize("Invalid base64 model payload character");
    }

    const auto padding = static_cast<size_t>(thirdIsPadding) + static_cast<size_t>(fourthIsPadding);
    decoded.resize(static_cast<size_t>(decodedLen) - padding);
    return detail::RefCountedByteBuffer::fromBytes(decoded);
}

}

namespace
{
constexpr std::array AllElementTypes{
    TensorElementType::F32,
    TensorElementType::F64,
    TensorElementType::F16,
    TensorElementType::BF16,
    TensorElementType::I8,
    TensorElementType::I16,
    TensorElementType::I32,
    TensorElementType::I64,
    TensorElementType::U8,
    TensorElementType::U16,
    TensorElementType::U32,
    TensorElementType::U64,
    TensorElementType::BOOLEAN};

std::vector<detail::ReflectedTensorSpec> reflectTensors(const std::vector<TensorSpec>& tensors)
{
    return tensors
        | std::views::transform(
               [](const TensorSpec& tensor)
               {
                   return detail::ReflectedTensorSpec{
                       .name = tensor.name, .type = std::string{elementTypeName(tensor.type)}, .shape = tensor.shape};
               })
        | std::ranges::to<std::vector>();
}

std::vector<TensorSpec> unreflectTensors(const std::vector<detail::ReflectedTensorSpec>& tensors)
{
    std::vector<TensorSpec> result;
    for (const auto& tensor : tensors)
    {
        const auto* type
            = std::ranges::find_if(AllElementTypes, [&](TensorElementType candidate) { return elementTypeName(candidate) == tensor.type; });
        if (type == AllElementTypes.end())
        {
            throw CannotDeserialize("Unknown model tensor element type '{}'", tensor.type);
        }
        result.push_back(TensorSpec{.name = tensor.name, .type = *type, .shape = tensor.shape});
    }
    return result;
}
}

size_t elementSize(const TensorElementType type)
{
    switch (type)
    {
        case TensorElementType::F64:
        case TensorElementType::I64:
        case TensorElementType::U64:
            return 8;
        case TensorElementType::F32:
        case TensorElementType::I32:
        case TensorElementType::U32:
            return 4;
        case TensorElementType::F16:
        case TensorElementType::BF16:
        case TensorElementType::I16:
        case TensorElementType::U16:
            return 2;
        case TensorElementType::I8:
        case TensorElementType::U8:
        case TensorElementType::BOOLEAN:
            return 1;
    }
    std::unreachable();
}

std::string_view elementTypeName(const TensorElementType type)
{
    switch (type)
    {
        case TensorElementType::F32:
            return "f32";
        case TensorElementType::F64:
            return "f64";
        case TensorElementType::F16:
            return "f16";
        case TensorElementType::BF16:
            return "bf16";
        case TensorElementType::I8:
            return "i8";
        case TensorElementType::I16:
            return "i16";
        case TensorElementType::I32:
            return "i32";
        case TensorElementType::I64:
            return "i64";
        case TensorElementType::U8:
            return "u8";
        case TensorElementType::U16:
            return "u16";
        case TensorElementType::U32:
            return "u32";
        case TensorElementType::U64:
            return "u64";
        case TensorElementType::BOOLEAN:
            return "boolean";
    }
    std::unreachable();
}

std::string TensorSpec::toString() const
{
    const auto dims
        = shape | std::views::transform([](int64_t dim) { return dim == DynamicDimension ? std::string{"?"} : std::to_string(dim); });
    return fmt::format("{} {}[{}]", name, elementTypeName(type), fmt::join(dims, ", "));
}

Reflected Reflector<ImportedModel>::operator()(const ImportedModel& model, const ReflectionContext& context) const
{
    return context.reflect(
        detail::ReflectedImportedModel{
            .modelGraph = std::make_optional(bytesToBase64(model.getBackendModel().modelGraphView())),
            .modelWeights = std::make_optional(bytesToBase64(model.getBackendModel().modelWeightsView())),
            .functionName = std::make_optional(model.getFunctionName()),
            .inputs = std::make_optional(reflectTensors(model.getInputs())),
            .outputs = std::make_optional(reflectTensors(model.getOutputs()))});
}

ImportedModel Unreflector<ImportedModel>::operator()(const Reflected& rfl, const ReflectionContext& context) const
{
    auto reflected = context.unreflect<detail::ReflectedImportedModel>(rfl);
    return ImportedModel{
        detail::OpenVinoModel{
            .modelGraph = base64ToBytes(reflected.modelGraph.value_or(std::string{})),
            .modelWeights = base64ToBytes(reflected.modelWeights.value_or(std::string{}))},
        reflected.functionName.value_or(std::string{}),
        unreflectTensors(reflected.inputs.value_or(std::vector<detail::ReflectedTensorSpec>{})),
        unreflectTensors(reflected.outputs.value_or(std::vector<detail::ReflectedTensorSpec>{}))};
}

Reflected Reflector<RegisteredModel>::operator()(const RegisteredModel& model, const ReflectionContext& context) const
{
    return context.reflect(
        detail::ReflectedRegisteredModel{
            .name = std::make_optional(model.getName()),
            .path = std::make_optional(model.getPath().string()),
            .imported = std::make_optional(Reflector<ImportedModel>{}(model.getImported(), context)),
            .inputs = std::make_optional(model.getSchema().inputs),
            .outputs = std::make_optional(model.getSchema().outputs),
            .device = std::make_optional(model.getExecution().device),
            .concurrentCalls = std::make_optional(model.getExecution().concurrentCalls),
            .precision = std::make_optional(model.getExecution().precision),
            .shapes = std::make_optional(model.getExecution().shapes)});
}

RegisteredModel Unreflector<RegisteredModel>::operator()(const Reflected& rfl, const ReflectionContext& context) const
{
    auto [name, path, imported, inputs, outputs, device, concurrentCalls, precision, shapes]
        = context.unreflect<detail::ReflectedRegisteredModel>(rfl);
    if (!name.has_value() || !path.has_value() || !imported.has_value() || !inputs.has_value() || !outputs.has_value())
    {
        throw CannotDeserialize("Failed to deserialize RegisteredModel");
    }
    /// Bypasses catalog validation: the coordinator already validated; the worker trusts the reflected form.
    /// Schema's user-declared destructor suppresses its implicit move ctor; std::move on the field initializers
    /// would just rebind to copy-from-const-ref. Pass by value.
    ModelSchema schema{.inputs = inputs.value(), .outputs = outputs.value()};
    return RegisteredModel{
        std::move(name).value(),
        std::filesystem::path(std::move(path).value()),
        context.unreflect<ImportedModel>(imported.value()),
        std::move(schema),
        ModelExecution{
            .device = device.value_or("CPU"),
            .concurrentCalls = concurrentCalls.value_or(ModelExecution::DEFAULT_CONCURRENT_CALLS),
            .precision = precision.value_or("FP32"),
            .shapes = shapes.value_or("")}};
}

namespace
{
/// A model on the GPU runs on TensorRT: from an engine file (.plan), or from an .onnx file, for whose dynamic inputs it needs a range.
void validateGpuModel(
    const std::string& name, const std::filesystem::path& path, const ModelSchema& schema, const ModelExecution& execution)
{
    const auto isVarSized = [](const auto& field) { return field.getDataType().type == DataType::Type::VARSIZED; };
    if (!std::ranges::all_of(schema.inputs, isVarSized) || !std::ranges::all_of(schema.outputs, isVarSized))
    {
        throw CannotLoadModel("Model '{}': on the GPU, all fields must be VARSIZED (one per tensor)", name);
    }
    if (path.extension() != ".onnx" && path.extension() != ".plan")
    {
        throw CannotLoadModel("Model '{}': a model on the GPU is an .onnx file or a TensorRT engine (.plan), not {}", name, path);
    }
    if (path.extension() == ".plan" && (execution.precision != ModelExecution{}.precision || !execution.shapes.empty()))
    {
        throw CannotLoadModel("Model '{}': PRECISION and SHAPES are fixed in a TensorRT engine (.plan)", name);
    }
}

void validateShapeRanges(const std::string& name, const std::vector<TensorSpec>& inputs, const std::string& shapes)
{
    const auto ranges = shapes.empty() ? std::vector<ShapeRange>{} : [&]
    {
        auto parsed = parseShapeRanges(shapes);
        if (!parsed)
        {
            throw CannotLoadModel("Model '{}' option SHAPES: {}", name, parsed.error());
        }
        return std::move(*parsed);
    }();
    for (const auto& range : ranges)
    {
        const auto input = std::ranges::find(inputs, range.tensor, &TensorSpec::name);
        if (input == inputs.end())
        {
            throw CannotLoadModel(
                "Model '{}' option SHAPES: no input '{}', the model has: {}",
                name,
                range.tensor,
                fmt::join(inputs | std::views::transform(&TensorSpec::toString), ", "));
        }
        const auto fits = [&](const std::vector<int64_t>& shape)
        {
            return std::ranges::equal(
                input->shape,
                shape,
                [](const int64_t extent, const int64_t given) { return extent == DynamicDimension || extent == given; });
        };
        if (!fits(range.smallest) || !fits(range.typical) || !fits(range.largest))
        {
            throw CannotLoadModel("Model '{}' option SHAPES: the shapes do not fit the input {}", name, input->toString());
        }
    }
    for (const auto& input : inputs)
    {
        if (!input.isStatic() && !std::ranges::contains(ranges, input.name, &ShapeRange::tensor))
        {
            throw CannotLoadModel(
                "Model '{}': on the GPU, the input {} needs a range, e.g. SET ('{}:smallest,typical,largest' AS SHAPES)",
                name,
                input.toString(),
                input.name);
        }
    }
}
}

namespace
{
/// A model on the TPU is a StableHLO module in the MLIR text format, which PJRT compiles on the worker. Its tensors follow from the
/// signature of @main. The fields are VARSIZED, one per tensor, in the order of the tensors.
std::pair<std::vector<TensorSpec>, std::vector<TensorSpec>>
tpuTensors(const std::string& name, const std::filesystem::path& path, const ModelSchema& schema)
{
    if (path.extension() != ".mlir")
    {
        throw CannotLoadModel("Model '{}': a model on the TPU is a StableHLO module in the MLIR text format (.mlir), not {}", name, path);
    }
    auto signature = parseStableHloSignature(readStableHloModule(path));
    if (!signature)
    {
        throw CannotLoadModel("Model '{}': {}", name, signature.error());
    }
    const auto check
        = [&](const Schema<UnqualifiedUnboundField, Ordered>& fields, const std::vector<TensorSpec>& tensors, std::string_view role)
    {
        if (!std::ranges::all_of(fields, [](const auto& field) { return field.getDataType().type == DataType::Type::VARSIZED; }))
        {
            throw CannotLoadModel("Model '{}': on the TPU, all fields must be VARSIZED (one per tensor)", name);
        }
        if (fields.size() != tensors.size())
        {
            throw CannotLoadModel(
                "Model '{}' {}: declared {} VARSIZED field(s), but @main has {} {} tensor(s): {}",
                name,
                role,
                fields.size(),
                tensors.size(),
                role,
                fmt::join(tensors | std::views::transform(&TensorSpec::toString), ", "));
        }
    };
    check(schema.inputs, signature->inputs, "input");
    check(schema.outputs, signature->outputs, "output");
    return {std::move(signature->inputs), std::move(signature->outputs)};
}
}

RegisteredModel RegisteredModel::createTpuModel(std::string name, std::filesystem::path path, ModelSchema schema, ModelExecution execution)
{
    auto [inputs, outputs] = tpuTensors(name, path, schema);
    return {
        std::move(name),
        std::move(path),
        detail::ModelAccess::makeImported({}, "main", std::move(inputs), std::move(outputs)),
        std::move(schema),
        std::move(execution)};
}

RegisteredModel RegisteredModel::create(std::string name, std::filesystem::path path, ModelSchema schema, ModelExecution execution)
{
    if (!std::filesystem::exists(path))
    {
        throw InvalidStatement("Model path does not exist: {}", path);
    }

    if (execution.onTpu())
    {
        return createTpuModel(std::move(name), std::move(path), std::move(schema), std::move(execution));
    }
    const bool onGpu = execution.onGpu();
    if (onGpu)
    {
        validateGpuModel(name, path, schema, execution);
    }
    if (path.extension() == ".plan")
    {
        if (!onGpu)
        {
            throw CannotLoadModel("Model '{}': a TensorRT engine (.plan) runs on the GPU only ('GPU' AS DEVICE)", name);
        }
        /// Only TensorRT on a GPU can read an engine. The worker checks it against the declared fields when the query starts.
        return {
            std::move(name), std::move(path), detail::ModelAccess::makeImported({}, {}, {}, {}), std::move(schema), std::move(execution)};
    }

    /// Coordinator-side: only import the model — signature is scraped during
    /// import. The compile step runs later on the worker, during lowering.
    auto imported = importModel(path);
    if (!imported)
    {
        throw CannotLoadModel("Failed to import model '{}': {}", name, imported.error().message);
    }

    /// The declared fields of a side map to the model's tensors in one of two ways, which the physical operator implements:
    /// - all VARSIZED: one field per tensor, in the order of the model's tensors; a field holds the raw bytes of its tensor in
    ///   the tensor's element type (and determines its one dynamic dimension, if it has one);
    /// - all FLOAT32: one field per element of the model's only tensor, which must be a static f32 tensor.
    /// Validating this here makes `model <-> modelSchema` compatibility an invariant downstream.
    const auto validateSide
        = [&](const Schema<UnqualifiedUnboundField, Ordered>& fields, const std::vector<TensorSpec>& tensors, std::string_view role)
    {
        const auto tensorList = fmt::format("{}", fmt::join(tensors | std::views::transform(&TensorSpec::toString), ", "));
        const auto varsized
            = std::ranges::count_if(fields, [](const auto& field) { return field.getDataType().type == DataType::Type::VARSIZED; });
        if (varsized > 0)
        {
            if (static_cast<size_t>(varsized) != fields.size())
            {
                throw CannotLoadModel("Model '{}' {}: the fields are either all VARSIZED (one per tensor) or all FLOAT32", name, role);
            }
            if (fields.size() != tensors.size())
            {
                throw CannotLoadModel(
                    "Model '{}' {}: declared {} VARSIZED field(s), but the model has {} {} tensor(s): {}",
                    name,
                    role,
                    fields.size(),
                    tensors.size(),
                    role,
                    tensorList);
            }
            return;
        }
        for (const auto& field : fields)
        {
            if (field.getDataType().type != DataType::Type::FLOAT32)
            {
                throw CannotLoadModel(
                    "Model '{}' {} field '{}': type must be FLOAT32 or VARSIZED", name, role, field.getFullyQualifiedName());
            }
        }
        if (tensors.size() != 1 || tensors.front().type != TensorElementType::F32 || !tensors.front().isStatic())
        {
            throw CannotLoadModel(
                "Model '{}' {}: FLOAT32 fields need exactly one static f32 {} tensor, the model has: {}; declare one VARSIZED field "
                "per tensor instead",
                name,
                role,
                role,
                tensorList);
        }
        if (fields.size() != tensors.front().elementCount())
        {
            throw CannotLoadModel(
                "Model '{}' {}: declared {} field(s) but tensor has {} element(s)",
                name,
                role,
                fields.size(),
                tensors.front().elementCount());
        }
    };
    validateSide(schema.inputs, imported->getInputs(), "input");
    validateSide(schema.outputs, imported->getOutputs(), "output");
    if (onGpu)
    {
        validateShapeRanges(name, imported->getInputs(), execution.shapes);
    }

    return {std::move(name), std::move(path), std::move(*imported), std::move(schema), std::move(execution)};
}

std::expected<std::vector<ShapeRange>, std::string> parseShapeRanges(const std::string_view text)
{
    const auto parseShape = [](const auto part) -> std::optional<std::vector<int64_t>>
    {
        std::vector<int64_t> shape;
        for (const auto extent : std::views::split(part, 'x'))
        {
            const auto value = from_chars<int64_t>(std::string_view(extent));
            if (!value || *value < 1)
            {
                return std::nullopt;
            }
            shape.push_back(*value);
        }
        return shape;
    };
    if (text.empty())
    {
        return std::unexpected("the text is empty");
    }
    std::vector<ShapeRange> ranges;
    for (const auto part : std::views::split(text, ';'))
    {
        const std::string_view entry(part);
        /// The name of a tensor can contain colons.
        const auto colon = entry.rfind(':');
        std::vector<std::vector<int64_t>> shapes;
        if (colon != std::string_view::npos && colon > 0)
        {
            for (const auto shape : std::views::split(entry.substr(colon + 1), ','))
            {
                if (auto parsed = parseShape(std::string_view(shape)))
                {
                    shapes.push_back(std::move(*parsed));
                }
            }
        }
        if (shapes.size() != 3 || std::ranges::count(entry.substr(colon + 1), ',') != 2)
        {
            return std::unexpected(fmt::format("'{}' is not 'tensor:smallest,typical,largest' with shapes such as 1x22x4", entry));
        }
        ShapeRange range{.tensor = std::string(entry.substr(0, colon)), .smallest = shapes[0], .typical = shapes[1], .largest = shapes[2]};
        if (range.smallest.size() != range.typical.size() || range.typical.size() != range.largest.size()
            || !std::ranges::equal(range.smallest, range.typical, std::less_equal{})
            || !std::ranges::equal(range.typical, range.largest, std::less_equal{}))
        {
            return std::unexpected(fmt::format("the shapes in '{}' do not grow from the smallest to the largest", entry));
        }
        if (std::ranges::contains(ranges, range.tensor, &ShapeRange::tensor))
        {
            return std::unexpected(fmt::format("tensor '{}' has two ranges", range.tensor));
        }
        ranges.push_back(std::move(range));
    }
    return ranges;
}

}
