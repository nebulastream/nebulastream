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
#include <cstddef>
#include <filesystem>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <openssl/evp.h>

#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/Reflection.hpp>
#include <ErrorHandling.hpp>
#include <Inference.hpp>
#include <ModelAccess.hpp>

namespace NES
{

namespace detail
{
struct ReflectedImportedModel
{
    /// Base64, in the catalog's form of a model.
    std::optional<std::string> modelGraph;
    std::optional<std::string> modelWeights;
    /// Position in the plan's ModelPayloads, in a plan's form of a model.
    std::optional<size_t> payload;
    std::optional<std::string> functionName;
    std::optional<std::vector<size_t>> inputShape;
    std::optional<std::vector<size_t>> outputShape;
};

struct
    ReflectedRegisteredModel /// NOLINT(bugprone-exception-escape) defaulted special members on a struct holding optionals of vector-backed types trip the check; no real escape
{
    std::optional<std::string> name;
    std::optional<std::string> path;
    std::optional<Reflected> imported;
    std::optional<Schema<UnqualifiedUnboundField, Ordered>> inputs;
    std::optional<Schema<UnqualifiedUnboundField, Ordered>> outputs;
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

    /// Decoded in place: EVP_DecodeBlock also writes the padding bytes, which the size excludes.
    /// NOLINTNEXTLINE(modernize-avoid-c-arrays) dynamic byte buffer requires array form
    auto decoded = std::make_shared<std::byte[]>((data.size() / 4) * 3);
    const auto decodedLen = EVP_DecodeBlock(
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) OpenSSL EVP API requires unsigned char*
        reinterpret_cast<unsigned char*>(decoded.get()),
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) OpenSSL EVP API requires unsigned char*
        reinterpret_cast<const unsigned char*>(data.data()),
        static_cast<int>(data.size()));
    if (decodedLen < 0)
    {
        throw CannotDeserialize("Invalid base64 model payload character");
    }

    const auto padding = static_cast<size_t>(thirdIsPadding) + static_cast<size_t>(fourthIsPadding);
    return detail::RefCountedByteBuffer{.buffer = std::move(decoded), .size = static_cast<size_t>(decodedLen) - padding, .reservation = nullptr};
}

}

size_t ModelPayloads::add(const detail::OpenVinoModel& model)
{
    const auto found = std::ranges::find_if(
        payloads,
        [&](const detail::OpenVinoModel& payload)
        {
            return payload.modelGraph.buffer == model.modelGraph.buffer && payload.modelWeights.buffer == model.modelWeights.buffer;
        });
    if (found != payloads.end())
    {
        return static_cast<size_t>(std::distance(payloads.begin(), found));
    }
    payloads.push_back(model);
    return payloads.size() - 1;
}

const detail::OpenVinoModel& ModelPayloads::at(const size_t position) const
{
    if (position >= payloads.size())
    {
        throw CannotDeserialize("Model payload {} not found, the plan carries {} model payloads", position, payloads.size());
    }
    return payloads[position];
}

Reflected Reflector<ImportedModel>::operator()(const ImportedModel& model, const ReflectionContext& context) const
{
    return context.reflect(
        detail::ReflectedImportedModel{
            .modelGraph = std::make_optional(bytesToBase64(model.getBackendModel().modelGraphView())),
            .modelWeights = std::make_optional(bytesToBase64(model.getBackendModel().modelWeightsView())),
            .payload = std::nullopt,
            .functionName = std::make_optional(model.getFunctionName()),
            .inputShape = std::make_optional(model.getInputShape()),
            .outputShape = std::make_optional(model.getOutputShape())});
}

ImportedModel Unreflector<ImportedModel>::operator()(const Reflected& rfl, const ReflectionContext& context) const
{
    auto reflected = context.unreflect<detail::ReflectedImportedModel>(rfl);
    if (reflected.payload.has_value())
    {
        throw CannotDeserialize("Reflected model refers to the payloads of a plan and can only be read as part of the plan");
    }
    return ImportedModel{
        detail::OpenVinoModel{
            .modelGraph = base64ToBytes(reflected.modelGraph.value_or(std::string{})),
            .modelWeights = base64ToBytes(reflected.modelWeights.value_or(std::string{}))},
        reflected.functionName.value_or(std::string{}),
        reflected.inputShape.value_or(std::vector<size_t>{}),
        reflected.outputShape.value_or(std::vector<size_t>{})};
}

Reflected Reflector<RegisteredModel>::operator()(const RegisteredModel& model, const ReflectionContext& context) const
{
    return context.reflect(
        detail::ReflectedRegisteredModel{
            .name = std::make_optional(model.getName()),
            .path = std::make_optional(model.getPath().string()),
            .imported = std::make_optional(context.reflect(model.getImported())),
            .inputs = std::make_optional(model.getSchema().inputs),
            .outputs = std::make_optional(model.getSchema().outputs)});
}

RegisteredModel Unreflector<RegisteredModel>::operator()(const Reflected& rfl, const ReflectionContext& context) const
{
    auto [name, path, imported, inputs, outputs] = context.unreflect<detail::ReflectedRegisteredModel>(rfl);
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
        std::move(schema)};
}

Reflector<ModelInPlan>::Reflector(ContextType payloads) : payloads(std::move(payloads))
{
}

Reflected Reflector<ModelInPlan>::operator()(const ModelInPlan& inPlan, const ReflectionContext& context) const
{
    const auto& model = inPlan.model;
    const auto& imported = model.getImported();
    return context.reflect(
        detail::ReflectedRegisteredModel{
            .name = std::make_optional(model.getName()),
            .path = std::make_optional(model.getPath().string()),
            .imported = std::make_optional(context.reflect(
                detail::ReflectedImportedModel{
                    .modelGraph = std::nullopt,
                    .modelWeights = std::nullopt,
                    .payload = std::make_optional(payloads->add(imported.getBackendModel())),
                    .functionName = std::make_optional(imported.getFunctionName()),
                    .inputShape = std::make_optional(imported.getInputShape()),
                    .outputShape = std::make_optional(imported.getOutputShape())})),
            .inputs = std::make_optional(model.getSchema().inputs),
            .outputs = std::make_optional(model.getSchema().outputs)});
}

Unreflector<ModelInPlan>::Unreflector(ContextType payloads) : payloads(std::move(payloads))
{
}

ModelInPlan Unreflector<ModelInPlan>::operator()(const Reflected& rfl, const ReflectionContext& context) const
{
    auto [name, path, imported, inputs, outputs] = context.unreflect<detail::ReflectedRegisteredModel>(rfl);
    if (!name.has_value() || !path.has_value() || !imported.has_value() || !inputs.has_value() || !outputs.has_value())
    {
        throw CannotDeserialize("Failed to deserialize RegisteredModel");
    }
    auto reflectedImported = context.unreflect<detail::ReflectedImportedModel>(imported.value());
    if (!reflectedImported.payload.has_value())
    {
        throw CannotDeserialize("Reflected model in a plan has no payload");
    }
    ModelSchema schema{.inputs = inputs.value(), .outputs = outputs.value()};
    return ModelInPlan{RegisteredModel{
        std::move(name).value(),
        std::filesystem::path(std::move(path).value()),
        detail::ModelAccess::makeImported(
            payloads->at(reflectedImported.payload.value()),
            reflectedImported.functionName.value_or(std::string{}),
            reflectedImported.inputShape.value_or(std::vector<size_t>{}),
            reflectedImported.outputShape.value_or(std::vector<size_t>{})),
        std::move(schema)}};
}

RegisteredModel RegisteredModel::create(std::string name, std::filesystem::path path, ModelSchema schema)
{
    if (!std::filesystem::exists(path))
    {
        throw InvalidStatement("Model path does not exist: {}", path);
    }

    /// Coordinator-side: only import the model — signature is scraped during
    /// import. The compile step runs later on the worker, during lowering.
    auto imported = importModel(path);
    if (!imported)
    {
        throw CannotLoadModel("Failed to import model '{}': {}", name, imported.error().message);
    }

    /// The runtime is f32-only and the physical operator writes/reads one f32
    /// slot per non-VARSIZED field. So declared fields must be FLOAT32, except
    /// for the bulk-byte VARSIZED escape hatch — a single field that mirrors
    /// the whole tensor verbatim. Validating this here makes
    /// `model ↔ modelSchema` compatibility an invariant downstream.
    const auto validateSide
        = [&](const Schema<UnqualifiedUnboundField, Ordered>& fields, const std::vector<size_t>& tensorShape, std::string_view role)
    {
        bool hasVarsized = false;
        for (const auto& field : fields)
        {
            const auto type = field.getDataType().type;
            if (type != DataType::Type::FLOAT32 && type != DataType::Type::VARSIZED)
            {
                throw CannotLoadModel(
                    "Model '{}' {} field '{}': type must be FLOAT32 or VARSIZED", name, role, field.getFullyQualifiedName());
            }
            if (type == DataType::Type::VARSIZED)
            {
                hasVarsized = true;
            }
        }
        if (hasVarsized && fields.size() != 1)
        {
            throw CannotLoadModel("Model '{}' {}: VARSIZED requires exactly one {} field but got {}", name, role, role, fields.size());
        }
        if (!hasVarsized)
        {
            const size_t elementCount = std::accumulate(tensorShape.begin(), tensorShape.end(), size_t{1}, std::multiplies<>());
            if (fields.size() != elementCount)
            {
                throw CannotLoadModel(
                    "Model '{}' {}: declared {} field(s) but tensor has {} element(s)", name, role, fields.size(), elementCount);
            }
        }
    };
    validateSide(schema.inputs, imported->getInputShape(), "input");
    validateSide(schema.outputs, imported->getOutputShape(), "output");

    return {std::move(name), std::move(path), std::move(*imported), std::move(schema)};
}

}
