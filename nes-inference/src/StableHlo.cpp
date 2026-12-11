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

#include <StableHlo.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <fstream>
#include <ios>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <Util/Strings.hpp>
#include <fmt/format.h>
#include <ErrorHandling.hpp>
#include <Model.hpp>

namespace NES
{

namespace
{
/// The text with the contents of string literals ("...") blanked out, so that brackets in attributes do not count.
std::string withoutStrings(const std::string_view text)
{
    std::string result(text);
    bool inString = false;
    for (size_t index = 0; index < result.size(); ++index)
    {
        if (inString)
        {
            if (result[index] == '\\')
            {
                result[index] = ' ';
                if (index + 1 < result.size())
                {
                    result[++index] = ' ';
                }
                continue;
            }
            if (result[index] == '"')
            {
                inString = false;
            }
            else
            {
                result[index] = ' ';
            }
        }
        else if (result[index] == '"')
        {
            inString = true;
        }
    }
    return result;
}

/// The position after the bracket that closes the one at `open`, counting (), [], {} and <> outside of string literals.
std::optional<size_t> closingBracket(const std::string_view text, const size_t open)
{
    int depth = 0;
    bool inString = false;
    for (size_t index = open; index < text.size(); ++index)
    {
        const char character = text[index];
        if (inString)
        {
            if (character == '\\')
            {
                ++index;
            }
            else if (character == '"')
            {
                inString = false;
            }
            continue;
        }
        switch (character)
        {
            case '"':
                inString = true;
                break;
            case '(':
            case '[':
            case '{':
            case '<':
                ++depth;
                break;
            case ')':
            case ']':
            case '}':
            case '>':
                /// The arrow -> of a function type is not a bracket.
                if (character == '>' && index > 0 && text[index - 1] == '-')
                {
                    break;
                }
                if (--depth == 0)
                {
                    return index + 1;
                }
                break;
            default:
                break;
        }
    }
    return std::nullopt;
}

std::optional<TensorElementType> elementTypeOf(const std::string_view name)
{
    static constexpr std::pair<std::string_view, TensorElementType> Types[]
        = {{"f32", TensorElementType::F32},
           {"f64", TensorElementType::F64},
           {"f16", TensorElementType::F16},
           {"bf16", TensorElementType::BF16},
           {"i1", TensorElementType::BOOLEAN},
           {"i8", TensorElementType::I8},
           {"i16", TensorElementType::I16},
           {"i32", TensorElementType::I32},
           {"i64", TensorElementType::I64},
           {"ui8", TensorElementType::U8},
           {"ui16", TensorElementType::U16},
           {"ui32", TensorElementType::U32},
           {"ui64", TensorElementType::U64}};
    for (const auto& [typeName, type] : Types)
    {
        if (typeName == name)
        {
            return type;
        }
    }
    return std::nullopt;
}

/// The tensor types "tensor<...>" in `text`, in their order, named `prefix` and their position.
std::expected<std::vector<TensorSpec>, std::string> tensorsIn(const std::string_view text, const std::string_view prefix)
{
    std::vector<TensorSpec> tensors;
    constexpr std::string_view Tensor = "tensor<";
    for (size_t position = text.find(Tensor); position != std::string_view::npos; position = text.find(Tensor, position))
    {
        const auto open = position + Tensor.size() - 1;
        const auto close = closingBracket(text, open);
        if (!close)
        {
            return std::unexpected(fmt::format("unclosed tensor type at '{}'", text.substr(position, 40)));
        }
        auto type = text.substr(open + 1, *close - open - 2);
        /// An encoding after a comma (tensor<4xf32, #encoding>) does not change the data.
        type = type.substr(0, type.find(','));
        std::vector<int64_t> shape;
        std::string_view elementType = type;
        for (const auto part : std::views::split(type, 'x'))
        {
            const std::string_view extent(part.begin(), part.end());
            if (extent.empty() || extent.data() + extent.size() == type.data() + type.size())
            {
                elementType = extent;
                break;
            }
            if (extent == "?")
            {
                return std::unexpected(fmt::format("tensor<{}> has a dynamic extent; the TPU needs static shapes", type));
            }
            const auto value = from_chars<int64_t>(extent);
            if (!value || *value < 0)
            {
                return std::unexpected(fmt::format("tensor<{}> has an invalid extent '{}'", type, extent));
            }
            shape.push_back(*value);
        }
        const auto element = elementTypeOf(elementType);
        if (!element)
        {
            return std::unexpected(fmt::format("tensor<{}> has the unsupported element type '{}'", type, elementType));
        }
        tensors.push_back(TensorSpec{.name = fmt::format("{}{}", prefix, tensors.size()), .type = *element, .shape = std::move(shape)});
        position = *close;
    }
    return tensors;
}
}

std::expected<StableHloSignature, std::string> parseStableHloSignature(const std::string_view text)
{
    /// Only the signature is read: the body can hold hundreds of MB of constants.
    const auto main = text.find("@main(");
    if (main == std::string::npos)
    {
        return std::unexpected("the module has no function @main");
    }
    const auto open = main + std::string_view("@main").size();
    const auto argumentsEnd = closingBracket(text, open);
    if (!argumentsEnd)
    {
        return std::unexpected("the arguments of @main are not closed");
    }
    auto inputs = tensorsIn(withoutStrings(text.substr(open, *argumentsEnd - open)), "arg");
    if (!inputs)
    {
        return std::unexpected(inputs.error());
    }
    auto rest = text.substr(*argumentsEnd);
    const auto arrow = rest.find("->");
    const auto body = rest.find('{');
    if (arrow == std::string_view::npos || (body != std::string_view::npos && body < arrow))
    {
        return std::unexpected("@main has no results");
    }
    rest = rest.substr(arrow + 2);
    rest.remove_prefix(std::min(rest.find_first_not_of(" \t\n"), rest.size()));
    std::string_view results;
    if (rest.starts_with('('))
    {
        const auto resultsEnd = closingBracket(rest, 0);
        if (!resultsEnd)
        {
            return std::unexpected("the results of @main are not closed");
        }
        results = rest.substr(0, *resultsEnd);
    }
    else
    {
        /// A single result: its type, up to its attributes or the body.
        const auto typeEnd = rest.starts_with("tensor<") ? closingBracket(rest, std::string_view("tensor").size()) : std::nullopt;
        if (!typeEnd)
        {
            return std::unexpected("the result of @main is not a tensor");
        }
        results = rest.substr(0, *typeEnd);
    }
    auto outputs = tensorsIn(withoutStrings(results), "result");
    if (!outputs)
    {
        return std::unexpected(outputs.error());
    }
    if (inputs->empty() || outputs->empty())
    {
        return std::unexpected("@main needs at least one tensor input and one tensor result");
    }
    return StableHloSignature{.inputs = std::move(*inputs), .outputs = std::move(*outputs)};
}

std::string readStableHloModule(const std::filesystem::path& path)
{
    std::ifstream file(path, std::ios::binary | std::ios::ate);
    if (!file)
    {
        throw CannotLoadModel("Cannot read the model {}", path);
    }
    std::string text(static_cast<size_t>(file.tellg()), '\0');
    file.seekg(0);
    if (!file.read(text.data(), static_cast<std::streamsize>(text.size())))
    {
        throw CannotLoadModel("Cannot read the model {}", path);
    }
    return text;
}

}
