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

#include <OpenVinoImporter.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <expected>
#include <filesystem>
#include <fstream>
#include <ios>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>
#include <unistd.h>

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <openssl/evp.h>
#include <openvino/core/node_output.hpp>
#include <openvino/core/partial_shape.hpp>
#include <openvino/core/type/element_type.hpp>
#include <scope_guard.hpp>

#include <Util/Logger/Logger.hpp>
#include <openvino/runtime/core.hpp>
#include <openvino/runtime/tensor.hpp>
#include <BackendTool.hpp>
#include <Inference.hpp>
#include <Model.hpp>
#include <ModelAccess.hpp>

namespace NES
{

namespace
{

std::filesystem::path makeTemporaryDirectory()
{
    static std::atomic_uint64_t counter = 0;
    const auto ticks = std::chrono::steady_clock::now().time_since_epoch().count();
    auto path = std::filesystem::temp_directory_path() / fmt::format("nes-openvino-import-{}-{}", ticks, counter.fetch_add(1));
    std::filesystem::create_directories(path);
    return path;
}

std::expected<std::vector<std::byte>, ImportError> readBinaryFile(const std::filesystem::path& filePath)
{
    std::ifstream file(filePath, std::ios::binary);
    if (!file.good())
    {
        return std::unexpected(ImportError{fmt::format("Could not open `{}`", filePath.string())});
    }

    file.seekg(0, std::ios::end);
    const auto size = static_cast<size_t>(file.tellg());
    file.seekg(0, std::ios::beg);

    std::vector<std::byte> bytes(size);
    if (size > 0)
    {
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) byte buffer file read
        file.read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(size));
    }
    return bytes;
}

/// The cache of converted models (the OpenVINO IR that ovc writes): NES_MODEL_IMPORT_CACHE names its directory, or "off"
/// disables it; the default is $XDG_CACHE_HOME/nes/openvino-import or ~/.cache/nes/openvino-import.
std::optional<std::filesystem::path> importCacheDirectory()
{
    /// NOLINTBEGIN(concurrency-mt-unsafe) read-only environment access
    if (const char* configured = std::getenv("NES_MODEL_IMPORT_CACHE"); configured != nullptr)
    {
        const std::string_view value{configured};
        if (value.empty() || value == "off" || value == "0")
        {
            return std::nullopt;
        }
        return std::filesystem::path{value};
    }
    if (const char* xdg = std::getenv("XDG_CACHE_HOME"); xdg != nullptr && *xdg != '\0')
    {
        return std::filesystem::path{xdg} / "nes" / "openvino-import";
    }
    if (const char* home = std::getenv("HOME"); home != nullptr && *home != '\0')
    {
        return std::filesystem::path{home} / ".cache" / "nes" / "openvino-import";
    }
    /// NOLINTEND(concurrency-mt-unsafe)
    return std::nullopt;
}

/// Feeds the bytes of a file into `context`; false if the file cannot be read.
bool hashFile(EVP_MD_CTX* context, const std::filesystem::path& path)
{
    std::ifstream file(path, std::ios::binary);
    if (!file.good())
    {
        return false;
    }
    std::vector<char> chunk(1 << 20);
    while (file)
    {
        file.read(chunk.data(), static_cast<std::streamsize>(chunk.size()));
        if (const auto read = file.gcount(); read > 0)
        {
            EVP_DigestUpdate(context, chunk.data(), static_cast<size_t>(read));
        }
    }
    return file.eof();
}

/// The cache key of a conversion: SHA-256 over the content of the model (a file, or every file of a directory with its relative
/// path, in sorted order), the converter (path and version) and its options. nullopt if the model cannot be read.
std::optional<std::string>
importCacheKey(const std::filesystem::path& modelPath, const detail::ToolDiscovery& converter, const std::vector<std::string>& options)
{
    const std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> context(EVP_MD_CTX_new(), &EVP_MD_CTX_free);
    if (!context || EVP_DigestInit_ex(context.get(), EVP_sha256(), nullptr) != 1)
    {
        return std::nullopt;
    }
    const auto update = [&](std::string_view text) { EVP_DigestUpdate(context.get(), text.data(), text.size()); };
    update(fmt::format("nes-openvino-import-1\n{}\n{}\n{}\n", converter.path.string(), format_as(converter), fmt::join(options, " ")));
    std::error_code error;
    if (std::filesystem::is_directory(modelPath, error))
    {
        std::vector<std::filesystem::path> files;
        for (const auto& entry : std::filesystem::recursive_directory_iterator(modelPath, error))
        {
            if (entry.is_regular_file(error))
            {
                files.push_back(entry.path());
            }
        }
        if (error)
        {
            return std::nullopt;
        }
        std::ranges::sort(files);
        for (const auto& file : files)
        {
            update(fmt::format("\n{}\n", std::filesystem::relative(file, modelPath, error).string()));
            if (!hashFile(context.get(), file))
            {
                return std::nullopt;
            }
        }
    }
    else if (!hashFile(context.get(), modelPath))
    {
        return std::nullopt;
    }
    std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
    unsigned int length = 0;
    if (EVP_DigestFinal_ex(context.get(), digest.data(), &length) != 1)
    {
        return std::nullopt;
    }
    std::string hex;
    for (unsigned int index = 0; index < length; ++index)
    {
        hex += fmt::format("{:02x}", digest.at(index));
    }
    return hex;
}

/// Stores a conversion in the cache: copies the IR into a directory of its own and renames it to the key, so that a concurrent
/// or interrupted store leaves no half entry. A failure only costs the next conversion.
void storeInImportCache(const std::filesystem::path& entry, const std::filesystem::path& xml, const std::filesystem::path& bin)
{
    std::error_code error;
    const auto staging = entry.parent_path() / fmt::format("{}.tmp-{}", entry.filename().string(), ::getpid());
    std::filesystem::create_directories(staging, error);
    if (!error)
    {
        std::filesystem::copy_file(xml, staging / "model.xml", std::filesystem::copy_options::overwrite_existing, error);
    }
    if (!error)
    {
        std::filesystem::copy_file(bin, staging / "model.bin", std::filesystem::copy_options::overwrite_existing, error);
    }
    if (!error)
    {
        std::filesystem::rename(staging, entry, error);
    }
    if (error)
    {
        NES_WARNING("Could not store the converted model in the import cache {}: {}", entry.string(), error.message());
        std::filesystem::remove_all(staging, error);
    }
}

std::string lowerExtension(const std::filesystem::path& path)
{
    auto extension = path.extension().string();
    std::ranges::transform(
        extension, extension.begin(), [](unsigned char character) { return static_cast<char>(std::tolower(character)); });
    return extension;
}

std::string outputStemFor(const std::filesystem::path& modelPath)
{
    auto stem = modelPath.stem().string();
    if (!stem.empty())
    {
        return stem;
    }
    return "model";
}

std::expected<TensorElementType, ImportError> elementTypeFrom(const ov::element::Type& type, std::string_view role, std::string_view name)
{
    static const std::vector<std::pair<ov::element::Type, TensorElementType>> Types{
        {ov::element::f32, TensorElementType::F32},
        {ov::element::f64, TensorElementType::F64},
        {ov::element::f16, TensorElementType::F16},
        {ov::element::bf16, TensorElementType::BF16},
        {ov::element::i8, TensorElementType::I8},
        {ov::element::i16, TensorElementType::I16},
        {ov::element::i32, TensorElementType::I32},
        {ov::element::i64, TensorElementType::I64},
        {ov::element::u8, TensorElementType::U8},
        {ov::element::u16, TensorElementType::U16},
        {ov::element::u32, TensorElementType::U32},
        {ov::element::u64, TensorElementType::U64},
        {ov::element::boolean, TensorElementType::BOOLEAN}};
    for (const auto& [ovType, elementType] : Types)
    {
        if (type == ovType)
        {
            return elementType;
        }
    }
    return std::unexpected(
        ImportError{fmt::format("OpenVINO model {} tensor '{}' has the unsupported element type {}", role, name, type.get_type_name())});
}

/// The TensorSpec of a model input or output. A dynamic leading (batch) dimension of a tensor of rank >= 2 becomes 1: inference
/// feeds the model one tuple at a time. Another dynamic dimension stays DynamicDimension; an input may have at most one, which
/// the size of the data of a call determines. A fixed batch above 1 at an input is rejected: the model would treat one
/// tuple's data as a whole batch.
template <typename NodeType>
std::expected<TensorSpec, ImportError> tensorSpecFrom(const ov::Output<NodeType>& tensor, const size_t index, const std::string_view role, const bool input)
{
    const auto name = tensor.get_names().empty() ? fmt::format("{}{}", role, index) : tensor.get_any_name();
    auto type = elementTypeFrom(tensor.get_element_type(), role, name);
    if (!type)
    {
        return std::unexpected(type.error());
    }
    const auto& partialShape = tensor.get_partial_shape();
    if (partialShape.rank().is_dynamic())
    {
        return std::unexpected(ImportError{fmt::format("OpenVINO model {} tensor '{}' rank is dynamic", role, name)});
    }
    std::vector<int64_t> shape;
    size_t dynamicDimensions = 0;
    for (size_t dim = 0; dim < partialShape.size(); ++dim)
    {
        const auto& dimension = partialShape[dim];
        const bool isDynamic = dimension.is_dynamic() || dimension.get_length() < 0;
        if (isDynamic && dim == 0 && partialShape.size() >= 2)
        {
            NES_DEBUG("OpenVINO model {} tensor '{}' has a dynamic batch dimension (shape {}); setting it to 1.", role, name, partialShape.to_string());
            shape.push_back(1);
        }
        else if (isDynamic)
        {
            shape.push_back(DynamicDimension);
            ++dynamicDimensions;
        }
        else
        {
            shape.push_back(dimension.get_length());
        }
    }
    if (shape.empty())
    {
        return std::unexpected(ImportError{fmt::format("OpenVINO model {} tensor '{}' shape is empty", role, name)});
    }
    if (input && dynamicDimensions > 1)
    {
        return std::unexpected(
            ImportError{fmt::format(
                "OpenVINO model input tensor '{}' has {} dynamic dimensions besides the batch (shape {}); at most one can follow "
                "from the size of a field",
                name,
                dynamicDimensions,
                partialShape.to_string())});
    }
    if (input && shape.size() >= 2 && shape.front() > 1)
    {
        return std::unexpected(
            ImportError{fmt::format(
                "OpenVINO model input tensor '{}' has a fixed batch dimension of {} (shape {}). Model inference evaluates one tuple at "
                "a time, so the leading dimension must be 1 or dynamic.",
                name,
                shape.front(),
                partialShape.to_string())});
    }
    return TensorSpec{.name = name, .type = *type, .shape = std::move(shape)};
}
}

OpenVinoImporter::OpenVinoImporter()
{
    discovery.name = "ovc";
    auto found = detail::discoverTool(discovery.name, /*checkVersion*/ true);
    if (!found.has_value())
    {
        NES_WARNING("{}: {}", discovery.name, found.error());
        return;
    }
    discovery = std::move(*found);
    if (!discovery.version.has_value())
    {
        return;
    }
    if (const auto& version = discovery.version.value(); version != expectedOpenVinoVersion)
    {
        NES_WARNING("{}: version mismatch (got {}, expected {})", discovery.name, format_as(version), format_as(expectedOpenVinoVersion));
        return;
    }
    NES_INFO("{}", detail::format_as(discovery));
}

bool OpenVinoImporter::isSupportedInput(const std::filesystem::path& modelPath)
{
    /// SavedModel inputs are directories, and only those may come without an extension.
    /// An extension-less path that is not a directory is far more likely to be a typo
    /// (`/data/iris` for `/data/iris.onnx`) and deserves the friendly error below rather
    /// than an opaque `ovc` conversion failure.
    if (modelPath.filename().empty() || modelPath.extension().empty())
    {
        std::error_code error;
        return std::filesystem::is_directory(modelPath, error);
    }

    const auto extension = lowerExtension(modelPath);
    return std::ranges::contains(SupportedExtensions, extension);
}

std::expected<ImportedModel, ImportError> OpenVinoImporter::importModel(const std::filesystem::path& modelPath) const
{
    if (!available())
    {
        return std::unexpected(ImportError{"ovc is not available"});
    }
    if (!isSupportedInput(modelPath))
    {
        return std::unexpected(
            ImportError{"OpenVINO loading supports .onnx, .pb, .pbtxt, .meta, .tflite, .pdmodel, or a SavedModel directory"});
    }

    const auto tempDir = makeTemporaryDirectory();
    SCOPE_EXIT
    {
        std::error_code error;
        std::filesystem::remove_all(tempDir, error);
        if (error)
        {
            NES_WARNING("Failed to remove temporary OpenVINO import directory {}: {}", tempDir.string(), error.message());
        }
    };

    /// A model converted before with the same content and converter comes from the import cache instead of ovc.
    const std::vector<std::string> conversionOptions{"--compress_to_fp16=False"};
    const auto cacheDirectory = importCacheDirectory();
    const auto cacheKey = cacheDirectory ? importCacheKey(modelPath, discovery, conversionOptions) : std::nullopt;
    const auto cacheEntry = cacheKey ? std::make_optional(*cacheDirectory / *cacheKey) : std::nullopt;

    auto outputXmlPath = tempDir / fmt::format("{}.xml", outputStemFor(modelPath));
    auto binPath = outputXmlPath;
    binPath.replace_extension(".bin");
    std::error_code cacheError;
    if (cacheEntry && std::filesystem::exists(*cacheEntry / "model.xml", cacheError)
        && std::filesystem::exists(*cacheEntry / "model.bin", cacheError))
    {
        NES_INFO("Model {} from the import cache {}", modelPath.string(), cacheEntry->string());
        outputXmlPath = *cacheEntry / "model.xml";
        binPath = *cacheEntry / "model.bin";
    }
    else
    {
        std::vector<std::string> args{modelPath.string()};
        args.insert(args.end(), conversionOptions.begin(), conversionOptions.end());
        args.insert(args.end(), {"--output_model", outputXmlPath.string()});
        auto result = detail::runTool(discovery.path, args, {});
        if (!result.errorMessage.empty())
        {
            NES_ERROR("ovc launch error: {}", result.errorMessage);
            return std::unexpected(ImportError{fmt::format("OpenVINO model conversion failed: {}", result.errorMessage)});
        }
        if (result.exitCode != 0)
        {
            NES_ERROR("ovc error:\n{} {}\n```\n{}```", discovery.path.string(), fmt::join(args, " "), result.stderrText);
            return std::unexpected(ImportError{"OpenVINO model conversion was not successful: Non Zero Exit Code."});
        }
        if (cacheEntry && std::filesystem::exists(outputXmlPath, cacheError) && std::filesystem::exists(binPath, cacheError))
        {
            std::filesystem::create_directories(*cacheDirectory, cacheError);
            storeInImportCache(*cacheEntry, outputXmlPath, binPath);
        }
    }
    if (!std::filesystem::exists(outputXmlPath) || !std::filesystem::exists(binPath))
    {
        return std::unexpected(
            ImportError{fmt::format("OpenVINO conversion did not produce both XML and BIN files under `{}`", tempDir.string())});
    }

    auto xmlBytes = readBinaryFile(outputXmlPath);
    if (!xmlBytes)
    {
        return std::unexpected(xmlBytes.error());
    }
    auto binBytes = readBinaryFile(binPath);
    if (!binBytes)
    {
        return std::unexpected(binBytes.error());
    }

    try
    {
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) byte-to-text for OpenVINO XML payload
        const std::string xmlContent(reinterpret_cast<const char*>(xmlBytes->data()), xmlBytes->size());
        std::vector<std::uint8_t> weights(binBytes->size());
        std::ranges::transform(*binBytes, weights.begin(), [](std::byte value) { return static_cast<std::uint8_t>(value); });

        const ov::Core core;
        ov::Tensor weightsTensor(ov::element::u8, {weights.size()});
        if (!weights.empty())
        {
            std::memcpy(weightsTensor.data<std::uint8_t>(), weights.data(), weights.size());
        }
        auto model = core.read_model(xmlContent, weightsTensor);
        std::vector<TensorSpec> inputs;
        for (size_t index = 0; index < model->inputs().size(); ++index)
        {
            auto spec = tensorSpecFrom(model->input(index), index, "input", true);
            if (!spec)
            {
                return std::unexpected(spec.error());
            }
            inputs.push_back(std::move(*spec));
        }
        std::vector<TensorSpec> outputs;
        for (size_t index = 0; index < model->outputs().size(); ++index)
        {
            auto spec = tensorSpecFrom(model->output(index), index, "output", false);
            if (!spec)
            {
                return std::unexpected(spec.error());
            }
            outputs.push_back(std::move(*spec));
        }
        if (inputs.empty() || outputs.empty())
        {
            return std::unexpected(ImportError{"OpenVINO model needs at least one input and one output"});
        }
        return detail::ModelAccess::makeImported(
            detail::OpenVinoModel{
                .modelGraph = detail::RefCountedByteBuffer::fromBytes(*xmlBytes),
                .modelWeights = detail::RefCountedByteBuffer::fromBytes(*binBytes)},
            {},
            std::move(inputs),
            std::move(outputs));
    }
    catch (const std::exception& exception)
    {
        return std::unexpected(ImportError{fmt::format("Failed to analyze OpenVINO model: {}", exception.what())});
    }
}

}
