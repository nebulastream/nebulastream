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
#include <cstdint>
#include <expected>
#include <functional>
#include <memory>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <variant>
#include <vector>
#include <AntlrSQLParser.h>
#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongType.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/LogicalSource.hpp>
#include <Sources/SourceCatalog.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Util/Logger/Formatter.hpp>
#include <fmt/base.h>
#include <ErrorHandling.hpp>
#include <UdfDescriptor.hpp>

namespace NES
{

using DistributedQueryId = NESStrongStringType<struct DistributedQueryId_, "invalid">; /// NOLINT(misc-include-cleaner)
using LogicalSourceName = Identifier;

enum class StatementOutputFormat : uint8_t
{
    JSON,
    TEXT
};

/// The source management statements are directly executed by the binder as we currently do not need to handle them differently between the frontends.
/// Should we require this in the future, we can change these structs to some intermediate representation with which the frontends have to go to the source catalog with.
struct CreateLogicalSourceStatement
{
    Identifier name;
    Schema<UnqualifiedUnboundField, Ordered> schema;
};

struct CreatePhysicalSourceStatement
{
    LogicalSourceName attachedTo;
    Identifier sourceType;
    std::optional<Host> host;
    std::unordered_map<Identifier, std::string> sourceConfig;
    std::unordered_map<Identifier, std::string> parserConfig;
    friend std::ostream& operator<<(std::ostream& os, const CreatePhysicalSourceStatement& obj);
};

struct CreateSinkStatement
{
    Identifier name;
    Identifier sinkType;
    Schema<UnqualifiedUnboundField, Ordered> schema;
    std::optional<Host> host;
    std::unordered_map<Identifier, std::string> sinkConfig;
    std::unordered_map<Identifier, std::string> formatConfig;
};

/// ShowLogicalSourcesStatement only contains a name not bound to a logical statement,
/// because searching for a name for which no logical source exists is not a syntax error but just returns an empty result
struct ShowLogicalSourcesStatement
{
    std::optional<Identifier> name;
    std::optional<StatementOutputFormat> format;
};

/// ShowPhysicalSourcesStatement, on the other hand, cannot reference a logical source by name that doesn't exist because it is directly
/// referencing a dms object
struct ShowPhysicalSourcesStatement
{
    std::optional<LogicalSourceName> logicalSource;
    std::optional<uint32_t> id;
    std::optional<StatementOutputFormat> format;
};

struct ShowSinksStatement
{
    std::optional<Identifier> name;
    std::optional<StatementOutputFormat> format;
};

struct DropLogicalSourceStatement
{
    LogicalSourceName source;
};

struct DropPhysicalSourceStatement
{
    SourceDescriptor descriptor;
};

struct DropSinkStatement
{
    Identifier name;
};

struct QueryStatement
{
    LogicalPlan plan;
    std::optional<DistributedQueryId> id;
};

enum class ExplainFormat : uint8_t
{
    Visual,
    Text,
    Verbose
};

enum class ExplainStage : uint8_t
{
    Logical,
    Optimized,
    Distributed
};

struct ExplainQueryStatement
{
    LogicalPlan plan;
    ExplainFormat explainFormat = ExplainFormat::Visual;
    std::unordered_set<ExplainStage> explainStages = {ExplainStage::Logical, ExplainStage::Optimized, ExplainStage::Distributed};
};

struct ShowQueriesStatement
{
    std::optional<DistributedQueryId> id;
    std::optional<StatementOutputFormat> format;
};

struct DropQueryStatement
{
    DistributedQueryId id;
};

struct CreateModelStatement
{
    std::string name;
    std::string path;
    Schema<UnqualifiedUnboundField, Ordered> inputs;
    Schema<UnqualifiedUnboundField, Ordered> outputs;
    /// SET ('CPU' | 'GPU' AS DEVICE, n AS THREADS): where the model runs, and on how many threads of its own (0: in the pipeline
    /// of its operator, on the worker threads). On the GPU: the number of its calls at the same time.
    std::string device = "CPU";
    uint64_t threads = 0;
    /// SET ('FP32' | 'FP16' AS PRECISION, 'tensor:smallest,typical,largest;...' AS SHAPES): for the TensorRT engine that NES builds from an
    /// .onnx file on the GPU, see ModelExecution.
    std::string precision = "FP32";
    std::string shapes{};
};

struct ShowModelsStatement
{
    std::optional<StatementOutputFormat> format;
};

struct ShowVersionStatement
{
    std::optional<StatementOutputFormat> format;
};

struct DropModelStatement
{
    std::string name;
};

struct CreateFunctionStatement
{
    std::string name;
    std::string path;
    std::string entrypoint;
    std::vector<DataType> argTypes;
    /// Positions of the VARSIZED or CHAR arguments declared with BYTES, which the function receives as bytes instead of str.
    std::vector<uint64_t> bytesArguments;
    /// UNDEFINED for a table-valued UDF, which has `returnColumns` instead.
    DataType returnType;
    /// The declared argument names, in order.
    std::vector<std::string> argNames;
    /// RETURNS TABLE (...): the columns of the records the UDF returns; empty for a scalar UDF.
    std::vector<UdfReturnColumn> returnColumns;
    UdfExecution execution = UdfExecution::InProcess;
    /// Set if the UDF is defined by AS $python$...$python$; `entrypoint` is empty then.
    std::optional<InlineUdfSource> source = std::nullopt;
    UdfLanguage language = UdfLanguage::Python;
    /// The compiler of an INLINE UDF: "Codon" (default) or "Numba" (COMPILER after EXECUTION INLINE).
    std::string compiler = "Codon";
    /// COMPILER CODON PYTHON_COMPAT: compile with CPython semantics where they cost time (Codon's Python numerics).
    bool pythonCompat = false;
    /// CREATE AGGREGATE FUNCTION: an aggregate UDF whose entry point is its `lower`.
    bool aggregate = false;
    /// SET ('dir:dir' AS IMPORT_PATHS, ... AS LIBRARY_PATHS, ... AS OVERLAY_PATHS)
    UdfModulePaths modulePaths{};
    /// SET ('PANDAS' AS CALLING_CONVENTION): called once per batch with a pandas.Series per argument.
    UdfCallingConvention callingConvention = UdfCallingConvention::Row;
};

struct ShowFunctionsStatement
{
    std::optional<StatementOutputFormat> format;
};

struct DropFunctionStatement
{
    std::string name;
};

struct WorkerStatusStatement
{
    std::vector<std::string> host;
};

struct CreateWorkerStatement
{
    std::string host;
    std::string dataAddress;
    std::optional<size_t> maxOperators;
    std::vector<std::string> downstream;
    std::unordered_map<std::string, std::string> config; /// Flat dot-separated config map (e.g., "worker.receiver_queue_size" -> "2")
};

struct DropWorkerStatement
{
    std::string host;
};

using Statement = std::variant<
    WorkerStatusStatement,
    CreateWorkerStatement,
    DropWorkerStatement,
    CreateLogicalSourceStatement,
    CreatePhysicalSourceStatement,
    CreateSinkStatement,
    CreateModelStatement,
    CreateFunctionStatement,
    ShowLogicalSourcesStatement,
    ShowPhysicalSourcesStatement,
    DropLogicalSourceStatement,
    DropPhysicalSourceStatement,
    DropSinkStatement,
    DropModelStatement,
    DropFunctionStatement,
    QueryStatement,
    ExplainQueryStatement,
    ShowQueriesStatement,
    ShowSinksStatement,
    ShowModelsStatement,
    ShowVersionStatement,
    ShowFunctionsStatement,
    DropQueryStatement>;

inline std::optional<StatementOutputFormat> getOutputFormat(const Statement& statement)
{
    /// NOLINTNEXTLINE(fuchsia-trailing-return)
    auto visitor = [](const auto& visitedStatement) -> std::optional<StatementOutputFormat>
    {
        if constexpr (requires { visitedStatement.format; })
        {
            return visitedStatement.format;
        }
        else
        {
            return std::nullopt;
        }
    };
    return std::visit(visitor, statement);
}

class StatementBinder
{
    /// PIMPL pattern to hide all the internally used binder member functions
    class Impl;
    std::unique_ptr<Impl> impl;

public:
    explicit StatementBinder(
        const std::shared_ptr<const SourceCatalog>& sourceCatalog,
        const std::function<LogicalPlan(AntlrSQLParser::QueryContext*)>& queryPlanBinder);

    StatementBinder(const StatementBinder& other) = delete;
    StatementBinder& operator=(const StatementBinder& other) = delete;
    StatementBinder(StatementBinder&& other) noexcept;
    StatementBinder& operator=(StatementBinder&& other) noexcept;

    /// If the destructor was implicitly defaulted, it would call the destructor of the unique ptr, which would require the definition of Impl.
    /// Deferring the destructor default to the implementation, where also the definition of Impl is, solves this problem.
    ~StatementBinder();
    [[nodiscard]] std::expected<Statement, Exception> bind(AntlrSQLParser::StatementContext* statementAST) const;
    [[nodiscard]] std::expected<std::vector<std::expected<Statement, Exception>>, Exception>
    parseAndBind(std::string_view statementString) const;
    [[nodiscard]] std::expected<Statement, Exception> parseAndBindSingle(std::string_view statementStrings) const;
};
}

namespace fmt
{
template <>
struct formatter<std::unordered_map<std::string, std::string>>
{
    [[nodiscard]] static constexpr auto parse(const format_parse_context& ctx) noexcept -> decltype(ctx.begin()) { return ctx.begin(); }

    static constexpr auto format(const std::unordered_map<std::string, std::string>& mapToFormat, format_context& ctx)
        -> decltype(ctx.out())
    {
        auto out = ctx.out();
        out = format_to(out, "{{");
        bool first = true;
        for (const auto& [fst, snd] : mapToFormat)
        {
            if (!first)
            {
                out = format_to(out, ", ");
            }
            /// Note: fmt::format_to correctly handles escaping for strings by default.
            out = fmt::format_to(out, R"("{}": "{}")", fst, snd);
            first = false;
        }
        out = format_to(out, "}}");
        return out;
    }
};

}

FMT_OSTREAM(NES::CreateLogicalSourceStatement);
FMT_OSTREAM(NES::CreatePhysicalSourceStatement);
FMT_OSTREAM(NES::DropLogicalSourceStatement);
FMT_OSTREAM(NES::DropPhysicalSourceStatement);
FMT_OSTREAM(NES::DropQueryStatement);
FMT_OSTREAM(NES::WorkerStatusStatement);
FMT_OSTREAM(NES::ExplainQueryStatement);
FMT_OSTREAM(NES::CreateWorkerStatement);
FMT_OSTREAM(NES::DropWorkerStatement);
