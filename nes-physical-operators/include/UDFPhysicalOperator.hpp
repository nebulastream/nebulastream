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
#include <memory>
#include <optional>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Interface/Record.hpp>
#include <CompilationContext.hpp>
#include <PhysicalOperator.hpp>

namespace NES
{

/// An argument of a table-valued UDF call: the value (for a scalar, a pointer to it), its size in bytes, and whether it is NULL.
struct TableUdfArgument
{
    int8_t* data;
    uint64_t size;
    uint8_t isNull;
};

/// A value of a row that a table-valued UDF returns: a scalar's value at offset 0 (in its type; BOOLEAN and CHAR as one byte),
/// or the data pointer of a VARSIZED value and its size; and whether it is NULL.
struct TableUdfCell
{
    uint64_t value;
    int64_t size;
    uint8_t isNull;
};

/// A compiled table-valued UDF (RETURNS TABLE), provided by the backend that compiled it (TableUdfLoweringRegistry).
class TableUdfExecutable
{
public:
    TableUdfExecutable() = default;
    TableUdfExecutable(const TableUdfExecutable&) = delete;
    TableUdfExecutable& operator=(const TableUdfExecutable&) = delete;
    TableUdfExecutable(TableUdfExecutable&&) = delete;
    TableUdfExecutable& operator=(TableUdfExecutable&&) = delete;
    virtual ~TableUdfExecutable() = default;

    /// Calls the UDF once and returns the number of rows it returned. `rows` is set to the rows, one TableUdfCell per column
    /// each, in memory of the UDF that is only valid until the next call of a UDF on this thread. Throws UdfExecutionError if
    /// the UDF raised.
    virtual int64_t call(TableUdfArgument* arguments, int8_t** rows) = 0;
};

/// Runs a table-valued UDF (UDFLogicalOperator): for each record it calls the UDF with the record's argument fields and passes
/// each row the UDF returns to the child, as the record with the UDF's columns added; zero rows pass nothing on. All rows are
/// copied into the pipeline's memory before the first one goes on, because operators after it may call UDFs too.
class UDFPhysicalOperator final : public PhysicalOperatorConcept
{
public:
    struct Field
    {
        QualifiedIdentifier name;
        DataType type;
    };

    /// `arguments`: the record's fields the UDF takes, in order; `columns`: the fields of the UDF's columns, in the order of
    /// the cells of a row.
    UDFPhysicalOperator(std::vector<Field> arguments, std::vector<Field> columns, std::shared_ptr<TableUdfExecutable> udf);

    void execute(ExecutionContext& ctx, Record& record) const override;
    void terminate(ExecutionContext& executionCtx) const override;

    [[nodiscard]] std::optional<PhysicalOperator> getChild() const override;
    void setChild(PhysicalOperator child) override;

private:
    std::vector<Field> arguments;
    std::vector<Field> columns;
    /// shared_ptr: PhysicalOperator copies the operator; the compiled UDF stays one.
    std::shared_ptr<TableUdfExecutable> udf;
    /// Per column 1 if it is VARSIZED; a stable address for the generated code.
    std::shared_ptr<std::vector<uint8_t>> varsizedColumns = std::make_shared<std::vector<uint8_t>>();
    std::optional<PhysicalOperator> child;
};

}
