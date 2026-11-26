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

#include <UDFPhysicalOperator.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/VarVal.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Interface/Record.hpp>
#include <nautilus/function.hpp>
#include <nautilus/static.hpp>
#include <nautilus/val.hpp>
#include <nautilus/val_ptr.hpp>
#include <ErrorHandling.hpp>
#include <ExecutionContext.hpp>
#include <PhysicalOperator.hpp>

namespace NES
{

namespace
{
static_assert(sizeof(TableUdfArgument) == 24 && offsetof(TableUdfArgument, size) == 8 && offsetof(TableUdfArgument, isNull) == 16);
static_assert(sizeof(TableUdfCell) == 24 && offsetof(TableUdfCell, size) == 8 && offsetof(TableUdfCell, isNull) == 16);

int64_t callTableUdf(TableUdfExecutable* udf, TableUdfArgument* arguments, int8_t** rows)
{
    return udf->call(arguments, rows);
}

/// The bytes that copyTableUdfRows needs for `rowCount` rows: the cells and the data of the VARSIZED values.
uint64_t tableUdfRowsSize(const int8_t* rows, const int64_t rowCount, const uint64_t columnCount, const uint8_t* varsizedColumns)
{
    /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
    const auto* cells = reinterpret_cast<const TableUdfCell*>(rows);
    uint64_t size = static_cast<uint64_t>(rowCount) * columnCount * sizeof(TableUdfCell);
    for (int64_t row = 0; row < rowCount; ++row)
    {
        for (uint64_t column = 0; column < columnCount; ++column)
        {
            const auto& cell = cells[(static_cast<uint64_t>(row) * columnCount) + column];
            if (varsizedColumns[column] != 0 && cell.isNull == 0)
            {
                size += static_cast<uint64_t>(cell.size);
            }
        }
    }
    return std::max<uint64_t>(size, 1);
}

/// Copies the rows and the data of their VARSIZED values to `target` (tableUdfRowsSize bytes); the copied cells point to the
/// copied data.
void copyTableUdfRows(const int8_t* rows, const int64_t rowCount, const uint64_t columnCount, const uint8_t* varsizedColumns, int8_t* target)
{
    const auto cellBytes = static_cast<uint64_t>(rowCount) * columnCount * sizeof(TableUdfCell);
    if (cellBytes == 0)
    {
        return;
    }
    std::memcpy(target, rows, cellBytes);
    /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
    auto* cells = reinterpret_cast<TableUdfCell*>(target);
    auto* data = target + cellBytes;
    for (uint64_t index = 0; index < static_cast<uint64_t>(rowCount) * columnCount; ++index)
    {
        auto& cell = cells[index];
        if (varsizedColumns[index % columnCount] == 0 || cell.isNull != 0)
        {
            continue;
        }
        /// NOLINTNEXTLINE(performance-no-int-to-ptr)
        std::memcpy(data, reinterpret_cast<const int8_t*>(cell.value), static_cast<size_t>(cell.size));
        cell.value = reinterpret_cast<uint64_t>(data);
        data += cell.size;
    }
}
}

UDFPhysicalOperator::UDFPhysicalOperator(std::vector<Field> arguments, std::vector<Field> columns, std::shared_ptr<TableUdfExecutable> udf)
    : arguments(std::move(arguments)), columns(std::move(columns)), udf(std::move(udf))
{
    PRECONDITION(!this->columns.empty(), "A table-valued UDF needs at least one column");
    for (const auto& column : this->columns)
    {
        varsizedColumns->push_back(column.type.type == DataType::Type::VARSIZED ? 1 : 0);
    }
}

void UDFPhysicalOperator::execute(ExecutionContext& ctx, Record& record) const
{
    auto& arena = ctx.pipelineMemoryProvider.arena;

    /// The arguments: VARSIZED as its data and size, a scalar as a pointer to its value.
    const auto argumentBytes = std::max<size_t>(arguments.size() * sizeof(TableUdfArgument), 1);
    const auto argumentArray = arena.allocateMemory(nautilus::val<size_t>{argumentBytes});
    for (nautilus::static_val<size_t> i = 0; i < arguments.size(); ++i)
    {
        const auto& argument = arguments.at(i);
        const auto value = record.read(argument.name);
        const auto slot = argumentArray + nautilus::val<uint64_t>{i * sizeof(TableUdfArgument)};
        if (argument.type.type == DataType::Type::VARSIZED)
        {
            const auto data = value.getRawValueAs<VariableSizedData>();
            *static_cast<nautilus::val<int8_t**>>(slot) = data.getContent();
            *static_cast<nautilus::val<uint64_t*>>(slot + nautilus::val<uint64_t>{8}) = data.getSize();
        }
        else
        {
            const auto storage = arena.allocateMemory(nautilus::val<size_t>{sizeof(uint64_t)});
            value.writeToMemory(storage);
            *static_cast<nautilus::val<int8_t**>>(slot) = storage;
            *static_cast<nautilus::val<uint64_t*>>(slot + nautilus::val<uint64_t>{8}) = nautilus::val<uint64_t>{argument.type.getSizeInBytesWithoutNull()};
        }
        nautilus::val<uint8_t> isNull{0};
        if (value.isNullable())
        {
            if (value.isNull())
            {
                isNull = nautilus::val<uint8_t>{1};
            }
        }
        *static_cast<nautilus::val<uint8_t*>>(slot + nautilus::val<uint64_t>{16}) = isNull;
    }

    const auto rowsSlot = static_cast<nautilus::val<int8_t**>>(arena.allocateMemory(nautilus::val<size_t>{sizeof(int8_t*)}));
    const auto rowCount = nautilus::invoke(
        callTableUdf,
        nautilus::val<TableUdfExecutable*>{udf.get()},
        static_cast<nautilus::val<TableUdfArgument*>>(argumentArray),
        rowsSlot);

    /// The rows are in the UDF's memory until the next UDF call on this thread, which the child may make: copy them all first.
    const nautilus::val<int8_t*> udfRows = *rowsSlot;
    const auto columnCount = nautilus::val<uint64_t>{columns.size()};
    const auto varsized = nautilus::val<uint8_t*>{varsizedColumns->data()};
    const auto copySize = nautilus::invoke(tableUdfRowsSize, udfRows, rowCount, columnCount, varsized);
    const auto rows = arena.allocateMemory(copySize);
    nautilus::invoke(copyTableUdfRows, udfRows, rowCount, columnCount, varsized, rows);

    for (nautilus::val<int64_t> row = 0; row < rowCount; row = row + nautilus::val<int64_t>{1})
    {
        Record output = record;
        for (nautilus::static_val<size_t> j = 0; j < columns.size(); ++j)
        {
            const auto& column = columns.at(j);
            const auto cell = rows
                + (nautilus::val<uint64_t>(row) * columnCount + nautilus::val<uint64_t>{j}) * nautilus::val<uint64_t>{sizeof(TableUdfCell)};
            const nautilus::val<uint8_t> nullFlag = *static_cast<nautilus::val<uint8_t*>>(cell + nautilus::val<uint64_t>{16});
            const nautilus::val<bool> isNull = nullFlag != nautilus::val<uint8_t>{0};
            if (column.type.type == DataType::Type::VARSIZED)
            {
                const nautilus::val<int8_t*> data = *static_cast<nautilus::val<int8_t**>>(cell);
                const nautilus::val<int64_t> size = *static_cast<nautilus::val<int64_t*>>(cell + nautilus::val<uint64_t>{8});
                output.write(column.name, VarVal{VariableSizedData{data, nautilus::val<uint64_t>(size)}, column.type.nullable, isNull});
            }
            else
            {
                output.write(column.name, VarVal::readVarValFromMemory(cell, column.type, isNull));
            }
        }
        executeChild(ctx, output);
    }
}

void UDFPhysicalOperator::terminate(ExecutionContext& executionCtx) const
{
    terminateChild(executionCtx);
}

std::optional<PhysicalOperator> UDFPhysicalOperator::getChild() const
{
    return child;
}

void UDFPhysicalOperator::setChild(PhysicalOperator child)
{
    this->child = std::move(child);
}

}
