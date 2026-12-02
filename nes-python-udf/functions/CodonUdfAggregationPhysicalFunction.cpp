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

#include <CodonUdfAggregationPhysicalFunction.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <Aggregation/Function/AggregationPhysicalFunction.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundSchema.hpp>
#include <DataTypes/VarVal.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Functions/FieldAccessPhysicalFunction.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/PagedVector/PagedVector.hpp>
#include <Interface/PagedVector/PagedVectorRef.hpp>
#include <Interface/Record.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <fmt/format.h>
#include <nautilus/function.hpp>
#include <nautilus/std/cstring.h>
#include <AggregationPhysicalFunctionRegistry.hpp>
#include <Arena.hpp>
#include <ErrorHandling.hpp>
#include <ExecutionContext.hpp>
#include <PythonPhysicalFunction.hpp>
#include <PythonUdfCompiler.hpp>
#include <static.hpp>
#include <val.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>
#include <val_ptr.hpp>

namespace NES
{
namespace
{
Record::RecordFieldIdentifier argumentFieldName(const size_t index)
{
    return Record::RecordFieldIdentifier{Identifier::parse(fmt::format("udaf_argument_{}", index))};
}

Record::RecordFieldIdentifier lowerColumnName(const size_t index)
{
    return Record::RecordFieldIdentifier{Identifier::parse(fmt::format("udaf_column_{}", index))};
}

/// Loads the paged vector whose child buffer index is stored in the aggregation state.
OwnedNautilusBuffer loadRows(const nautilus::val<AggregationState*>& aggregationState, BorrowedNautilusBuffer parentBuffer)
{
    OwnedNautilusBuffer rows;
    nautilus::invoke(
        +[](TupleBuffer* parent, TupleBuffer* out, const uint32_t* indexPtr) { *out = parent->loadChildBuffer(ChildBufferIndex{*indexPtr}); },
        parentBuffer.asArg(),
        rows.asArg(),
        static_cast<nautilus::val<uint32_t*>>(aggregationState));
    return rows;
}
}

CodonUdfAggregationPhysicalFunction::CodonUdfAggregationPhysicalFunction(
    DataType resultType,
    Record::RecordFieldIdentifier resultFieldIdentifier,
    std::vector<PhysicalFunction> argumentFunctions,
    std::vector<DataType> argumentTypes,
    PhysicalFunction lowerFunction)
    : AggregationPhysicalFunction(argumentTypes.front(), std::move(resultType), lowerFunction, std::move(resultFieldIdentifier))
    , argumentFunctions(std::move(argumentFunctions))
    , argumentTypes(std::move(argumentTypes))
    , lowerFunction(std::move(lowerFunction))
{
    std::vector<QualifiedUnboundField> fields;
    for (size_t index = 0; index < this->argumentTypes.size(); ++index)
    {
        fields.emplace_back(argumentFieldName(index), this->argumentTypes[index]);
    }
    tupleLayout = std::make_shared<DefaultPagedVectorTupleLayout>(Schema<QualifiedUnboundField, Ordered>{fields});
}

void CodonUdfAggregationPhysicalFunction::lift(
    const nautilus::val<AggregationState*>& aggregationState,
    BorrowedNautilusBuffer parentBuffer,
    PipelineMemoryProvider& pipelineMemoryProvider,
    const Record& record)
{
    Record row;
    nautilus::val<bool> anyNull{false};
    for (nautilus::static_val<uint64_t> index = 0; index < argumentFunctions.size(); ++index)
    {
        const auto value = argumentFunctions[index].execute(record, pipelineMemoryProvider.arena);
        if (argumentTypes[index].nullable)
        {
            anyNull = anyNull || value.isNull();
        }
        row.write(argumentFieldName(index), value);
    }
    /// SQL aggregates skip rows with a NULL input.
    if (not anyNull)
    {
        auto rows = loadRows(aggregationState, parentBuffer);
        PagedVectorRef rowsRef(BorrowedNautilusBuffer::from(rows.asArg()), tupleLayout);
        rowsRef.pushBack(row, pipelineMemoryProvider.bufferProvider);
    }
}

void CodonUdfAggregationPhysicalFunction::combine(
    const nautilus::val<AggregationState*> aggregationState1,
    BorrowedNautilusBuffer parentBuffer1,
    const nautilus::val<AggregationState*> aggregationState2,
    BorrowedNautilusBuffer parentBuffer2,
    PipelineMemoryProvider& pipelineMemoryProvider)
{
    nautilus::invoke(
        +[](AbstractBufferProvider* bufferProvider,
            TupleBuffer* parent1,
            const uint32_t* indexPtr1,
            TupleBuffer* parent2,
            const uint32_t* indexPtr2) -> void
        {
            const TupleBuffer rows1 = parent1->loadChildBuffer(ChildBufferIndex{*indexPtr1});
            const TupleBuffer rows2 = parent2->loadChildBuffer(ChildBufferIndex{*indexPtr2});
            auto vector1 = PagedVector::load(rows1);
            const auto vector2 = PagedVector::load(rows2);
            vector1.copyPagesFrom(*bufferProvider, vector2);
        },
        pipelineMemoryProvider.bufferProvider,
        parentBuffer1.asArg(),
        static_cast<nautilus::val<uint32_t*>>(aggregationState1),
        parentBuffer2.asArg(),
        static_cast<nautilus::val<uint32_t*>>(aggregationState2));
}

Record CodonUdfAggregationPhysicalFunction::lower(
    const nautilus::val<AggregationState*> aggregationState,
    BorrowedNautilusBuffer parentBuffer,
    PipelineMemoryProvider& pipelineMemoryProvider)
{
    auto& arena = pipelineMemoryProvider.arena;
    auto rows = loadRows(aggregationState, parentBuffer);
    const PagedVectorRef rowsRef(BorrowedNautilusBuffer::from(rows.asArg()), tupleLayout);
    const auto numberOfRows = rowsRef.getNumberOfRecords();
    const auto rowsEnd = rowsRef.end();

    /// First pass: the total size of each VARSIZED argument.
    std::vector<nautilus::val<uint64_t>> varSizedTotals;
    for (nautilus::static_val<uint64_t> index = 0; index < argumentTypes.size(); ++index)
    {
        varSizedTotals.emplace_back(0);
    }
    bool hasVarSized = false;
    for (const auto& type : argumentTypes)
    {
        hasVarSized = hasVarSized || type.type == DataType::Type::VARSIZED;
    }
    if (hasVarSized)
    {
        for (auto rowIt = rowsRef.begin(); rowIt != rowsEnd; ++rowIt)
        {
            const auto row = *rowIt;
            for (nautilus::static_val<uint64_t> index = 0; index < argumentTypes.size(); ++index)
            {
                if (argumentTypes[index].type == DataType::Type::VARSIZED)
                {
                    varSizedTotals[index] = varSizedTotals[index] + row.read(argumentFieldName(index)).getRawValueAs<VariableSizedData>().getSize();
                }
            }
        }
    }

    /// The columns in the arena: the values of a fixed-size argument; the concatenated values and n + 1 int64 offsets of a VARSIZED one.
    /// The loops over the arguments use static_val indices: Nautilus identifies trace points by their call stack, so two
    /// arguments of the same type would otherwise trace the same operation twice at one point, which the tracer takes for a
    /// loop ("Invalid trace").
    std::vector<nautilus::val<int8_t*>> values;
    std::vector<nautilus::val<int8_t*>> offsets;
    std::vector<nautilus::val<uint64_t>> valueSizes;
    for (nautilus::static_val<uint64_t> index = 0; index < argumentTypes.size(); ++index)
    {
        if (argumentTypes[index].type == DataType::Type::VARSIZED)
        {
            valueSizes.emplace_back(varSizedTotals[index]);
            offsets.emplace_back(arena.allocateMemory((numberOfRows + 1) * nautilus::val<uint64_t>{sizeof(int64_t)}));
        }
        else
        {
            valueSizes.emplace_back(numberOfRows * nautilus::val<uint64_t>{argumentTypes[index].getSizeInBytesWithoutNull()});
            offsets.emplace_back(nautilus::val<int8_t*>{nullptr});
        }
        /// A few bytes more, so that an empty column has an address.
        values.emplace_back(arena.allocateMemory(valueSizes.back() + nautilus::val<uint64_t>{8}));
    }

    /// Second pass: copy the rows into the columns.
    std::vector<nautilus::val<uint64_t>> cursors;
    for (nautilus::static_val<uint64_t> index = 0; index < argumentTypes.size(); ++index)
    {
        cursors.emplace_back(0);
    }
    nautilus::val<uint64_t> position{0};
    for (auto rowIt = rowsRef.begin(); rowIt != rowsEnd; ++rowIt)
    {
        const auto row = *rowIt;
        for (nautilus::static_val<uint64_t> index = 0; index < argumentTypes.size(); ++index)
        {
            const auto value = row.read(argumentFieldName(index));
            if (argumentTypes[index].type == DataType::Type::VARSIZED)
            {
                const auto data = value.getRawValueAs<VariableSizedData>();
                *static_cast<nautilus::val<int64_t*>>(offsets[index] + position * nautilus::val<uint64_t>{sizeof(int64_t)})
                    = static_cast<nautilus::val<int64_t>>(cursors[index]);
                nautilus::memcpy(values[index] + cursors[index], data.getContent(), data.getSize());
                cursors[index] = cursors[index] + data.getSize();
            }
            else
            {
                const auto size = nautilus::val<uint64_t>{argumentTypes[index].getSizeInBytesWithoutNull()};
                value.writeToMemory(values[index] + position * size);
            }
        }
        position = position + 1;
    }

    Record call;
    size_t column = 0;
    for (nautilus::static_val<uint64_t> index = 0; index < argumentTypes.size(); ++index)
    {
        call.write(lowerColumnName(column++), VarVal{VariableSizedData{values[index], valueSizes[index]}});
        if (argumentTypes[index].type == DataType::Type::VARSIZED)
        {
            *static_cast<nautilus::val<int64_t*>>(offsets[index] + numberOfRows * nautilus::val<uint64_t>{sizeof(int64_t)})
                = static_cast<nautilus::val<int64_t>>(cursors[index]);
            call.write(
                lowerColumnName(column++),
                VarVal{VariableSizedData{offsets[index], (numberOfRows + 1) * nautilus::val<uint64_t>{sizeof(int64_t)}}});
        }
    }
    call.write(lowerColumnName(column), VarVal{static_cast<nautilus::val<int64_t>>(numberOfRows)});

    Record result;
    result.write(resultFieldIdentifier, lowerFunction.execute(call, arena));
    return result;
}

void CodonUdfAggregationPhysicalFunction::reset(
    const nautilus::val<AggregationState*> aggregationState,
    BorrowedNautilusBuffer parentBuffer,
    PipelineMemoryProvider& pipelineMemoryProvider)
{
    const nautilus::val<uint64_t> tupleSize = getSizeInBytes(tupleLayout->getSchema());
    const nautilus::val<uint32_t> childBufferIndex = nautilus::invoke(
        +[](TupleBuffer* parent, AbstractBufferProvider* bufferProvider, uint64_t tupleSize)
        {
            if (auto rowsBuffer = bufferProvider->getUnpooledBuffer(PagedVector::getMainBufferSize()))
            {
                PagedVector::init(rowsBuffer.value(), bufferProvider->getBufferSize(), tupleSize);
                return parent->storeChildBuffer(rowsBuffer.value()).getRawValue();
            }
            throw BufferAllocationFailure("No unpooled TupleBuffer available for the rows of an aggregate UDF");
        },
        parentBuffer.asArg(),
        pipelineMemoryProvider.bufferProvider,
        tupleSize);
    *static_cast<nautilus::val<uint32_t*>>(aggregationState) = childBufferIndex;
}

void CodonUdfAggregationPhysicalFunction::cleanup(nautilus::val<AggregationState*> /*aggregationState*/)
{
    /// The paged vector is a child buffer of the hash map's buffer and released with it.
}

size_t CodonUdfAggregationPhysicalFunction::getSizeOfStateInBytes() const
{
    return sizeof(uint32_t);
}

AggregationPhysicalFunctionRegistryReturnType CodonUdfAggregationPhysicalFunction::create(AggregationPhysicalFunctionRegistryArguments arguments)
{
    INVARIANT(arguments.udf.has_value() && arguments.udf->isAggregateFunction(), "CodonUdf aggregation needs an aggregate UDF");
    INVARIANT(!arguments.argumentFunctions.empty(), "An aggregate UDF needs at least one argument");
    const auto& udf = *arguments.udf;
    const auto compiled = udf.getCompiled().has_value()
        ? *udf.getCompiled()
        : compilePythonAggregateUdf(fmt::format("__nes_python_aggregate_udf_lowered_{}", udf.getName()), udf, withImportPaths(udf.getModulePaths(), arguments.importPaths));
    const auto lowerTypes = aggregateUdfLowerArgumentTypes(udf.getArgTypes());
    std::vector<PhysicalFunction> columns;
    for (size_t index = 0; index < lowerTypes.size(); ++index)
    {
        columns.emplace_back(FieldAccessPhysicalFunction(lowerColumnName(index)));
    }
    auto setupChildren = columns;
    setupChildren.insert(setupChildren.end(), arguments.argumentFunctions.begin(), arguments.argumentFunctions.end());
    auto lowerFunction
        = PhysicalFunction{PythonPhysicalFunction(compiled, std::move(columns), lowerTypes, arguments.resultType)}.withSetupChildren(
            std::move(setupChildren));
    return std::make_shared<CodonUdfAggregationPhysicalFunction>(
        arguments.resultType,
        arguments.resultFieldIdentifier,
        std::move(arguments.argumentFunctions),
        std::move(arguments.argumentTypes),
        std::move(lowerFunction));
}

}
