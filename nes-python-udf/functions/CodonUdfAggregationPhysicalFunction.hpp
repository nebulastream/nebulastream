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
#include <memory>
#include <vector>
#include <Aggregation/Function/AggregationPhysicalFunction.hpp>
#include <DataTypes/DataType.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/PagedVector/PagedVectorRef.hpp>
#include <Interface/Record.hpp>
#include <AggregationPhysicalFunctionRegistry.hpp>
#include <val_ptr.hpp>

namespace NES
{

/// An aggregate UDF (CREATE AGGREGATE FUNCTION) with EXECUTION INLINE COMPILER CODON. The state of a group in a slice is a
/// paged vector of the argument rows (a child buffer of the slice's hash map, as for Median): lift appends the row unless an
/// argument is NULL, combine appends the pages of the other vector. lower copies the rows into one column per argument in the
/// arena and calls the compiled `lower` (compilePythonAggregateUdf) once with them.
class CodonUdfAggregationPhysicalFunction : public AggregationPhysicalFunction
{
public:
    CodonUdfAggregationPhysicalFunction(
        DataType resultType,
        Record::RecordFieldIdentifier resultFieldIdentifier,
        std::vector<PhysicalFunction> argumentFunctions,
        std::vector<DataType> argumentTypes,
        PhysicalFunction lowerFunction);

    void lift(
        const nautilus::val<AggregationState*>& aggregationState,
        BorrowedNautilusBuffer parentBuffer,
        PipelineMemoryProvider& pipelineMemoryProvider,
        const Record& record) override;
    void combine(
        nautilus::val<AggregationState*> aggregationState1,
        BorrowedNautilusBuffer parentBuffer1,
        nautilus::val<AggregationState*> aggregationState2,
        BorrowedNautilusBuffer parentBuffer2,
        PipelineMemoryProvider& pipelineMemoryProvider) override;
    Record lower(
        nautilus::val<AggregationState*> aggregationState,
        BorrowedNautilusBuffer parentBuffer,
        PipelineMemoryProvider& pipelineMemoryProvider) override;
    void reset(
        nautilus::val<AggregationState*> aggregationState,
        BorrowedNautilusBuffer parentBuffer,
        PipelineMemoryProvider& pipelineMemoryProvider) override;
    void cleanup(nautilus::val<AggregationState*> aggregationState) override;
    [[nodiscard]] size_t getSizeOfStateInBytes() const override;
    ~CodonUdfAggregationPhysicalFunction() override = default;

    static AggregationPhysicalFunctionRegistryReturnType create(AggregationPhysicalFunctionRegistryArguments arguments);

private:
    std::vector<PhysicalFunction> argumentFunctions;
    std::vector<DataType> argumentTypes;
    /// The compiled `lower`; it reads its arguments from the fields lowerColumnName(i) of the record that lower() builds.
    PhysicalFunction lowerFunction;
    std::shared_ptr<PagedVectorTupleLayout> tupleLayout;
};

}
