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

#include <Aggregation/Function/MedianAggregationPhysicalFunction.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include <Aggregation/Function/AggregationPhysicalFunction.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundSchema.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/PagedVector/PagedVector.hpp>
#include <Interface/PagedVector/PagedVectorRef.hpp>
#include <Interface/Record.hpp>
#include <nautilus/function.hpp>

#include <Interface/ForEach.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <fmt/format.h>
#include <nautilus/control_flow.hpp>
#include <nautilus/effects.hpp>
#include <nautilus/std/cstring.h>
#include <AggregationPhysicalFunctionRegistry.hpp>
#include <ErrorHandling.hpp>
#include <ExecutionContext.hpp>
#include <val.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>
#include <val_ptr.hpp>

namespace NES
{

MedianAggregationPhysicalFunction::MedianAggregationPhysicalFunction(
    DataType inputType,
    DataType resultType,
    PhysicalFunction inputFunction,
    Record::RecordFieldIdentifier resultFieldIdentifier,
    std::shared_ptr<PagedVectorTupleLayout> tupleLayout)
    : AggregationPhysicalFunction(std::move(inputType), std::move(resultType), std::move(inputFunction), std::move(resultFieldIdentifier))
    , tupleLayout(std::move(tupleLayout))
{
}

void MedianAggregationPhysicalFunction::lift(
    const nautilus::val<AggregationState*>& aggregationState,
    BorrowedNautilusBuffer parentBuffer,
    PipelineMemoryProvider& pipelineMemoryProvider,
    const Record& record)
{
    const auto value = inputFunction.execute(record, pipelineMemoryProvider.arena);
    if (inputType.nullable)
    {
        /// SQL-standard: NULL inputs are not part of the median set, so skip writing them. Flip the null flag to
        /// false the first time we see a non-null value.
        nautilus::If(
            not value.isNull(),
            [&]
            {
                storeNull(aggregationState, false);

                /// Skipping the first byte (null); the paged vector lives right after it.
                const auto memArea = static_cast<nautilus::val<int8_t*>>(aggregationState + nautilus::val<uint64_t>{1});
                OwnedNautilusBuffer pagedVecBuffer;
                nautilus::invoke<nautilus::no_throw>(
                    +[](TupleBuffer* parent, TupleBuffer* out, const uint32_t* indexPtr)
                    { *out = parent->loadChildBuffer(ChildBufferIndex{*indexPtr}); },
                    parentBuffer.asArg(),
                    pagedVecBuffer.asArg(),
                    static_cast<nautilus::val<uint32_t*>>(memArea));

                PagedVectorRef pagedVectorRef(BorrowedNautilusBuffer::from(pagedVecBuffer.asArg()), tupleLayout);
                pagedVectorRef.pushBack(record, pipelineMemoryProvider.bufferProvider);
            });
    }
    else
    {
        /// Load the paged vector buffer from the parent via the stored child index
        const auto memArea = static_cast<nautilus::val<int8_t*>>(aggregationState);
        OwnedNautilusBuffer pagedVecBuffer;
        nautilus::invoke<nautilus::no_throw>(
            +[](TupleBuffer* parent, TupleBuffer* out, const uint32_t* indexPtr)
            { *out = parent->loadChildBuffer(ChildBufferIndex{*indexPtr}); },
            parentBuffer.asArg(),
            pagedVecBuffer.asArg(),
            static_cast<nautilus::val<uint32_t*>>(memArea));

        PagedVectorRef pagedVectorRef(BorrowedNautilusBuffer::from(pagedVecBuffer.asArg()), tupleLayout);
        pagedVectorRef.pushBack(record, pipelineMemoryProvider.bufferProvider);
    }
}

void MedianAggregationPhysicalFunction::combine(
    const nautilus::val<AggregationState*> aggregationState1,
    BorrowedNautilusBuffer parentBuffer1,
    const nautilus::val<AggregationState*> aggregationState2,
    BorrowedNautilusBuffer parentBuffer2,
    PipelineMemoryProvider& pipelineMemoryProvider)
{
    auto memArea1 = static_cast<nautilus::val<int8_t*>>(aggregationState1);
    auto memArea2 = static_cast<nautilus::val<int8_t*>>(aggregationState2);

    if (inputType.nullable)
    {
        /// Combining the null values
        const auto containsNull1 = readNull(aggregationState1);
        const auto containsNull2 = readNull(aggregationState2);
        storeNull(aggregationState1, containsNull1 and containsNull2);

        /// Skipping the first byte (null)
        memArea1 += nautilus::val<uint64_t>{1};
        memArea2 += nautilus::val<uint64_t>{1};
    }

    /// Load both paged vector buffers via their stored child indices, then copy pages from source into destination
    nautilus::invoke(
        +[](AbstractBufferProvider* bufferProvider,
            TupleBuffer* parent1,
            const uint32_t* indexPtr1,
            TupleBuffer* parent2,
            const uint32_t* indexPtr2) -> void
        {
            const TupleBuffer vec1Buf = parent1->loadChildBuffer(ChildBufferIndex{*indexPtr1});
            const TupleBuffer vec2Buf = parent2->loadChildBuffer(ChildBufferIndex{*indexPtr2});
            auto vector1 = PagedVector::load(vec1Buf);
            const auto vector2 = PagedVector::load(vec2Buf);
            vector1.copyPagesFrom(*bufferProvider, vector2);
        },
        pipelineMemoryProvider.bufferProvider,
        parentBuffer1.asArg(),
        static_cast<nautilus::val<uint32_t*>>(memArea1),
        parentBuffer2.asArg(),
        static_cast<nautilus::val<uint32_t*>>(memArea2));
}

Record MedianAggregationPhysicalFunction::lower(
    const nautilus::val<AggregationState*> aggregationState,
    BorrowedNautilusBuffer parentBuffer,
    PipelineMemoryProvider& pipelineMemoryProvider)
{
    /// If it contains null values, we simply return a null value
    auto containsNull = nautilus::val<bool>{false};
    if (inputType.nullable)
    {
        containsNull = readNull(aggregationState);
    }

    /// Whether a VarVal is nullable is plain C++ state that nautilus does not trace. The placeholder must agree with the value assigned
    /// in the branch below, as otherwise the code after the branch would depend on the path that nautilus traced.
    const VarVal zero{nautilus::val<uint64_t>{0}, inputType.nullable, nautilus::val<bool>{inputType.nullable}};
    VarVal medianValue = zero.castToType(resultType.type);

    nautilus::If(
        not containsNull,
        [&]
        {
            /// Load the paged vector buffer from the parent via its stored child index
            auto memArea = static_cast<nautilus::val<int8_t*>>(
                aggregationState + nautilus::val<uint64_t>{static_cast<uint64_t>(inputType.nullable)});
            OwnedNautilusBuffer pagedVecBuffer;
            nautilus::invoke<nautilus::no_throw>(
                +[](TupleBuffer* parent, TupleBuffer* out, const uint32_t* indexPtr)
                { *out = parent->loadChildBuffer(ChildBufferIndex{*indexPtr}); },
                parentBuffer.asArg(),
                pagedVecBuffer.asArg(),
                static_cast<nautilus::val<uint32_t*>>(memArea));

            const auto numberOfEntries = nautilus::invoke<nautilus::readonly, nautilus::no_throw>(
                +[](const TupleBuffer* pagedVectorBuffer)
                {
                    const auto pagedVector = PagedVector::load(*pagedVectorBuffer);
                    const auto numberOfEntriesVal = pagedVector.getTotalNumberOfRecords();
                    INVARIANT(numberOfEntriesVal > 0, "The number of entries in the paged vector must be greater than 0");
                    return numberOfEntriesVal;
                },
                pagedVecBuffer.asArg());

            /// Iterating in two nested loops over all the records in the paged vector to get the median.
            /// We pick a candidate and then count for each item, if the candidate is smaller and also if the candidate is less than the item.
            const nautilus::val<int64_t> medianPos1 = (numberOfEntries - 1) / 2;
            const nautilus::val<int64_t> medianPos2 = numberOfEntries / 2;
            nautilus::val<uint64_t> medianItemPos1 = 0;
            nautilus::val<uint64_t> medianItemPos2 = 0;
            nautilus::val<bool> medianFound1{false};
            nautilus::val<bool> medianFound2{false};


            /// Picking a candidate and counting how many items are smaller or equal to the candidate.
            /// Iterator-based scan: the page lookup is amortized per page-crossing instead of paid per access,
            /// which matters here because the outer/inner pair is O(N^2) over the paged vector.
            const PagedVectorRef pagedVectorRef(BorrowedNautilusBuffer::from(pagedVecBuffer.asArg()), tupleLayout);
            const auto pagedVectorEnd = pagedVectorRef.end();
            nautilus::val<uint64_t> candidatePos = 0;
            auto candidateIt = pagedVectorRef.begin();
            nautilus::For(
                [] { },
                [&] { return candidateIt != pagedVectorEnd; },
                [&] { ++candidateIt; },
                [&]
                {
                    nautilus::val<int64_t> countLessThan = 0;
                    nautilus::val<int64_t> countEqual = 0;
                    const auto candidateRecord = *candidateIt;
                    const auto candidateValue = inputFunction.execute(candidateRecord, pipelineMemoryProvider.arena);

                    /// Counting how many items are smaller or equal for the current candidate
                    ForEach(
                        pagedVectorRef,
                        [&](const auto& itemRecord)
                        {
                            const auto itemValue = inputFunction.execute(itemRecord, pipelineMemoryProvider.arena);
                            nautilus::If((itemValue < candidateValue).isTrue(), [&] { countLessThan = countLessThan + 1; });
                            nautilus::If((itemValue == candidateValue).isTrue(), [&] { countEqual = countEqual + 1; });
                        });

                    /// Checking if the current candidate is the median, and if so, storing the position of the median
                    /// The current candidate is the median if the number of items that are smaller or equal to the candidate is larger than the median position
                    nautilus::If(
                        not medianFound1 && countLessThan <= medianPos1 && medianPos1 < countLessThan + countEqual,
                        [&]
                        {
                            medianItemPos1 = candidatePos;
                            medianFound1 = true;
                        });
                    nautilus::If(
                        not medianFound2 && countLessThan <= medianPos2 && medianPos2 < countLessThan + countEqual,
                        [&]
                        {
                            medianItemPos2 = candidatePos;
                            medianFound2 = true;
                        });
                    candidatePos = candidatePos + 1;
                });

            nautilus::If(
                medianFound1 and medianFound2,
                [&]
                {
                    /// Calculating the median value. Regardless if the number of entries is odd or even, we calculate the median as the average of the two middle values.
                    /// For even numbers of entries, this is its natural definition.
                    /// For odd numbers of entries, both positions are pointing to the same item and thus, we are calculating the average of the same item, which is the item itself.
                    const auto medianRecord1 = pagedVectorRef.at(medianItemPos1);
                    const auto medianRecord2 = pagedVectorRef.at(medianItemPos2);

                    const auto medianValue1 = inputFunction.execute(medianRecord1, pipelineMemoryProvider.arena);
                    const auto medianValue2 = inputFunction.execute(medianRecord2, pipelineMemoryProvider.arena);
                    const VarVal two = nautilus::val<uint64_t>{2};
                    medianValue = (medianValue1.castToType(resultType.type) + medianValue2.castToType(resultType.type))
                        / two.castToType(resultType.type);
                });
        });


    /// Adding the median to the result record
    Record resultRecord;
    resultRecord.write(resultFieldIdentifier, medianValue);

    return resultRecord;
}

void MedianAggregationPhysicalFunction::reset(
    const nautilus::val<AggregationState*> aggregationState,
    BorrowedNautilusBuffer parentBuffer,
    PipelineMemoryProvider& pipelineMemoryProvider)
{
    const nautilus::val<uint64_t> tupleSize = getSizeInBytes(tupleLayout->getSchema());
    const nautilus::val<uint32_t> childBufferIndexVal = nautilus::invoke(
        +[](TupleBuffer* parentBuffer, AbstractBufferProvider* bufferProvider, uint64_t tupleSize)
        {
            /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): aggregation state stores a TupleBuffer at this slot.
            if (auto pagedVectorBufferOpt = bufferProvider->getUnpooledBuffer(PagedVector::getMainBufferSize()))
            {
                /// initialize paged vector buffer
                auto pagedVectorBuffer = pagedVectorBufferOpt.value();
                /// No inline records, as the median combines vectors via copyPagesFrom.
                PagedVector::init(pagedVectorBuffer, bufferProvider->getBufferSize(), tupleSize, false);
                auto childBufferIndex = parentBuffer->storeChildBuffer(pagedVectorBuffer);
                return childBufferIndex.getRawValue();
            }
            throw BufferAllocationFailure("No unpooled TupleBuffer available for median aggregation paged vector!");
        },
        parentBuffer.asArg(),
        pipelineMemoryProvider.bufferProvider,
        tupleSize);

    auto memArea = static_cast<nautilus::val<int8_t*>>(aggregationState);
    if (inputType.nullable)
    {
        /// Initialize the null flag to "no value seen yet" so all-NULL windows correctly emit NULL
        storeNull(aggregationState, true);
        /// Skipping the first byte (null); the paged vector lives right after it.
        memArea += nautilus::val<uint64_t>{1};
    }
    auto indexMemArea = static_cast<nautilus::val<uint32_t*>>(memArea);
    *indexMemArea = childBufferIndexVal;
}

void MedianAggregationPhysicalFunction::cleanup(nautilus::val<AggregationState*> /*aggregationState*/)
{
    /// No-op: the paged vector buffer is stored as a child of the parent hash map TupleBuffer and
    /// is released automatically when the parent is released.
}

size_t MedianAggregationPhysicalFunction::getSizeOfStateInBytes() const
{
    /// ContainsNullValues (1B, optional) + uint32_t child buffer index (4B)
    return static_cast<uint64_t>(inputType.nullable) + sizeof(uint32_t);
}

AggregationPhysicalFunctionRegistryReturnType
MedianAggregationPhysicalFunction::create(AggregationPhysicalFunctionRegistryArguments arguments)
{
    INVARIANT(arguments.tupleLayout.has_value(), "Tuple layout paged vector not set");
    return std::make_shared<MedianAggregationPhysicalFunction>(
        std::move(arguments.inputType),
        std::move(arguments.resultType),
        arguments.inputFunction,
        arguments.resultFieldIdentifier,
        arguments.tupleLayout.value());
}

std::string MedianAggregationPhysicalFunction::describe() const
{
    return fmt::format("MEDIAN({}) as {}", inputFunction.describe(), resultFieldIdentifier);
}

}
