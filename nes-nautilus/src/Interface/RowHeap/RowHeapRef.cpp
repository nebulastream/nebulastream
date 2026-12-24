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

#include <Interface/RowHeap/RowHeapRef.hpp>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <span>
#include <string_view>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <DataTypes/VarVal.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordLayoutUtil.hpp>
#include <Interface/RowHeap/RowHeap.hpp>
#include <Interface/VariableSizedAccess.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <CompilationContext.hpp>
#include <ErrorHandling.hpp>
#include <function.hpp>
#include <val.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>
#include <val_ptr.hpp>

namespace NES
{

namespace
{
VariableSizedAccess readVarSizedAccess(const int8_t* fieldSlot)
{
    VariableSizedAccess access;
    std::memcpy(&access, fieldSlot, sizeof(access));
    return access;
}

VarSizedLoadFn makeRowHeapVarSizedLoad(const NautilusBuffer& heapBuffer)
{
    return [buffer = heapBuffer](const nautilus::val<int8_t*>& fieldSlot) -> std::pair<nautilus::val<int8_t*>, nautilus::val<uint64_t>>
    {
        auto data = nautilus::invoke(
            +[](const TupleBuffer* buffer, const int8_t* slot) -> int8_t*
            {
                const auto access = readVarSizedAccess(slot);
                auto varSized = buffer->loadChildBuffer(access.getIndex());
                return reinterpret_cast<int8_t*>( /// NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
                    varSized.getAvailableMemoryArea<>().subspan(access.getOffset().getRawOffset()).data());
            },
            buffer.asArg(),
            fieldSlot);
        auto size = nautilus::invoke(+[](const int8_t* slot) { return readVarSizedAccess(slot).getSize().getRawSize(); }, fieldSlot);
        return {data, size};
    };
}
}

RowHeapTupleLayout::RowHeapTupleLayout(const Schema<QualifiedUnboundField, Ordered>& schema)
{
    uint64_t fieldOffset = 0;
    for (const auto& field : schema)
    {
        const auto& dataType = field.getDataType();
        fields.push_back(Field{.name = field.getFullyQualifiedName(), .dataType = dataType, .offset = fieldOffset});
        fieldOffset += dataType.getSizeInBytesWithNull();
    }
    rowSize = fieldOffset;
}

Record RowHeapTupleLayout::readRecord(const nautilus::val<int8_t*> rowAddress, const VarSizedLoadFn& loadVarSized) const
{
    const auto accesses = FieldAccess::createFieldAccesses(
        fields,
        [rowAddress](const Field& field)
        { return FieldAccess{.name = field.name, .dataType = field.dataType, .address = rowAddress + field.offset}; });
    return readRecordFields(accesses, loadVarSized);
}

void RowHeapTupleLayout::writeRecord(
    const Record& record, const nautilus::val<int8_t*> rowAddress, const VarSizedStoreFn& storeVarSized) const
{
    const auto accesses = FieldAccess::createFieldAccesses(
        fields,
        [rowAddress](const Field& field)
        { return FieldAccess{.name = field.name, .dataType = field.dataType, .address = rowAddress + field.offset}; });
    writeRecordFields(accesses, record, storeVarSized);
}

RowHeapComparator::RowHeapComparator(
    CompilationContext& compilationContext,
    std::shared_ptr<const RowHeapTupleLayout> tupleLayout,
    RecordComparator recordComparator,
    const std::string_view namePrefix)
    : compiledComparator(
          [&]
          {
              PRECONDITION(tupleLayout != nullptr, "RowHeapComparator tupleLayout must not be null");
              PRECONDITION(static_cast<bool>(recordComparator), "RowHeapComparator recordComparator must not be empty");
              return compilationContext.registerFunction(
                  std::function(
                      [tupleLayout = std::move(tupleLayout), recordComparator = std::move(recordComparator)](
                          nautilus::val<TupleBuffer*> buffer,
                          nautilus::val<int8_t*> lhs,
                          nautilus::val<int8_t*> rhs) -> nautilus::val<bool> /// NOLINT(performance-unnecessary-value-param)
                      {
                          const auto borrowedBuffer = BorrowedNautilusBuffer::from(buffer);
                          const auto loadVarSized = makeRowHeapVarSizedLoad(borrowedBuffer);
                          return recordComparator(tupleLayout->readRecord(lhs, loadVarSized), tupleLayout->readRecord(rhs, loadVarSized));
                      }),
                  namePrefix);
          }())
{
}

bool RowHeapComparator::compare(TupleBuffer* heapBuffer, int8_t* lhs, int8_t* rhs) const
{
    return compiledComparator(heapBuffer, lhs, rhs);
}

RowHeap::Comparator RowHeapRef::comparatorOf(TupleBuffer* heapBuffer, const RowHeapComparator* comparator)
{
    return [heapBuffer, comparator](const int8_t* first, const int8_t* second)
    {
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-const-cast): the compiled comparator only reads both rows.
        return comparator->compare(heapBuffer, const_cast<int8_t*>(first), const_cast<int8_t*>(second));
    };
}

RowHeapRef::RowHeapRef(NautilusBuffer heapBuffer, std::shared_ptr<const RowHeapTupleLayout> tupleLayout)
    : heapBuffer(std::move(heapBuffer)), tupleLayout(std::move(tupleLayout))
{
    PRECONDITION(this->tupleLayout != nullptr, "RowHeap TupleLayout must not be null");
}

std::vector<uint64_t> RowHeapRef::getVarSizedFieldOffsets(const Schema<QualifiedUnboundField, Ordered>& schema)
{
    std::vector<uint64_t> offsets;
    uint64_t fieldOffset = 0;
    for (const auto& field : schema)
    {
        const auto& dataType = field.getDataType();
        if (dataType.type == DataType::Type::VARSIZED)
        {
            /// RecordLayoutUtil writes the null flag of a nullable field in front of its value.
            offsets.push_back(fieldOffset + (dataType.nullable ? 1 : 0));
        }
        fieldOffset += dataType.getSizeInBytesWithNull();
    }
    return offsets;
}

nautilus::val<uint64_t> RowHeapRef::size() const
{
    return nautilus::invoke(+[](const TupleBuffer* buffer) { return RowHeap::load(*buffer).size(); }, heapBuffer.asArg());
}

Record RowHeapRef::at(const nautilus::val<uint64_t>& index) const
{
    const auto address = nautilus::invoke(
        +[](const TupleBuffer* buffer, const uint64_t index) { return RowHeap::load(*buffer).row(index); }, heapBuffer.asArg(), index);
    return tupleLayout->readRecord(address, makeRowHeapVarSizedLoad(heapBuffer));
}

void RowHeapRef::writePending(const Record& record, const nautilus::val<AbstractBufferProvider*>& bufferProvider) const
{
    const auto pending = nautilus::invoke(+[](TupleBuffer* buffer) { return RowHeap::load(*buffer).clearPending(); }, heapBuffer.asArg());
    const VarSizedStoreFn storeVarSized
        = [buffer = heapBuffer, bufferProvider](const nautilus::val<int8_t*>& fieldSlot, const VarVal& value) mutable
    {
        const auto storeValue = [&]
        {
            const auto varSizedValue = value.getRawValueAs<VariableSizedData>();
            nautilus::invoke(
                +[](TupleBuffer* buffer, AbstractBufferProvider* provider, int8_t* slot, const int8_t* source, const uint64_t size)
                {
                    /// The heap may compact its values while storing this one, which updates the accesses of the pending row as well.
                    const auto access = RowHeap::load(*buffer).storeVarSized(
                        *provider,
                        std::span{
                            reinterpret_cast<const std::byte*>(source), size}); /// NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
                    std::memcpy(slot, &access, sizeof(access));
                },
                buffer.asArg(),
                bufferProvider,
                fieldSlot,
                varSizedValue.getContent(),
                varSizedValue.getSize());
        };
        if (value.isNullable())
        {
            if (not value.isNull())
            {
                storeValue();
            }
        }
        else
        {
            storeValue();
        }
    };
    tupleLayout->writeRecord(record, pending, storeVarSized);
}

void RowHeapRef::push(
    const Record& record, const nautilus::val<AbstractBufferProvider*>& bufferProvider, const RowHeapComparator& comparator) const
{
    writePending(record, bufferProvider);
    nautilus::invoke(
        +[](TupleBuffer* buffer, const RowHeapComparator* comparator)
        { RowHeap::load(*buffer).pushPending(comparatorOf(buffer, comparator)); },
        heapBuffer.asArg(),
        nautilus::val<const RowHeapComparator*>{&comparator});
}

void RowHeapRef::replaceTop(
    const Record& record, const nautilus::val<AbstractBufferProvider*>& bufferProvider, const RowHeapComparator& comparator) const
{
    writePending(record, bufferProvider);
    nautilus::invoke(
        +[](TupleBuffer* buffer, const RowHeapComparator* comparator)
        { RowHeap::load(*buffer).replacePendingTop(comparatorOf(buffer, comparator)); },
        heapBuffer.asArg(),
        nautilus::val<const RowHeapComparator*>{&comparator});
}

void RowHeapRef::sortRows(const RowHeapComparator& comparator) const
{
    nautilus::invoke(
        +[](TupleBuffer* buffer, const RowHeapComparator* comparator)
        { RowHeap::load(*buffer).sortRows(comparatorOf(buffer, comparator)); },
        heapBuffer.asArg(),
        nautilus::val<const RowHeapComparator*>{&comparator});
}

}
