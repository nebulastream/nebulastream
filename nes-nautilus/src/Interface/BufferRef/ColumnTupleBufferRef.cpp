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
#include <Interface/BufferRef/ColumnTupleBufferRef.hpp>

#include <cstdint>
#include <memory>
#include <ranges>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Interface/RecordLayoutUtil.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <nautilus/val_ptr.hpp>
#include <InternalEncoder.hpp>
#include <InternalEncoderProvider.hpp>
#include <val.hpp>
#include <val_bool.hpp>

namespace NES
{

ColumnTupleBufferRef::ColumnTupleBufferRef(std::vector<Field> fields, const uint64_t tupleSize, const uint64_t bufferSize)
    : TupleBufferRef(bufferSize / tupleSize, bufferSize, tupleSize), fields(std::move(fields))
{
}

Record ColumnTupleBufferRef::readRecord(
    const std::vector<Record::RecordFieldIdentifier>& projections,
    const RecordBuffer& recordBuffer,
    nautilus::val<uint64_t>& recordIndex) const
{
    /// Column layout: each field is its own contiguous column; the slot is base + recordIndex*size + columnOffset.
    const auto bufferAddress = recordBuffer.getMemArea();
    const auto access = FieldAccess::createFieldAccesses(
        fields,
        [bufferAddress, &recordIndex](const auto& field)
        {
            /// WIP proper codec support
            const std::shared_ptr<InternalEncoder> noEncoder = createInternalEncoder(field.type, "None");
            return FieldAccess{
                field.name, field.type, bufferAddress + ((recordIndex * field.dataTypeSize) + field.columnOffset), noEncoder};
        },
        [&projections](const auto& field) { return includesField(projections, field.name); });
    return readRecordFields(access, getRecordBufferLoad(recordBuffer));
}

TupleBufferRef::WriteRecordResult ColumnTupleBufferRef::writeRecord(
    nautilus::val<uint64_t>& recordIndex,
    const RecordBuffer& recordBuffer,
    const Record& rec,
    const nautilus::val<AbstractBufferProvider*>& bufferProvider,
    std::unordered_map<Record::RecordFieldIdentifier, std::shared_ptr<InternalEncoder>> internalEncodersMap) const
{
    nautilus::val<bool> successful{false};
    nautilus::val<uint64_t> writtenRecords{0};
    /// Check if index is in-bounds
    if (recordIndex < capacity)
    {
        const auto bufferAddress = recordBuffer.getMemArea();
        const auto access = FieldAccess::createFieldAccesses(
            fields,
            [bufferAddress, recordIndex, internalEncodersMap](const auto& field)
            {
                return FieldAccess{
                    field.name,
                    field.type,
                    bufferAddress + ((recordIndex * internalEncodersMap.at(field.name)->getEncodedValueSizeInBytes()) + field.columnOffset),
                    internalEncodersMap.at(field.name)};
            });
        writeRecordFields(access, rec, getRecordBufferStore(recordBuffer, bufferProvider));
        writtenRecords = 1;
        successful = true;
    }
    return {.successful = successful, .writtenRecords = writtenRecords};
}

std::vector<Record::RecordFieldIdentifier> ColumnTupleBufferRef::getAllFieldNames() const
{
    return fields | std::views::transform([](const Field& field) { return field.name; }) | std::ranges::to<std::vector>();
}

std::vector<DataType> ColumnTupleBufferRef::getAllDataTypes() const
{
    return fields | std::views::transform([](const Field& field) { return field.type; }) | std::ranges::to<std::vector>();
}

std::string ColumnTupleBufferRef::describe() const
{
    return "COLUMNAR";
}

std::vector<std::string> ColumnTupleBufferRef::getAllInternalEncoders() const
{
    return fields | std::views::transform([](const Field& field) { return field.internalEncoder; }) | std::ranges::to<std::vector>();
}

}
