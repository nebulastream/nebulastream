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


#include <cstdint>
#include <string>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <InternalEncoder.hpp>
#include <val_arith.hpp>
#include <val_concepts.hpp>

namespace NES
{
class LowerSchemaProvider;
}

namespace NES
{

/// Implements BufferRef. Provides row-wise memory access.
class RowTupleBufferRef final : public TupleBufferRef
{
    struct Field
    {
        Record::RecordFieldIdentifier name;
        DataType type;
        uint64_t fieldOffset;
    };

    std::vector<Field> fields;

    /// Private constructor to prevent direct instantiation
    explicit RowTupleBufferRef(std::vector<Field> fields, uint64_t tupleSize, uint64_t bufferSize);

    /// Allow LowerSchemaProvider::lowerSchema() access to private constructor and Field
    friend class NES::LowerSchemaProvider;

public:
    [[nodiscard]] std::string describe() const override;
    RowTupleBufferRef(const RowTupleBufferRef&) = default;
    RowTupleBufferRef(RowTupleBufferRef&&) = default;

    ~RowTupleBufferRef() override = default;

    [[nodiscard]] std::vector<Record::RecordFieldIdentifier> getAllFieldNames() const override;

    [[nodiscard]] std::vector<DataType> getAllDataTypes() const override;

    [[nodiscard]] std::vector<std::string> getAllInternalEncoders() const override;

    Record readRecord(
        const std::vector<Record::RecordFieldIdentifier>& projections,
        const RecordBuffer& recordBuffer,
        nautilus::val<uint64_t>& recordIndex) const override;

    WriteRecordResult writeRecord(
        nautilus::val<uint64_t>& recordIndex,
        const RecordBuffer& recordBuffer,
        const Record& rec,
        const nautilus::val<AbstractBufferProvider*>& bufferProvider,
        std::unordered_map<Record::RecordFieldIdentifier, std::shared_ptr<InternalEncoder>> internalEncoderMap) const override;
};

}
