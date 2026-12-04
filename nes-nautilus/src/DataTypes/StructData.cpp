/*    Licensed under the Apache License, Version 2.0 (the "License");    you may not use this file except in compliance with the License.    You may obtain a copy of the License at        https://www.apache.org/licenses/LICENSE-2.0    Unless required by applicable law or agreed to in writing, software    distributed under the License is distributed on an "AS IS" BASIS,    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.    See the License for the specific language governing permissions and    limitations under the License.*/

#include <DataTypes/StructData.hpp>

#include <cstddef>
#include <cstdint>
#include <ostream>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypesUtil.hpp>
#include <DataTypes/VarVal.hpp>
#include <Interface/VarsizedResolver.hpp>
#include <fmt/format.h>
#include <nautilus/function.hpp>
#include <nautilus/std/cstring.h>
#include <nautilus/std/ostream.h>
#include <nautilus/val.hpp>
#include <ErrorHandling.hpp>
#include <static.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>
#include <val_memcpy.hpp>
#include <val_ptr.hpp>

namespace NES
{

StructData::StructData(
    const nautilus::val<int8_t*>& reference,
    std::vector<std::pair<std::string, DataType>> fields,
    const bool inPlaceModifiable,
    VarSizedLoadFn varsizedLoadFn,
    VarSizedStoreFn varsizedStoreFn)
    : ptr(reference)
    , fields(std::move(fields))
    , inPlaceModifiable(inPlaceModifiable)
    , varsizedLoadFn(std::move(varsizedLoadFn))
    , varsizedStoreFn(std::move(varsizedStoreFn))
{
}

StructData::StructData(
    const nautilus::val<int8_t*>& reference, std::vector<std::pair<std::string, DataType>> fields, VarSizedLoadFn varsizedLoadFn)
    : ptr(reference), fields(std::move(fields)), inPlaceModifiable(false), varsizedLoadFn(std::move(varsizedLoadFn))
{
    /// VarsizedStores should never be used for structs that are not modifiable in-place.
    varsizedStoreFn = [](const nautilus::val<int8_t*>&, const nautilus::val<int8_t*>&, const nautilus::val<uint64_t>&)
    { throw ForbiddenStructInPlaceModification("Tried to overwrite variable-sized data of struct that is not modifiable in-place."); };
}

size_t StructData::getNumFields() const
{
    return fields.size();
}

const std::vector<std::pair<std::string, DataType>>& StructData::getFields() const
{
    return fields;
}

nautilus::val<int8_t*> StructData::getRawPtr() const
{
    return ptr;
}

VarSizedLoadFn StructData::getVarSizedLoadFn() const
{
    return varsizedLoadFn;
}

VarSizedStoreFn StructData::getVarSizedStoreFn() const
{
    return varsizedStoreFn;
}

size_t StructData::getTotalSizeInBytes() const
{
    size_t total = 0;
    for (const auto& fieldType : fields | std::views::values)
    {
        /// Without Null, since nullability of singular subfields is not implemented yet.
        total += fieldType.getSizeInBytesWithoutNull();
    }
    return total;
}

bool StructData::isFlat() const
{
    for (const auto& fieldType : fields | std::views::values)
    {
        if (not fieldType.isFlat())
        {
            return false;
        }
    }
    return true;
}

VarVal StructData::at(const size_t fieldIndex) const
{
    if (fieldIndex >= fields.size())
    {
        throw OutOfRangeAccess(
            "Tried to read value at index {} with StructData::at, but the Struct has only {} fields.", fieldIndex, fields.size());
    }

    size_t offset = 0;
    for (size_t i = 0; i < fieldIndex; ++i)
    {
        offset += fields.at(i).second.getSizeInBytesWithoutNull();
    }
    const auto& fieldType = fields.at(fieldIndex).second;
    const auto fieldPtr = ptr + nautilus::val<size_t>(offset);
    /// For variable-sized fields, we use the corresponding VarSizedLoadFn to load the pointer and size of the payload.
    if (fieldType.type == DataType::Type::VARSIZED)
    {
        const auto [ptrToPayload, sizeOfPayload] = varsizedLoadFn(fieldPtr);
        return VarVal{VariableSizedData{ptrToPayload, sizeOfPayload}, false, false};
    }
    /// Nested STRUCT values can be constructed as StructData by using the fieldPtr and the fields vector of the field type.
    /// They use the same variable-sized value representation.
    if (fieldType.type == DataType::Type::STRUCT)
    {
        return VarVal{StructData{fieldPtr, fieldType.fields, inPlaceModifiable, varsizedLoadFn, varsizedStoreFn}, false, false};
    }
    return VarVal::readNonNullableVarValFromMemory(fieldPtr, fieldType);
}

VarVal StructData::at(const std::string_view fieldName) const
{
    for (size_t i = 0; i < fields.size(); ++i)
    {
        if (fields.at(i).first == fieldName)
        {
            return at(i);
        }
    }
    std::string fieldList;
    bool first = true;
    for (const auto& name : fields | std::views::keys)
    {
        if (!first)
        {
            fieldList += ", ";
        }
        first = false;
        fieldList += fmt::format("{}", name);
    }
    throw FieldNotFound("Could not find field named {} in STRUCT fields. Existing fields: {}", std::string{fieldName}, fieldList);
}

void StructData::writeAtOffset(const size_t& offset, const VarVal& value, const DataType& type)
{
    if (offset >= getTotalSizeInBytes())
    {
        throw OutOfRangeAccess(
            "Tried to write value to struct buffer at byte offset {}, but the size of the struct is {}", offset, getTotalSizeInBytes());
    }

    if (!inPlaceModifiable)
    {
        throw ForbiddenStructInPlaceModification("Tried to overwrite variable-sized data of struct that is not modifiable in-place.");
    }

    if (type.type == DataType::Type::STRUCT)
    {
        size_t currentOffset = offset;
        const auto valueStruct = value.getRawValueAs<StructData>();
        if (valueStruct.isFlat())
        {
            /// Fast path, we can just copy the whole struct payload to the offset in one copy operation.
            nautilus::memcpy(ptr + currentOffset, valueStruct.getRawPtr(), valueStruct.getTotalSizeInBytes());
            return;
        }
        /// Slow path: Write struct value by struct value and convert variable-sized values into this struct's format
        for (nautilus::static_val<uint64_t> i = 0; i < valueStruct.getNumFields(); ++i)
        {
            const auto& [fieldName, fieldType] = valueStruct.getFields().at(i);
            const VarVal fieldValue = valueStruct.at(fieldName);
            writeAtOffset(currentOffset, fieldValue, fieldType);
            currentOffset += fieldType.getSizeInBytesWithoutNull();
        }
    }
    else if (type.type == DataType::Type::VARSIZED)
    {
        const auto varsizedVal = value.getRawValueAs<VariableSizedData>();
        varsizedStoreFn(ptr + offset, varsizedVal.getContent(), varsizedVal.getSize());
    }
    else
    {
        value.writeToMemory(ptr + offset);
    }
}

void StructData::writeAt(const size_t fieldIndex, const VarVal& value)
{
    if (fieldIndex >= fields.size())
    {
        throw OutOfRangeAccess(
            "Tried to write value at index {} with StructData::writeAt, but the Struct has only {} fields.", fieldIndex, fields.size());
    }

    if (!inPlaceModifiable)
    {
        throw ForbiddenStructInPlaceModification("Tried to overwrite variable-sized data of struct that is not modifiable in-place.");
    }

    size_t offset = 0;
    for (size_t i = 0; i < fieldIndex; ++i)
    {
        offset += fields.at(i).second.getSizeInBytesWithoutNull();
    }
    writeAtOffset(offset, value, fields.at(fieldIndex).second);
}

void StructData::writeAt(const std::string_view fieldName, const VarVal& value)
{
    for (size_t i = 0; i < fields.size(); ++i)
    {
        if (fields.at(i).first == fieldName)
        {
            writeAt(i, value);
            return;
        }
    }
    throw FieldNotFound("StructData::writeAt: no field named '{}'", std::string{fieldName});
}

nautilus::val<bool> StructData::operator==(const StructData& rhs) const
{
    if (fields != rhs.fields)
    {
        return {false};
    }
    const auto totalBytes = nautilus::val<uint64_t>(getTotalSizeInBytes());
    if (isFlat())
    {
        /// Fast path: Two structs without variable-sized fields can be compared with a single memcmp operation of their pointers
        return nautilus::memcmp(ptr, rhs.ptr, totalBytes) == 0;
    }
    /// Slow path: Compare each field value individually
    nautilus::val<bool> equal{true};
    for (nautilus::static_val<uint64_t> i = 0; i < getNumFields(); ++i)
    {
        const VarVal lVal = at(i);
        const VarVal rVal = rhs.at(i);
        if (lVal != rVal)
        {
            equal = false;
            break;
        }
    }
    return equal;
}

nautilus::val<bool> StructData::operator!=(const StructData& rhs) const
{
    return !(*this == rhs);
}

nautilus::val<std::ostream>& operator<<(nautilus::val<std::ostream>& oss, const StructData& structData)
{
    const auto totalBytes = structData.getTotalSizeInBytes();
    oss << "StructData(fields=" << nautilus::val<uint64_t>(structData.fields.size()) << ", bytes=" << nautilus::val<uint64_t>(totalBytes)
        << "): ";
    for (nautilus::val<uint64_t> i = 0; i < nautilus::val<uint64_t>(totalBytes); ++i)
    {
        const nautilus::val<int> byte = readValueFromMemRef<int8_t>(structData.ptr + i) & nautilus::val<int>(0xff);
        oss << nautilus::hex;
        oss.operator<<(byte);
        oss << " ";
    }
    return oss;
}

}
