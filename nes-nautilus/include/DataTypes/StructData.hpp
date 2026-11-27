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
#include <ostream>
#include <string>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <Identifiers/Identifier.hpp>
#include <Interface/VarsizedResolver.hpp>
#include <nautilus/std/sstream.h>
#include <nautilus/val.hpp>
#include <val_base.hpp>
#include <val_bool.hpp>
#include <val_ptr.hpp>

namespace NES
{

class VarVal;

/// Represents a STRUCT value as byte-aligned values within a buffer,
/// Offsets of the individual fields can be constant-folded during the trace by using the size of the data types within the fields vector.
/// Fixed-sized fields are inlined.
/// Variable-sized field storage depends on the VarSizedLoadFn and VarSizedStoreFn the StructData value holds.
class StructData
{
public:
    /// For StructData values, which we potentially want to modify in-place, e.g. during construction in the ValueDeserializer.
    StructData(
        const nautilus::val<int8_t*>& reference,
        std::vector<std::pair<Identifier, DataType>> fields,
        bool inPlaceModifiable,
        VarSizedLoadFn varsizedLoadFn,
        VarSizedStoreFn varsizedStoreFn);

    /// For situations like reads from an inflight record buffer, where we do not have access to a VarSizedStoreFn function.
    /// In these situations, modifying the struct in-place is generally forbidden.
    /// Thus, we set the corresponding flag to false in this constructor.
    StructData(const nautilus::val<int8_t*>& reference, std::vector<std::pair<Identifier, DataType>> fields, VarSizedLoadFn varsizedLoadFn);

    StructData(const StructData& other) = default;
    StructData(StructData&& other) noexcept = default;
    StructData& operator=(const StructData& other) = default;
    StructData& operator=(StructData&& other) noexcept = default;
    ~StructData() = default;

    /// Loads the subfield at fieldName.
    [[nodiscard]] VarVal at(const Identifier& fieldName) const;

    /// Loads the subfield at the given positional index.
    [[nodiscard]] VarVal at(size_t fieldIndex) const;

    /// Writes value to the subfield at fieldName.
    /// varsizedLoadFn describes the access of value, if value is variable-sized.
    /// Only allowed if struct is modifiable in-place.
    void writeAt(const Identifier& fieldName, const VarVal& value);
    /// Writes value to the subfield at index fieldIndex.
    /// varsizedLoadFn describes the access of value, if value is variable-sized.
    /// Only allowed if struct is modifiable in-place.
    void writeAt(size_t fieldIndex, const VarVal& value);

    [[nodiscard]] size_t getNumFields() const;
    [[nodiscard]] size_t getTotalSizeInBytes() const;
    [[nodiscard]] nautilus::val<int8_t*> getRawPtr() const;
    [[nodiscard]] const std::vector<std::pair<Identifier, DataType>>& getFields() const;
    [[nodiscard]] VarSizedLoadFn getVarSizedLoadFn() const;
    [[nodiscard]] VarSizedStoreFn getVarSizedStoreFn() const;
    [[nodiscard]] bool isFlat() const;

    /// Two StructData are equal iff their field layouts are identical
    /// (names + types, in order) and the underlying values match.
    /// This can be solved via memcmp for flat structs, but requires value-by-value comparison for structs with variable-sized fields.
    nautilus::val<bool> operator==(const StructData& rhs) const;
    nautilus::val<bool> operator!=(const StructData& rhs) const;

    friend nautilus::val<std::ostream>& operator<<(nautilus::val<std::ostream>& oss, const StructData& structData);

private:
    /// Only allowed if struct is modifiable in-place.
    void writeAtOffset(const size_t& offset, const VarVal& value, const DataType& type);

    nautilus::val<int8_t*> ptr;
    std::vector<std::pair<Identifier, DataType>> fields;
    /// Unlocks the use of the writeAt() functions.
    /// Generally, this should only be true for structs that are in the process of being constructed one-field-at-a-time (e.g. during ValueDeserialization in the input-formatter).
    /// Otherwise, we risk overwriting memory of a data structure like an inflight RecordBuffer, which might be expected to remain unaltered throughout the pipeline.
    bool inPlaceModifiable;

    /// Describes how this StructData value handles its variable-sized subfield values.
    /// This way, we can represent a StructData value by directly referencing the data structure in which we received it and do not need to allocate
    /// separate memory for it.
    /// StructData therefore obtains the VarSizedLoadFn.
    /// VarSizedStoreFn is only relevant for in-place modifiable structs.
    VarSizedLoadFn varsizedLoadFn;
    VarSizedStoreFn varsizedStoreFn;
};
}
