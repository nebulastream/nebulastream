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

#include <unordered_map>

#include <DataTypes/VarVal.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>

namespace NES
{

/// A record is the primitive abstraction of a single entry/tuple in a data set.
/// Operators receiving records can read and write fields of the record.
class Record
{
public:
    using RecordFieldIdentifier = QualifiedIdentifier;
    explicit Record() = default;
    explicit Record(std::unordered_map<RecordFieldIdentifier, VarVal>&& recordFields);
    ~Record() = default;

    /// Adds all fields from the other record to this record. This will overwrite existing fields.
    void reassignFields(const Record& other);
    const VarVal& read(const RecordFieldIdentifier& recordFieldIdentifier) const;
    /// Access the underlying VarVal.
    VarVal& at(const RecordFieldIdentifier& recordFieldIdentifier);

    /// Replace the VarVals value for `recordFieldIdentifier` with varVal and returns the old value.
    /// This function requires the underlying type of the existing and new varVal to be equal.
    VarVal exchange(const RecordFieldIdentifier& recordFieldIdentifier, const VarVal& newValue);
    void write(const RecordFieldIdentifier& recordFieldIdentifier, const VarVal& varVal);
    nautilus::val<uint64_t> getNumberOfFields() const;
    [[nodiscard]] bool hasField(const RecordFieldIdentifier& fieldName) const;

    friend nautilus::val<std::ostream>& operator<<(nautilus::val<std::ostream>& os, const Record& record);
    friend nautilus::val<bool> operator==(const Record& lhs, const Record& rhs);

    friend nautilus::val<bool> operator!=(const Record& lhs, const Record& rhs) { return !(lhs == rhs); }

private:
    std::unordered_map<RecordFieldIdentifier, VarVal> recordFields;
};

}
