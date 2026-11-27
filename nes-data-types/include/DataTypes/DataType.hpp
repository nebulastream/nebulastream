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
#include <functional>
#include <optional>
#include <ostream>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <Identifiers/Identifier.hpp>
#include <Util/Logger/Formatter.hpp>
#include <Util/ReflectionFwd.hpp>

namespace NES
{

struct DataType final
{
    enum class Type : uint8_t
    {
        UINT8,
        UINT16,
        UINT32,
        UINT64,
        INT8,
        INT16,
        INT32,
        INT64,
        FLOAT32,
        FLOAT64,
        BOOLEAN,
        CHAR,
        UNDEFINED,
        VARSIZED,
        STRUCT
    };

    /// The catalog stores a type as its number, and nes-cli converts the types of a setup file with the same numbering.
    /// NOLINTBEGIN(readability-magic-numbers)
    static_assert(static_cast<uint8_t>(Type::UINT8) == 0);
    static_assert(static_cast<uint8_t>(Type::UINT16) == 1);
    static_assert(static_cast<uint8_t>(Type::UINT32) == 2);
    static_assert(static_cast<uint8_t>(Type::UINT64) == 3);
    static_assert(static_cast<uint8_t>(Type::INT8) == 4);
    static_assert(static_cast<uint8_t>(Type::INT16) == 5);
    static_assert(static_cast<uint8_t>(Type::INT32) == 6);
    static_assert(static_cast<uint8_t>(Type::INT64) == 7);
    static_assert(static_cast<uint8_t>(Type::FLOAT32) == 8);
    static_assert(static_cast<uint8_t>(Type::FLOAT64) == 9);
    static_assert(static_cast<uint8_t>(Type::BOOLEAN) == 10);
    static_assert(static_cast<uint8_t>(Type::CHAR) == 11);
    static_assert(static_cast<uint8_t>(Type::UNDEFINED) == 12);
    static_assert(static_cast<uint8_t>(Type::VARSIZED) == 13);
    /// NOLINTEND(readability-magic-numbers)

    enum class NULLABLE : uint8_t
    {
        IS_NULLABLE,
        NOT_NULLABLE
    };

    DataType();
    /// Constructors for leaf types. The name is decided by the plugin that registers this leaf type. Leaf types may also be unnamed.
    DataType(Type type, NULLABLE nullable, std::optional<std::string> typeName);
    DataType(Type type, NULLABLE nullable);
    /// Constructor for the STRUCT variant. Besides name and nullable, it obtains the underlying fields as vector.
    /// Field names must be unique (compared as identifiers, i.e., case-insensitive unless quoted).
    DataType(NULLABLE nullable, std::string typeName, std::vector<std::pair<Identifier, DataType>> fields);

    template <class T>
    [[nodiscard]] bool isSameDataType() const
    {
        if constexpr (std::is_same_v<std::remove_cvref_t<T>, bool>)
        {
            return this->type == Type::BOOLEAN;
        }
        else if constexpr (std::is_same_v<std::remove_cvref_t<T>, char>)
        {
            return this->type == Type::CHAR;
        }
        else if constexpr (std::is_same_v<std::remove_cvref_t<T>, std::uint8_t>)
        {
            return this->type == Type::UINT8;
        }
        else if constexpr (std::is_same_v<std::remove_cvref_t<T>, std::uint16_t>)
        {
            return this->type == Type::UINT16;
        }
        else if constexpr (std::is_same_v<std::remove_cvref_t<T>, std::uint32_t>)
        {
            return this->type == Type::UINT32;
        }
        else if constexpr (std::is_same_v<std::remove_cvref_t<T>, std::uint64_t>)
        {
            return this->type == Type::UINT64;
        }
        else if constexpr (std::is_same_v<std::remove_cvref_t<T>, std::int8_t>)
        {
            return this->type == Type::INT8;
        }
        else if constexpr (std::is_same_v<std::remove_cvref_t<T>, std::int16_t>)
        {
            return this->type == Type::INT16;
        }
        else if constexpr (std::is_same_v<std::remove_cvref_t<T>, std::int32_t>)
        {
            return this->type == Type::INT32;
        }
        else if constexpr (std::is_same_v<std::remove_cvref_t<T>, std::int64_t>)
        {
            return this->type == Type::INT64;
        }
        else if constexpr (std::is_same_v<std::remove_cvref_t<T>, float>)
        {
            return this->type == Type::FLOAT32;
        }
        else if constexpr (std::is_same_v<std::remove_cvref_t<T>, double>)
        {
            return this->type == Type::FLOAT64;
        }
        return false;
    }

    bool operator==(const DataType& other) const = default;
    bool operator!=(const DataType& other) const = default;
    friend std::ostream& operator<<(std::ostream& os, const DataType& dataType);

    /// Provides the size needed for storing this data type containing any additional space, e.g., for null-handling
    [[nodiscard]] uint32_t getSizeInBytesWithNull() const;

    /// Provides the raw underlying size. This means the raw data type without any additional space, e.g., for null-handling
    [[nodiscard]] size_t getSizeInBytesWithoutNull() const;

    [[nodiscard]] std::string getTypeName() const;

    /// Determines common data type for this and other data type. Returns @Type::UNDEFINED if it cannot find a common type.
    /// example usage a binary arithmetical function: 'const auto commonStamp = left->getStamp().join(right->getStamp());'
    [[nodiscard]] std::optional<DataType> join(const DataType& otherDataType) const;
    [[nodiscard]] DataType::NULLABLE joinNullable(const DataType& otherDataType) const;

    [[nodiscard]] bool isType(Type type) const;
    [[nodiscard]] bool isInteger() const;
    [[nodiscard]] bool isSignedInteger() const;
    [[nodiscard]] bool isFloat() const;
    [[nodiscard]] bool isNumeric() const;
    [[nodiscard]] bool isFlat() const;
    /// Is this a non-composite, unnamed data type
    [[nodiscard]] bool isBasicType() const;

    Type type;
    bool nullable;
    std::optional<std::string> typeName;
    /// Only meaningful if Type == STRUCT
    std::vector<std::pair<Identifier, DataType>> fields;
};

namespace detail
{
/// Flat, reflectable mirror of DataType. All variant-specific members are always
/// present; which ones are meaningful is decided by `type` on the way back
/// (mirrors the DataType constructors). Reflecting an aggregate serializes to a
/// named object, so the wire form is self-documenting and order-independent.
struct ReflectedDataType
{
    DataType::Type type;
    bool nullable;
    std::optional<std::string> typeName;
    /// Field names are reflected via their original string (and re-parsed on unreflection), since the
    /// reflection of Identifier itself drops the original spelling of case-insensitive identifiers.
    std::vector<std::pair<std::string, DataType>> fields;
};
}

template <>
struct Reflector<DataType>
{
    Reflected operator()(const DataType& field, const ReflectionContext& context) const;
};

template <>
struct Unreflector<DataType>
{
    DataType operator()(const Reflected& rfl, const ReflectionContext& context) const;
};

}

template <>
struct std::hash<NES::DataType>
{
    size_t operator()(const NES::DataType& dataType) const noexcept
    {
        size_t h = (static_cast<uint16_t>(dataType.type) << 8) | static_cast<uint8_t>(dataType.nullable);
        if (dataType.typeName.has_value())
        {
            h ^= std::hash<std::string>{}(*dataType.typeName) << 1;
        }
        for (const auto& [name, field] : dataType.fields)
        {
            h ^= std::hash<NES::Identifier>{}(name) + 0x9e3779b9 + (h << 6) + (h >> 2);
            h ^= std::hash<NES::DataType>{}(field) + 0x9e3779b9 + (h << 6) + (h >> 2);
        }
        return h;
    }
};

FMT_OSTREAM(NES::DataType);
