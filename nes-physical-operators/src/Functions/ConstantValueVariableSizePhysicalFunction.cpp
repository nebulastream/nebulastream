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

#include <Functions/ConstantValueVariableSizePhysicalFunction.hpp>

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <DataTypes/VarVal.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Interface/Record.hpp>
#include <fmt/format.h>
#include <ExecutionContext.hpp>

namespace NES
{
ConstantValueVariableSizePhysicalFunction::ConstantValueVariableSizePhysicalFunction(const int8_t* value, const size_t size) : data(size)
{
    /// We copy the value into the data vector owned by the function
    /// since the value might be destroyed during the lifetime of the function.
    /// In the constructor, we have allocated the memory for the value via the std::vector ctor.
    /// An empty value may come with a null pointer, which memcpy must not be given even for a size of zero.
    if (size > 0)
    {
        std::memcpy(data.data(), value, size);
    }
}

VarVal ConstantValueVariableSizePhysicalFunction::execute(const Record&, ArenaRef&) const
{
    /// NOLINTBEGIN(cppcoreguidelines-pro-type-const-cast) - VariableSizedData requires non-const pointer but data is not modified
    VariableSizedData result(const_cast<int8_t*>(data.data()), data.size());
    /// NOLINTEND(cppcoreguidelines-pro-type-const-cast) - VariableSizedData requires non-const pointer but data is not modified
    return result;
}

std::string ConstantValueVariableSizePhysicalFunction::describe() const
{
    /// Escapes the line breaks, so that the literal stays on one line of the log.
    std::string text;
    for (const auto byte : data)
    {
        switch (const auto character = static_cast<char>(byte))
        {
            case '\n':
                text += "\\n";
                break;
            case '\r':
                text += "\\r";
                break;
            default:
                text += character;
        }
    }
    return fmt::format("'{}'", text);
}

}
