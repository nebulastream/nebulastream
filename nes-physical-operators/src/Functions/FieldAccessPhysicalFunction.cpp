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

#include <Functions/FieldAccessPhysicalFunction.hpp>

#include <string>
#include <utility>
#include <DataTypes/VarVal.hpp>
#include <Interface/Record.hpp>
#include <fmt/format.h>
#include <ExecutionContext.hpp>

namespace NES
{

FieldAccessPhysicalFunction::FieldAccessPhysicalFunction(Record::RecordFieldIdentifier field) : field(std::move(field))
{
}

VarVal FieldAccessPhysicalFunction::execute(const Record& record, ArenaRef&) const
{
    return record.read(field);
}

std::string FieldAccessPhysicalFunction::describe() const
{
    return fmt::format("{}", field);
}

}
