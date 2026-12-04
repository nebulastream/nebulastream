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
#include <memory>
#include <string>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <Interface/Record.hpp>
#include <OutputFormatters/OutputFormatter.hpp>
#include <OutputFormatters/OutputFormatterDescriptor.hpp>

namespace NES::OutputFormatterProvider
{
[[nodiscard]] std::shared_ptr<OutputFormatter> provideOutputFormatter(
    const std::string& outputFormatterType,
    const std::vector<Record::RecordFieldIdentifier>& fieldNames,
    const std::vector<DataType>& fieldTypes,
    const OutputFormatterDescriptor& descriptor);
}
