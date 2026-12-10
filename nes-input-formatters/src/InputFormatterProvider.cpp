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

#include <InputFormatterProvider.hpp>

#include <memory>
#include <utility>

#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatIndexerRegistry.hpp>
#include <InputFormatter.hpp>
#include <InputFormatterDescriptor.hpp>

namespace NES
{

std::shared_ptr<InputFormatter> provideInputFormatter(
    const InputFormatterDescriptor& inputFormatterDescriptor,
    std::shared_ptr<TupleBufferRef> sourceLayout,
    std::vector<Record::RecordFieldIdentifier> parsedFields)
{
    if (const auto inputFormatterFactory
        = InputFormatIndexerRegistry::instance().find(inputFormatterDescriptor.getInputFormatterType().asCanonicalString()))
    {
        return (*inputFormatterFactory)(inputFormatterDescriptor, std::move(sourceLayout), std::move(parsedFields));
    }
    throw UnknownInputFormatterType("unknown type of input formatter: {}", inputFormatterDescriptor.getInputFormatterType());
}

bool contains(const std::string& parserType)
{
    return InputFormatIndexerRegistry::instance().contains(parserType);
}
}
