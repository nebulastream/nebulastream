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

#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/Record.hpp>
#include <Util/RuntimeRegistry.hpp>
#include <InputFormatter.hpp>
#include <InputFormatterDescriptor.hpp>
#include <ParallelInputFormatter.hpp>
#include <SequentialInputFormatter.hpp>

namespace NES
{

/// Maps an input formatter type name to a factory that assembles an InputFormatter from a
/// descriptor and the memory provider of the pipeline.
using InputFormatterFactoryFn = std::function<std::unique_ptr<InputFormatter>(
    const InputFormatterDescriptor&, std::shared_ptr<TupleBufferRef>, std::vector<Record::RecordFieldIdentifier>)>;

class InputFormatIndexerRegistry
    : public RuntimeRegistry<InputFormatIndexerRegistry, std::string, InputFormatterFactoryFn, /*CaseSensitive*/ false>
{
public:
    static InputFormatIndexerRegistry& instance();
};

/// Factory for the common case: the descriptor's type-erased config is the formatter's own config
/// struct (put there by this formatter's InputFormatterConfigRegistry entry), so the any_cast is
/// safe. We discourage keeping state in an indexer implementation, since the InputFormatter uses
/// its indexer concurrently — the indexer only receives its config and the buffer layout at
/// creation time, not the memory provider.
template <typename IndexerImpl, typename ConfigStruct>
InputFormatterFactoryFn makeInputFormatterFactory()
{
    return [](const InputFormatterDescriptor& descriptor,
              std::shared_ptr<TupleBufferRef> memoryProvider,
              std::vector<Record::RecordFieldIdentifier> parsedFields)
    {
        auto config = descriptor.getConfig().getAs<ConfigStruct>();
        auto indexer = IndexerImpl::create(std::move(config), *memoryProvider);
        switch (descriptor.getExecution())
        {
            case InputFormatterExecution::PARALLEL:
                return std::unique_ptr<InputFormatter>{
                    std::make_unique<ParallelInputFormatter>(std::move(indexer), std::move(memoryProvider), std::move(parsedFields))};
            case InputFormatterExecution::SEQUENTIAL:
                return std::unique_ptr<InputFormatter>{
                    std::make_unique<SequentialInputFormatter>(std::move(indexer), std::move(memoryProvider), std::move(parsedFields))};
        }
        std::unreachable();
    };
}

}
