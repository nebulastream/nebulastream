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
#include <ostream>
#include <vector>

#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Arena.hpp>
#include <ExecutionContext.hpp>
#include <InputFormatIndexer.hpp>
#include <InputFormatter.hpp>
#include <val.hpp>

namespace NES
{

/// The state of a SequentialInputFormatter across the buffers of its source. Defined in SequentialInputFormatter.cpp.
struct SequentialFormattingState;

/// Formats the buffers of a source in stream order and carries an unfinished tuple over to the next buffer.
class SequentialInputFormatter final : public InputFormatter
{
public:
    SequentialInputFormatter(
        std::unique_ptr<InputFormatIndexer> inputFormatIndexer,
        std::shared_ptr<TupleBufferRef> memoryProvider,
        std::vector<Record::RecordFieldIdentifier> parsedFields);
    ~SequentialInputFormatter() override;
    SequentialInputFormatter(const SequentialInputFormatter&) = delete;
    SequentialInputFormatter& operator=(const SequentialInputFormatter&) = delete;
    SequentialInputFormatter(SequentialInputFormatter&&) noexcept;
    SequentialInputFormatter& operator=(SequentialInputFormatter&&) = delete;

    [[nodiscard]] nautilus::val<bool> indexBuffer(const RecordBuffer& recordBuffer, const ArenaRef& arenaRef) const override;
    void readBuffer(
        ExecutionContext& executionCtx,
        const RecordBuffer& recordBuffer,
        const std::function<void(ExecutionContext& executionCtx, Record& record)>& executeChild) override;
    std::ostream& toString(std::ostream& os) const override;

private:
    std::unique_ptr<SequentialFormattingState> state;
};

}
