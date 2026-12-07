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
#include <cstdint>
#include <memory>
#include <ostream>
#include <ranges>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>
#include <Runtime/TupleBuffer.hpp>
#include <PipelineExecutionContext.hpp>

namespace NES
{

/// The ExecutablePipelineStage is the interface that describes a processing step within a stream processing query.
class ExecutablePipelineStage
{
public:
    virtual ~ExecutablePipelineStage() = default;
    /// Prepares the ExecutablePipelineStage for future execution.
    /// `start` may throw to indicate an error.
    virtual void start(PipelineExecutionContext& pipelineExecutionContext) = 0;

    /// Executes the ExecutablePipelineStage with a readonly input tuple buffer.
    /// `execute` should never be called on a pipeline that has not previously been `started`.
    virtual void execute(const TupleBuffer& inputTupleBuffer, PipelineExecutionContext& pipelineExecutionContext) = 0;

    /// Stops the ExecutablePipelineStage allowing it to flush left over state.
    /// `stop` should never be called on a pipeline that has not previously been `started`.
    /// `stop` is not guaranteed to be called, thus the destructor should take care of cleanup.
    /// `stop` may throw to indicate an error.
    virtual void stop(PipelineExecutionContext& pipelineExecutionContext) = 0;

    /// The operators of the stage for the log, one line each.
    /// The default is the text of the stage as one line.
    [[nodiscard]] virtual std::vector<std::string> describeOperators() const
    {
        std::stringstream text;
        toString(text);
        return {toOneLine(text.str())};
    }

    friend std::ostream& operator<<(std::ostream& os, const ExecutablePipelineStage& eps) { return eps.toString(os); }

protected:
    /// Joins the lines of `text` with single spaces and drops the indentation and the empty lines.
    [[nodiscard]] static std::string toOneLine(std::string_view text)
    {
        std::string result;
        for (auto line : std::views::split(text, '\n'))
        {
            std::string_view trimmed{line.begin(), line.end()};
            const auto first = trimmed.find_first_not_of(" \t\r");
            if (first == std::string_view::npos)
            {
                continue;
            }
            trimmed = trimmed.substr(first, trimmed.find_last_not_of(" \t\r") - first + 1);
            if (!result.empty())
            {
                result += ' ';
            }
            result += trimmed;
        }
        return result;
    }

    virtual std::ostream& toString(std::ostream& os) const = 0;
};

}
