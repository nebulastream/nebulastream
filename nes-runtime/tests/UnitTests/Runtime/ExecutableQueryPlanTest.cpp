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

#include <ExecutableQueryPlan.hpp>

#include <memory>
#include <ostream>
#include <sstream>
#include <string>
#include <utility>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <gtest/gtest.h>
#include <BackpressureManager.hpp>
#include <CompiledQueryPlan.hpp>
#include <ExecutablePipelineStage.hpp>
#include <PipelineExecutionContext.hpp>
#include <TestSource.hpp>

namespace NES
{
namespace
{

/// A stage with a fixed text that does nothing.
class FixedTextStage : public ExecutablePipelineStage
{
public:
    explicit FixedTextStage(std::string text) : text(std::move(text)) { }

    void start(PipelineExecutionContext&) override { }

    void execute(const TupleBuffer&, PipelineExecutionContext&) override { }

    void stop(PipelineExecutionContext&) override { }

protected:
    std::ostream& toString(std::ostream& os) const override { return os << text; }

private:
    std::string text;
};

/// A stage with fixed operator lines that does nothing, like a compiled stage.
class FixedOperatorsStage final : public FixedTextStage
{
public:
    explicit FixedOperatorsStage(std::vector<std::string> operators) : FixedTextStage("unused"), operators(std::move(operators)) { }

    [[nodiscard]] std::vector<std::string> describeOperators() const override { return operators; }

private:
    std::vector<std::string> operators;
};

}

/// The log and the event trace parse the plan text, so it must keep one line per source and per operator.
TEST(ExecutableQueryPlanTest, PrintsOneLinePerSourceAndOperator)
{
    const auto bufferManager
        = BufferManager::create(1024 * 1024, 0.5, BufferAlignment{64}, 4096, std::make_shared<NesDefaultMemoryAllocator>());
    const auto backpressure = std::make_shared<const BackpressureManager>(std::vector{OriginId(1), OriginId(2)}, OriginMaps{});

    /// Like a Kafka sink, the text of the stage starts and ends with a line break and has more lines.
    const auto sink
        = ExecutablePipeline::create(PipelineId(2), std::make_unique<FixedTextStage>("\nKafkaSink(\n  topic: t\n  qos: 1)\n"), {});
    const auto compiled = ExecutablePipeline::create(
        PipelineId(1),
        std::make_unique<FixedOperatorsStage>(std::vector<std::string>{"Scan: CSV", R"(Selection: NAME = 'x\ny')", "Emit: ROW"}),
        {sink});

    std::vector<ExecutableQueryPlan::SourceWithSuccessor> sources;
    auto [first, firstControl] = getTestSource(backpressure->getListener(OriginId(1)), OriginId(1), bufferManager);
    sources.emplace_back(std::move(first), std::vector<std::weak_ptr<ExecutablePipeline>>{compiled});
    auto [second, secondControl] = getTestSource(backpressure->getListener(OriginId(2)), OriginId(2), bufferManager);
    sources.emplace_back(std::move(second), std::vector<std::weak_ptr<ExecutablePipeline>>{sink});
    const ExecutableQueryPlan plan(QueryId(1), {compiled, sink}, std::move(sources), backpressure);

    std::stringstream text;
    text << plan;
    EXPECT_EQ(
        text.str(),
        "  source 1: Test Source\n"
        "    pipeline 1\n"
        "      Scan: CSV\n"
        "      Selection: NAME = 'x\\ny'\n"
        "      Emit: ROW\n"
        "      pipeline 2: KafkaSink( topic: t qos: 1)\n"
        "  source 2: Test Source\n"
        "    pipeline 2 (see above)\n");
}

}
