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


#include <QueryCompiler.hpp>

#include <memory>
#include <utility>
#include <Configuration/WorkerConfiguration.hpp>
#include <Phases/LowerToCompiledQueryPlanPhase.hpp>
#include <Phases/LowerToPhysicalOperators.hpp>
#include <Phases/PipeliningPhase.hpp>
#include <Phases/TraceSourcesOfOrigins.hpp>
#include <Util/DumpMode.hpp>
#include <CompiledQueryPlan.hpp>
#include <ErrorHandling.hpp>
#include <NautilusEngineProvider.hpp>
#include <QueryExecutionConfiguration.hpp>

namespace NES::QueryCompilation
{

QueryCompiler::QueryCompiler(QueryExecutionConfiguration defaultQueryExecution)
    : defaultQueryExecution(std::move(defaultQueryExecution))
    , engineProvider(
          std::make_shared<NautilusEngineProvider>(NautilusEngineProvider::Settings{
              .cache = this->defaultQueryExecution.nautilusCache,
              .cacheDirectory = this->defaultQueryExecution.nautilusCacheDirectory,
              .perf = this->defaultQueryExecution.nautilusPerf}))
{
}

/// This phase should be as dumb as possible and not further decisions should be made here.
std::unique_ptr<CompiledQueryPlan> QueryCompiler::compileQuery(std::unique_ptr<QueryCompilationRequest> request)
{
    auto lowerToCompiledQueryPlanPhase = LowerToCompiledQueryPlanPhase(request->dumpCompilationResult, engineProvider);
    auto queryPlan = LowerToPhysicalOperators::apply(request->queryPlan, defaultQueryExecution);
    auto pipelinedQueryPlan = PipeliningPhase::apply(queryPlan);
    auto compiledQueryPlan = lowerToCompiledQueryPlanPhase.apply(pipelinedQueryPlan);
    compiledQueryPlan->origins = traceOrigins(request->queryPlan);
    return compiledQueryPlan;
}
}
