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
#include <vector>
#include <Aggregation/AggregationProbePhysicalOperator.hpp>
#include <Aggregation/Function/AggregationPhysicalFunction.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMapConfig.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Operators/Windows/WindowMetaData.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <ExecutionContext.hpp>

namespace NES
{

class SessionWindowProbePhysicalOperator final : public AggregationProbePhysicalOperator
{
public:
    SessionWindowProbePhysicalOperator(
        ChainedHashMapConfig hashMapConfig,
        std::vector<std::shared_ptr<AggregationPhysicalFunction>> aggregationFunctions,
        OperatorHandlerId operatorHandlerId,
        WindowMetaData windowMetaData,
        uint64_t gap);

protected:
    void probeWindow(ExecutionContext& executionCtx, RecordBuffer& recordBuffer) const override;

private:
    void applySlice(ExecutionContext& ctx, const OwnedNautilusBuffer& previous, const OwnedNautilusBuffer& current) const;

    uint64_t gap;
};

}
