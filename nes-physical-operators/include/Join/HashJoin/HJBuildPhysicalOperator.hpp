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
#include <memory>
#include <string>
#include <vector>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMapConfig.hpp>
#include <Interface/PagedVector/PagedVectorRef.hpp>
#include <Interface/Record.hpp>
#include <Join/StreamJoinBuildPhysicalOperator.hpp>
#include <Join/StreamJoinUtil.hpp>
#include <SliceStore/SliceStoreRef.hpp>
#include <Watermark/TimeFunction.hpp>
#include <CompilationContext.hpp>
#include <ExecutionContext.hpp>

namespace NES
{

/// This class is the first phase of the join. For both streams (left and right), the tuples are stored in a hash map of a
/// corresponding slice one after the other. Afterward, the second phase (HJProbe) will start joining the tuples by comparing the join keys
/// via a hash function.
class HJBuildPhysicalOperator : public StreamJoinBuildPhysicalOperator
{
public:
    [[nodiscard]] std::string describe() const override;
    HJBuildPhysicalOperator(
        OperatorHandlerId operatorHandlerId,
        JoinBuildSideType joinBuildSide,
        std::unique_ptr<TimeFunction> timeFunction,
        std::shared_ptr<PagedVectorTupleLayout> tupleLayout,
        ChainedHashMapConfig hashMapConfig,
        std::vector<PhysicalFunction> keyFunctions,
        std::unique_ptr<SliceStoreRef> sliceStoreRef,
        bool inlineRecords,
        bool keepNullKeys);
    void execute(ExecutionContext& ctx, Record& record) const override;

private:
    ChainedHashMapConfig hashMapConfig;
    /// Extracts the key fields out of an incoming record. Operator logic, not hash map metadata, hence not in the config.
    std::vector<PhysicalFunction> keyFunctions;
    /// Stores the first records of each key's paged vector in its main buffer (see PagedVector::init).
    bool inlineRecords;
    /// Stores tuples with a NULL key, too. Only the preserved side of an outer join needs them: they never have a partner, so
    /// the null-fill must emit them.
    bool keepNullKeys;
};

}
