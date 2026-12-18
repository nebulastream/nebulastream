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

#include <Aggregation/SessionWindowOperatorHandler.hpp>

#include <algorithm>
#include <mutex>
#include <utility>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <SliceStore/WindowSlicesStoreInterface.hpp>
#include <Time/Timestamp.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

bool SessionWindowOperatorHandler::enqueue(const SequenceNumber sequence, const Timestamp watermark, TupleBuffer merged)
{
    const auto frontier = !merged ? watermark : watermark + sliceAndWindowStore->getWindowSize();
    const std::scoped_lock lock(mutex);
    [[maybe_unused]] const auto inserted
        = pending.emplace(sequence, MergedSlice{.frontier = frontier, .hashMap = std::move(merged)}).second;
    INVARIANT(inserted && sequence >= nextSequence, "Duplicate session window sequence number {}", sequence);
    if (applying || sequence != nextSequence)
    {
        return false;
    }
    applying = true;
    return true;
}

bool SessionWindowOperatorHandler::next(TupleBuffer& previous, TupleBuffer& current)
{
    const std::scoped_lock lock(mutex);
    INVARIANT(applying, "Only the active session applier can advance the sequence");
    while (true)
    {
        auto node = pending.extract(nextSequence);
        if (node.empty())
        {
            applying = false;
            return false;
        }
        nextSequence = SequenceNumber{nextSequence.getRawValue() + 1};
        auto& slice = node.mapped();
        if (!slice.hashMap)
        {
            const auto gap = sliceAndWindowStore->getWindowSize();
            if (open && slice.frontier < open->frontier + gap)
            {
                continue;
            }
            earliestStart.store(slice.frontier);
            if (!open)
            {
                continue;
            }
            previous = std::move(open->hashMap);
            current = TupleBuffer{};
            open.reset();
            return true;
        }

        if (!open)
        {
            earliestStart.store(slice.frontier - sliceAndWindowStore->getWindowSize());
            open.emplace(std::move(slice));
            continue;
        }
        previous = std::move(open->hashMap);
        open.emplace(std::move(slice));
        current = open->hashMap;
        return true;
    }
}

Timestamp SessionWindowOperatorHandler::outputWatermark(const Timestamp input) const
{
    return input.getRawValue() == Timestamp::INFINITE_VALUE ? input : earliestStart.load();
}

Timestamp SessionWindowOperatorHandler::finishSlice(const Timestamp earliestExtended)
{
    if (open)
    {
        const auto sliceStart = open->frontier - sliceAndWindowStore->getWindowSize();
        earliestStart.store(std::min(sliceStart, earliestExtended));
    }
    return earliestStart.load();
}

}
