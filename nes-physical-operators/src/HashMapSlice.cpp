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
#include <HashMapSlice.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <numeric>
#include <utility>
#include <vector>

#include <Identifiers/Identifiers.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMap.hpp>
#include <Interface/HashMap/HashMap.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/MemoryUtils.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <SliceStore/Slice.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

HashMapSlice::HashMapSlice(
    SliceStart sliceStart,
    SliceEnd sliceEnd,
    const CreateNewHashMapSliceArgs& createNewHashMapSliceArgs,
    const uint64_t numberOfHashMaps,
    const uint64_t numberOfInputStreams)
    : Slice(sliceStart, sliceEnd)
    , numHashMaps(numberOfHashMaps * numberOfInputStreams)
    , numInputStreams(numberOfInputStreams)
    , numHashmapsPerInputStream(numberOfHashMaps)
    , hashMapConfig(createNewHashMapSliceArgs.config)
{
    hashMapBuffers.resize(numHashMaps);
    hashMapBuffersState.assign(numHashMaps, HashMapBufferState::UNINITIALIZED);
}

uint64_t HashMapSlice::getNumberOfHashMaps() const
{
    return numHashMaps;
}

uint64_t HashMapSlice::getNumInputStreams() const
{
    return numInputStreams;
}

uint64_t HashMapSlice::getNumHashMapsPerInputStream() const
{
    return numHashmapsPerInputStream;
}

const TupleBuffer* HashMapSlice::getHashMapBufferRef(const ChildBufferIndex childBufferIndex) const
{
    PRECONDITION(childBufferIndex.getRawValue() < numHashMaps, "Hash Map index out of range in hash map slice getHashMapBufferRef!");
    const auto pos = childBufferIndex.getRawValue();
    return hashMapBuffersState[pos] == HashMapBufferState::INITIALIZED ? &hashMapBuffers[pos] : nullptr;
}

const TupleBuffer*
HashMapSlice::getOrCreateHashMapBufferRef(AbstractBufferProvider& bufferProvider, const ChildBufferIndex childBufferIndex)
{
    PRECONDITION(childBufferIndex.getRawValue() < numHashMaps, "Hash Map index out of range in hash map slice loadHashMapBuffer!");
    const auto pos = childBufferIndex.getRawValue();
    /// Check whether the hash map is initialized
    if (hashMapBuffersState[pos] == HashMapBufferState::UNINITIALIZED)
    {
        /// initialize the chained hash map buffer
        /// allocate buffers for the hash maps
        const auto neededBufferSize
            = ChainedHashMap::calculateBufferSize(hashMapConfig.numberOfBuckets, hashMapConfig.bloomFilterMemAreaSize());
        /// A hash map that fits a pooled buffer takes one. Allocated unpooled, the small, long-lived hash map would share
        /// the worker thread's current unpooled chunk with short-lived allocations and keep the whole chunk alive for as
        /// long as the slice lives.
        auto childBuffer = neededBufferSize <= bufferProvider.getBufferSize() ? bufferProvider.getBufferBlocking()
                                                                              : getBuffer(neededBufferSize, bufferProvider);
        /// initialize chained hash map i
        ChainedHashMap::init(childBuffer, hashMapConfig);
        hashMapBuffers[pos] = childBuffer;
        hashMapBuffersState[pos] = HashMapBufferState::INITIALIZED;
    }
    return &hashMapBuffers[pos];
}
}
