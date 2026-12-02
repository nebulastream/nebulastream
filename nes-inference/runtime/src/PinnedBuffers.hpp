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

#include <cstddef>
#include <memory>
#include <optional>
#include <Runtime/TupleBuffer.hpp>
#include <Runtime/UnpooledChunksManager.hpp>

namespace NES::Gpu
{

class PinnedMemoryResource;

/// Tuple buffers in pinned host memory. The GPU writes the outputs of a model into them, and the source attaches such a buffer to its
/// row. The pipeline in front of a model writes the inputs into them, and the GPU reads them there. Neither is copied once more. All models of the process share one pool, which lives as long as a model or a
/// buffer uses it. Pinning is slow, so the memory of a released buffer stays pinned for the next one.
class PinnedBuffers
{
public:
    /// Smaller values are copied: that is cheap, and a buffer of their own is not worth it. From this size on, UnpooledChunksManager
    /// gives each buffer a chunk of its own.
    static constexpr size_t MIN_BYTES = 1024 * 1024;
    /// The most memory that the pool pins.
    static constexpr size_t MAX_PINNED_BYTES = size_t{8} << 30U;

    static std::shared_ptr<PinnedBuffers> acquire();

    /// A buffer of at least `bytes`, or nothing if `bytes` is below MIN_BYTES or the pool would exceed
    /// MAX_PINNED_BYTES. The caller then copies.
    std::optional<TupleBuffer> tryGet(size_t bytes);

    /// Whether `data` is in a buffer of this pool.
    [[nodiscard]] bool contains(const void* data) const;

    PinnedBuffers();

private:
    std::shared_ptr<PinnedMemoryResource> memory;
    UnpooledChunksManager chunks;
};

}
