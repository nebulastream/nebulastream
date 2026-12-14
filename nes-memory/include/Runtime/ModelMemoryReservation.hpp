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

#include <atomic>
#include <cstddef>
#include <memory>
#include <utility>

namespace NES
{

/// Memory a model holds outside of NES buffers (e.g. inside OpenVINO), counted against the model memory budget
/// until the reservation is destroyed. Nothing is allocated.
class ModelMemoryReservation
{
public:
    ModelMemoryReservation(std::shared_ptr<std::atomic<size_t>> reservedBytes, size_t bytes)
        : reservedBytes(std::move(reservedBytes)), bytes(bytes)
    {
    }

    ModelMemoryReservation(const ModelMemoryReservation&) = delete;
    ModelMemoryReservation& operator=(const ModelMemoryReservation&) = delete;

    ModelMemoryReservation(ModelMemoryReservation&& other) noexcept
        : reservedBytes(std::move(other.reservedBytes)), bytes(std::exchange(other.bytes, 0))
    {
    }

    ModelMemoryReservation& operator=(ModelMemoryReservation&& other) noexcept
    {
        if (this != &other)
        {
            release();
            reservedBytes = std::move(other.reservedBytes);
            bytes = std::exchange(other.bytes, 0);
        }
        return *this;
    }

    ~ModelMemoryReservation() { release(); }

    [[nodiscard]] size_t getBytes() const { return bytes; }

private:
    void release()
    {
        if (reservedBytes)
        {
            reservedBytes->fetch_sub(bytes, std::memory_order_relaxed);
            reservedBytes.reset();
        }
    }

    /// Shared with the BufferManager, so a reservation can outlive it.
    std::shared_ptr<std::atomic<size_t>> reservedBytes;
    size_t bytes;
};

}
