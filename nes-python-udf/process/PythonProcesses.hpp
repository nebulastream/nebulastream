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

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>

#include <sys/types.h>

#include <Interface/BufferRef/ArrowBufferRef.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <PythonBatchWrapper.hpp>

/// What the implementations of the PythonProcess source share: starting and ending the processes, and where answers go.
namespace NES::PythonProcesses
{

/// The buffers the channel holds per process: more than a process takes in the retry interval of the sink, or the process runs dry
/// while the sink waits to retry. One process takes up to ~100k small batches per second, about 100 per millisecond. Covering a
/// longer interval instead needs ~1000 per process for 10 ms, which with many processes exhausted the buffer pool.
constexpr size_t BUFFERS_PER_PROCESS = 256;
/// The same limit in bytes, for buffers with large VARSIZED values, such as images: 256 buffers of 64 KB.
constexpr uint64_t BYTES_PER_PROCESS = 16ULL << 20;
/// What the channel holds per process even if the buffers are larger than that: one to take next, and one that follows it.
constexpr size_t LARGE_BUFFERS_PER_PROCESS = 2;

/// How long a source waits for a buffer before it checks for a stop request.
constexpr auto BUFFER_WAIT = std::chrono::milliseconds(25);

/// The protocol of worker.python_udf.process_protocol.
[[nodiscard]] UdfProcessProtocol protocol();

/// worker.python_udf.processes, or the number of worker threads.
[[nodiscard]] size_t numberOfProcesses();

/// A Python process and the socket to it, which is its file descriptor 3.
struct Process
{
    pid_t pid = -1;
    int socket = -1;
    /// Whether this is a UDF operator in a host process that serves several of them, see `start`. It then has no pid.
    bool hosted = false;
};

/// NES_UDF_SHARED_PROCESSES=1: the UDF operators of the worker share its processes instead of starting their own.
[[nodiscard]] bool sharedProcesses();

/// Starts a Python process that runs `program`: the python of worker.python_udf.process_venv or else venv, otherwise python3 on the
/// PATH. `sharedFd` and `poolFd`, if not -1, become the file descriptors 4 and 5 of the process. Does not wait for the program to start.
/// With sharedProcesses() and a `sharedFd`, no process starts: the host process `index` of the worker, which starts on first use, runs
/// the program next to the ones of the other UDF operators, and the socket of the result is one of the operator alone.
/// @throws CannotLoadUdf if the process cannot be started
[[nodiscard]] Process start(std::string_view program, int sharedFd = -1, int poolFd = -1, size_t index = 0);

/// Waits for the status a process sends once its program started, see generatePythonBatchWrapper.
/// @throws CannotLoadUdf with the error of the process if it failed to start
void awaitStart(const Process& process);

/// Blocking, for the start of a process.
void sendAll(const Process& process, std::span<const std::byte> bytes);
void receiveAll(const Process& process, std::span<std::byte> bytes);

/// Closes the sockets, after which a process ends once it finished the batch it works on, and waits for the processes to end, killing
/// the ones that take too long.
void end(std::span<Process> processes);

/// Where the answer body of `bodySize` bytes goes in `output`: behind its header if it fits, otherwise into a child buffer.
[[nodiscard]] ArrowBufferRef::Location
placeBody(TupleBuffer& output, uint64_t bodySize, AbstractBufferProvider& bufferProvider, const ArrowBufferRef& layout);

}
