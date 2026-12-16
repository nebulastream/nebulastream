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

/// Model-checking harness for NonBlockingMonotonicSeqQueue with GenMC (https://github.com/MPI-SWS/genmc).
/// GenMC explores all executions of a small program under the RC11 memory model. Not part of the CMake build;
/// run it with run_genmc.sh in this directory.
///
/// Each scenario (compile flag -DSCENARIO=<n>) starts a few threads with one or two emplace calls each. Asserted:
/// - Safety: a value a thread reads is 0 or the value of an input whose sequence number and all earlier ones had all
///   chunks started (ghost flags set before each emplace).
/// - A thread never reads a smaller value than it read before.
/// - After all threads end, the value is the maximum of all inputs (no lost overflow drain).
/// Small rings (capacity 1 or 2) force slot reuse and the overflow path.
/// run_genmc.sh bounds every loop (-unroll), so the result is a bounded proof: all executions in which no loop runs more
/// often than the bound.

#include <cassert>
#include <cstdint>
#include <cstdlib>
#include <atomic>
#include <new>
#include <pthread.h>

#include <Sequencing/NonBlockingMonotonicSeqQueue.hpp>

/// GenMC runs LLVM IR and cannot call compiled libstdc++ code, so allocation, the mutex and the map are replaced.
void* operator new(std::size_t size)
{
    return std::malloc(size);
}

void operator delete(void* pointer) noexcept
{
    std::free(pointer);
}

void operator delete(void* pointer, std::size_t) noexcept
{
    std::free(pointer);
}

/// The queue has members with alignas(64). Alignment does not matter to the model checker, so plain malloc is enough.
void* operator new(std::size_t size, std::align_val_t)
{
    return std::malloc(size);
}

void operator delete(void* pointer, std::align_val_t) noexcept
{
    std::free(pointer);
}

void operator delete(void* pointer, std::size_t, std::align_val_t) noexcept
{
    std::free(pointer);
}

struct GenMCMutex
{
    pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;

    void lock() { pthread_mutex_lock(&mutex); }

    void unlock() { pthread_mutex_unlock(&mutex); }
};

/// Sorted fixed-size map with the members the queue uses. Entries never move (GenMC cannot handle struct copies done
/// with memcpy); the sort order is an array of entry indexes.
template <class Key, class Value>
struct SmallMap
{
    struct Entry
    {
        Key first;
        Value second;
    };

    static constexpr int MaxEntries = 4;
    Entry entries[MaxEntries];
    bool used[MaxEntries] = {};
    int order[MaxEntries] = {};
    int size = 0;

    struct Iterator
    {
        SmallMap* map;
        int position;
        Entry* operator->() const { return &map->entries[map->order[position]]; }
        bool operator!=(const Iterator& other) const { return position != other.position; }
    };

    Iterator begin() { return {this, 0}; }

    Iterator end() { return {this, size}; }

    struct Inserted
    {
        Iterator first;
        bool second;
    };

    Inserted try_emplace(Key key)
    {
        int position = 0;
        while (position < size && entries[order[position]].first < key)
        {
            ++position;
        }
        if (position < size && entries[order[position]].first == key)
        {
            return {{this, position}, false};
        }
        assert(size < MaxEntries);
        int free = 0;
        while (used[free])
        {
            ++free;
        }
        used[free] = true;
        entries[free].first = key;
        new (&entries[free].second) Value();
        for (int j = size; j > position; --j)
        {
            order[j] = order[j - 1];
        }
        order[position] = free;
        ++size;
        return {{this, position}, true};
    }

    Iterator erase(Iterator it)
    {
        used[order[it.position]] = false;
        for (int j = it.position; j + 1 < size; ++j)
        {
            order[j] = order[j + 1];
        }
        --size;
        return it;
    }
};

struct GenMCPlatform
{
    static void point() { }

    using Mutex = GenMCMutex;
    template <class Key, class Value>
    using Map = SmallMap<Key, Value>;
};

#ifndef SCENARIO
#    define SCENARIO 1
#endif
#ifndef CAPACITY
#    define CAPACITY 1
#endif

using Queue = NES::Sequencing::NonBlockingMonotonicSeqQueue<uint64_t, CAPACITY, GenMCPlatform>;

struct Op
{
    uint64_t seq;
    uint64_t chunk; /// 1-based
    bool last;
    uint64_t value;
};

constexpr int MaxOpsPerThread = 2;
constexpr int MaxThreads = 3;
constexpr int MaxSeq = 4;

struct Scenario
{
    int threads;
    Op ops[MaxThreads][MaxOpsPerThread];
    int opCount[MaxThreads];
    int chunks[MaxSeq + 1]; /// number of chunks per sequence number
};

/// Values are unique, so a read value identifies its sequence number. Constant, so no struct is copied at run time.
#if SCENARIO == 1 /// seq 2 overflows (capacity 1) while seq 1 completes: the overflow handover race
static const Scenario scenario = {2, {{{2, 1, true, 20}}, {{1, 1, true, 10}}}, {1, 1}, {0, 1, 1}};
#elif SCENARIO == 2 /// three sequence numbers in reverse order on three threads
static const Scenario scenario = {3, {{{3, 1, true, 30}}, {{2, 1, true, 20}}, {{1, 1, true, 10}}}, {1, 1, 1}, {0, 1, 1, 1}};
#elif SCENARIO == 3 /// seq 1 in two chunks on two threads, seq 2 on a third
static const Scenario scenario = {3, {{{1, 1, false, 11}}, {{1, 2, true, 12}}, {{2, 1, true, 20}}}, {1, 1, 1}, {0, 2, 1}};
#elif SCENARIO == 4 /// slot reuse: thread 0 does 1 then 3, thread 1 does 2 then 4
static const Scenario scenario
    = {2, {{{1, 1, true, 10}, {3, 1, true, 30}}, {{2, 1, true, 20}, {4, 1, true, 40}}}, {2, 2}, {0, 1, 1, 1, 1}};
#elif SCENARIO == 5 /// timestamps that break the rule: seq 2 has a smaller value than seq 1
static const Scenario scenario = {2, {{{2, 1, true, 5}}, {{1, 1, true, 9}}}, {1, 1}, {0, 1, 1}};
#elif SCENARIO == 6 /// seq 2 in two chunks, both in overflow while seq 1 completes
static const Scenario scenario = {3, {{{2, 1, false, 21}}, {{2, 2, true, 22}}, {{1, 1, true, 10}}}, {1, 1, 1}, {0, 1, 2}};
#else
#    error "unknown SCENARIO"
#endif

static Queue* queue;
/// Ghost state: started[seq] counts the chunks of seq whose emplace has started.
static std::atomic<int> started[MaxSeq + 1];

static uint64_t seqOfValue(uint64_t value)
{
    for (int t = 0; t < scenario.threads; ++t)
    {
        for (int i = 0; i < scenario.opCount[t]; ++i)
        {
            if (scenario.ops[t][i].value == value)
            {
                return scenario.ops[t][i].seq;
            }
        }
    }
    std::abort();
    return 0;
}

static void* worker(void* arg)
{
    const auto t = static_cast<int>(reinterpret_cast<intptr_t>(arg));
    uint64_t lastRead = 0;
    for (int i = 0; i < scenario.opCount[t]; ++i)
    {
        const auto& op = scenario.ops[t][i];
        started[op.seq].fetch_add(1, std::memory_order_seq_cst);
        queue->emplace(NES::SequenceData(NES::SequenceNumber(op.seq), NES::ChunkNumber(op.chunk), op.last), op.value);
        const auto value = queue->getCurrentValue();
        assert(value >= lastRead);
        lastRead = value;
        if (value != 0)
        {
            for (uint64_t seq = 1; seq <= seqOfValue(value); ++seq)
            {
                assert(started[seq].load(std::memory_order_seq_cst) == scenario.chunks[seq]);
            }
        }
    }
    return nullptr;
}

int main()
{
    queue = new Queue;
    pthread_t threads[MaxThreads];
    for (int t = 0; t < scenario.threads; ++t)
    {
        pthread_create(&threads[t], nullptr, worker, reinterpret_cast<void*>(static_cast<intptr_t>(t)));
    }
    uint64_t maxValue = 0;
    for (int t = 0; t < scenario.threads; ++t)
    {
        pthread_join(threads[t], nullptr);
        for (int i = 0; i < scenario.opCount[t]; ++i)
        {
            maxValue = scenario.ops[t][i].value > maxValue ? scenario.ops[t][i].value : maxValue;
        }
    }
    assert(queue->getCurrentValue() == maxValue);
    delete queue;
    return 0;
}
