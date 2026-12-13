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

#include <algorithm>
#include <barrier>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <ratio>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <DataTypes/UnboundField.hpp>
#include <DataTypes/UnboundSchema.hpp>
#include <DataTypes/VarVal.hpp>
#include <Identifiers/Identifier.hpp>
#include <Interface/Hash/MurMur3HashFunction.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedEntryMemoryProvider.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMap.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMapConfig.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMapRef.hpp>
#include <Interface/HashMap/ChainedHashMap/EntryRecordsRef.hpp>
#include <Interface/HashMap/HashMap.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/PagedVector/PagedVectorRef.hpp>
#include <Interface/Record.hpp>
#include <Plugins/BuiltinPlugins.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <argparse/argparse.hpp>
#include <fmt/base.h>
#include <fmt/format.h>
#include <nautilus/Engine.hpp>
#include <ErrorHandling.hpp>
#include <options.hpp>
#include <val_arith.hpp>
#include <val_ptr.hpp>

namespace NES::Benchmarks
{
namespace
{

constexpr double NS_PER_MICROSECOND = 1e3;
constexpr size_t DEFAULT_PROBE_THREADS = 16;
constexpr size_t DEFAULT_TRIALS = 5;
constexpr uint32_t DEFAULT_PAGE_SIZE = 4096;
constexpr uint64_t DEFAULT_INLINE_RECORDS = 10;
constexpr uint64_t LEFT_PAYLOAD_SALT = 17;
constexpr uint64_t RIGHT_PAYLOAD_SALT = 99;

struct Workload
{
    std::string name;
    uint64_t distinctKeys;
    uint64_t leftPerKey;
    uint64_t rightPerKey;
    uint64_t numBuckets;
};

struct ProbeResult
{
    double medianNsPerPair;
    double bestNsPerPair;
    double throughputMPairsPerSec;
    uint64_t joinedCount;
    uint64_t checksum;
};

nautilus::engine::NautilusEngine createCompiledEngine()
{
    nautilus::engine::Options options;
    options.setOption("engine.Compilation", true);
    options.setOption("engine.backend", std::string{"mlir"});
    options.setOption("mlir.enableMultithreading", false);
    return nautilus::engine::NautilusEngine{options};
}

std::shared_ptr<BufferManager> createBenchmarkBufferManager(const uint32_t pageSize)
{
    constexpr size_t totalMemoryBytes = 1024ULL * 1024ULL * 1024ULL; /// 1 GiB
    constexpr double unpooledFraction = 0.25;
    constexpr BufferAlignment alignment{64};
    return BufferManager::create(totalMemoryBytes, unpooledFraction, alignment, pageSize, std::make_shared<NesDefaultMemoryAllocator>());
}

using InsertKernel = nautilus::engine::CompiledFunction<void(TupleBuffer*, AbstractBufferProvider*, uint64_t, uint64_t, uint64_t)>;
using ProbeKernel = nautilus::engine::CompiledFunction<void(TupleBuffer*, TupleBuffer*, uint64_t*, uint64_t*)>;

struct CompiledJoinKernels
{
    ChainedHashMapConfig config;
    nautilus::engine::NautilusEngine engine;
    InsertKernel insertFn;
    ProbeKernel probeFn;
};

/// NOLINTBEGIN(performance-unnecessary-value-param) Nautilus registerFunction requires nautilus::val parameters by value
InsertKernel registerInsertKernel(
    nautilus::engine::NautilusEngine& engine,
    const ChainedHashMapConfig& config,
    const std::shared_ptr<PagedVectorTupleLayout>& layout,
    const Record::RecordFieldIdentifier& keyField,
    const Record::RecordFieldIdentifier& payloadField,
    const Record::RecordFieldIdentifier& timestampField)
{
    return engine.registerFunction(
        std::function(
            [config, layout, keyField, payloadField, timestampField](
                nautilus::val<TupleBuffer*> mapBufferPtr,
                nautilus::val<AbstractBufferProvider*> bufferProvider,
                nautilus::val<uint64_t> key,
                nautilus::val<uint64_t> payload,
                nautilus::val<uint64_t> timestamp)
            {
                std::unordered_map<Record::RecordFieldIdentifier, VarVal> fields;
                fields.emplace(keyField, VarVal{key});
                fields.emplace(payloadField, VarVal{payload});
                fields.emplace(timestampField, VarVal{timestamp});
                const Record record{std::move(fields)};

                const auto mapBuffer = BorrowedNautilusBuffer::from(mapBufferPtr);
                ChainedHashMapRef hashMap{mapBuffer, config};
                const auto entry = hashMap.findOrCreateEntry(
                    record,
                    [&](const nautilus::val<AbstractHashMapEntry*>& newEntry)
                    {
                        const ChainedHashMapRef::ChainedEntryRef newEntryRef{newEntry, mapBuffer, config.fieldKeys, config.fieldValues};
                        EntryRecordsRef::initialize(
                            mapBuffer, newEntryRef.getValueMemArea(), layout, config.inlineRecords, config.pageSize, true, bufferProvider);
                    },
                    bufferProvider);
                const ChainedHashMapRef::ChainedEntryRef entryRef{entry, mapBuffer, config.fieldKeys, config.fieldValues};
                EntryRecordsRef records{mapBuffer, entryRef.getValueMemArea(), layout, config.inlineRecords, config.pageSize};
                records.pushBack(record, bufferProvider, true);
            }));
}

/// NOLINTNEXTLINE(readability-function-cognitive-complexity) JIT kernel mirrors HJProbePhysicalOperatorBase's nested N x N join loops
ProbeKernel registerProbeKernel(
    nautilus::engine::NautilusEngine& engine,
    const ChainedHashMapConfig& config,
    const std::shared_ptr<PagedVectorTupleLayout>& layout,
    const Record::RecordFieldIdentifier& payloadField,
    const Record::RecordFieldIdentifier& timestampField,
    const bool unhoistedLeft)
{
    return engine.registerFunction(
        std::function(
            [config, layout, payloadField, timestampField, unhoistedLeft](
                nautilus::val<TupleBuffer*> leftMapPtr,
                nautilus::val<TupleBuffer*> rightMapPtr,
                nautilus::val<uint64_t*> outCount,
                nautilus::val<uint64_t*> outChecksum)
            {
                const auto leftHashMapBuffer = BorrowedNautilusBuffer::from(leftMapPtr);
                const auto rightHashMapBuffer = BorrowedNautilusBuffer::from(rightMapPtr);
                ChainedHashMapRef leftHashMap{leftHashMapBuffer, config};
                const ChainedHashMapRef rightHashMap{rightHashMapBuffer, config};

                nautilus::val<uint64_t> count{0};
                nautilus::val<uint64_t> checksum{0};

                for (const auto rightEntry : rightHashMap)
                {
                    const ChainedHashMapRef::ChainedEntryRef rightEntryRef{
                        rightEntry, rightHashMapBuffer, config.fieldKeys, config.fieldValues};
                    const EntryRecordsRef rightRecords{
                        rightHashMapBuffer, rightEntryRef.getValueMemArea(), layout, config.inlineRecords, config.pageSize};
                    auto rightItStart = rightRecords.begin();
                    auto rightItEnd = rightRecords.end();

                    if (const auto leftEntry = leftHashMap.findEntry(rightEntryRef.entryRef); leftEntry != nullptr)
                    {
                        const ChainedHashMapRef::ChainedEntryRef leftEntryRef{
                            static_cast<nautilus::val<ChainedHashMapEntry*>>(leftEntry),
                            leftHashMapBuffer,
                            config.fieldKeys,
                            config.fieldValues};
                        const EntryRecordsRef leftRecords{
                            leftHashMapBuffer, leftEntryRef.getValueMemArea(), layout, config.inlineRecords, config.pageSize};
                        const auto leftItEnd = leftRecords.end();

                        if (unhoistedLeft)
                        {
                            for (auto leftIt = leftRecords.begin(); leftIt != leftItEnd; ++leftIt)
                            {
                                for (auto rightIt = rightItStart; rightIt != rightItEnd; ++rightIt)
                                {
                                    const auto leftRecord = *leftIt;
                                    const auto rightRecord = *rightIt;
                                    const auto leftVal = leftRecord.read(payloadField).getRawValueAs<nautilus::val<uint64_t>>();
                                    const auto rightVal = rightRecord.read(payloadField).getRawValueAs<nautilus::val<uint64_t>>();
                                    const auto tsSum = leftRecord.read(timestampField).getRawValueAs<nautilus::val<uint64_t>>()
                                        + rightRecord.read(timestampField).getRawValueAs<nautilus::val<uint64_t>>();
                                    checksum = checksum + (leftVal ^ rightVal) + tsSum;
                                    count = count + 1;
                                }
                            }
                        }
                        else
                        {
                            for (auto leftIt = leftRecords.begin(); leftIt != leftItEnd; ++leftIt)
                            {
                                const auto leftRecord = *leftIt;
                                for (auto rightIt = rightItStart; rightIt != rightItEnd; ++rightIt)
                                {
                                    const auto rightRecord = *rightIt;
                                    const auto leftVal = leftRecord.read(payloadField).getRawValueAs<nautilus::val<uint64_t>>();
                                    const auto rightVal = rightRecord.read(payloadField).getRawValueAs<nautilus::val<uint64_t>>();
                                    const auto tsSum = leftRecord.read(timestampField).getRawValueAs<nautilus::val<uint64_t>>()
                                        + rightRecord.read(timestampField).getRawValueAs<nautilus::val<uint64_t>>();
                                    checksum = checksum + (leftVal ^ rightVal) + tsSum;
                                    count = count + 1;
                                }
                            }
                        }
                    }
                }

                *outCount = count;
                *outChecksum = checksum;
            }));
}

/// NOLINTEND(performance-unnecessary-value-param)

CompiledJoinKernels
compileJoinKernels(const uint64_t requestedInlineRecords, const uint64_t numberOfBuckets, const uint64_t pageSize, const bool unhoistedLeft)
{
    const auto uint64Type = DataTypeProvider::provideDataType(DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE);
    const Record::RecordFieldIdentifier keyField{Identifier::parse("key")};
    const Record::RecordFieldIdentifier payloadField{Identifier::parse("payload")};
    const Record::RecordFieldIdentifier timestampField{Identifier::parse("ts")};
    const Schema<QualifiedUnboundField, Ordered> schema{
        QualifiedUnboundField{keyField, uint64Type},
        QualifiedUnboundField{payloadField, uint64Type},
        QualifiedUnboundField{timestampField, uint64Type},
    };

    const auto layout = std::make_shared<DefaultPagedVectorTupleLayout>(schema);
    const uint64_t tupleSize = getSizeInBytes(schema);
    const uint64_t inlineRecords = EntryRecordsRef::getEffectiveInlineRecords(schema, requestedInlineRecords, pageSize);
    const uint64_t keySize = uint64Type.getSizeInBytesWithNull();
    const uint64_t entrySize = sizeof(ChainedHashMapEntry) + keySize + EntryRecordsRef::getValueAreaSize(inlineRecords, tupleSize);
    const auto [fieldKeys, fieldValues] = ChainedEntryMemoryProvider::createFieldOffsets(schema, {keyField}, {});

    ChainedHashMapConfig config{
        .entrySize = entrySize,
        .numberOfBuckets = numberOfBuckets,
        .pageSize = std::max(pageSize, entrySize),
        .bloomFilterParams = std::nullopt,
        .fieldKeys = fieldKeys,
        .fieldValues = fieldValues,
        .hashFunction = std::make_shared<MurMur3HashFunction>(),
        .inlineRecords = inlineRecords};

    auto engine = createCompiledEngine();
    auto insertFn = registerInsertKernel(engine, config, layout, keyField, payloadField, timestampField);
    auto probeFn = registerProbeKernel(engine, config, layout, payloadField, timestampField, unhoistedLeft);

    return CompiledJoinKernels{
        .config = std::move(config), .engine = std::move(engine), .insertFn = std::move(insertFn), .probeFn = std::move(probeFn)};
}

TupleBuffer buildSideHashMap(
    BufferManager& bufferManager,
    CompiledJoinKernels& kernels,
    const uint64_t distinctKeys,
    const uint64_t recordsPerKey,
    const uint64_t payloadSalt)
{
    const auto mapBufferSize = ChainedHashMap::calculateBufferSize(kernels.config.numberOfBuckets, kernels.config.bloomFilterMemAreaSize());
    auto mapBufferOpt = bufferManager.getUnpooledBuffer(mapBufferSize);
    INVARIANT(mapBufferOpt.has_value(), "Failed to allocate unpooled ChainedHashMap buffer of size {}", mapBufferSize);
    auto mapBuffer = std::move(*mapBufferOpt);
    ChainedHashMap::init(mapBuffer, kernels.config);

    constexpr uint64_t keyHashMultiplier = 1315423911ULL;
    constexpr uint64_t recHashMultiplier = 2654435761ULL;
    constexpr uint64_t baseTimestamp = 1000ULL;

    for (uint64_t recIdx = 0; recIdx < recordsPerKey; ++recIdx)
    {
        for (uint64_t key = 0; key < distinctKeys; ++key)
        {
            const uint64_t payload = (key * keyHashMultiplier) + (recIdx * recHashMultiplier) + payloadSalt;
            const uint64_t timestamp = baseTimestamp + recIdx;
            kernels.insertFn(&mapBuffer, &bufferManager, key, payload, timestamp);
        }
    }
    return mapBuffer;
}

ProbeResult measureProbe(
    CompiledJoinKernels& kernels,
    TupleBuffer& leftMap,
    TupleBuffer& rightMap,
    const uint64_t expectedPairsPerProbe,
    const size_t numThreads,
    const size_t trials)
{
    constexpr uint64_t minPairsPerTrial = 1'000'000;
    const uint64_t repeatsPerTrial = std::max<uint64_t>(1, minPairsPerTrial / std::max<uint64_t>(1, expectedPairsPerProbe));

    uint64_t warmupCount = 0;
    uint64_t warmupChecksum = 0;
    kernels.probeFn(&leftMap, &rightMap, &warmupCount, &warmupChecksum);
    INVARIANT(
        warmupCount == expectedPairsPerProbe, "Expected {} joined pairs during warmup, but got {}", expectedPairsPerProbe, warmupCount);

    std::vector<double> nsPerPairSamples;
    std::vector<double> throughputSamples;
    nsPerPairSamples.reserve(trials);
    throughputSamples.reserve(trials);

    for (size_t trial = 0; trial < trials; ++trial)
    {
        if (numThreads <= 1)
        {
            const auto start = std::chrono::steady_clock::now();
            uint64_t count = 0;
            uint64_t checksum = 0;
            for (uint64_t rep = 0; rep < repeatsPerTrial; ++rep)
            {
                kernels.probeFn(&leftMap, &rightMap, &count, &checksum);
            }
            const auto elapsedNs = std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - start).count();
            INVARIANT(count == warmupCount, "Single-thread pair count mismatch");
            INVARIANT(checksum == warmupChecksum, "Single-thread checksum mismatch");
            const auto totalPairs = static_cast<double>(expectedPairsPerProbe * repeatsPerTrial);
            nsPerPairSamples.push_back(elapsedNs / totalPairs);
            throughputSamples.push_back((totalPairs / elapsedNs) * NS_PER_MICROSECOND);
        }
        else
        {
            std::barrier syncPoint{static_cast<std::ptrdiff_t>(numThreads)};
            std::vector<double> threadElapsedNs(numThreads, 0.0);
            std::vector<uint64_t> threadChecksums(numThreads, 0);
            std::vector<std::jthread> workers;
            workers.reserve(numThreads);

            const auto wallStart = std::chrono::steady_clock::now();
            for (size_t tid = 0; tid < numThreads; ++tid)
            {
                workers.emplace_back(
                    [&, tid]()
                    {
                        syncPoint.arrive_and_wait();
                        const auto threadStart = std::chrono::steady_clock::now();
                        uint64_t count = 0;
                        uint64_t checksum = 0;
                        for (uint64_t rep = 0; rep < repeatsPerTrial; ++rep)
                        {
                            kernels.probeFn(&leftMap, &rightMap, &count, &checksum);
                        }
                        threadElapsedNs.at(tid)
                            = std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - threadStart).count();
                        INVARIANT(count == warmupCount, "Multi-thread pair count mismatch");
                        threadChecksums.at(tid) = checksum;
                    });
            }
            workers.clear();
            const auto wallElapsedNs = std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - wallStart).count();

            double sumThreadNs = 0.0;
            for (size_t tid = 0; tid < numThreads; ++tid)
            {
                INVARIANT(threadChecksums.at(tid) == warmupChecksum, "Multi-thread checksum mismatch on thread {}", tid);
                sumThreadNs += threadElapsedNs.at(tid);
            }
            const auto pairsPerThread = static_cast<double>(expectedPairsPerProbe * repeatsPerTrial);
            const auto meanThreadNs = sumThreadNs / static_cast<double>(numThreads);
            nsPerPairSamples.push_back(meanThreadNs / pairsPerThread);
            const auto aggregatePairs = pairsPerThread * static_cast<double>(numThreads);
            throughputSamples.push_back((aggregatePairs / wallElapsedNs) * NS_PER_MICROSECOND);
        }
    }

    std::ranges::sort(nsPerPairSamples);
    std::ranges::sort(throughputSamples);
    return ProbeResult{
        .medianNsPerPair = nsPerPairSamples.at(trials / 2),
        .bestNsPerPair = nsPerPairSamples.front(),
        .throughputMPairsPerSec = throughputSamples.at(trials / 2),
        .joinedCount = warmupCount,
        .checksum = warmupChecksum};
}

int runBenchmark(int argc, char** argv)
{
    argparse::ArgumentParser program("entry-records-benchmark");
    program.add_argument("--threads")
        .help("Number of concurrent probe threads for the multi-threaded pass")
        .default_value(DEFAULT_PROBE_THREADS)
        .scan<'u', size_t>();
    program.add_argument("--trials").help("Number of timed trials per configuration").default_value(DEFAULT_TRIALS).scan<'u', size_t>();
    program.add_argument("--page-size")
        .help("BufferManager and PagedVector page size in bytes")
        .default_value(DEFAULT_PAGE_SIZE)
        .scan<'u', uint32_t>();
    program.add_argument("--inline-records")
        .help("Number of inline records stored per hash-map entry in SBO mode")
        .default_value(DEFAULT_INLINE_RECORDS)
        .scan<'u', uint64_t>();
    program.add_argument("--unhoisted-left")
        .help("Dereference *leftIt inside the inner rightIt loop (reproduces pre-fix HJProbePhysicalOperatorBase)")
        .default_value(false)
        .implicit_value(true);
    program.add_argument("--only-entry-records")
        .help("Measure only EntryRecordsRef (inlineRecords > 0), skipping the PagedVectorRef (inlineRecords = 0) baseline")
        .default_value(false)
        .implicit_value(true);
    program.add_argument("--workload-filter").help("Run only workloads whose name contains this substring").default_value(std::string{});

    program.parse_args(argc, argv);

    Logger::setupLogging("entry-records-benchmark.log", LogLevel::LOG_ERROR, false);
    loadBuiltinPlugins();

    const auto multiThreads = program.get<size_t>("--threads");
    const auto trials = std::max<size_t>(1, program.get<size_t>("--trials"));
    const auto pageSize = program.get<uint32_t>("--page-size");
    const auto sboInlineRecords = program.get<uint64_t>("--inline-records");
    const auto unhoistedLeft = program.get<bool>("--unhoisted-left");
    const auto onlyEntryRecords = program.get<bool>("--only-entry-records");
    const auto workloadFilter = program.get<std::string>("--workload-filter");

    const std::vector<Workload> workloads = {
        {.name = "1-to-1 Inline (10000 x 1 x 1)", .distinctKeys = 10'000, .leftPerKey = 1, .rightPerKey = 1, .numBuckets = 16'384},
        {.name = "Small N-to-N Inline (2000 x 5 x 5)", .distinctKeys = 2'000, .leftPerKey = 5, .rightPerKey = 5, .numBuckets = 4'096},
        {.name = "Medium Overflow (200 x 50 x 50)", .distinctKeys = 200, .leftPerKey = 50, .rightPerKey = 50, .numBuckets = 512},
        {.name = "Multi-Page Skew (10 x 600 x 600)", .distinctKeys = 10, .leftPerKey = 600, .rightPerKey = 600, .numBuckets = 64},
        {.name = "Heavy Single-Key Skew (1 x 2500 x 2500)", .distinctKeys = 1, .leftPerKey = 2'500, .rightPerKey = 2'500, .numBuckets = 16},
        {.name = "Heavy Single-Key Skew (1 x 3200 x 3200)", .distinctKeys = 1, .leftPerKey = 3'200, .rightPerKey = 3'200, .numBuckets = 16},
    };

    auto bufferManager = createBenchmarkBufferManager(pageSize);

    fmt::print(
        "EntryRecordsRef Probe Benchmark (pageSize={} B, inlineRecords={}, leftDeref={}, trials={})\n",
        pageSize,
        sboInlineRecords,
        unhoistedLeft ? "unhoisted" : "hoisted",
        trials);
    fmt::print("{:-<124}\n", "");
    fmt::print(
        "{:<40} | {:>7} | {:>16} | {:>16} | {:>10} | {:>18}\n",
        "Workload",
        "Threads",
        "PagedVec (in=0)",
        fmt::format("EntryRec (in={})", sboInlineRecords),
        "Speedup",
        "EntryRec MPairs/s");
    fmt::print("{:-<124}\n", "");

    const std::vector<size_t> threadCounts = (multiThreads > 1) ? std::vector<size_t>{1, multiThreads} : std::vector<size_t>{1};

    for (const auto& workload : workloads)
    {
        if (not workloadFilter.empty() and not workload.name.contains(workloadFilter))
        {
            continue;
        }
        const uint64_t expectedPairs = workload.distinctKeys * workload.leftPerKey * workload.rightPerKey;

        auto entryRecKernels = compileJoinKernels(sboInlineRecords, workload.numBuckets, pageSize, unhoistedLeft);
        auto erLeft = buildSideHashMap(*bufferManager, entryRecKernels, workload.distinctKeys, workload.leftPerKey, LEFT_PAYLOAD_SALT);
        auto erRight = buildSideHashMap(*bufferManager, entryRecKernels, workload.distinctKeys, workload.rightPerKey, RIGHT_PAYLOAD_SALT);

        if (onlyEntryRecords)
        {
            for (const auto threads : threadCounts)
            {
                const auto erRes = measureProbe(entryRecKernels, erLeft, erRight, expectedPairs, threads, trials);
                fmt::print(
                    "{:<40} | {:>7} | {:>16} | {:>12.2f} ns | {:>10} | {:>18.1f}\n",
                    workload.name,
                    threads,
                    "-",
                    erRes.medianNsPerPair,
                    "-",
                    erRes.throughputMPairsPerSec);
            }
            continue;
        }

        auto pagedVecKernels = compileJoinKernels(0, workload.numBuckets, pageSize, unhoistedLeft);
        auto pvLeft = buildSideHashMap(*bufferManager, pagedVecKernels, workload.distinctKeys, workload.leftPerKey, LEFT_PAYLOAD_SALT);
        auto pvRight = buildSideHashMap(*bufferManager, pagedVecKernels, workload.distinctKeys, workload.rightPerKey, RIGHT_PAYLOAD_SALT);

        for (const auto threads : threadCounts)
        {
            const auto pvRes = measureProbe(pagedVecKernels, pvLeft, pvRight, expectedPairs, threads, trials);
            const auto erRes = measureProbe(entryRecKernels, erLeft, erRight, expectedPairs, threads, trials);
            INVARIANT(
                pvRes.joinedCount == erRes.joinedCount,
                "Join count mismatch between inline=0 and inline={} on '{}': {} vs {}",
                sboInlineRecords,
                workload.name,
                pvRes.joinedCount,
                erRes.joinedCount);
            INVARIANT(
                pvRes.checksum == erRes.checksum,
                "Checksum mismatch between inline=0 and inline={} on '{}': {} vs {}",
                sboInlineRecords,
                workload.name,
                pvRes.checksum,
                erRes.checksum);

            const double speedup = pvRes.medianNsPerPair / erRes.medianNsPerPair;
            fmt::print(
                "{:<40} | {:>7} | {:>12.2f} ns | {:>12.2f} ns | {:>9.2f}x | {:>18.1f}\n",
                workload.name,
                threads,
                pvRes.medianNsPerPair,
                erRes.medianNsPerPair,
                speedup,
                erRes.throughputMPairsPerSec);
        }
    }
    fmt::print("{:-<124}\n", "");
    return EXIT_SUCCESS;
}

}
}

int main(int argc, char** argv)
{
    try
    {
        return NES::Benchmarks::runBenchmark(argc, argv);
    }
    catch (const std::exception& err)
    {
        fmt::print(stderr, "Benchmark failed: {}\n", err.what());
        return EXIT_FAILURE;
    }
    catch (...) /// NOLINT(no-raw-catch-all)
    {
        fmt::print(stderr, "Benchmark failed with unknown exception\n");
        return EXIT_FAILURE;
    }
}
