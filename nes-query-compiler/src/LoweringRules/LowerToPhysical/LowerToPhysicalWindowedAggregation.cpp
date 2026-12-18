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

#include <LoweringRules/LowerToPhysical/LowerToPhysicalWindowedAggregation.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <numeric>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include <Aggregation/AggregationBuildPhysicalOperator.hpp>
#include <Aggregation/AggregationOperatorHandler.hpp>
#include <Aggregation/AggregationProbePhysicalOperator.hpp>
#include <Aggregation/AggregationSlice.hpp>
#include <Aggregation/Function/AggregationPhysicalFunction.hpp>
#include <Aggregation/SessionWindowOperatorHandler.hpp>
#include <Aggregation/SessionWindowProbePhysicalOperator.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <Functions/FieldAccessPhysicalFunction.hpp>
#include <Functions/FunctionProvider.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <Interface/Hash/MurMur3HashFunction.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedEntryMemoryProvider.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMap.hpp>
#include <Interface/HashMap/HashMap.hpp>
#include <Interface/PagedVector/PagedVectorRef.hpp>
#include <Interface/Record.hpp>
#include <LoweringRules/AbstractLoweringRule.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/Windows/WindowedAggregationLogicalOperator.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <SliceStore/DefaultTimeBasedSliceStore.hpp>
#include <SliceStore/Slice.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Traits/OutputOriginIdsTrait.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/SchemaFactory.hpp>
#include <Watermark/TimeFunction.hpp>
#include <Watermark/WatermarkGapThrottle.hpp>
#include <WindowTypes/Measures/TimeCharacteristic.hpp>
#include <WindowTypes/Types/SessionWindow.hpp>
#include <WindowTypes/Types/TimeBasedWindowType.hpp>
#include <magic_enum/magic_enum.hpp>

#include <DataTypes/UnboundField.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMapConfig.hpp>
#include <AggregationPhysicalFunctionRegistry.hpp>
#include <ErrorHandling.hpp>
#include <HashMapSlice.hpp>
#include <LoweringRuleRegistry.hpp>
#include <PhysicalOperator.hpp>
#include <QueryExecutionConfiguration.hpp>
#include <WindowBasedOperatorHandler.hpp>

namespace NES
{
namespace
{
std::vector<std::shared_ptr<AggregationPhysicalFunction>> getAggregationPhysicalFunctions(
    const WindowedAggregationLogicalOperator& logicalOperator,
    const QueryExecutionConfiguration& configuration,
    const std::optional<Record::RecordFieldIdentifier>& sessionTimestamp)
{
    std::vector<std::shared_ptr<AggregationPhysicalFunction>> aggregationPhysicalFunctions;
    if (sessionTimestamp)
    {
        const DataType timestampType{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE};
        const auto addBound = [&](const std::string& name, const UnqualifiedUnboundField& field)
        {
            const auto factory = AggregationPhysicalFunctionRegistry::instance().find(name);
            INVARIANT(factory.has_value(), "The {} aggregation is not registered", name);
            aggregationPhysicalFunctions.push_back((*factory)(AggregationPhysicalFunctionRegistryArguments{
                .inputType = timestampType,
                .resultType = timestampType,
                .inputFunction = FieldAccessPhysicalFunction{*sessionTimestamp},
                .resultFieldIdentifier = field.getFullyQualifiedName(),
                .tupleLayout = std::nullopt,
                .includeNullValues = true}));
        };
        addBound("Min", logicalOperator.getWindowStartField());
        addBound("Max", logicalOperator.getWindowEndField());
    }
    const auto& aggregationDescriptors = logicalOperator.getWindowAggregation();

    const auto memoryLayoutTypeTrait = logicalOperator.getChild()->getTraitSet().tryGet<MemoryLayoutTypeTrait>();
    PRECONDITION(memoryLayoutTypeTrait.has_value(), "Expected a memory layout type trait");
    const auto memoryLayoutType = memoryLayoutTypeTrait.value()->memoryLayout;
    const auto physicalInputSchema = createPhysicalOutputSchema(logicalOperator.getChild()->getTraitSet());
    auto tupleLayout = std::make_shared<DefaultPagedVectorTupleLayout>(physicalInputSchema);
    auto bufferRef = LowerSchemaProvider::lowerSchema(configuration.pageSize, physicalInputSchema, memoryLayoutType);

    for (const auto& descriptor : aggregationDescriptors)
    {
        const auto fieldIsBound
            = std::holds_alternative<TypedLogicalFunction<FieldAccessLogicalFunction>>(descriptor.function.getInputFunction());
        PRECONDITION(fieldIsBound, "Expected the aggregation function to be bound");
        const auto fieldAccessFunction = std::get<TypedLogicalFunction<FieldAccessLogicalFunction>>(descriptor.function.getInputFunction());

        auto physicalInputType = fieldAccessFunction->getDataType();
        auto physicalFinalType = descriptor.function->getAggregateType();
        auto aggregationInputFunction = QueryCompilation::FunctionProvider::lowerFunction(
            fieldAccessFunction, *logicalOperator.getChild().getTraitSet().get<FieldMappingTrait>());
        const auto resultFieldIdentifier = descriptor.name;
        auto name = descriptor.function->getName();

        auto aggregationArguments = AggregationPhysicalFunctionRegistryArguments(
            std::move(physicalInputType),
            std::move(physicalFinalType),
            std::move(aggregationInputFunction),
            resultFieldIdentifier,
            tupleLayout,
            descriptor.function.shallIncludeNullValues());
        if (const auto aggregationFactory = AggregationPhysicalFunctionRegistry::instance().find(std::string{name}))
        {
            aggregationPhysicalFunctions.push_back((*aggregationFactory)(std::move(aggregationArguments)));
        }
        else
        {
            throw UnknownAggregationType("unknown aggregation type: {}", name);
        }
    }
    return aggregationPhysicalFunctions;
}
}

LoweringRuleResultSubgraph LowerToPhysicalWindowedAggregation::apply(LogicalOperator logicalOperator)
{
    auto aggregation = logicalOperator.getAs<WindowedAggregationLogicalOperator>();
    const auto traitSet = logicalOperator.getTraitSet();
    const auto childTraitSet = aggregation->getChild().getTraitSet();

    auto outputOriginIds = traitSet.get<OutputOriginIdsTrait>();
    auto inputOriginIds = childTraitSet.get<OutputOriginIdsTrait>();
    PRECONDITION(std::ranges::size(*outputOriginIds) == 1, "Expected one output origin id");
    auto outputOriginId = (*outputOriginIds)[0];

    const auto memoryLayoutTypeTrait = traitSet.get<MemoryLayoutTypeTrait>();
    const auto memoryLayoutType = memoryLayoutTypeTrait->memoryLayout;

    PRECONDITION(
        std::holds_alternative<Windowing::BoundTimeCharacteristic>(aggregation->getCharacteristic()),
        "Expected time characteristic to be bound");

    auto handlerId = getNextOperatorHandlerId();
    auto timeFunction = TimeFunction::create(std::get<Windowing::BoundTimeCharacteristic>(aggregation->getCharacteristic()));
    auto windowType = aggregation->getWindowType();
    const auto* session = std::get_if<Windowing::SessionWindow>(&windowType.getUnderlying());
    const auto sessionTimestamp = session != nullptr
        ? std::optional<Record::RecordFieldIdentifier>{QualifiedIdentifier::create(Identifier::parse("$SESSION"), Identifier::parse("TS"))}
        : std::nullopt;
    auto aggregationPhysicalFunctions = getAggregationPhysicalFunctions(*aggregation, conf, sessionTimestamp);

    const auto physicalInputSchema = createPhysicalOutputSchema(childTraitSet);
    const auto physicalOutputSchema = createPhysicalOutputSchema(traitSet);

    const auto valueSize = std::accumulate(
        aggregationPhysicalFunctions.begin(),
        aggregationPhysicalFunctions.end(),
        0,
        [](const auto& sum, const auto& function) { return sum + function->getSizeOfStateInBytes(); });

    uint64_t keySize = 0;
    std::vector<PhysicalFunction> keyFunctions;
    auto boundGroupingKeys = aggregation->getGroupingKeys();
    for (auto& nodeFunctionKey : boundGroupingKeys)
    {
        auto loweredFunctionType = nodeFunctionKey.getDataType();
        keyFunctions.emplace_back(
            QueryCompilation::FunctionProvider::lowerFunction(
                nodeFunctionKey, *aggregation->getChild().getTraitSet().get<FieldMappingTrait>()));
        keySize += loweredFunctionType.getSizeInBytesWithNull();
    }
    const auto entrySize = sizeof(ChainedHashMapEntry) + keySize + valueSize;
    const auto numberOfBuckets = conf.numberOfPartitions;
    const auto pageSize = conf.pageSize;

    const auto fieldKeyNames
        = boundGroupingKeys | std::views::transform([](const auto& field) { return QualifiedIdentifier{field->getField().getLastName()}; });
    const auto fieldValueNames
        = aggregation->getWindowAggregation()
        | std::views::transform(
              [](const auto& projectedAggregation) -> QualifiedIdentifier
              {
                  return std::get<TypedLogicalFunction<FieldAccessLogicalFunction>>(projectedAggregation.function->getInputFunction())
                      ->getField()
                      .getLastName();
              });
    const auto& [fieldKeys, fieldValues] = ChainedEntryMemoryProvider::createFieldOffsets(
        physicalInputSchema, fieldKeyNames | std::ranges::to<std::vector>(), fieldValueNames | std::ranges::to<std::vector>());

    const auto windowMetaData = WindowMetaData{aggregation->getWindowStartField(), aggregation->getWindowEndField()};

    /// Aggregation does not benefit of using the ChainedHashMap's optional filter, so bloomFilter stays empty.
    const ChainedHashMapConfig hashMapConfig{
        .entrySize = entrySize,
        .numberOfBuckets = numberOfBuckets,
        .pageSize = pageSize,
        .bloomFilterParams = std::nullopt,
        .fieldKeys = fieldKeys,
        .fieldValues = fieldValues,
        .hashFunction = std::make_shared<MurMur3HashFunction>()};

    const auto sliceSize = session != nullptr ? session->getGap().getTime() : windowType.getSize().getTime();
    const auto slide = session != nullptr ? sliceSize : windowType.getSlide().getTime();
    auto sliceAndWindowStore = std::make_unique<DefaultTimeBasedSliceStore>(sliceSize, slide, conf.sliceCacheConfiguration);
    auto sliceStoreRef = sliceAndWindowStore->createSliceStoreRef(
        [](Slice& slice, const WorkerThreadId workerThreadId, AbstractBufferProvider& bufferProvider) -> const TupleBuffer*
        {
            auto& aggregationSlice = dynamic_cast<AggregationSlice&>(slice);
            return aggregationSlice.getOrCreateHashMapBufferRefForWorker(bufferProvider, workerThreadId);
        },
        /// NOLINTNEXTLINE(bugprone-exception-escape): dynamic_cast<ref> may throw std::bad_cast on bug; non-recoverable here.
        [hashMapConfig](WindowBasedOperatorHandler& handler, AbstractBufferProvider& bufferProvider)
        {
            auto& aggHandler = dynamic_cast<AggregationOperatorHandler&>(handler);
            const CreateNewHashMapSliceArgs hashMapSliceArgs{hashMapConfig, bufferProvider};
            return handler.getCreateNewSlicesFunction(hashMapSliceArgs);
        });
    const AggregationBuildPhysicalOperator build{
        handlerId,
        std::move(timeFunction),
        std::move(sliceStoreRef),
        aggregationPhysicalFunctions,
        hashMapConfig,
        keyFunctions,
        sessionTimestamp};

    const auto origins = *inputOriginIds | std::ranges::to<std::vector>();
    const auto maxWatermarkGap
        = watermarkGapFor(conf.maxWatermarkGapInMs, {std::get<Windowing::BoundTimeCharacteristic>(aggregation->getCharacteristic())});
    const auto [probe, handler] = [&]() -> std::pair<PhysicalOperator, std::shared_ptr<AggregationOperatorHandler>>
    {
        if (session != nullptr)
        {
            return {
                SessionWindowProbePhysicalOperator{hashMapConfig, aggregationPhysicalFunctions, handlerId, windowMetaData, sliceSize},
                std::make_shared<SessionWindowOperatorHandler>(origins, maxWatermarkGap, outputOriginId, std::move(sliceAndWindowStore))};
        }
        return {
            AggregationProbePhysicalOperator{hashMapConfig, aggregationPhysicalFunctions, handlerId, windowMetaData},
            std::make_shared<AggregationOperatorHandler>(origins, maxWatermarkGap, outputOriginId, std::move(sliceAndWindowStore))};
    }();
    auto buildWrapper = std::make_shared<PhysicalOperatorWrapper>(
        build,
        physicalInputSchema,
        physicalOutputSchema,
        memoryLayoutType,
        memoryLayoutType,
        handlerId,
        handler,
        PhysicalOperatorWrapper::PipelineLocation::EMIT);

    auto probeWrapper = std::make_shared<PhysicalOperatorWrapper>(
        probe,
        physicalInputSchema,
        physicalOutputSchema,
        memoryLayoutType,
        memoryLayoutType,
        handlerId,
        handler,
        PhysicalOperatorWrapper::PipelineLocation::SCAN,
        std::vector{buildWrapper});

    /// Creates a physical leaf for each logical leaf. Required, as this operator can have any number of sources.
    std::vector leaves(logicalOperator.getChildren().size(), buildWrapper);
    return {.root = probeWrapper, .leaves = {leaves}};
}
}
