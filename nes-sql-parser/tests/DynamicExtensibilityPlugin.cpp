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

#include <cstdint>
#include <expected>
#include <limits>
#include <memory>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypesUtil.hpp>
#include <DataTypes/NautilusPhysicalTypeTrait.hpp>
#include <DataTypes/ScalarTypes.hpp>
#include <DataTypes/VarVal.hpp>
#include <Functions/ConstantLoweringTypeTrait.hpp>
#include <Functions/ConstantValuePhysicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Functions/UnboundFieldAccessLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <JSONValueSerializerTypeTraits.hpp>
#include <Operators/Windows/Aggregations/WindowAggregationLogicalFunction.hpp>
#include <OutputFormatters/ValueSerializerTypeTraits.hpp>
#include <Plans/BinderTargetTraits.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Plans/LogicalPlanBuilder.hpp>
#include <Plugins/PluginDescriptor.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Types/NESType.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <Util/RuntimeRegistry.hpp>
#include <WindowTypes/Measures/TimeCharacteristic.hpp>
#include <WindowTypes/Types/TimeBasedWindowType.hpp>
#include <WindowTypes/Types/TumblingWindow.hpp>
#include <fmt/format.h>
#include <nautilus/val.hpp>
#include <nautilus/val_ptr.hpp>
#include <AggregationLogicalFunctionRegistry.hpp>
#include <DataTypeRegistry.hpp>
#include <ErrorHandling.hpp>
#include <LogicalFunctionRegistry.hpp>
#include <PhysicalFunctionRegistry.hpp>
#include <ValueDeserializerTypeTraits.hpp>
#include <WindowTypeRegistry.hpp>

namespace NES
{
namespace
{

/// 1. Custom scalar `NESType`: `METERS` (backed physically by signed 64-bit integer).
struct MetersLegacyDataTypeTrait
{
    [[nodiscard]] DataType getDataType() const { return DataType{DataType::Type::INT64, DataType::NULLABLE::NOT_NULLABLE}; }

    [[nodiscard]] std::expected<std::optional<std::string>, Exception> formatConstantValue(const NESValue& value) const
    {
        if (const auto* val = value.tryGetAs<int64_t>())
        {
            return std::optional<std::string>{std::to_string(*val)};
        }
        return std::unexpected{TypeInferenceException("METERS value does not hold an int64_t payload")};
    }
};

struct MetersType
{
    static constexpr std::string_view NAME = "METERS";
    using ValueType = int64_t;

    bool operator==(const MetersType&) const = default;

    [[nodiscard]] std::expected<int64_t, Exception> construct(const NESValueParameters& params) const
    {
        if (params.size() != 1)
        {
            return std::unexpected{InvalidQuerySyntax("METERS expects exactly 1 integer argument, got {}", params.size())};
        }
        const auto argOpt = params.at(0);
        if (!argOpt.has_value())
        {
            return std::unexpected{InvalidQuerySyntax("METERS expects a positional integer argument")};
        }
        return tryExtractSignedInteger(*argOpt);
    }

    [[nodiscard]] static NESType makeNESType()
    {
        static const NESType type = NESType{MetersType{}}
                                        .withTypeTrait(ScalarTypeTrait{})
                                        .withTypeTrait(NumericTypeTrait{})
                                        .withTypeTrait(IntegerTypeTrait{.isSigned = true})
                                        .withTypeTrait(LegacyDataTypeTrait{MetersLegacyDataTypeTrait{}});
        return type;
    }
};

struct NullaryTypeConstructorBase
{
    NESType targetType;

    bool operator==(const NullaryTypeConstructorBase& other) const = default;

    [[nodiscard]] static ExpectedNESTypeArguments getExpectedArguments() { return ExpectedNESTypeArguments{}; }

    [[nodiscard]] std::expected<NESType, Exception> instantiate(const NESTypeParameters& params) const
    {
        if (!params.empty())
        {
            return std::unexpected{TypeInferenceException("Nullary type constructor expects 0 type arguments, got {}", params.size())};
        }
        return targetType;
    }
};

struct NullaryTypeConstructorEntry
{
    NESTypeConstructor underlying;

    bool operator==(const NullaryTypeConstructorEntry& other) const = default;

    [[nodiscard]] const NESTypeConstructor& getRegistryEntry() const noexcept { return underlying; }
    [[nodiscard]] static ExpectedNESTypeArguments getExpectedArguments() { return ExpectedNESTypeArguments{}; }
    [[nodiscard]] std::expected<NESType, Exception> instantiate(const NESTypeParameters& params) const
    {
        return underlying.instantiate(params);
    }
};

NESTypeConstructor makeNullaryRegisteredTypeConstructor(NESType targetType)
{
    return NESTypeConstructor{
        NullaryTypeConstructorEntry{.underlying = NESTypeConstructor{NullaryTypeConstructorBase{.targetType = std::move(targetType)}}}};
}

/// 2. Custom SQL scalar function: `TRIPLE(x)` (both LogicalFunction and PhysicalFunction).
class TripleLogicalFunction final
{
public:
    static constexpr std::string_view NAME = "Triple";

    explicit TripleLogicalFunction(LogicalFunction child) : dataType(child.getDataType()), child(std::move(child)) { }

    [[nodiscard]] bool operator==(const TripleLogicalFunction& rhs) const { return child == rhs.child && dataType == rhs.dataType; }

    [[nodiscard]] DataType getDataType() const { return dataType; }

    [[nodiscard]] LogicalFunction withInferredDataType(const Schema<Field, Unordered>& schema) const
    {
        auto inferredChild = child.withInferredDataType(schema);
        auto inferredType = requireLegacyDataType(inferResultType(inferredChild.getDataType().toNESType()));
        TripleLogicalFunction updated{std::move(inferredChild)};
        updated.dataType = inferredType;
        return updated;
    }

    [[nodiscard]] std::vector<LogicalFunction> getChildren() const { return {child}; }

    [[nodiscard]] TripleLogicalFunction withChildren(const std::vector<LogicalFunction>& children) const
    {
        PRECONDITION(children.size() == 1, "Triple expects 1 child, got {}", children.size());
        return TripleLogicalFunction{children[0]};
    }

    [[nodiscard]] std::string_view getType() const { return NAME; }

    [[nodiscard]] std::string explain(ExplainVerbosity verbosity) const
    {
        return fmt::format("TRIPLE({})", child.explain(verbosity));
    }

    static LogicalFunctionRegistryReturnType createTriple(LogicalFunctionRegistryArguments arguments)
    {
        PRECONDITION(arguments.children.size() == 1, "TRIPLE expects 1 argument, got {}", arguments.children.size());
        return TripleLogicalFunction{std::move(arguments.children[0])};
    }

    [[nodiscard]] static std::expected<NESType, Exception> inferResultType(const NESType& input)
    {
        const NESType& inner = unwrapOptionalNESType(input);
        if (!inner.hasTypeTrait<NumericTypeTrait>())
        {
            return std::unexpected{CannotInferStamp("TRIPLE expects a numeric input type")};
        }
        return input;
    }

private:
    DataType dataType;
    LogicalFunction child;
};

class TriplePhysicalFunction final
{
public:
    explicit TriplePhysicalFunction(PhysicalFunction child) : child(std::move(child)) { }

    [[nodiscard]] VarVal execute(const Record& record, ArenaRef& arena) const
    {
        const auto val = child.execute(record, arena);
        return val + val + val;
    }

    static PhysicalFunctionRegistryReturnType createTriple(PhysicalFunctionRegistryArguments arguments)
    {
        PRECONDITION(arguments.childFunctions.size() == 1, "TriplePhysicalFunction expects 1 child");
        PRECONDITION(arguments.inputNESTypes.size() == 1, "Expected inputNESTypes to be populated by FunctionProvider");
        PRECONDITION(arguments.outputNESType.has_value(), "Expected outputNESType to be populated by FunctionProvider");
        return TriplePhysicalFunction{std::move(arguments.childFunctions[0])};
    }

private:
    PhysicalFunction child;
};

/// 3. Custom wildcard aggregation function: `PLUGIN_COUNT(*)`.
class PluginCountAggregationLogicalFunction
{
public:
    static constexpr std::string_view NAME = "PluginCount";

    explicit PluginCountAggregationLogicalFunction(AggregationFieldAccess inputFunction, const bool includeNullValues)
        : inputFunction(std::move(inputFunction)), includeNullValues(includeNullValues)
    {
    }

    [[nodiscard]] PluginCountAggregationLogicalFunction withInferredType(const Schema<Field, Unordered>& schema) const
    {
        if (std::holds_alternative<TypedLogicalFunction<UnboundFieldAccessLogicalFunction>>(inputFunction))
        {
            const auto unbound = std::get<TypedLogicalFunction<UnboundFieldAccessLogicalFunction>>(inputFunction);
            const auto bound = unbound.withInferredDataType(schema).tryGetAs<FieldAccessLogicalFunction>();
            INVARIANT(bound.has_value(), "Expected bound FieldAccessLogicalFunction for PluginCount");
            return PluginCountAggregationLogicalFunction{*bound, includeNullValues};
        }
        return *this;
    }

    [[nodiscard]] std::string_view getName() const noexcept { return NAME; }

    [[nodiscard]] static DataType getAggregateType()
    {
        return DataType{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE};
    }

    [[nodiscard]] AggregationFieldAccess getInputFunction() const { return inputFunction; }
    [[nodiscard]] bool shallIncludeNullValues() const noexcept { return includeNullValues; }

    [[nodiscard]] std::string explain(ExplainVerbosity) const { return "PLUGIN_COUNT"; }

    [[nodiscard]] bool operator==(const PluginCountAggregationLogicalFunction& other) const
    {
        return inputFunction == other.inputFunction && includeNullValues == other.includeNullValues;
    }

    static AggregationLogicalFunctionRegistryReturnType create(AggregationLogicalFunctionRegistryArguments arguments)
    {
        PRECONDITION(arguments.on.size() == 1, "PLUGIN_COUNT expects 1 field argument");
        return PluginCountAggregationLogicalFunction{std::move(arguments.on[0]), arguments.includeNullValues};
    }

    [[nodiscard]] static std::expected<NESType, Exception> inferAggregateType(const NESType&)
    {
        return UInt64Type::makeNESType();
    }

private:
    AggregationFieldAccess inputFunction;
    bool includeNullValues = false;
};

/// 4. Custom unary window type: `MICRO_TUMBLING(ts, SIZE ...)`
struct MicroTumblingWindowNESType
{
    bool operator==(const MicroTumblingWindowNESType&) const = default;

    [[nodiscard]] static std::expected<UnaryWindowDefinition, Exception> construct(const NESValueParameters& params)
    {
        if (params.isNamed() || params.size() != 2)
        {
            return std::unexpected{InvalidQuerySyntax("MICRO_TUMBLING expects (timestampField, SIZE interval)")};
        }
        const auto arg0 = params.at(0).value();
        const auto* fn = arg0.tryGetAs<LogicalFunction>();
        if (fn == nullptr)
        {
            return std::unexpected{InvalidQuerySyntax("MICRO_TUMBLING first argument must be a timestamp field")};
        }
        const auto unboundTs = fn->tryGetAs<UnboundFieldAccessLogicalFunction>();
        if (!unboundTs.has_value())
        {
            return std::unexpected{InvalidQuerySyntax("MICRO_TUMBLING first argument must be an unbound field identifier")};
        }
        const auto arg1 = params.at(1).value();
        const auto* interval = arg1.tryGetAs<TimeInterval>();
        if (interval == nullptr)
        {
            return std::unexpected{InvalidQuerySyntax("MICRO_TUMBLING second argument must be a time interval")};
        }
        return UnaryWindowDefinition{
            .windowType = Windowing::TimeBasedWindowType{Windowing::TumblingWindow{interval->measure}},
            .timeCharacteristic = Windowing::UnboundEventTimeCharacteristic{.field = *unboundTs}};
    }
};

/// 5. Dynamically announced SQL-exposed registry providing custom `FROM` (`PLUGIN_SOURCE`) and `INTO` (`PLUGIN_SINK`) targets.
class PluginBinderTargetRegistry
    : public RuntimeRegistry<PluginBinderTargetRegistry, std::string, NESTypeConstructor, /*CaseSensitive*/ false>
{
public:
    static constexpr bool EXPOSE_TO_SQL_SCOPE = true;

    static PluginBinderTargetRegistry& instance()
    {
        static PluginBinderTargetRegistry inst;
        return inst;
    }

    static std::vector<NamedNESParametrizedTypeClass> getParametrizedTypeClasses()
    {
        return {
            NamedNESParametrizedTypeClass::constant(
                QualifiedIdentifier::parse("PluginRelationalStream"), NESTypeClass::forTypeTrait<RelationalStreamTypeTrait>()),
            NamedNESParametrizedTypeClass::constant(
                QualifiedIdentifier::parse("PluginSinkTarget"), NESTypeClass::forTypeTrait<SinkTargetTypeTrait>())};
    }
};

struct PluginNamedTarget
{
    std::string targetName;
    bool operator==(const PluginNamedTarget&) const = default;
};

struct PluginSourceNESType
{
    bool operator==(const PluginSourceNESType&) const = default;

    [[nodiscard]] static std::expected<PluginNamedTarget, Exception> construct(const NESValueParameters& params)
    {
        if (params.size() != 1)
        {
            return std::unexpected{InvalidQuerySyntax("PLUGIN_SOURCE expects 1 string argument")};
        }
        const auto arg0 = params.at(0).value();
        const auto* namePtr = arg0.tryGetAs<std::string>();
        if (namePtr == nullptr)
        {
            return std::unexpected{InvalidQuerySyntax("PLUGIN_SOURCE argument must be a string literal")};
        }
        return PluginNamedTarget{.targetName = *namePtr};
    }
};

struct PluginSinkNESType
{
    bool operator==(const PluginSinkNESType&) const = default;

    [[nodiscard]] static std::expected<PluginNamedTarget, Exception> construct(const NESValueParameters& params)
    {
        if (params.size() != 1)
        {
            return std::unexpected{InvalidQuerySyntax("PLUGIN_SINK expects 1 string argument")};
        }
        const auto arg0 = params.at(0).value();
        const auto* namePtr = arg0.tryGetAs<std::string>();
        if (namePtr == nullptr)
        {
            return std::unexpected{InvalidQuerySyntax("PLUGIN_SINK argument must be a string literal")};
        }
        return PluginNamedTarget{.targetName = *namePtr};
    }
};

}
}

namespace NES
{
template <>
struct Reflector<TripleLogicalFunction>
{
    Reflected operator()(const TripleLogicalFunction&, const ReflectionContext&) const { return Reflected{}; }
};

template <>
struct Unreflector<TripleLogicalFunction>
{
    TripleLogicalFunction operator()(const Reflected&, const ReflectionContext&) const
    {
        throw CannotSerialize("Dynamic plugin TripleLogicalFunction does not implement reflection");
    }
};

template <>
struct Reflector<PluginCountAggregationLogicalFunction>
{
    Reflected operator()(const PluginCountAggregationLogicalFunction&, const ReflectionContext&) const { return Reflected{}; }
};

template <>
struct Unreflector<PluginCountAggregationLogicalFunction>
{
    PluginCountAggregationLogicalFunction operator()(const Reflected&, const ReflectionContext&) const
    {
        throw CannotSerialize("Dynamic plugin PluginCountAggregationLogicalFunction does not implement reflection");
    }
};
}

template <>
struct std::hash<NES::PluginCountAggregationLogicalFunction>
{
    size_t operator()(const NES::PluginCountAggregationLogicalFunction& fn) const noexcept
    {
        return std::hash<std::string_view>{}(fn.getName());
    }
};

namespace NES
{
namespace
{

void describeDynamicExtensibilityPlugin(PluginDescriptor& descriptor)
{
    descriptor.name = "DynamicExtensibilityPlugin";

    /// Announce the plugin's own SQL-exposed registry for custom FROM / INTO binder targets.
    descriptor.registries.push_back(provideRegistry<PluginBinderTargetRegistry>("PluginBinderTargetRegistry"));

    /// 1. Register `METERS` custom scalar type into `DataTypeRegistry`.
    const NESType metersType = MetersType::makeNESType();
    descriptor.entries.push_back(EntryProvision{
        .correspondingTypeConstructor = NamedNESTypeConstructor{
            QualifiedIdentifier::parse("METERS"), makeNullaryRegisteredTypeConstructor(metersType)},
        .registryName = QualifiedIdentifier::parse("DataTypeRegistry"),
        .optional = false});

    /// Attach external physical / lowering / formatter traits onto `METERS`.
    NautilusPhysicalTypeTrait metersNautilusTrait;
    metersNautilusTrait.inlineSizeInBytes = sizeof(int64_t);
    metersNautilusTrait.isVariableSized = false;
    metersNautilusTrait.isNullable = false;
    metersNautilusTrait.readFromMemory
        = [](const nautilus::val<int8_t*>& memRef, const bool nullable, const nautilus::val<bool>& isNull) -> VarVal
    { return VarVal{readValueFromMemRef<int64_t>(memRef), nullable, isNull}; };
    metersNautilusTrait.castFrom = [](const VarVal& val) -> VarVal
    { return VarVal{val.getRawValueAs<nautilus::val<int64_t>>(), val.isNullable(), val.isNull()}; };
    metersNautilusTrait.createMinValue = []() -> VarVal { return VarVal(nautilus::val<int64_t>(std::numeric_limits<int64_t>::min())); };
    metersNautilusTrait.createMaxValue = []() -> VarVal { return VarVal(nautilus::val<int64_t>(std::numeric_limits<int64_t>::max())); };
    descriptor.externalTraits.push_back(provideExternalTypeTrait<NautilusPhysicalTypeTrait>(metersType, std::move(metersNautilusTrait)));

    descriptor.externalTraits.push_back(provideExternalTypeTrait<ConstantLoweringTypeTrait>(
        metersType,
        ConstantLoweringTypeTrait{
            .lowerConstant = [](const NESValue& value, const bool nullable, const bool isNull) -> PhysicalFunction
            {
                if (isNull)
                {
                    return ConstantInt64ValueFunction(int64_t{0}, /*nullable=*/true, /*isNull=*/true);
                }
                const auto* ptr = value.tryGetAs<int64_t>();
                PRECONDITION(ptr != nullptr, "METERS constant value must carry int64_t");
                return ConstantInt64ValueFunction(*ptr, nullable, /*isNull=*/false);
            }}));

    descriptor.externalTraits.push_back(provideExternalTypeTrait<DefaultValueDeserializerTypeTrait>(
        metersType, DefaultValueDeserializerTypeTrait{.deserializerKey = "DefaultINT64"}));
    descriptor.externalTraits.push_back(provideExternalTypeTrait<DefaultValueSerializerTypeTrait>(
        metersType, DefaultValueSerializerTypeTrait{.serializerKey = "DefaultINT64"}));
    descriptor.externalTraits.push_back(provideExternalTypeTrait<JSONValueSerializerTypeTrait>(
        metersType, JSONValueSerializerTypeTrait{.serializerKey = "JSONMETERS"}));

    /// 2. Register `TRIPLE` logical + physical scalar function.
    descriptor.entries.push_back(EntryProvision{
        .correspondingTypeConstructor = NamedNESTypeConstructor{
            QualifiedIdentifier::parse("TRIPLE"),
            logicalFunctionTypeConstructor<&TripleLogicalFunction::createTriple, &TripleLogicalFunction::inferResultType>("TRIPLE")},
        .registryName = QualifiedIdentifier::parse("LogicalFunctionRegistry"),
        .optional = false});

    descriptor.entries.push_back(EntryProvision{
        .correspondingTypeConstructor = NamedNESTypeConstructor{
            QualifiedIdentifier::parse("Triple"),
            makeDefaultNullaryRegistryTypeConstructor<PhysicalFunctionRegistry>(&TriplePhysicalFunction::createTriple)},
        .registryName = QualifiedIdentifier::parse("PhysicalFunctionRegistry"),
        .optional = false});

    /// 3. Register `PLUGIN_COUNT(*)` wildcard aggregation function (`AcceptsAsterisk = true`).
    descriptor.entries.push_back(EntryProvision{
        .correspondingTypeConstructor = NamedNESTypeConstructor{
            QualifiedIdentifier::parse("PLUGIN_COUNT"),
            aggregationLogicalFunctionTypeConstructor<
                &PluginCountAggregationLogicalFunction::create,
                &PluginCountAggregationLogicalFunction::inferAggregateType,
                /*AcceptsAsterisk=*/true>("PLUGIN_COUNT")},
        .registryName = QualifiedIdentifier::parse("AggregationLogicalFunctionRegistry"),
        .optional = false});

    /// 4. Register `MICRO_TUMBLING` custom unary window type.
    const NESType microTumblingType = NESType{MicroTumblingWindowNESType{}}.withTypeTrait(UnaryWindowTypeTrait{
        .extractDefinition = [](const NESValue& value) -> std::expected<UnaryWindowDefinition, Exception>
        {
            if (const auto* def = value.tryGetAs<UnaryWindowDefinition>())
            {
                return *def;
            }
            return std::unexpected{InvalidQuerySyntax("MICRO_TUMBLING value does not hold UnaryWindowDefinition")};
        }});
    descriptor.entries.push_back(EntryProvision{
        .correspondingTypeConstructor = NamedNESTypeConstructor{
            QualifiedIdentifier::parse("MICRO_TUMBLING"), makeNullaryRegisteredTypeConstructor(microTumblingType)},
        .registryName = QualifiedIdentifier::parse("UnaryWindowTypeRegistry"),
        .optional = false});

    /// 5. Register `PLUGIN_SOURCE` (FROM) and `PLUGIN_SINK` (INTO) into `PluginBinderTargetRegistry`.
    const NESType pluginSourceType = NESType{PluginSourceNESType{}}.withTypeTrait(RelationalStreamTypeTrait{
        .toLogicalPlan = [](const NESValue& value, const BinderResolutionContext&) -> std::expected<LogicalPlan, Exception>
        {
            const auto* target = value.tryGetAs<PluginNamedTarget>();
            if (target == nullptr)
            {
                return std::unexpected{InvalidQuerySyntax("PLUGIN_SOURCE value does not hold PluginNamedTarget")};
            }
            return LogicalPlanBuilder::createLogicalPlan(Identifier::parse(target->targetName));
        }});
    descriptor.entries.push_back(EntryProvision{
        .correspondingTypeConstructor = NamedNESTypeConstructor{
            QualifiedIdentifier::parse("PLUGIN_SOURCE"), makeNullaryRegisteredTypeConstructor(pluginSourceType)},
        .registryName = QualifiedIdentifier::parse("PluginBinderTargetRegistry"),
        .optional = false});

    const NESType pluginSinkType = NESType{PluginSinkNESType{}}.withTypeTrait(SinkTargetTypeTrait{
        .attachToPlan = [](const NESValue& value, LogicalPlan plan, const BinderResolutionContext&)
            -> std::expected<LogicalPlan, Exception>
        {
            const auto* target = value.tryGetAs<PluginNamedTarget>();
            if (target == nullptr)
            {
                return std::unexpected{InvalidQuerySyntax("PLUGIN_SINK value does not hold PluginNamedTarget")};
            }
            return LogicalPlanBuilder::addSink(Identifier::parse(target->targetName), std::move(plan));
        }});
    descriptor.entries.push_back(EntryProvision{
        .correspondingTypeConstructor = NamedNESTypeConstructor{
            QualifiedIdentifier::parse("PLUGIN_SINK"), makeNullaryRegisteredTypeConstructor(pluginSinkType)},
        .registryName = QualifiedIdentifier::parse("PluginBinderTargetRegistry"),
        .optional = false});
}

}
}

NES_DEFINE_DYNAMIC_PLUGIN(NES::describeDynamicExtensibilityPlugin)
