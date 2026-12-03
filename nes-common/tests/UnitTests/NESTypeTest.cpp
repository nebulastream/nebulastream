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

#include <array>
#include <cstdint>
#include <expected>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include <Identifiers/QualifiedIdentifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Types/NESType.hpp>
#include <Types/NESTypeCatalog.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
namespace
{

struct SampleTypeTrait
{
    int rank = 0;
};

struct OtherTypeTrait
{
    std::string label;
};

struct ConstructibleIntNESType
{
    int bits = 32;
    bool operator==(const ConstructibleIntNESType&) const = default;

    [[nodiscard]] static std::expected<int64_t, Exception> construct(const NESValueParameters& params)
    {
        if (params.size() != 1)
        {
            return std::unexpected{InvalidQuerySyntax("Expected 1 arg")};
        }
        return params.at(0)->getAs<int64_t>();
    }
};

struct UnconstructibleIntNESType
{
    using ValueType = int64_t;
    int bits = 64;
    bool operator==(const UnconstructibleIntNESType&) const = default;
};

struct FixedSizeArrayNESType
{
    NESType elementType;
    int64_t length = 0;
    bool operator==(const FixedSizeArrayNESType&) const = default;

    [[nodiscard]] std::expected<std::vector<NESValue>, Exception> construct(const NESValueParameters& vals) const
    {
        if (vals.size() != static_cast<size_t>(length))
        {
            return std::unexpected{InvalidQuerySyntax("Array literal length mismatch")};
        }
        std::vector<NESValue> out;
        for (size_t i = 0; i < vals.size(); ++i)
        {
            auto item = vals.at(i).value();
            if (item.getType() != elementType)
            {
                return std::unexpected{TypeInferenceException("Array element type mismatch")};
            }
            out.push_back(std::move(item));
        }
        return out;
    }
};

struct ExactNESTypeClass
{
    NESType expected;
    bool operator==(const ExactNESTypeClass&) const = default;
    [[nodiscard]] bool validate(const NESType& candidate) const { return candidate == expected; }
};

struct FixedSizeArrayTypeConstructor
{
    const NESTypeParameter* elementTypeParam;
    const NESNonTypeParameter<int64_t>* sizeParam;

    bool operator==(const FixedSizeArrayTypeConstructor& other) const = default;

    [[nodiscard]] ExpectedNESTypeArguments getExpectedArguments() const
    {
        return createExpectedNESTypeArguments(*elementTypeParam, *sizeParam);
    }

    [[nodiscard]] std::expected<NESType, Exception> instantiate(const InstantiatedNESTypeParameters& bound) const
    {
        const auto element = bound.get(*elementTypeParam);
        const auto len = bound.get(*sizeParam);
        if (len <= 0)
        {
            return std::unexpected{TypeInferenceException("FixedSizeArray length must be positive")};
        }
        return NESType{FixedSizeArrayNESType{.elementType = element, .length = len}}
            .withTypeTrait(SampleTypeTrait{.rank = 2});
    }
};

class NESTypeTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite()
    {
        Logger::setupLogging("NESTypeTest.log", LogLevel::LOG_DEBUG);
    }
};

TEST_F(NESTypeTest, FlyweightTypeEqualityTypeTraitsAndValueConstruction)
{
    const auto i32 = NESType{ConstructibleIntNESType{.bits = 32}}.withTypeTrait(SampleTypeTrait{.rank = 4});
    const auto i64 = NESType{UnconstructibleIntNESType{.bits = 64}};

    EXPECT_EQ(i32, i32);
    EXPECT_NE(i32, i64);
    ASSERT_NE(i32.tryGetAs<ConstructibleIntNESType>(), nullptr);
    EXPECT_EQ(i32.tryGetAs<ConstructibleIntNESType>()->bits, 32);
    ASSERT_TRUE(i32.hasTypeTrait<SampleTypeTrait>());
    EXPECT_FALSE(i32.hasTypeTrait<OtherTypeTrait>());
    EXPECT_EQ(i32.tryGetTypeTrait<SampleTypeTrait>()->rank, 4);

    const auto rawArg = NESValue::create(i64, int64_t{42});
    const auto v1 = i32.construct(NESValueParameters::positional({rawArg}));
    const auto v2 = i32.construct(NESValueParameters::positional({rawArg}));
    ASSERT_TRUE(v1.has_value());
    ASSERT_TRUE(v2.has_value());
    EXPECT_EQ(*v1, *v2);
    EXPECT_EQ(v1->getAs<int64_t>(), 42);

    const auto badConstruct = i32.construct();
    EXPECT_FALSE(badConstruct.has_value());
}

TEST_F(NESTypeTest, TypeClassCombinatorsAndParameterizedArrayTypeConstructor)
{
    const auto scalarClass = NESTypeClass::forTypeTrait<SampleTypeTrait>();
    const auto otherClass = NESTypeClass::forTypeTrait<OtherTypeTrait>();
    const auto bothClass = scalarClass && otherClass;
    const auto eitherClass = scalarClass || otherClass;

    const auto elemType = NESType{UnconstructibleIntNESType{.bits = 32}}.withTypeTrait(SampleTypeTrait{.rank = 1});
    const auto nonScalarType = NESType{UnconstructibleIntNESType{.bits = 16}}.withTypeTrait(OtherTypeTrait{"x"});

    EXPECT_TRUE(scalarClass.validate(elemType));
    EXPECT_FALSE(bothClass.validate(elemType));
    EXPECT_TRUE(eitherClass.validate(elemType));
    EXPECT_TRUE(eitherClass.validate(nonScalarType));

    const auto intLiteralType = NESType{UnconstructibleIntNESType{.bits = 64}};
    const NESTypeClass positiveSizeClass{ExactNESTypeClass{.expected = intLiteralType}};

    const NESTypeParameter ELEMENT_TYPE{Identifier::parse("ELEMENT_TYPE"), "Array element type", scalarClass};
    const NESNonTypeParameter<int64_t> SIZE{Identifier::parse("SIZE"), "Array element count", positiveSizeClass};

    const NESTypeConstructor fixedSizeArrayTypeConstructor{
        FixedSizeArrayTypeConstructor{.elementTypeParam = &ELEMENT_TYPE, .sizeParam = &SIZE}};

    const auto size5 = NESValue::create(intLiteralType, int64_t{5});
    const auto arr5Exp = fixedSizeArrayTypeConstructor.instantiate(NESTypeParameters{{elemType, size5}});
    ASSERT_TRUE(arr5Exp.has_value());
    EXPECT_TRUE(scalarClass.validate(*arr5Exp));

    /// Nested array-of-array works because FixedSizeArray itself carries SampleTypeTrait!
    const auto size2 = NESValue::create(intLiteralType, int64_t{2});
    const auto nestedArrExp = fixedSizeArrayTypeConstructor.instantiate(NESTypeParameters{{*arr5Exp, size2}});
    ASSERT_TRUE(nestedArrExp.has_value());
    EXPECT_NE(*arr5Exp, *nestedArrExp);

    /// Rejects non-scalar element type via ExpectedNESTypeArguments constraint
    const auto rejectedExp = fixedSizeArrayTypeConstructor.instantiate(NESTypeParameters{{nonScalarType, size5}});
    EXPECT_FALSE(rejectedExp.has_value());
}

TEST_F(NESTypeTest, FlyweightCopyEqualityAndDuplicateNamedParameterRejection)
{
    struct NonComparablePayloadType
    {
        using ValueType = std::function<int(int)>;
        std::shared_ptr<const int> token = std::make_shared<const int>(1);
        bool operator==(const NonComparablePayloadType&) const = default;
    };

    struct SimpleTypeConstructor
    {
        int id = 7;
        bool operator==(const SimpleTypeConstructor&) const = default;
        [[nodiscard]] static std::expected<NESType, Exception> instantiate(const NESTypeParameters&)
        {
            return NESType{UnconstructibleIntNESType{.bits = 32}};
        }
    };

    const NESTypeConstructor typeConstructor{SimpleTypeConstructor{.id = 7}};
    const auto typeConstructorCopy = typeConstructor;
    EXPECT_EQ(typeConstructor, typeConstructorCopy);
    ASSERT_NE(typeConstructor.tryGetAs<SimpleTypeConstructor>(), nullptr);
    EXPECT_EQ(typeConstructor.tryGetAs<SimpleTypeConstructor>()->id, 7);

    const auto tc = NESTypeClass::forTypeTrait<SampleTypeTrait>();
    const auto tcCopy = tc;
    EXPECT_EQ(tc, tcCopy);

    const auto ptc = NESParametrizedTypeClass::constant(tc);
    const auto ptcCopy = ptc;
    EXPECT_EQ(ptc, ptcCopy);

    const auto nonComparableType = NESType{NonComparablePayloadType{}};
    const auto val = NESValue::create(nonComparableType, std::function<int(int)>{[](const int x) { return x + 1; }});
    const auto valCopy = val;
    EXPECT_EQ(val, valCopy);

    /// Duplicate named arguments are rejected by ExpectedNESValueArguments::resolve and ExpectedNESTypeArguments::resolve
    const auto intType = NESType{UnconstructibleIntNESType{.bits = 64}};
    const auto v1 = NESValue::create(intType, int64_t{1});
    const auto v2 = NESValue::create(intType, int64_t{2});
    const Schema<NamedNESValue, Ordered> dupValueSchema{
        NamedNESValue{QualifiedIdentifier::parse("A"), v1},
        NamedNESValue{QualifiedIdentifier::parse("A"), v2}};
    const NESValueParameter<int64_t> VAL_A{Identifier::parse("A"), "First int"};
    const NESValueParameter<int64_t> VAL_B{
        Identifier::parse("B"),
        "Optional second int",
        NESTypeClass::any(),
        [](const NESValue& val) -> std::expected<int64_t, Exception> { return val.getAs<int64_t>(); },
        int64_t{99}};
    const auto expectedVals = createExpectedNESValueArguments(VAL_A, VAL_B);
    EXPECT_FALSE(expectedVals.resolve(NESValueParameters::named(dupValueSchema)).has_value());

    const auto resolvedWithDefault = expectedVals.resolve(NESValueParameters::positional({v1}));
    ASSERT_TRUE(resolvedWithDefault.has_value());
    EXPECT_EQ(resolvedWithDefault->get(VAL_A), 1);
    EXPECT_EQ(resolvedWithDefault->get(VAL_B), 99);

    const Schema<NamedNESTypeParameter, Ordered> dupTypeParamSchema{
        NamedNESTypeParameter{QualifiedIdentifier::parse("A"), intType},
        NamedNESTypeParameter{QualifiedIdentifier::parse("A"), intType}};
    const NESTypeParameter PARAM_A{Identifier::parse("A"), "Required type parameter"};
    const NESOptionalTypeParameter PARAM_B{Identifier::parse("B"), "Optional type parameter"};
    const auto expected = createExpectedNESTypeArguments(PARAM_A, PARAM_B);
    EXPECT_FALSE(expected.resolve(NESTypeParameters::named(dupTypeParamSchema)).has_value());

    const auto resolvedTypeOnlyA = expected.resolve(NESTypeParameters::fromTypes({intType}));
    ASSERT_TRUE(resolvedTypeOnlyA.has_value());
    EXPECT_EQ(resolvedTypeOnlyA->get(PARAM_A), intType);
    EXPECT_FALSE(resolvedTypeOnlyA->get(PARAM_B).has_value());

    /// Higher-kinded NESTypeConstructorParameter and NESOptionalTypeConstructorParameter resolution
    const NESTypeConstructor altTypeConstructor{SimpleTypeConstructor{.id = 42}};
    const NESTypeConstructorParameter TYPE_CONSTRUCTOR_REQ{Identifier::parse("F"), "Required type constructor"};
    const NESTypeConstructorParameter TYPE_CONSTRUCTOR_DEF{Identifier::parse("G"), "Defaulted type constructor", altTypeConstructor};
    const NESOptionalTypeConstructorParameter TYPE_CONSTRUCTOR_OPT{Identifier::parse("H"), "Optional type constructor"};
    const auto expectedTypeConstructors = createExpectedNESTypeArguments(TYPE_CONSTRUCTOR_REQ, TYPE_CONSTRUCTOR_DEF, TYPE_CONSTRUCTOR_OPT);

    EXPECT_FALSE(expectedTypeConstructors.resolve(NESTypeParameters::fromTypes({intType})).has_value());
    EXPECT_FALSE(expectedTypeConstructors.resolve(NESTypeParameters::fromValues({v1})).has_value());

    const auto resolvedTypeConstructorDefaults = expectedTypeConstructors.resolve(NESTypeParameters::fromTypeConstructors({typeConstructor}));
    ASSERT_TRUE(resolvedTypeConstructorDefaults.has_value());
    EXPECT_EQ(resolvedTypeConstructorDefaults->get(TYPE_CONSTRUCTOR_REQ), typeConstructor);
    EXPECT_EQ(resolvedTypeConstructorDefaults->get(TYPE_CONSTRUCTOR_DEF), altTypeConstructor);
    EXPECT_FALSE(resolvedTypeConstructorDefaults->get(TYPE_CONSTRUCTOR_OPT).has_value());

    const auto resolvedNamedTypeConstructors = expectedTypeConstructors.resolve(NESTypeParameters::named(Schema<NamedNESTypeParameter, Ordered>{
        NamedNESTypeParameter{QualifiedIdentifier::parse("F"), typeConstructor},
        NamedNESTypeParameter{QualifiedIdentifier::parse("H"), altTypeConstructor}}));
    ASSERT_TRUE(resolvedNamedTypeConstructors.has_value());
    EXPECT_EQ(resolvedNamedTypeConstructors->get(TYPE_CONSTRUCTOR_REQ), typeConstructor);
    EXPECT_EQ(resolvedNamedTypeConstructors->get(TYPE_CONSTRUCTOR_DEF), altTypeConstructor);
    ASSERT_TRUE(resolvedNamedTypeConstructors->get(TYPE_CONSTRUCTOR_OPT).has_value());
    EXPECT_EQ(*resolvedNamedTypeConstructors->get(TYPE_CONSTRUCTOR_OPT), altTypeConstructor);
}

TEST_F(NESTypeTest, ExternalTypeTraitsDerivedRulesPointerStabilityAndRecursionGuard)
{
    struct ExternalCostTrait
    {
        int cost = 0;
    };

    struct RecursiveLoopTrait
    {
        int depth = 0;
    };

    struct WrapperNESType
    {
        NESType inner;
        bool operator==(const WrapperNESType&) const = default;
    };

    auto& catalog = NESTypeCatalog::instance();
    const auto baseType = NESType{UnconstructibleIntNESType{.bits = 128}};
    const auto wrappedOnce = NESType{WrapperNESType{.inner = baseType}};
    const auto wrappedTwice = NESType{WrapperNESType{.inner = wrappedOnce}};

    const auto costClass = NESTypeClass::forTypeTrait<ExternalCostTrait>();
    EXPECT_FALSE(baseType.hasTypeTrait<ExternalCostTrait>());
    EXPECT_FALSE(costClass.validate(baseType));

    /// 1. Exact external trait registration makes the type satisfy `NESTypeClass::forTypeTrait<T>()`.
    ASSERT_TRUE(catalog.registerExternalTypeTrait<ExternalCostTrait>(baseType, ExternalCostTrait{.cost = 10}));
    EXPECT_FALSE(catalog.registerExternalTypeTrait<ExternalCostTrait>(baseType, ExternalCostTrait{.cost = 20}, /*allowOverride=*/false));
    const auto* exactPtr = baseType.tryGetTypeTrait<ExternalCostTrait>();
    ASSERT_NE(exactPtr, nullptr);
    EXPECT_EQ(exactPtr->cost, 10);
    EXPECT_TRUE(costClass.validate(baseType));

    /// 2. Intrinsic traits always take precedence over external traits on the same type.
    const auto intrinsicType = baseType.withTypeTrait(ExternalCostTrait{.cost = 999});
    ASSERT_NE(intrinsicType.tryGetTypeTrait<ExternalCostTrait>(), nullptr);
    EXPECT_EQ(intrinsicType.tryGetTypeTrait<ExternalCostTrait>()->cost, 999);

    /// 3. Derived external trait rule lifts `ExternalCostTrait` recursively over `WrapperNESType`.
    const auto liftRuleName = QualifiedIdentifier::parse("Test.LiftExternalCost");
    ASSERT_TRUE(catalog.registerExternalTypeTraitRule<ExternalCostTrait>(
        liftRuleName,
        [](const NESType& candidate) -> std::optional<ExternalCostTrait>
        {
            const auto* wrapped = candidate.tryGetAs<WrapperNESType>();
            if (wrapped == nullptr)
            {
                return std::nullopt;
            }
            const auto* innerTrait = wrapped->inner.tryGetTypeTrait<ExternalCostTrait>();
            if (innerTrait == nullptr)
            {
                return std::nullopt;
            }
            return ExternalCostTrait{.cost = innerTrait->cost + 1};
        }));

    const auto* wrappedTwicePtr = wrappedTwice.tryGetTypeTrait<ExternalCostTrait>();
    ASSERT_NE(wrappedTwicePtr, nullptr);
    EXPECT_EQ(wrappedTwicePtr->cost, 12);
    EXPECT_TRUE(costClass.validate(wrappedTwice));

    /// 4. Overriding and unregistering retires old entries without dangling previously returned pointers.
    ASSERT_TRUE(catalog.registerExternalTypeTrait<ExternalCostTrait>(baseType, ExternalCostTrait{.cost = 50}, /*allowOverride=*/true));
    EXPECT_EQ(exactPtr->cost, 10);
    EXPECT_EQ(wrappedTwicePtr->cost, 12);
    ASSERT_NE(wrappedTwice.tryGetTypeTrait<ExternalCostTrait>(), nullptr);
    EXPECT_EQ(wrappedTwice.tryGetTypeTrait<ExternalCostTrait>()->cost, 52);

    /// 5. A self-recursive derived rule terminates safely via the thread-local recursion depth guard.
    const auto loopRuleName = QualifiedIdentifier::parse("Test.SelfLoop");
    ASSERT_TRUE(catalog.registerExternalTypeTraitRule<RecursiveLoopTrait>(
        loopRuleName,
        [](const NESType& candidate) -> std::optional<RecursiveLoopTrait>
        {
            if (const auto* inner = candidate.tryGetTypeTrait<RecursiveLoopTrait>())
            {
                return RecursiveLoopTrait{.depth = inner->depth + 1};
            }
            return std::nullopt;
        }));
    EXPECT_EQ(baseType.tryGetTypeTrait<RecursiveLoopTrait>(), nullptr);

    /// Clean up test-scoped traits and rules.
    EXPECT_TRUE(catalog.unregisterExternalTypeTraitRule(loopRuleName, std::type_index{typeid(RecursiveLoopTrait)}));
    EXPECT_TRUE(catalog.unregisterExternalTypeTraitRule(liftRuleName, std::type_index{typeid(ExternalCostTrait)}));
    EXPECT_TRUE(catalog.unregisterExternalTypeTrait<ExternalCostTrait>(baseType));
    EXPECT_FALSE(baseType.hasTypeTrait<ExternalCostTrait>());
    EXPECT_FALSE(wrappedTwice.hasTypeTrait<ExternalCostTrait>());
}

namespace
{
struct CustomToStringType
{
    int width = 0;
    static constexpr std::string_view NAME = "IGNORED_WHEN_TO_STRING_EXISTS";
    bool operator==(const CustomToStringType&) const = default;
    [[nodiscard]] std::string toString() const { return fmt::format("CUSTOM({})", width); }
};

struct StreamableOnlyType
{
    int scale = 0;
    bool operator==(const StreamableOnlyType&) const = default;
    friend std::ostream& operator<<(std::ostream& os, const StreamableOnlyType& obj)
    {
        return os << "STREAM(" << obj.scale << ")";
    }
};

struct StaticNameOnlyType
{
    static constexpr std::string_view NAME = "STATIC_NAMED";
    bool operator==(const StaticNameOnlyType&) const = default;
};

struct BareStructType
{
    bool operator==(const BareStructType&) const = default;
};
}

TEST_F(NESTypeTest, FmtFormatterAndOstreamSupport)
{
    const NESType toStringType{CustomToStringType{.width = 16}};
    const NESType streamableType{StreamableOnlyType{.scale = 3}};
    const NESType staticNamedType{StaticNameOnlyType{}};
    const NESType bareType{BareStructType{}};

    EXPECT_EQ(fmt::format("{}", toStringType), "CUSTOM(16)");
    EXPECT_EQ(fmt::format("{}", streamableType), "STREAM(3)");
    EXPECT_EQ(fmt::format("{}", staticNamedType), "STATIC_NAMED");
    EXPECT_EQ(fmt::format("{}", bareType), "BareStructType");

    /// Standard string format specifiers (alignment, width, truncation) work via `fmt::formatter<std::string_view>`.
    EXPECT_EQ(fmt::format("{:>14}", toStringType), "    CUSTOM(16)");
    EXPECT_EQ(fmt::format("{:.6}", staticNamedType), "STATIC");

    /// `operator<<` matches `toString()`.
    std::ostringstream oss;
    oss << toStringType << "|" << staticNamedType;
    EXPECT_EQ(oss.str(), "CUSTOM(16)|STATIC_NAMED");
}

}
}
