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
#include <string>
#include <string_view>
#include <vector>

#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/Reorderer.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/ReflectedOperator.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <UdfDescriptor.hpp>

namespace NES
{

/// A table-valued UDF in FROM: `SELECT ... FROM udf((SELECT ...))`. For each record of its child it calls the UDF once and
/// emits the records the UDF returns, zero or more: each is the input record with the UDF's columns (RETURNS TABLE) added.
/// The UDF's arguments are the child's fields of the same names. The parser creates it with the UDF name only;
/// UDFResolutionRule attaches the catalog's descriptor before schema inference. Scalar UDFs that run as an operator are
/// UDFMapLogicalOperator, a different operator.
class UDFLogicalOperator : public Reorderer, public ManagedByOperator
{
public:
    /// Unresolved: only the name, as the parser creates it.
    UDFLogicalOperator(WeakLogicalOperator self, std::string udfName);
    /// Resolved, without inferring the schema (the child's schema may not be known yet).
    UDFLogicalOperator(WeakLogicalOperator self, UdfDescriptor udf);
    /// Resolved with its child; infers the schema.
    UDFLogicalOperator(WeakLogicalOperator self, UdfDescriptor udf, LogicalOperator child);

    [[nodiscard]] const std::string& getUdfName() const;
    /// Set once UDFResolutionRule resolved the UDF.
    [[nodiscard]] const std::optional<UdfDescriptor>& getUdf() const;

    [[nodiscard]] bool operator==(const UDFLogicalOperator& rhs) const;

    [[nodiscard]] UDFLogicalOperator withTraitSet(TraitSet traitSet) const;
    [[nodiscard]] TraitSet getTraitSet() const;

    [[nodiscard]] UDFLogicalOperator withChildrenUnsafe(std::vector<LogicalOperator> children) const;
    [[nodiscard]] UDFLogicalOperator withChildren(std::vector<LogicalOperator> children) const;
    [[nodiscard]] std::vector<LogicalOperator> getChildren() const;
    [[nodiscard]] LogicalOperator getChild() const;

    [[nodiscard]] Schema<Field, Unordered> getOutputSchema() const;

    /// NOLINTNEXTLINE(readability-convert-member-functions-to-static) — satisfies LogicalOperatorConcept, cannot be static
    [[nodiscard]] std::string explain(ExplainVerbosity verbosity, OperatorId opId) const;
    /// NOLINTNEXTLINE(readability-convert-member-functions-to-static) — satisfies LogicalOperatorConcept, cannot be static
    [[nodiscard]] std::string_view getName() const noexcept;

    [[nodiscard]] UDFLogicalOperator withInferredSchema() const;

    [[nodiscard]] Schema<Field, Ordered> getOrderedOutputSchema(ChildOutputOrderProvider orderProvider) const override;

private:
    void inferLocalSchema();
    [[nodiscard]] std::vector<UnqualifiedUnboundField> columnFields() const;

    static constexpr std::string_view NAME = "UDF";

    std::string udfName;
    std::optional<UdfDescriptor> udf;
    std::optional<LogicalOperator> child;
    TraitSet traitSet;
    std::optional<Schema<UnqualifiedUnboundField, Unordered>> outputSchema;
};

template <>
struct Reflector<TypedLogicalOperator<UDFLogicalOperator>>
{
    Reflected operator()(const TypedLogicalOperator<UDFLogicalOperator>& op, const ReflectionContext& context) const;
};

template <>
struct Unreflector<TypedLogicalOperator<UDFLogicalOperator>>
{
    using ContextType = std::shared_ptr<ReflectedPlan>;
    ContextType plan;
    explicit Unreflector(ContextType plan);
    TypedLogicalOperator<UDFLogicalOperator> operator()(const Reflected& rfl, const ReflectionContext& context) const;
};

static_assert(LogicalOperatorConcept<UDFLogicalOperator>);

}

namespace NES::detail
{
struct ReflectedUDFLogicalOperator
{
    OperatorId operatorId{OperatorId::INVALID};
    Reflected udf;
};
}

template <>
struct std::hash<NES::UDFLogicalOperator>
{
    size_t operator()(const NES::UDFLogicalOperator& op) const noexcept;
};
