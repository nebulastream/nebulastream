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
#include <functional>
#include <string>
#include <string_view>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <Model.hpp>

namespace NES
{

/// Wraps a resolved `RegisteredModel` inside an `OperatorAsScalarLogicalFunction` argument list so
/// `INFER_MODEL(model, ...)` carries its resolved catalog entry through type inference,
/// operators-as-scalar-functions lifting, and plan serialization.
/// TODO #897 replace this with a typed out representation of an ml model
class ModelLogicalFunction
{
public:
    explicit ModelLogicalFunction(RegisteredModel model);

    [[nodiscard]] const RegisteredModel& getModel() const;
    [[nodiscard]] std::vector<LogicalFunction> getChildren() const;
    [[nodiscard]] DataType getDataType() const;
    [[nodiscard]] std::string_view getType() const;
    [[nodiscard]] std::string explain(ExplainVerbosity verbosity) const;
    [[nodiscard]] ModelLogicalFunction withChildren(const std::vector<LogicalFunction>& children) const;
    [[nodiscard]] LogicalFunction withInferredDataType(TypeInferenceContext& context) const;
    [[nodiscard]] bool operator==(const ModelLogicalFunction& rhs) const;

private:
    static constexpr std::string_view NAME = "Model";
    RegisteredModel model;
};

template <>
struct Reflector<ModelLogicalFunction>
{
    Reflected operator()(const ModelLogicalFunction& function, const ReflectionContext& context) const;
};

template <>
struct Unreflector<ModelLogicalFunction>
{
    ModelLogicalFunction operator()(const Reflected& reflected, const ReflectionContext& context) const;
};

static_assert(LogicalFunctionConcept<ModelLogicalFunction>);

}

template <>
struct std::hash<NES::ModelLogicalFunction>
{
    size_t operator()(const NES::ModelLogicalFunction& function) const noexcept;
};
