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

#include <Functions/ModelLogicalFunction.hpp>

#include <cstddef>
#include <functional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <fmt/format.h>
#include <ErrorHandling.hpp>
#include <Model.hpp>

namespace NES
{

ModelLogicalFunction::ModelLogicalFunction(RegisteredModel model) : model(std::move(model))
{
}

const RegisteredModel& ModelLogicalFunction::getModel() const
{
    return model;
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static) — satisfies LogicalFunctionConcept, cannot be static
std::vector<LogicalFunction> ModelLogicalFunction::getChildren() const
{
    return {};
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static) — satisfies LogicalFunctionConcept, cannot be static
DataType ModelLogicalFunction::getDataType() const
{
    return DataTypeProvider::provideDataType(DataType::Type::UNDEFINED);
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static) — satisfies LogicalFunctionConcept, cannot be static
std::string_view ModelLogicalFunction::getType() const
{
    return NAME;
}

std::string ModelLogicalFunction::explain(ExplainVerbosity verbosity) const
{
    if (verbosity == ExplainVerbosity::Debug)
    {
        return fmt::format("ModelLogicalFunction({})", model.getName());
    }
    return model.getName();
}

ModelLogicalFunction ModelLogicalFunction::withChildren([[maybe_unused]] const std::vector<LogicalFunction>& children) const
{
    PRECONDITION(children.empty(), "ModelLogicalFunction has no child expressions");
    return *this;
}

LogicalFunction ModelLogicalFunction::withInferredDataType(TypeInferenceContext&) const
{
    return *this;
}

bool ModelLogicalFunction::operator==(const ModelLogicalFunction& rhs) const
{
    return model == rhs.model;
}

Reflected Reflector<ModelLogicalFunction>::operator()(const ModelLogicalFunction& function, const ReflectionContext& context) const
{
    return context.reflect(function.getModel());
}

ModelLogicalFunction Unreflector<ModelLogicalFunction>::operator()(const Reflected& reflected, const ReflectionContext& context) const
{
    return ModelLogicalFunction{context.unreflect<RegisteredModel>(reflected)};
}

}

size_t std::hash<NES::ModelLogicalFunction>::operator()(const NES::ModelLogicalFunction& function) const noexcept
{
    return std::hash<std::string>{}(function.getModel().getName());
}
