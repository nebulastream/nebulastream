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

#include <InputFormatterDescriptor.hpp>

#include <any>
#include <expected>
#include <ostream>
#include <string>
#include <utility>
#include <variant>

#include <Identifiers/Identifier.hpp>
#include <Util/Any.hpp>
#include <Util/Reflection.hpp>
#include <fmt/format.h>
#include <magic_enum/magic_enum.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatterConfigRegistry.hpp>

namespace NES
{

namespace
{
struct ReflectedInputFormatterDescriptor
{
    Identifier inputFormatterType;
    /// The formatter-defined config struct, reflected by the formatter's InputFormatterConfigRegistry
    /// entry; empty for formats without a config (NATIVE).
    Reflected config;
    InputFormatterExecution execution{InputFormatterExecution::PARALLEL};
};
}

const Identifier& InputFormatterDescriptor::getInputFormatterType() const
{
    return inputFormatterType;
}

bool InputFormatterDescriptor::isNative() const
{
    return inputFormatterType == Identifier::parse("NATIVE");
}

const ExplicitAny& InputFormatterDescriptor::getConfig() const
{
    return config;
}

InputFormatterExecution InputFormatterDescriptor::getExecution() const
{
    return execution;
}

InputFormatterDescriptor::InputFormatterDescriptor(Identifier inputFormatterType, ExplicitAny config, InputFormatterExecution execution)
    : inputFormatterType(std::move(inputFormatterType)), config(std::move(config)), execution(execution)
{
}

std::expected<InputFormatterDescriptor, Exception>
InputFormatterDescriptor::create(Identifier inputFormatterType, ExplicitAny config, const InputFormatterExecutionOption execution)
{
    const auto configEntry = InputFormatterConfigRegistry::instance().find(inputFormatterType.asCanonicalString());
    if (not configEntry.has_value())
    {
        return std::unexpected{UnknownInputFormatterType(
            "The input formatter type '{}' is not registered. If it is a plugin, make sure you activated it.", inputFormatterType)};
    }
    const bool canRunInParallel = configEntry->canFindTupleStart(config);
    switch (execution)
    {
        case InputFormatterExecutionOption::AUTO:
            return InputFormatterDescriptor{
                std::move(inputFormatterType),
                std::move(config),
                canRunInParallel ? InputFormatterExecution::PARALLEL : InputFormatterExecution::SEQUENTIAL};
        case InputFormatterExecutionOption::PARALLEL:
            if (not canRunInParallel)
            {
                return std::unexpected{InvalidConfigParameter(
                    "The input formatter {} cannot run in parallel, because it cannot find where a tuple starts. Use the SEQUENTIAL "
                    "execution.",
                    inputFormatterType)};
            }
            return InputFormatterDescriptor{std::move(inputFormatterType), std::move(config), InputFormatterExecution::PARALLEL};
        case InputFormatterExecutionOption::SEQUENTIAL:
            return InputFormatterDescriptor{std::move(inputFormatterType), std::move(config), InputFormatterExecution::SEQUENTIAL};
    }
    std::unreachable();
}

InputFormatterDescriptor InputFormatterDescriptor::native()
{
    return InputFormatterDescriptor{
        Identifier::parse("NATIVE"), ExplicitAny{std::any{std::monostate{}}}, InputFormatterExecution::PARALLEL};
}

std::ostream& operator<<(std::ostream& out, const InputFormatterDescriptor& inputFormatterDescriptor)
{
    return out << fmt::format(
               "InputFormatterDescriptor(type: {}, execution: {})",
               inputFormatterDescriptor.getInputFormatterType(),
               magic_enum::enum_name(inputFormatterDescriptor.getExecution()));
}

Reflected Reflector<InputFormatterDescriptor>::operator()(
    const InputFormatterDescriptor& inputFormatterDescriptor, const ReflectionContext& context) const
{
    if (inputFormatterDescriptor.isNative())
    {
        return context.reflect(
            ReflectedInputFormatterDescriptor{
                .inputFormatterType = inputFormatterDescriptor.inputFormatterType,
                .config = Reflected{},
                .execution = inputFormatterDescriptor.execution});
    }

    const auto configEntry = InputFormatterConfigRegistry::instance().find(inputFormatterDescriptor.inputFormatterType.asCanonicalString());
    INVARIANT(
        configEntry.has_value(),
        "Input formatter type {} has a descriptor but no InputFormatterConfigRegistry entry",
        inputFormatterDescriptor.inputFormatterType);

    return context.reflect(
        ReflectedInputFormatterDescriptor{
            .inputFormatterType = inputFormatterDescriptor.inputFormatterType,
            .config = configEntry->reflect(inputFormatterDescriptor.config, context),
            .execution = inputFormatterDescriptor.execution});
}

InputFormatterDescriptor Unreflector<InputFormatterDescriptor>::operator()(const Reflected& rfl, const ReflectionContext& context) const
{
    auto reflectedInputFormatterDescriptor = context.unreflect<ReflectedInputFormatterDescriptor>(rfl);

    if (reflectedInputFormatterDescriptor.config.isEmpty())
    {
        return InputFormatterDescriptor{
            std::move(reflectedInputFormatterDescriptor.inputFormatterType),
            ExplicitAny{std::any{}},
            reflectedInputFormatterDescriptor.execution};
    }

    const auto configEntry
        = InputFormatterConfigRegistry::instance().find(reflectedInputFormatterDescriptor.inputFormatterType.asCanonicalString());
    if (not configEntry.has_value())
    {
        throw UnknownInputFormatterType(
            "Cannot deserialize input formatter descriptor: type {} has no InputFormatterConfigRegistry entry",
            reflectedInputFormatterDescriptor.inputFormatterType);
    }

    return InputFormatterDescriptor{
        std::move(reflectedInputFormatterDescriptor.inputFormatterType),
        ExplicitAny{configEntry->unreflect(reflectedInputFormatterDescriptor.config, context)},
        reflectedInputFormatterDescriptor.execution};
}

}
