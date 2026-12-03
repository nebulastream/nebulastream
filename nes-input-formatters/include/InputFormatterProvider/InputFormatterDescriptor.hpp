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

#include <cstdint>
#include <expected>
#include <ostream>
#include <string>
#include <string_view>

#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/Enums/EnumWrapper.hpp>
#include <Identifiers/Identifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/Any.hpp>
#include <Util/Logger/Formatter.hpp>
#include <Util/ReflectionFwd.hpp>
#include <Util/Variant.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

/// How the input formatter of a source runs.
/// PARALLEL formats the buffers of one source on all worker threads, in any order, and joins tuples that span buffers afterwards.
/// It needs a format in which a tuple's start can be found without the bytes before it, e.g. after a CSV line break.
/// SEQUENTIAL formats them in the source thread, in stream order, and keeps an unfinished tuple until the next buffer completes it.
enum class InputFormatterExecution : uint8_t
{
    PARALLEL,
    SEQUENTIAL,
};

/// The execution that a source's configuration requests.
/// AUTO runs a format in parallel if the format allows it, and sequentially otherwise.
enum class InputFormatterExecutionOption : uint8_t
{
    AUTO,
    PARALLEL,
    SEQUENTIAL,
};

/// Describes a configured input formatter instance: its type name plus the formatter-defined
/// config struct (e.g. CSVInputFormatterConfig), type-erased. The config is produced by the
/// formatter's InputFormatterConfigRegistry entry, so the formatter factory can safely any_cast
/// it back; serialization also goes through that entry. The NATIVE format carries no config,
/// represented by an empty std::any.
class InputFormatterDescriptor final
{
public:
    /// Decides the execution when the source is created, so that the plan states it and a wrong option fails the statement.
    /// Fails if the option is PARALLEL, but the format cannot find where a tuple starts.
    static std::expected<InputFormatterDescriptor, Exception>
    create(Identifier inputFormatterType, ExplicitAny config, InputFormatterExecutionOption execution);

    /// NATIVE data are tuples already, so no formatter runs on them and the execution does not matter.
    static InputFormatterDescriptor native();

    friend std::ostream& operator<<(std::ostream& out, const InputFormatterDescriptor& inputFormatterDescriptor);

    [[nodiscard]] const Identifier& getInputFormatterType() const;

    /// NATIVE data are tuples already, so a source in this format needs no input formatter.
    [[nodiscard]] bool isNative() const;

    [[nodiscard]] const ExplicitAny& getConfig() const;

    [[nodiscard]] InputFormatterExecution getExecution() const;

    /// NOLINTNEXTLINE(bugprone-throwing-static-initialization) - process aborts anyway if config schema setup throws at startup
    static inline auto TYPE_FIELD = ConfigField<Identifier>{
        Identifier::parse("TYPE"),
        "The type of the InputFormatter.",
        [](const ConfigLiteral& literal)
        { return tryGetOr<std::string>(literal, expectedType<std::string>()).and_then(Identifier::tryParse); }};

    /// NOLINTNEXTLINE(bugprone-throwing-static-initialization)
    static inline const ConfigField<std::string> VALUE_DESERIALIZERS{
        Identifier::parse("VALUE_DESERIALIZERS"), "Per-field value deserializer overrides", std::string{}};

    /// NOLINTNEXTLINE(bugprone-throwing-static-initialization)
    static inline const ConfigField<InputFormatterExecutionOption> EXECUTION{
        Identifier::parse("EXECUTION"),
        "One of AUTO, PARALLEL or SEQUENTIAL: whether the worker threads format the source's buffers in parallel, "
        "or the source thread formats them in stream order. AUTO chooses PARALLEL if the format allows it.",
        [](const ConfigLiteral& literal)
        {
            return tryGetOr<std::string>(literal, expectedType<std::string>())
                .and_then(
                    [](const std::string& value) -> std::expected<InputFormatterExecutionOption, Exception>
                    {
                        if (const auto execution = EnumWrapper{value}.asEnum<InputFormatterExecutionOption>())
                        {
                            return execution.value();
                        }
                        return std::unexpected{InvalidConfigParameter("Expected AUTO, PARALLEL or SEQUENTIAL, got {}", value)};
                    });
        },
        InputFormatterExecutionOption::AUTO,
        "AUTO"};

    /// NOLINTNEXTLINE(bugprone-throwing-static-initialization)
    static inline Schema<QualifiedErasedConfigField, Ordered> configSchema
        = createConfigSchema(Identifier::parse("INPUT_FORMATTER"), TYPE_FIELD, EXECUTION);

private:
    InputFormatterDescriptor(Identifier inputFormatterType, ExplicitAny config, InputFormatterExecution execution);

    friend struct Unreflector<InputFormatterDescriptor>;
    friend struct Reflector<InputFormatterDescriptor>;

    Identifier inputFormatterType;
    ExplicitAny config;
    InputFormatterExecution execution;
};

template <>
struct Reflector<InputFormatterDescriptor>
{
    Reflected operator()(const InputFormatterDescriptor& inputFormatterDescriptor, const ReflectionContext& context) const;
};

template <>
struct Unreflector<InputFormatterDescriptor>
{
    InputFormatterDescriptor operator()(const Reflected& rfl, const ReflectionContext& context) const;
};

}

FMT_OSTREAM(NES::InputFormatterDescriptor);
