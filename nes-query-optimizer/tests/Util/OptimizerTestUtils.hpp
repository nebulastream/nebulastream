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

#include <string>
#include <vector>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/InputFormatterLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sources/LogicalSource.hpp>
#include <Sources/SourceDescriptor.hpp>

namespace NES
{
/**
 * A library of utilities to make the validation of implemented rules easier.
 */
class OptimizerTestUtils
{
public:
    /// Returns a schema for testing. One field per name is generated, each type UINT64
    Schema<UnqualifiedUnboundField, Ordered> createSchema(const std::vector<std::string>& names);

    TypedLogicalOperator<SourceDescriptorLogicalOperator>
    createSource(std::string name, const Schema<UnqualifiedUnboundField, Ordered>& schema);
    TypedLogicalOperator<SourceDescriptorLogicalOperator> createSource(std::string name, const std::vector<std::string>& fieldNames);
    /// A CSV input formatter that parses the source's bytes. Sources without one behave like sources in the NATIVE format.
    TypedLogicalOperator<InputFormatterLogicalOperator> createInputFormatter(LogicalOperator source);
    SourceDescriptor createSourceDescriptor(const Identifier& identifier, const Schema<UnqualifiedUnboundField, Ordered>& schema);
    SourceDescriptor createSourceDescriptor(PhysicalSourceId id, const LogicalSource& logicalSource);
    SinkDescriptor createAnonymousSinkDescriptor(SinkId id);


    TypedLogicalOperator<SinkLogicalOperator>
    createSink(LogicalOperator child, std::string name, const Schema<UnqualifiedUnboundField, Ordered>& schema);
    TypedLogicalOperator<SinkLogicalOperator>
    createSink(LogicalOperator child, std::string name, const std::vector<std::string>& fieldNames);
    LogicalPlan createPlan(LogicalOperator sink);
    LogicalPlan createPlan(std::vector<LogicalOperator> sink);
    SinkDescriptor createSinkDescriptor(const Identifier& sinkName, const Schema<UnqualifiedUnboundField, Ordered>& schema);
};
}
