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

#include <AntlrSQLParser/AntlrSQLHelper.hpp>

#include <optional>
#include <tuple>
#include <utility>
#include <vector>
#include <DataTypes/UnboundField.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Operators/DeltaLogicalOperator.hpp>
#include <CommonParserFunctions.hpp>
#include <InputFormatterDescriptor.hpp>

namespace NES::Parsers
{

/// Getter and Setter for the map/list entries of each clause
std::optional<Identifier> AntlrSQLHelper::getSource() const
{
    return this->source;
}

std::optional<Identifier> AntlrSQLHelper::getSourceAlias() const
{
    return sourceAlias;
}

const std::vector<Identifier>& AntlrSQLHelper::getSourceQualifiers() const
{
    return sourceQualifiers;
}

std::vector<LogicalFunction>& AntlrSQLHelper::getWhereClauses()
{
    return whereClauses;
}

std::vector<LogicalFunction>& AntlrSQLHelper::getHavingClauses()
{
    return havingClauses;
}

/// methods to update the clauses maps/lists
void AntlrSQLHelper::setSource(Identifier sourceName)
{
    this->source = std::move(sourceName);
}

void AntlrSQLHelper::setSourceAlias(Identifier alias)
{
    sourceAlias = std::move(alias);
}

void AntlrSQLHelper::addSourceQualifier(Identifier qualifier)
{
    sourceQualifiers.emplace_back(std::move(qualifier));
}

void AntlrSQLHelper::setAnonymousSource(
    std::tuple<GeneralSourceConfig, PluginSourceConfiguration, InputFormatterDescriptor, Schema<UnqualifiedUnboundField, Ordered>>
        sourceBuilder)
{
    this->anonymousSourceConfig = std::move(sourceBuilder);
}

const std::optional<
    std::tuple<GeneralSourceConfig, PluginSourceConfiguration, InputFormatterDescriptor, Schema<UnqualifiedUnboundField, Ordered>>>&
AntlrSQLHelper::getAnonymousSourceConfig()
{
    return this->anonymousSourceConfig;
}

void AntlrSQLHelper::addWhereClause(LogicalFunction expressionNode)
{
    this->whereClauses.emplace_back(std::move(expressionNode));
}

void AntlrSQLHelper::addHavingClause(LogicalFunction expressionNode)
{
    this->havingClauses.emplace_back(std::move(expressionNode));
}

void AntlrSQLHelper::addProjection(std::optional<Identifier> identifier, LogicalFunction logicalFunction)
{
    this->projectionBuilder.emplace_back(std::move(identifier), std::move(logicalFunction));
}

std::vector<AntlrSQLHelper::Projection>& AntlrSQLHelper::getProjections()
{
    return projectionBuilder;
}

std::vector<DeltaLogicalOperator::DeltaExpression>& AntlrSQLHelper::getDeltaExpressions()
{
    return deltaExpressionBuilder;
}

}
