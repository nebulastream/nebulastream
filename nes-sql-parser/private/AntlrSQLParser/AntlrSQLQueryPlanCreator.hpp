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

#include <stack>
#include <string>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>
#include <AntlrSQLBaseListener.h>
#include <AntlrSQLParser.h>
#include <AntlrSQLParser/AntlrSQLHelper.hpp>
#include <Configurations/ConfigField.hpp>
#include <Identifiers/Identifier.hpp>
#include <OutputFormatters/OutputFormatterDescriptor.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/SinkConfigSchema.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <CommonParserFunctions.hpp>

namespace NES::Parsers
{

class AntlrSQLQueryPlanCreator final : public AntlrSQLBaseListener
{
    std::stack<AntlrSQLHelper> helpers;
    std::vector<
        std::variant<Identifier, std::tuple<GeneralSinkConfig, AnonymousSinkSchema, PluginSinkConfiguration, OutputFormatterDescriptor>>>
        sinks;
    std::stack<LogicalPlan> queryPlans;
    Schema<ConfigFieldDefault, Ordered> defaultConfigValues;

public:
    explicit AntlrSQLQueryPlanCreator(Schema<ConfigFieldDefault, Ordered> defaultConfigOptions);
    [[nodiscard]] LogicalPlan getQueryPlan() const;

    /// Parsing listener methods (enter/exit pairs)
    void enterPrimaryQuery(AntlrSQLParser::PrimaryQueryContext* context) override;
    void exitPrimaryQuery(AntlrSQLParser::PrimaryQueryContext* context) override;
    void enterSelectClause(AntlrSQLParser::SelectClauseContext* context) override;
    void exitSelectClause(AntlrSQLParser::SelectClauseContext* context) override;
    void enterFromClause(AntlrSQLParser::FromClauseContext* context) override;
    void exitFromClause(AntlrSQLParser::FromClauseContext* context) override;
    void exitNamedSource(AntlrSQLParser::NamedSourceContext* context) override;
    void enterWhereClause(AntlrSQLParser::WhereClauseContext* context) override;
    void exitWhereClause(AntlrSQLParser::WhereClauseContext* context) override;
    void enterComparisonOperator(AntlrSQLParser::ComparisonOperatorContext* context) override;
    void exitComparison(AntlrSQLParser::ComparisonContext* context) override;
    void enterFunctionCall(AntlrSQLParser::FunctionCallContext* context) override;
    void exitFunctionCall(AntlrSQLParser::FunctionCallContext* context) override;
    void exitCastExpression(AntlrSQLParser::CastExpressionContext* context) override;
    void enterHavingClause(AntlrSQLParser::HavingClauseContext* context) override;
    void exitHavingClause(AntlrSQLParser::HavingClauseContext* context) override;
    void enterJoinRelation(AntlrSQLParser::JoinRelationContext* context) override;
    void exitJoinRelation(AntlrSQLParser::JoinRelationContext* context) override;
    void enterWindowClause(AntlrSQLParser::WindowClauseContext* context) override;
    void exitWindowClause(AntlrSQLParser::WindowClauseContext* context) override;
    void enterGroupByClause(AntlrSQLParser::GroupByClauseContext* context) override;
    void exitGroupByClause(AntlrSQLParser::GroupByClauseContext* context) override;
    void enterJoinCriteria(AntlrSQLParser::JoinCriteriaContext* context) override;
    void enterJoinType(AntlrSQLParser::JoinTypeContext* context) override;
    void exitJoinType(AntlrSQLParser::JoinTypeContext* context) override;
    void enterSetOperation(AntlrSQLParser::SetOperationContext* context) override;
    void exitSetOperation(AntlrSQLParser::SetOperationContext* context) override;

    void enterModelInferenceRelation(AntlrSQLParser::ModelInferenceRelationContext* context) override;
    void exitModelInferenceRelation(AntlrSQLParser::ModelInferenceRelationContext* context) override;

    /// enter or exit functions (no pairs)
    void enterSinkClause(AntlrSQLParser::SinkClauseContext* context) override;
    void exitOrPredicate(AntlrSQLParser::OrPredicateContext* context) override;
    void exitAndPredicate(AntlrSQLParser::AndPredicateContext* context) override;
    void exitLogicalNotPredicate(AntlrSQLParser::LogicalNotPredicateContext* context) override;
    void exitBoolComparison(AntlrSQLParser::BoolComparisonContext* context) override;
    void exitStar(AntlrSQLParser::StarContext* context) override;
    void enterIdentifier(AntlrSQLParser::IdentifierContext* context) override;
    void enterTimeUnit(AntlrSQLParser::TimeUnitContext* context) override;
    void exitSizeParameter(AntlrSQLParser::SizeParameterContext* context) override;
    void exitAdvancebyParameter(AntlrSQLParser::AdvancebyParameterContext* context) override;
    void exitTimestampParameter(AntlrSQLParser::TimestampParameterContext* context) override;
    void exitTumblingWindow(AntlrSQLParser::TumblingWindowContext* context) override;
    void exitSlidingWindow(AntlrSQLParser::SlidingWindowContext* context) override;
    void exitNamedExpression(AntlrSQLParser::NamedExpressionContext* context) override;
    void exitArithmeticUnary(AntlrSQLParser::ArithmeticUnaryContext* context) override;
    void exitArithmeticBinary(AntlrSQLParser::ArithmeticBinaryContext* context) override;
    void exitLogicalNot(AntlrSQLParser::LogicalNotContext* context) override;
    void exitConstantDefault(AntlrSQLParser::ConstantDefaultContext* context) override;
    void exitThresholdMinSizeParameter(AntlrSQLParser::ThresholdMinSizeParameterContext* context) override;
    void enterAnonymousSource(AntlrSQLParser::AnonymousSourceContext* context) override;
    void enterDeltaSource(AntlrSQLParser::DeltaSourceContext* context) override;
    void exitDeltaExpression(AntlrSQLParser::DeltaExpressionContext* context) override;
};

}
