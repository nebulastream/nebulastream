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

#include <UnionRenamePhysicalOperator.hpp>

#include <cstddef>
#include <optional>
#include <unordered_set>
#include <utility>
#include <vector>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Interface/Record.hpp>
#include <ErrorHandling.hpp>
#include <PhysicalOperator.hpp>
#include <static.hpp>

namespace NES
{

void UnionRenamePhysicalOperator::execute(ExecutionContext& ctx, Record& record) const
{
    Record outputRecord;
    for (nautilus::static_val<size_t> i = 0; i < outputFields.size(); ++i)
    {
        outputRecord.write(outputFields.at(i), record.read(inputFields.at(i)));
    }
    executeChild(ctx, outputRecord);
}

UnionRenamePhysicalOperator::UnionRenamePhysicalOperator(
    std::vector<QualifiedIdentifier> inputFields, std::vector<QualifiedIdentifier> outputFields)
    : inputFields(std::move(inputFields)), outputFields(std::move(outputFields))
{
    INVARIANT(this->inputFields.size() == this->outputFields.size(), "Input and output fields must have the same size");
    const std::unordered_set<QualifiedIdentifier> uniqueInputs(this->inputFields.begin(), this->inputFields.end());
    PRECONDITION(uniqueInputs.size() == this->inputFields.size(), "Input field cannot be mapped twice");
    const std::unordered_set<QualifiedIdentifier> uniqueOutputs(this->outputFields.begin(), this->outputFields.end());
    PRECONDITION(uniqueOutputs.size() == this->outputFields.size(), "Output field cannot be written twice");
}

std::optional<PhysicalOperator> UnionRenamePhysicalOperator::getChild() const
{
    return child;
}

void UnionRenamePhysicalOperator::setChild(PhysicalOperator child)
{
    this->child = std::move(child);
}

}
