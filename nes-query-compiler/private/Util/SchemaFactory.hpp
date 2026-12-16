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
#include <unordered_map>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>

namespace NES
{
class TraitSet;


Schema<QualifiedUnboundField, Ordered> createSchemaFromTraits(
    const std::unordered_map<UnqualifiedUnboundField, QualifiedIdentifier>& fieldMappings,
    const Schema<UnqualifiedUnboundField, Ordered>& fieldOrdering);

Schema<QualifiedUnboundField, Ordered> createPhysicalOutputSchema(const TraitSet& traitSet);

/// Throws TuplesTooLargeForPipelineBufferSize if one tuple of the schema does not fit into a pipeline buffer.
void checkTupleFitsInPipelineBuffer(const Schema<QualifiedUnboundField, Ordered>& schema, uint64_t bufferSize);

}
