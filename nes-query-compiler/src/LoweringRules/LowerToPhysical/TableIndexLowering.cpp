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

#include <LoweringRules/LowerToPhysical/TableIndexLowering.hpp>

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Functions/CastToTypeLogicalFunction.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/FunctionProvider.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Interface/BTree/BTree.hpp>
#include <Interface/BTree/BTreeRef.hpp>
#include <Operators/Windows/JoinFunctionSplit.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <StreamTableJoin/PendingRows.hpp>
#include <StreamTableJoin/StreamTableJoinOperatorHandler.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

namespace
{
/// Lowers `field` cast to `type` (a no-op cast is skipped), reading from a record of the join input described by `mapping`.
PhysicalFunction lowerKeyFunction(const Field& field, const DataType& type, const FieldMappingTrait& mapping)
{
    const FieldAccessLogicalFunction fieldAccess{field};
    if (field.getDataType() == type)
    {
        return QueryCompilation::FunctionProvider::lowerFunction(fieldAccess, mapping);
    }
    return QueryCompilation::FunctionProvider::lowerFunction(CastToTypeLogicalFunction{type, fieldAccess}, mapping);
}

}

LoweredEquiKeys
lowerEquiKeys(const std::vector<EquiJoinKey>& equiKeys, const FieldMappingTrait& streamMapping, const FieldMappingTrait& tableMapping)
{
    LoweredEquiKeys keys;
    for (const auto& [streamField, tableField] : equiKeys)
    {
        const auto keyType = streamField.getDataType().join(tableField.getDataType());
        INVARIANT(keyType.has_value(), "Equi-join keys must have a common type");
        keys.keyFields.emplace_back(
            QualifiedIdentifier::create(
                Identifier::parse("streamtablejoin"), Identifier::parse("key" + std::to_string(keys.keyFields.size()))),
            *keyType);
        keys.streamKeyFunctions.push_back(lowerKeyFunction(streamField, *keyType, streamMapping));
        keys.tableKeyFunctions.push_back(lowerKeyFunction(tableField, *keyType, tableMapping));
    }
    return keys;
}

PendingRowsLayout createPendingRowsLayout(const Schema<QualifiedUnboundField, Ordered>& streamSchema)
{
    const QualifiedUnboundField timestampField{pendingTimestampField(), DataTypeProvider::provideDataType(DataType::Type::UINT64)};
    const QualifiedUnboundField originField{pendingOriginField(), DataTypeProvider::provideDataType(DataType::Type::UINT64)};
    const QualifiedUnboundField sequenceField{pendingSequenceField(), DataTypeProvider::provideDataType(DataType::Type::UINT64)};
    std::vector<QualifiedUnboundField> entryFields{timestampField, originField, sequenceField};
    for (const auto& field : streamSchema)
    {
        entryFields.push_back(field);
    }
    return PendingRowsLayout{
        .entryLayout = std::make_shared<DefaultBTreeTupleLayout>(Schema<QualifiedUnboundField, Ordered>{entryFields}),
        .sortKeyLayout = std::make_shared<DefaultBTreeTupleLayout>(Schema<QualifiedUnboundField, Ordered>{std::vector{timestampField}})};
}

StreamTableJoinOperatorHandler::TableIndexFactory createBTreeIndexFactory(const uint64_t entrySize)
{
    return [entrySize](AbstractBufferProvider& bufferProvider)
    {
        auto buffer = bufferProvider.getBufferBlocking();
        BTree::init(buffer, bufferProvider.getBufferSize(), entrySize);
        return buffer;
    };
}

}
