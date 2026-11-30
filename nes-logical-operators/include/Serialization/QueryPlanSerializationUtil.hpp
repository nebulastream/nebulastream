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

#include <memory>
#include <Plans/LogicalPlan.hpp>
#include <SerializableQueryId.pb.h>
#include <SerializableQueryPlan.pb.h>

namespace NES
{


class QueryPlanSerializationUtil
{
public:
    static SerializableQueryPlan serializeQueryPlan(const LogicalPlan& queryPlan);
    /// Every model payload of the plan keeps `payloadReservation` alive, if given.
    static LogicalPlan
    deserializeQueryPlan(const SerializableQueryPlan& serializedQueryPlan, std::shared_ptr<const void> payloadReservation = nullptr);

    static NES::SerializableQueryId serializeQueryId(const QueryId& queryId);
    static QueryId deserializeQueryId(const NES::SerializableQueryId& proto);
};
}
