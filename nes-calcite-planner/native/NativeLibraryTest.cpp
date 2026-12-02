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

#include <cstdint>
#include <string>
#include <graal_isolate.h>
#include <libnes-calcite-planner.h>
#include <nes_calcite_planner.pb.h>
#include <gtest/gtest.h>

namespace
{
/// The planner's response to the request, through the C interface of the native library.
nes::calcite::PlanResponse plan(const nes::calcite::PlanRequest& request)
{
    graal_isolate_t* isolate = nullptr;
    graal_isolatethread_t* thread = nullptr;
    EXPECT_EQ(graal_create_isolate(nullptr, &isolate, &thread), 0);
    std::string serialized = request.SerializeAsString();
    char* response = nullptr;
    long long responseLength = 0;
    EXPECT_EQ(nes_calcite_plan(thread, serialized.data(), static_cast<long long>(serialized.size()), &response, &responseLength), 0);
    nes::calcite::PlanResponse parsed;
    EXPECT_TRUE(parsed.ParseFromArray(response, static_cast<int>(responseLength)));
    nes_calcite_free(thread, response);
    graal_tear_down_isolate(thread);
    return parsed;
}
}

TEST(NativeLibraryTest, PlansAQuery)
{
    nes::calcite::PlanRequest request;
    request.set_sql("SELECT id, val * 2 AS v2 FROM s1 WHERE val > 10");
    auto* source = request.add_sources();
    source->set_name("s1");
    for (const auto& [name, type] : {std::pair{"id", nes::calcite::INT64}, std::pair{"val", nes::calcite::INT64}})
    {
        auto* field = source->add_fields();
        field->set_name(name);
        field->set_type(type);
    }
    auto* physical = source->add_physical_sources();
    physical->set_id(11);
    physical->set_format("CSV");
    physical->add_field_names("S1_ID");
    physical->add_field_names("S1_VAL");

    const auto response = plan(request);
    EXPECT_EQ(response.error(), "");
    EXPECT_FALSE(response.substrait_plan().empty());
}

TEST(NativeLibraryTest, ReportsAnInvalidQuery)
{
    nes::calcite::PlanRequest request;
    request.set_sql("SELECT nope FROM nowhere");
    const auto response = plan(request);
    EXPECT_NE(response.error(), "");
}
