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

#include <memory>

#include <gtest/gtest.h>
#include <rust/cxx.h>

#include <Configurations/Util.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <nes-network-bindings/lib.h>
#include <BaseUnitTest.hpp>
#include <SingleNodeWorker.hpp>
#include <SingleNodeWorkerConfiguration.hpp>

namespace NES
{
namespace
{
class NetworkRegistrationTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite()
    {
        Logger::setupLogging("NetworkRegistrationTest.log", LogLevel::LOG_DEBUG);
        enable_memcom();
    }
};

TEST_F(NetworkRegistrationTest, RemovingOneWorkerKeepsTheOtherAddressRegistered)
{
    auto first = defaultConfiguration<SingleNodeWorkerConfiguration>();
    first.dataAddress = "localhost:17001";
    auto second = defaultConfiguration<SingleNodeWorkerConfiguration>();
    second.dataAddress = "localhost:17002";

    const SingleNodeWorker other{second, Host{second.dataAddress}};
    {
        const SingleNodeWorker worker{first, Host{first.dataAddress}};
        EXPECT_NO_THROW(sender_instance(rust::String{first.dataAddress}));
        EXPECT_NO_THROW(receiver_instance(rust::String{first.dataAddress}));
    }
    EXPECT_THROW(sender_instance(rust::String{first.dataAddress}), rust::Error);
    EXPECT_THROW(receiver_instance(rust::String{first.dataAddress}), rust::Error);
    EXPECT_NO_THROW(sender_instance(rust::String{second.dataAddress}));
    EXPECT_NO_THROW(receiver_instance(rust::String{second.dataAddress}));
}

TEST_F(NetworkRegistrationTest, RemovingTheOldWorkerKeepsItsReplacementRegistered)
{
    auto config = defaultConfiguration<SingleNodeWorkerConfiguration>();
    config.dataAddress = "localhost:17003";
    const Host host{config.dataAddress};

    {
        auto old = std::make_unique<SingleNodeWorker>(config, host);
        const SingleNodeWorker replacement{config, host};
        old.reset();
        EXPECT_NO_THROW(sender_instance(rust::String{config.dataAddress}));
        EXPECT_NO_THROW(receiver_instance(rust::String{config.dataAddress}));
    }
    EXPECT_THROW(sender_instance(rust::String{config.dataAddress}), rust::Error);
    EXPECT_THROW(receiver_instance(rust::String{config.dataAddress}), rust::Error);
}
}
}
