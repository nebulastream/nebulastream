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

#include <NetworkTopology.hpp>

#include <Identifiers/Identifiers.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>

/// NOLINTBEGIN(google-build-using-namespace, readability-identifier-length)
namespace NES
{

using namespace ::testing;

class NetworkTopologyTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite()
    {
        Logger::setupLogging("TopologyTest.log", LogLevel::LOG_DEBUG);
        NES_INFO("Setup TopologyTest class.");
    }

    static void TearDownTestSuite() { NES_INFO("Tear down TopologyTest class."); }
};

TEST_F(NetworkTopologyTest, SingleNodeTopology)
{
    const auto node = Host{"host"};
    const auto topology = NetworkTopology::create({node}, {});
    EXPECT_THAT(topology, SizeIs(1));
    EXPECT_THAT(topology.getDownstreamNodesOf(node), IsEmpty());
    EXPECT_THAT(topology.getUpstreamNodesOf(node), IsEmpty());
}

TEST_F(NetworkTopologyTest, TwoNodesWithoutUpOrDownstream)
{
    const auto node1 = Host{"node1"};
    const auto node2 = Host{"node2"};
    const auto topology = NetworkTopology::create({node1, node2}, {});
    EXPECT_THAT(topology.getDownstreamNodesOf(node1), IsEmpty());
    EXPECT_THAT(topology.getUpstreamNodesOf(node1), IsEmpty());
    EXPECT_THAT(topology.getDownstreamNodesOf(node2), IsEmpty());
    EXPECT_THAT(topology.getUpstreamNodesOf(node2), IsEmpty());
}

TEST_F(NetworkTopologyTest, TwoNodesConnection)
{
    const auto node1 = Host{"node1"};
    const auto node2 = Host{"node2"};
    const auto topology = NetworkTopology::create({node1, node2}, {{node1, node2}});
    EXPECT_THAT(topology.getUpstreamNodesOf(node1), IsEmpty());
    EXPECT_THAT(topology.getDownstreamNodesOf(node1), Contains(node2));
    EXPECT_THAT(topology.getUpstreamNodesOf(node2), Contains(node1));
    EXPECT_THAT(topology.getDownstreamNodesOf(node2), IsEmpty());
}

/// Paths
TEST_F(NetworkTopologyTest, FindPathSimpleTwoNodes)
{
    const auto node1 = Host{"node1"};
    const auto node2 = Host{"node2"};
    const auto topology = NetworkTopology::create({node1, node2}, {{node1, node2}});

    EXPECT_TRUE(topology.hasPath(node1, node2));
    auto path = topology.getPath(node1, node2);
    EXPECT_EQ(path.size(), 2);
    EXPECT_EQ(path.at(0), node1);
    EXPECT_EQ(path.at(1), node2);

    EXPECT_FALSE(topology.hasPath(node2, node1));
    EXPECT_EQ(topology.getPath(node2, node1).size(), 0);
}

TEST_F(NetworkTopologyTest, FindPathSimpleDiamondShape)
{
    const auto src = Host{"src"};
    const auto left = Host{"left"};
    const auto right = Host{"right"};
    const auto dest = Host{"dest"};
    const auto topology = NetworkTopology::create({src, left, right, dest}, {{src, left}, {src, right}, {left, dest}, {right, dest}});
    EXPECT_TRUE(topology.hasPath(src, dest));
    EXPECT_EQ(topology.getPath(src, dest).size(), 3);
}

TEST_F(NetworkTopologyTest, FindPathInComplexTopology)
{
    /// Create a complex graph structure:
    ///           src
    ///          /   \
    ///       left1 right1
    ///      /   |  /    |
    ///   left2 mid2 right2
    ///      \    |    /
    ///         dest
    const auto src = Host{"src"};
    const auto left1 = Host{"left1"};
    const auto right1 = Host{"right1"};
    const auto left2 = Host{"left2"};
    const auto mid2 = Host{"mid2"};
    const auto right2 = Host{"right2"};
    const auto dest = Host{"dest"};

    const auto topology = NetworkTopology::create(
        {src, left1, right1, left2, mid2, right2, dest},
        {{src, left1},
         {src, right1},
         {left1, left2},
         {left1, mid2},
         {right1, mid2},
         {right1, right2},
         {left2, dest},
         {mid2, dest},
         {right2, dest}});

    EXPECT_TRUE(topology.hasPath(src, dest));
    auto plan = topology.getPath(src, dest);
    EXPECT_EQ(plan.size(), 4);
}

TEST_F(NetworkTopologyTest, DetectSelfReference)
{
    const auto a = Host{"a"};
    EXPECT_THROW(NetworkTopology::create({a}, {{a, a}}), Exception);
}

TEST_F(NetworkTopologyTest, NoCycleDag)
{
    const auto a = Host{"a"};
    const auto b = Host{"b"};
    const auto c = Host{"c"};
    const auto d = Host{"d"};
    /// Diamond: a → b, a → c, b → d, c → d (no cycle)
    EXPECT_NO_THROW(auto _ = NetworkTopology::create({a, b, c, d}, {{a, b}, {a, c}, {b, d}, {c, d}}));
}

TEST_F(NetworkTopologyTest, CycleTopology)
{
    const auto a = Host{"a"};
    const auto b = Host{"b"};
    const auto c = Host{"c"};
    const auto d = Host{"d"};

    NetworkTopology topology;
    EXPECT_NO_THROW(topology = NetworkTopology::create({a, b, c, d}, {{a, b}, {b, c}, {c, d}, {d, a}}));

    EXPECT_TRUE(topology.hasPath(d, a));
    auto path1 = topology.getPath(d, a);
    EXPECT_EQ(path1.size(), 2);
    EXPECT_EQ(path1.at(0), d);
    EXPECT_EQ(path1.at(1), a);

    EXPECT_TRUE(topology.hasPath(a, d));
    auto path2 = topology.getPath(a, d);
    EXPECT_EQ(path2.size(), 4);
    EXPECT_EQ(path2.at(0), a);
    EXPECT_EQ(path2.at(1), b);
    EXPECT_EQ(path2.at(2), c);
    EXPECT_EQ(path2.at(3), d);
}

TEST_F(NetworkTopologyTest, ShortestPath)
{
    ///       a
    ///      / \
    ///     b---c
    ///     |   |
    ///     d---e
    /// (bidirectional links except c -> e and a -> b)

    const auto a = Host{"a"};
    const auto b = Host{"b"};
    const auto c = Host{"c"};
    const auto d = Host{"d"};
    const auto e = Host{"e"};
    auto topology
        = NetworkTopology::create({a, b, c, d, e}, {{a, b}, {a, c}, {c, a}, {b, c}, {c, b}, {b, d}, {d, b}, {d, e}, {e, d}, {c, e}});

    EXPECT_EQ(topology.getPath(a, e).size(), 3);
    auto path1 = topology.getPath(a, e);
    EXPECT_EQ(path1.at(0), a);
    EXPECT_EQ(path1.at(1), c);
    EXPECT_EQ(path1.at(2), e);

    EXPECT_EQ(topology.getPath(e, a).size(), 5);
    auto path2 = topology.getPath(e, a);
    EXPECT_EQ(path2.at(0), e);
    EXPECT_EQ(path2.at(1), d);
    EXPECT_EQ(path2.at(2), b);
    EXPECT_EQ(path2.at(3), c);
    EXPECT_EQ(path2.at(4), a);

    EXPECT_EQ(topology.getPath(a, b).size(), 2);
    auto path3 = topology.getPath(a, b);
    EXPECT_EQ(path3.at(0), a);
    EXPECT_EQ(path3.at(1), b);

    EXPECT_EQ(topology.getPath(b, a).size(), 3);
    auto path4 = topology.getPath(b, a);
    EXPECT_EQ(path4.at(0), b);
    EXPECT_EQ(path4.at(1), c);
    EXPECT_EQ(path4.at(2), a);
}


}

/// NOLINTEND(google-build-using-namespace, readability-identifier-length)
