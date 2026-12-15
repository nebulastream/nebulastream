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

#include <algorithm>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include <Config/Config.hpp>
#include <Config/ConfigParser.hpp>
#include <Discovery/TestDiscovery.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <BaseUnitTest.hpp>
#include <SystestPaths.hpp>
#include <TemporaryDirectory.hpp>

namespace NES
{

namespace
{

/// These tests pass --testRoot through the parser and check the discovered test names.
/// The discovery tests set the root in the configuration directly and do not cover the parser.
/// These tests also check that the parser sets the root before it resolves -t.
class TestRootTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite() { Logger::setupLogging("TestRootTest.log", LogLevel::LOG_DEBUG); }

    /// Each test has its own directory, because the death tests run as parallel processes.
    Testing::TemporaryDirectory tempDir;

    static void writeTestFile(const std::filesystem::path& path)
    {
        std::filesystem::create_directories(path.parent_path());
        std::ofstream{path} << "# groups:[x]\n";
    }

    /// Without the disable list, because it could exclude the test files of a test.
    static SystestConfiguration parse(const std::vector<std::string>& arguments)
    {
        std::vector<std::string> allArguments{"systest", "--ignoreDisableConfigFile"};
        allArguments.insert(allArguments.end(), arguments.begin(), arguments.end());
        std::vector<const char*> argv;
        std::ranges::transform(allArguments, std::back_inserter(argv), [](const auto& argument) { return argument.c_str(); });
        return parseConfig(static_cast<int>(argv.size()), argv.data());
    }

    static std::vector<std::string> discoveredNames(const SystestConfiguration& config)
    {
        std::vector<std::string> names;
        for (const auto& file : discoverTestFiles(config))
        {
            names.push_back(file.getName().getRawValue());
        }
        std::ranges::sort(names);
        return names;
    }
};

}

TEST_F(TestRootTest, DefaultsToTheBuildTimeDirectory)
{
    EXPECT_EQ(parse({}).testDiscoverRoot, SystestPaths::testDiscoverDir().string());
}

TEST_F(TestRootTest, UsesTheGivenDirectory)
{
    const auto root = tempDir.get().string();
    EXPECT_EQ(parse({"--testRoot", root}).testDiscoverRoot, root);
}

TEST_F(TestRootTest, RejectsAMissingDirectory)
{
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    const auto missing = (tempDir.get() / "missing").string();
    EXPECT_EXIT(parse({"--testRoot", missing}), testing::ExitedWithCode(EXIT_FAILURE), "not a directory");
}

TEST_F(TestRootTest, RejectsARegularFile)
{
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    const auto file = tempDir.get() / "root.test";
    writeTestFile(file);
    EXPECT_EXIT(parse({"--testRoot", file.string()}), testing::ExitedWithCode(EXIT_FAILURE), "not a directory");
}

/// Without -t, the run searches the given root, and the test names are relative to it.
TEST_F(TestRootTest, DiscoversTheTestsBelowTheGivenRoot)
{
    const auto root = tempDir.get() / "root";
    writeTestFile(root / "a" / "First.test");
    writeTestFile(root / "b" / "Second.test");
    writeTestFile(tempDir.get() / "outside" / "Outside.test");

    const auto config = parse({"--testRoot", root.string()});

    EXPECT_EQ(discoveredNames(config), (std::vector<std::string>{"a/First", "b/Second"}));
}

/// A test file given by its absolute path gets its name from the path below the root.
/// A file outside the root gets its name from its parent directory.
/// The file is two levels deep, because at one level it would get the same name without --testRoot.
TEST_F(TestRootTest, NamesAnAbsoluteTestFileRelativeToTheRoot)
{
    const auto root = tempDir.get() / "root";
    const auto file = root / "a" / "b" / "Absolute.test";
    writeTestFile(file);

    const auto config = parse({"--testRoot", root.string(), "-t", file.string()});

    EXPECT_EQ(discoveredNames(config), (std::vector<std::string>{"a/b/Absolute"}));
}

/// The parser looks up a bare file name below the given root.
/// This works only if the parser sets the root before it resolves -t.
TEST_F(TestRootTest, FindsABareTestNameBelowTheRoot)
{
    const auto root = tempDir.get() / "root";
    writeTestFile(root / "sub" / "TestRootBareName.test");

    const auto config = parse({"--testRoot", root.string(), "-t", "TestRootBareName.test"});

    EXPECT_EQ(discoveredNames(config), (std::vector<std::string>{"sub/TestRootBareName"}));
}

}
