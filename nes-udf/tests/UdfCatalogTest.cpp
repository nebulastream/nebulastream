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

#include <PythonUdfSettings.hpp>
#include <UdfCompilerRegistry.hpp>
#include <UdfModulePaths.hpp>
#include <UdfCatalog.hpp>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <optional>
#include <string>
#include <system_error>
#include <utility>
#include <vector>
#include <unistd.h>

#include <gtest/gtest.h>

#include <BaseUnitTest.hpp>

#include <DataTypes/DataType.hpp>
#include <Util/Reflection.hpp>
#include <ErrorHandling.hpp>
#include <UdfDescriptor.hpp>

namespace NES
{

namespace
{

DataType dt(const DataType::Type type)
{
    return DataType{type, DataType::NULLABLE::NOT_NULLABLE};
}

}

/// Owns a real on-disk placeholder .so: registration only checks the path exists, so an empty file suffices. Also owns a
/// directory with the Python module `discount` (and the package `pkg.discount`), which Inline UDFs import when the catalog
/// compiles them at registration.
/// NOLINTNEXTLINE(misc-use-internal-linkage)
class UdfCatalogTest : public ::testing::Test
{
protected:
    std::filesystem::path libPath;
    std::filesystem::path moduleDirectory;
    std::filesystem::path cacheDirectory;
    std::optional<std::string> formerCacheHome;

    void SetUp() override
    {
        libPath = std::filesystem::temp_directory_path() / "nes_udf_catalog_test_lib.so";
        std::ofstream{libPath} << "placeholder";
        /// Per process and test: ctest runs the tests in parallel.
        moduleDirectory = std::filesystem::temp_directory_path()
            / ("nes_udf_catalog_test_modules_" + std::to_string(::getpid()) + "_"
               + ::testing::UnitTest::GetInstance()->current_test_info()->name());
        std::filesystem::create_directories(moduleDirectory / "pkg");
        const auto* const module = "def apply_discount(price: float) -> float:\n    return price * 0.9\n";
        std::ofstream{moduleDirectory / "discount.py"} << module;
        std::ofstream{moduleDirectory / "pkg" / "__init__.py"} << "";
        std::ofstream{moduleDirectory / "pkg" / "discount.py"} << module;
        /// Each test has its own Codon compile cache, so that tests do not reuse each other's compiles.
        cacheDirectory = moduleDirectory / "nebulastream" / "udf-cache";
        if (const char* cache = std::getenv("XDG_CACHE_HOME"); cache != nullptr) /// NOLINT(concurrency-mt-unsafe)
        {
            formerCacheHome = cache;
        }
        ::setenv("XDG_CACHE_HOME", moduleDirectory.c_str(), 1); /// NOLINT(concurrency-mt-unsafe)
        setPythonUdfSettings({});
    }

    void TearDown() override
    {
        std::error_code errorCode;
        std::filesystem::remove(libPath, errorCode);
        std::filesystem::remove_all(moduleDirectory, errorCode);
        if (formerCacheHome)
        {
            ::setenv("XDG_CACHE_HOME", formerCacheHome->c_str(), 1); /// NOLINT(concurrency-mt-unsafe)
        }
        else
        {
            ::unsetenv("XDG_CACHE_HOME"); /// NOLINT(concurrency-mt-unsafe)
        }
        setPythonUdfSettings({});
    }

    /// Registers `discount.apply_discount` in a new catalog with `importPaths`. Returns the pipeline bitcode and whether
    /// the compile came from the Codon compile cache (its stderr line).
    static std::pair<std::string, bool> compileDiscount(const std::vector<std::string>& importPaths)
    {
        UdfCatalog catalog{importPaths};
        ::testing::internal::CaptureStderr();
        catalog.registerUdf(
            "discount", {}, "discount.apply_discount", {dt(DataType::Type::FLOAT64)}, dt(DataType::Type::FLOAT64), UdfExecution::Inline);
        const auto output = ::testing::internal::GetCapturedStderr();
        const auto compiled = catalog.load("discount").getCompiled();
        return {compiled.has_value() ? compiled->pipelineBitcode : std::string{}, output.find("from the Codon compile cache") != std::string::npos};
    }

    [[nodiscard]] size_t cacheEntries() const
    {
        size_t entries = 0;
        std::error_code errorCode;
        for (const auto& entry : std::filesystem::directory_iterator{cacheDirectory, errorCode})
        {
            entries += entry.path().extension() == ".entry" ? 1 : 0;
        }
        return entries;
    }

    [[nodiscard]] UdfCatalog catalogWithModules() const { return UdfCatalog{{moduleDirectory.string()}}; }
};

TEST_F(UdfCatalogTest, RegistersAndFindsUdf)
{
    UdfCatalog catalog;
    ASSERT_NO_THROW(catalog.registerUdf(
        "to_euro", libPath, "currency.to_euro", {dt(DataType::Type::FLOAT64), dt(DataType::Type::VARSIZED)}, dt(DataType::Type::FLOAT64)));
    EXPECT_TRUE(catalog.hasUdf("to_euro"));
    EXPECT_FALSE(catalog.hasUdf("unregistered"));
}

TEST_F(UdfCatalogTest, LoadReturnsRegisteredMetadata)
{
    UdfCatalog catalog;
    catalog.registerUdf(
        "to_euro", libPath, "currency.to_euro", {dt(DataType::Type::FLOAT64), dt(DataType::Type::VARSIZED)}, dt(DataType::Type::FLOAT64));

    const auto descriptor = catalog.load("to_euro");
    EXPECT_EQ(descriptor.getName(), "to_euro");
    EXPECT_EQ(descriptor.getPath(), libPath);
    EXPECT_EQ(descriptor.getEntrypoint(), "currency.to_euro");
    ASSERT_EQ(descriptor.getArgTypes().size(), 2U);
    EXPECT_EQ(descriptor.getArgTypes().at(0), dt(DataType::Type::FLOAT64));
    EXPECT_EQ(descriptor.getArgTypes().at(1), dt(DataType::Type::VARSIZED));
    EXPECT_EQ(descriptor.getReturnType(), dt(DataType::Type::FLOAT64));
}

TEST_F(UdfCatalogTest, LoadUnknownUdfThrows)
{
    const UdfCatalog catalog;
    ASSERT_EXCEPTION_ERRORCODE((void)catalog.load("nope"), NES::ErrorCode::UnknownUdf);
}

TEST_F(UdfCatalogTest, AcceptsAllSupportedTypes)
{
    UdfCatalog catalog;
    ASSERT_NO_THROW(catalog.registerUdf(
        "wide",
        libPath,
        "m.f",
        {dt(DataType::Type::BOOLEAN),
         dt(DataType::Type::INT8),
         dt(DataType::Type::INT64),
         dt(DataType::Type::UINT32),
         dt(DataType::Type::FLOAT32),
         dt(DataType::Type::VARSIZED),
         dt(DataType::Type::CHAR)},
        dt(DataType::Type::INT32)));
    EXPECT_TRUE(catalog.hasUdf("wide"));
}

TEST_F(UdfCatalogTest, RejectsUnsupportedArgumentType)
{
    UdfCatalog catalog;
    ASSERT_EXCEPTION_ERRORCODE(
        catalog.registerUdf("bad", libPath, "m.f", {dt(DataType::Type::UNDEFINED)}, dt(DataType::Type::FLOAT64)),
        NES::ErrorCode::CannotLoadUdf);
}

TEST_F(UdfCatalogTest, RejectsUnsupportedReturnType)
{
    UdfCatalog catalog;
    ASSERT_EXCEPTION_ERRORCODE(
        catalog.registerUdf("bad", libPath, "m.f", {dt(DataType::Type::INT32)}, dt(DataType::Type::UNDEFINED)),
        NES::ErrorCode::CannotLoadUdf);
}

TEST_F(UdfCatalogTest, AcceptsLibraryPathMissingLocally)
{
    UdfCatalog catalog;
    ASSERT_NO_THROW(catalog.registerUdf(
        "missing", std::filesystem::temp_directory_path() / "does_not_exist_nes_udf.so", "m.f", {}, dt(DataType::Type::INT32)));
}

TEST_F(UdfCatalogTest, RemoveUdf)
{
    UdfCatalog catalog;
    catalog.registerUdf("temp", libPath, "m.f", {}, dt(DataType::Type::INT32));
    ASSERT_TRUE(catalog.hasUdf("temp"));
    catalog.removeUdf("temp");
    EXPECT_FALSE(catalog.hasUdf("temp"));
}

TEST_F(UdfCatalogTest, ListsRegisteredUdfs)
{
    UdfCatalog catalog;
    catalog.registerUdf("a", libPath, "m.a", {}, dt(DataType::Type::INT32));
    catalog.registerUdf("b", libPath, "m.b", {}, dt(DataType::Type::INT32));
    EXPECT_EQ(catalog.getUdfNames().size(), 2U);
    EXPECT_EQ(catalog.getRegisteredUdfs().size(), 2U);
}

TEST_F(UdfCatalogTest, DescriptorSurvivesReflectionRoundTrip)
{
    UdfCatalog catalog;
    catalog.registerUdf(
        "to_euro", libPath, "currency.to_euro", {dt(DataType::Type::FLOAT64), dt(DataType::Type::VARSIZED)}, dt(DataType::Type::FLOAT64));
    const auto original = catalog.load("to_euro");

    const ReflectionContext context;
    const Reflected reflected = context.reflect(original);
    const auto roundTripped = context.unreflect<UdfDescriptor>(reflected);

    EXPECT_EQ(original, roundTripped);
}

TEST_F(UdfCatalogTest, RegistersCodonUdfWithoutLibraryPath)
{
    auto catalog = catalogWithModules();
    ASSERT_NO_THROW(catalog.registerUdf(
        "discount", {}, "discount.apply_discount", {dt(DataType::Type::FLOAT64)}, dt(DataType::Type::FLOAT64), UdfExecution::Inline));
    const auto descriptor = catalog.load("discount");
    EXPECT_EQ(descriptor.getExecution(), UdfExecution::Inline);
    EXPECT_EQ(descriptor.getEntrypoint(), "discount.apply_discount");
    EXPECT_TRUE(descriptor.getPath().empty());
    /// Compiled at registration.
    ASSERT_TRUE(descriptor.getCompiled().has_value());
    /// NOLINTNEXTLINE(bugprone-unchecked-optional-access)
    EXPECT_FALSE(descriptor.getCompiled()->pipelineBitcode.empty());
}

TEST_F(UdfCatalogTest, RejectsCodonUdfWhoseModuleIsMissing)
{
    UdfCatalog catalog;
    ASSERT_EXCEPTION_ERRORCODE(
        catalog.registerUdf(
            "missing", {}, "no_such_module.f", {dt(DataType::Type::FLOAT64)}, dt(DataType::Type::FLOAT64), UdfExecution::Inline),
        NES::ErrorCode::QueryCompilerError);
    EXPECT_FALSE(catalog.hasUdf("missing"));
}

TEST_F(UdfCatalogTest, InProcessUdfKeepsInProcessExecution)
{
    UdfCatalog catalog;
    catalog.registerUdf("to_euro", libPath, "currency.to_euro", {dt(DataType::Type::FLOAT64)}, dt(DataType::Type::FLOAT64));
    EXPECT_EQ(catalog.load("to_euro").getExecution(), UdfExecution::InProcess);
}

TEST_F(UdfCatalogTest, RejectsCodonEntrypointWithoutModule)
{
    UdfCatalog catalog;
    for (const auto* entrypoint : {"apply_discount", ".apply_discount", "discount.", ""})
    {
        ASSERT_EXCEPTION_ERRORCODE(
            catalog.registerUdf("bad", {}, entrypoint, {dt(DataType::Type::FLOAT64)}, dt(DataType::Type::FLOAT64), UdfExecution::Inline),
            NES::ErrorCode::InvalidStatement);
    }
}

TEST_F(UdfCatalogTest, RejectsCodonUdfWithoutArguments)
{
    UdfCatalog catalog;
    ASSERT_EXCEPTION_ERRORCODE(
        catalog.registerUdf("bad", {}, "m.f", {}, dt(DataType::Type::FLOAT64), UdfExecution::Inline), NES::ErrorCode::InvalidStatement);
}

TEST_F(UdfCatalogTest, CodonDescriptorSurvivesReflectionRoundTrip)
{
    auto catalog = catalogWithModules();
    catalog.registerUdf(
        "discount", {}, "pkg.discount.apply_discount", {dt(DataType::Type::FLOAT64)}, dt(DataType::Type::FLOAT64), UdfExecution::Inline);
    const auto original = catalog.load("discount");

    const ReflectionContext context;
    const auto roundTripped = context.unreflect<UdfDescriptor>(context.reflect(original));

    EXPECT_EQ(original, roundTripped);
    EXPECT_EQ(roundTripped.getExecution(), UdfExecution::Inline);
}

TEST_F(UdfCatalogTest, InlineSourceSurvivesReflectionRoundTrip)
{
    UdfCatalog catalog;
    catalog.registerUdf(
        "twice",
        {},
        {},
        {dt(DataType::Type::INT64)},
        dt(DataType::Type::INT64),
        UdfExecution::Inline,
        InlineUdfSource{.parameterNames = {"x"}, .body = "return x * 2"});
    const auto original = catalog.load("twice");
    ASSERT_TRUE(original.getSource().has_value());

    const ReflectionContext context;
    const auto roundTripped = context.unreflect<UdfDescriptor>(context.reflect(original));

    EXPECT_EQ(original, roundTripped);
    /// NOLINTNEXTLINE(bugprone-unchecked-optional-access)
    EXPECT_EQ(roundTripped.getSource()->body, "return x * 2");
}

TEST_F(UdfCatalogTest, InlineSourceWithWrongParameterCountIsRejected)
{
    UdfCatalog catalog;
    ASSERT_EXCEPTION_ERRORCODE(
        catalog.registerUdf(
            "bad",
            {},
            {},
            {dt(DataType::Type::INT64)},
            dt(DataType::Type::INT64),
            UdfExecution::Inline,
            InlineUdfSource{.parameterNames = {"x", "y"}, .body = "return x"}),
        NES::ErrorCode::InvalidStatement);
}

TEST_F(UdfCatalogTest, TableFunctionSurvivesReflectionRoundTrip)
{
    UdfCatalog catalog;
    const auto nullableFloat = DataType{DataType::Type::FLOAT64, DataType::NULLABLE::IS_NULLABLE};
    catalog.registerUdf(
        "halves",
        {},
        {},
        {dt(DataType::Type::INT64)},
        dt(DataType::Type::UNDEFINED),
        UdfExecution::Inline,
        InlineUdfSource{.parameterNames = {"n"}, .body = "yield n, n / 2"},
        UdfLanguage::Python,
        {},
        "Codon",
        false,
        {"n"},
        {UdfReturnColumn{.name = "value", .type = dt(DataType::Type::INT64)}, UdfReturnColumn{.name = "half", .type = nullableFloat}});
    const auto original = catalog.load("halves");
    ASSERT_TRUE(original.isTableFunction());

    const ReflectionContext context;
    const auto roundTripped = context.unreflect<UdfDescriptor>(context.reflect(original));

    EXPECT_EQ(original, roundTripped);
    EXPECT_EQ(roundTripped.getArgNames(), std::vector<std::string>{"n"});
    ASSERT_EQ(roundTripped.getReturnColumns().size(), 2);
    EXPECT_EQ(roundTripped.getReturnColumns().at(1).name, "half");
    EXPECT_TRUE(roundTripped.getReturnColumns().at(1).type.nullable);
}

TEST_F(UdfCatalogTest, TableFunctionNeedsInlineCodonAndArgumentNames)
{
    UdfCatalog catalog;
    const std::vector<UdfReturnColumn> columns{UdfReturnColumn{.name = "x", .type = dt(DataType::Type::INT64)}};
    /// Only the Codon path runs table-valued UDFs.
    ASSERT_EXCEPTION_ERRORCODE(
        catalog.registerUdf(
            "in_process",
            libPath,
            "m.f",
            {dt(DataType::Type::INT64)},
            dt(DataType::Type::UNDEFINED),
            UdfExecution::InProcess,
            std::nullopt,
            UdfLanguage::Python,
            {},
            "Codon",
            false,
            {"a"},
            columns),
        NES::ErrorCode::InvalidStatement);
    /// Its arguments are matched by name.
    ASSERT_EXCEPTION_ERRORCODE(
        catalog.registerUdf(
            "unnamed",
            {},
            {},
            {dt(DataType::Type::INT64)},
            dt(DataType::Type::UNDEFINED),
            UdfExecution::Inline,
            InlineUdfSource{.parameterNames = {"a"}, .body = "yield a"},
            UdfLanguage::Python,
            {},
            "Codon",
            false,
            {},
            columns),
        NES::ErrorCode::InvalidStatement);
    /// A column name occurs once.
    ASSERT_EXCEPTION_ERRORCODE(
        catalog.registerUdf(
            "twice",
            {},
            {},
            {dt(DataType::Type::INT64)},
            dt(DataType::Type::UNDEFINED),
            UdfExecution::Inline,
            InlineUdfSource{.parameterNames = {"a"}, .body = "yield a, a"},
            UdfLanguage::Python,
            {},
            "Codon",
            false,
            {"a"},
            {columns.front(), columns.front()}),
        NES::ErrorCode::InvalidStatement);
}

TEST_F(UdfCatalogTest, FromSourceBuildsADescriptorWithoutTheCatalog)
{
    const auto descriptor = UdfDescriptor::fromSource(
        "internal",
        {},
        InlineUdfSource{.parameterNames = {"x"}, .body = "return x"},
        {dt(DataType::Type::INT64)},
        dt(DataType::Type::INT64),
        UdfExecution::Inline);
    EXPECT_TRUE(descriptor.getEntrypoint().empty());
    EXPECT_TRUE(descriptor.getSource().has_value());
}

TEST_F(UdfCatalogTest, CodonCompileCacheReusesAnUnchangedUdf)
{
    const auto [first, firstCached] = compileDiscount({moduleDirectory.string()});
    EXPECT_FALSE(firstCached);
    EXPECT_EQ(cacheEntries(), 1U);
    const auto [second, secondCached] = compileDiscount({moduleDirectory.string()});
    EXPECT_TRUE(secondCached);
    EXPECT_EQ(first, second);
}

TEST_F(UdfCatalogTest, CodonCompileCacheCompilesAChangedModuleAgain)
{
    const auto [first, firstCached] = compileDiscount({moduleDirectory.string()});
    std::ofstream{moduleDirectory / "discount.py", std::ios::trunc} << "def apply_discount(price: float) -> float:\n    return price * 0.5\n";
    const auto [second, secondCached] = compileDiscount({moduleDirectory.string()});
    EXPECT_FALSE(secondCached);
    EXPECT_NE(first, second);
    const auto [third, thirdCached] = compileDiscount({moduleDirectory.string()});
    EXPECT_TRUE(thirdCached);
    EXPECT_EQ(second, third);
}

TEST_F(UdfCatalogTest, CodonCompileCacheNoticesAModuleThatAppearsEarlierInTheImportPaths)
{
    const auto earlier = moduleDirectory / "earlier";
    std::filesystem::create_directories(earlier);
    const auto [first, firstCached] = compileDiscount({earlier.string(), moduleDirectory.string()});
    /// Codon looked for discount.py in `earlier` and found none; now it would find this one.
    std::ofstream{earlier / "discount.py"} << "def apply_discount(price: float) -> float:\n    return price * 0.5\n";
    const auto [second, secondCached] = compileDiscount({earlier.string(), moduleDirectory.string()});
    EXPECT_FALSE(secondCached);
    EXPECT_NE(first, second);
}

TEST_F(UdfCatalogTest, CodonCompileCacheCanBeTurnedOff)
{
    PythonUdfSettings settings;
    settings.compileCache = false;
    setPythonUdfSettings(settings);
    compileDiscount({moduleDirectory.string()});
    const auto [second, secondCached] = compileDiscount({moduleDirectory.string()});
    EXPECT_FALSE(secondCached);
    EXPECT_EQ(cacheEntries(), 0U);
}

/// With compile_stats_path, each compile appends one JSON line: a compile with its phases and module sizes, then a cache hit.
TEST_F(UdfCatalogTest, CodonCompileStatsGoToTheFile)
{
    const auto statsPath = moduleDirectory / "compile_stats.jsonl";
    PythonUdfSettings settings;
    settings.compileStatsPath = statsPath.string();
    setPythonUdfSettings(settings);
    compileDiscount({moduleDirectory.string()});
    const auto [second, secondCached] = compileDiscount({moduleDirectory.string()});
    ASSERT_TRUE(secondCached);

    std::ifstream file{statsPath};
    std::vector<std::string> lines;
    for (std::string line; std::getline(file, line);)
    {
        lines.push_back(line);
    }
    ASSERT_EQ(lines.size(), 2U);
    const auto& compiled = lines[0];
    EXPECT_NE(compiled.find(R"("cache_hit": false)"), std::string::npos);
    for (const auto* phase : {R"("parse + type check": )", R"("LLVM O1": )", R"("restore": )", R"("bitcode write": )"})
    {
        EXPECT_NE(compiled.find(phase), std::string::npos) << phase;
    }
    for (const auto* stage : {R"("stage": "cell")", R"("stage": "linked")", R"("stage": "used")", R"("stage": "optimized")"})
    {
        EXPECT_NE(compiled.find(stage), std::string::npos) << stage;
    }
    EXPECT_EQ(compiled.find(R"("pipeline_bitcode_bytes": 0,)"), std::string::npos);
    const auto& loaded = lines[1];
    EXPECT_NE(loaded.find(R"("cache_hit": true)"), std::string::npos);
    EXPECT_NE(loaded.find(R"("phases_ms": {"cache load": )"), std::string::npos);
}

/// The paths of a UDF come before the ones of the catalog, and travel with the descriptor to the worker.
TEST_F(UdfCatalogTest, ModulePathsTravelWithTheUdf)
{
    UdfCatalog catalog{{"/catalog", "/shared"}};
    catalog.registerUdf(
        "to_euro",
        libPath,
        "currency.to_euro",
        {dt(DataType::Type::FLOAT64)},
        dt(DataType::Type::FLOAT64),
        UdfExecution::InProcess,
        std::nullopt,
        UdfLanguage::Python,
        {},
        "Codon",
        false,
        {},
        {},
        false,
        UdfModulePaths{.imports = {"/udf", "/shared"}, .libraries = {}, .overlays = {}});
    const auto descriptor = catalog.load("to_euro");
    EXPECT_EQ(descriptor.getModulePaths().imports, (std::vector<std::string>{"/udf", "/shared", "/catalog"}));
    const ReflectionContext context;
    EXPECT_EQ(context.unreflect<UdfDescriptor>(context.reflect(descriptor)), descriptor);
}

/// Only Codon reads pure-Python libraries and overlays.
TEST_F(UdfCatalogTest, LibraryPathsNeedCodon)
{
    UdfCatalog catalog;
    const auto registerWith = [&](const UdfExecution execution, const std::string& compiler)
    {
        catalog.registerUdf(
            "discount",
            libPath,
            "discount.apply_discount",
            {dt(DataType::Type::FLOAT64)},
            dt(DataType::Type::FLOAT64),
            execution,
            std::nullopt,
            UdfLanguage::Python,
            {},
            compiler,
            false,
            {},
            {},
            false,
            UdfModulePaths{.imports = {}, .libraries = {"/usr/lib/python3"}, .overlays = {}});
    };
    EXPECT_THROW(registerWith(UdfExecution::InProcess, "Codon"), Exception);
    EXPECT_THROW(registerWith(UdfExecution::Inline, "Numba"), Exception);
}

/// CALLING_CONVENTION 'PANDAS' is for scalar IN_PROCESS and OUT_OF_PROCESS Python UDFs without BYTES arguments, and reaches the descriptor.
TEST_F(UdfCatalogTest, PandasCallingConventionNeedsAScalarCPythonUdf)
{
    UdfCatalog catalog;
    const auto registerWith = [&](const std::string& name, const UdfExecution execution, std::vector<uint64_t> bytesArguments, const bool aggregate)
    {
        catalog.registerUdf(
            name,
            {},
            "pandas_udfs.upper",
            {dt(DataType::Type::VARSIZED)},
            dt(DataType::Type::VARSIZED),
            execution,
            std::nullopt,
            UdfLanguage::Python,
            std::move(bytesArguments),
            "Codon",
            false,
            {"s"},
            {},
            aggregate,
            {},
            UdfCallingConvention::Pandas);
    };
    registerWith("upper_in_process", UdfExecution::InProcess, {}, false);
    registerWith("upper_out_of_process", UdfExecution::OutOfProcess, {}, false);
    EXPECT_EQ(catalog.load("upper_in_process").getCallingConvention(), UdfCallingConvention::Pandas);
    EXPECT_EQ(catalog.load("upper_out_of_process").getCallingConvention(), UdfCallingConvention::Pandas);
    ASSERT_EXCEPTION_ERRORCODE(registerWith("inline", UdfExecution::Inline, {}, false), NES::ErrorCode::InvalidStatement);
    ASSERT_EXCEPTION_ERRORCODE(registerWith("bytes", UdfExecution::InProcess, {0}, false), NES::ErrorCode::InvalidStatement);
    ASSERT_EXCEPTION_ERRORCODE(registerWith("aggregate", UdfExecution::InProcess, {}, true), NES::ErrorCode::InvalidStatement);
}

/// UDFs with different library directories do not see each other's libraries, although the Codon compiler stays alive in between.
TEST_F(UdfCatalogTest, LibraryPathsApplyToTheirUdfOnly)
{
    if (!UdfCompilerRegistry::instance().find("Codon"))
    {
        GTEST_SKIP() << "No Codon compiler in this build";
    }
    for (const auto* const version : {"1", "2"})
    {
        std::filesystem::create_directories(moduleDirectory / "library" / version);
        std::ofstream{moduleDirectory / "library" / version / "nes_test_library.py"} << "def factor() -> float:\n    return " << version << ".5\n";
    }
    std::ofstream{moduleDirectory / "scaled.py"} << "import nes_test_library\ndef scale(x: float) -> float:\n    return x * nes_test_library.factor()\n";
    const auto compileWith = [&](const std::vector<std::string>& libraries)
    {
        UdfCatalog catalog{{moduleDirectory.string()}};
        catalog.registerUdf(
            "scale",
            {},
            "scaled.scale",
            {dt(DataType::Type::FLOAT64)},
            dt(DataType::Type::FLOAT64),
            UdfExecution::Inline,
            std::nullopt,
            UdfLanguage::Python,
            {},
            "Codon",
            false,
            {},
            {},
            false,
            UdfModulePaths{.imports = {}, .libraries = libraries, .overlays = {}});
        return catalog.load("scale").getCompiled()->pipelineBitcode; /// NOLINT(bugprone-unchecked-optional-access)
    };
    const auto first = compileWith({(moduleDirectory / "library" / "1").string()});
    const auto second = compileWith({(moduleDirectory / "library" / "2").string()});
    EXPECT_NE(first, second);
    EXPECT_THROW(compileWith({}), Exception);
}

TEST(UdfEntrypointTest, SplitsAtTheLastDot)
{
    const auto simple = splitEntrypoint("currency.to_euro");
    ASSERT_TRUE(simple.has_value());
    /// NOLINTNEXTLINE(bugprone-unchecked-optional-access)
    EXPECT_EQ(simple->first, "currency");
    /// NOLINTNEXTLINE(bugprone-unchecked-optional-access)
    EXPECT_EQ(simple->second, "to_euro");

    const auto package = splitEntrypoint("pkg.sub.fn");
    ASSERT_TRUE(package.has_value());
    /// NOLINTNEXTLINE(bugprone-unchecked-optional-access)
    EXPECT_EQ(package->first, "pkg.sub");
    /// NOLINTNEXTLINE(bugprone-unchecked-optional-access)
    EXPECT_EQ(package->second, "fn");

    EXPECT_FALSE(splitEntrypoint("nodot").has_value());
    EXPECT_FALSE(splitEntrypoint(".fn").has_value());
    EXPECT_FALSE(splitEntrypoint("module.").has_value());
}
}
