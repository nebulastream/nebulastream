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

#include <CompiledUdf.hpp>

#include <cstdlib>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#include <DataTypes/DataType.hpp>
#include <NESCodonPlugin/Registry.hpp>
#include <NumbaRuntime.hpp>
#include <PythonUdfCompiler.hpp>
#include <PythonUdfRuntime.hpp>
#include <PythonUdfSettings.hpp>
#include <UdfCatalog.hpp>
#include <UdfDescriptor.hpp>
#include <fmt/format.h>
#include <llvm/Bitcode/BitcodeReader.h>
#include <llvm/Bitcode/BitcodeWriter.h>
#include <llvm/ExecutionEngine/Orc/ExecutionUtils.h>
#include <llvm/ExecutionEngine/Orc/LLJIT.h>
#include <llvm/ExecutionEngine/Orc/ThreadSafeModule.h>
#include <llvm/IR/LLVMContext.h>
#include <llvm/IR/Module.h>
#include <llvm/Passes/PassBuilder.h>
#include <llvm/Support/Error.h>
#include <llvm/Support/MemoryBuffer.h>
#include <llvm/Support/TargetSelect.h>
#include <llvm/Support/raw_ostream.h>
#include <magic_enum/magic_enum.hpp>

namespace NES
{
namespace
{
template <typename T>
T check(llvm::Expected<T> value, const std::string_view what)
{
    if (!value)
    {
        throw std::runtime_error(fmt::format("{}: {}", what, llvm::toString(value.takeError())));
    }
    return std::move(*value);
}

void check(llvm::Error error, const std::string_view what)
{
    if (error)
    {
        throw std::runtime_error(fmt::format("{}: {}", what, llvm::toString(std::move(error))));
    }
}
}

JittedUdf::JittedUdf(std::unique_ptr<llvm::orc::LLJIT> jit, const EntryPoint entry) : jit(std::move(jit)), entry(entry)
{
}

JittedUdf::JittedUdf(JittedUdf&&) noexcept = default;
JittedUdf& JittedUdf::operator=(JittedUdf&&) noexcept = default;
JittedUdf::~JittedUdf() = default;

DataType dataType(const std::string& name, const DataType::NULLABLE nullable)
{
    const auto type = magic_enum::enum_cast<DataType::Type>(name);
    if (!type || *type == DataType::Type::UNDEFINED)
    {
        throw std::invalid_argument(fmt::format("unknown type {}", name));
    }
    return DataType{*type, nullable};
}

CompiledInlineUdf compileUdf(const InlineUdfSpec& spec)
{
    setPythonUdfSettings(spec.settings);
    UdfCatalog catalog{spec.importPaths};
    catalog.registerUdf(
        "runner_udf",
        "",
        spec.entrypoint,
        spec.argumentTypes,
        spec.returnType,
        UdfExecution::Inline,
        std::nullopt,
        UdfLanguage::Python,
        spec.bytesArguments,
        spec.compiler,
        spec.pythonCompat,
        {},
        {},
        false,
        spec.modulePaths);
    const auto compiled = catalog.load("runner_udf").getCompiled();
    if (!compiled)
    {
        throw std::runtime_error("the catalog did not compile the UDF");
    }
    return *compiled;
}

JittedUdf jitUdf(const NES::CompiledInlineUdf& compiled, const bool numba, const bool optimize)
{
    llvm::InitializeNativeTarget();
    llvm::InitializeNativeTargetAsmPrinter();
    auto jit = check(llvm::orc::LLJITBuilder().create(), "creating the JIT");

    /// The runtime functions of the worker (PythonPhysicalFunction.cpp, runtimeSymbols).
    llvm::orc::SymbolMap symbols;
    const auto add = [&](const std::string_view name, void* address)
    {
        symbols[jit->mangleAndIntern(llvm::StringRef{name.data(), name.size()})]
            = {llvm::orc::ExecutorAddr::fromPtr(address), llvm::JITSymbolFlags::Exported | llvm::JITSymbolFlags::Callable};
    };
    for (const auto& [name, address] : NES::getPythonUdfRuntimeSymbols())
    {
        add(name, address);
    }
    if (numba)
    {
        for (const auto& [name, address] : NES::getNumbaRuntimeSymbols())
        {
            add(name, address);
        }
        NES::useArenaForNumbaRuntime();
    }
    else
    {
        for (const auto& [name, address] : NES::getCodonPluginNativeSymbols())
        {
            add(name, address);
        }
    }
    auto& library = jit->getMainJITDylib();
    check(library.define(llvm::orc::absoluteSymbols(std::move(symbols))), "defining the runtime symbols");
    /// What LLVM itself emits calls to, e.g. memcpy and memset.
    library.addGenerator(check(
        llvm::orc::DynamicLibrarySearchGenerator::GetForCurrentProcess(jit->getDataLayout().getGlobalPrefix()), "process symbols"));

    auto context = std::make_unique<llvm::LLVMContext>();
    const auto& bitcode = compiled.interpreterBitcode;
    auto module = check(
        llvm::parseBitcodeFile(llvm::MemoryBufferRef{llvm::StringRef{bitcode.data(), bitcode.size()}, "udf"}, *context),
        "reading the bitcode");

    /// -O3 over the UDF module, as the query compiler optimizes a pipeline with the UDF linked in (--optimize 0 skips it).
    llvm::LoopAnalysisManager loops;
    llvm::FunctionAnalysisManager functions;
    llvm::CGSCCAnalysisManager cgscc;
    llvm::ModuleAnalysisManager modules;
    llvm::PassBuilder passes;
    passes.registerModuleAnalyses(modules);
    passes.registerCGSCCAnalyses(cgscc);
    passes.registerFunctionAnalyses(functions);
    passes.registerLoopAnalyses(loops);
    passes.crossRegisterProxies(loops, functions, cgscc, modules);
    if (optimize)
    {
        passes.buildPerModuleDefaultPipeline(llvm::OptimizationLevel::O3).run(*module, modules);
    }
    /// NES_UDF_RUNNER_DUMP_BITCODE=<file>: the module as the JIT gets it, e.g. to reproduce a backend crash with llc.
    if (const char* dumpPath = std::getenv("NES_UDF_RUNNER_DUMP_BITCODE"); dumpPath != nullptr && *dumpPath != 0) /// NOLINT(concurrency-mt-unsafe)
    {
        std::error_code error;
        llvm::raw_fd_ostream dump(dumpPath, error);
        if (error)
        {
            throw std::runtime_error(fmt::format("opening the bitcode dump file {}: {}", dumpPath, error.message()));
        }
        llvm::WriteBitcodeToFile(*module, dump);
    }

    check(jit->addIRModule(llvm::orc::ThreadSafeModule(std::move(module), std::move(context))), "adding the UDF");
    const auto address = check(jit->lookup(NES::interpreterSymbolName(compiled.symbol)), "finding the entry point");
    return {std::move(jit), address.toPtr<JittedUdf::EntryPoint>()};
}
}
