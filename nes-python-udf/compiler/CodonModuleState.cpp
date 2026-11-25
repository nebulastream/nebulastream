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

#include <CodonModuleState.hpp>

#include <cstddef>
#include <cstdint>
#include <map>
#include <regex>
#include <string>
#include <utility>
#include <vector>
#include <llvm/ADT/SmallVector.h>
#include <llvm/IR/Constants.h>
#include <llvm/IR/DebugInfoMetadata.h>
#include <llvm/IR/DerivedTypes.h>
#include <llvm/IR/Function.h>
#include <llvm/IR/GlobalVariable.h>
#include <llvm/IR/IRBuilder.h>
#include <llvm/IR/Instructions.h>
#include <llvm/IR/Module.h>
#include <llvm/IR/ReplaceConstant.h>
#include <llvm/Support/Casting.h>
#include <ErrorHandling.hpp>

namespace NES
{
namespace
{
constexpr unsigned ResetKind = 0;
constexpr unsigned StatefulKind = 1;

/// The module of a global from its debug information: `random` and `numpy.random` keep their state across calls.
bool isStatefulGlobal(const llvm::GlobalVariable& global)
{
    llvm::SmallVector<llvm::DIGlobalVariableExpression*, 1> expressions;
    global.getDebugInfo(expressions);
    for (const auto* expression : expressions)
    {
        if (const auto* variable = expression->getVariable(); variable != nullptr && variable->getFile() != nullptr)
        {
            const auto filename = variable->getFile()->getFilename();
            const auto directory = variable->getFile()->getDirectory();
            if ((filename == "random.codon" && directory == "/stdlib") || directory.contains("numpy/random")
                || (filename.contains("random") && directory.contains("numpy")))
            {
                return true;
            }
        }
    }
    return false;
}

/// `%_import_random_114_call.0:0.4625` runs the top-level code of `random`.
bool isStatefulImport(const llvm::Function& function)
{
    static const std::regex importName{R"(^%_import_(.+)_\d+_call)"};
    std::cmatch match;
    const auto name = function.getName().str();
    if (!std::regex_search(name.c_str(), match, importName))
    {
        return false;
    }
    const auto module = match[1].str();
    return module == "random" || (module.starts_with("numpy") && module.contains("random"));
}

llvm::Constant* initializerOf(llvm::GlobalVariable& global)
{
    return global.hasInitializer() ? global.getInitializer() : llvm::Constant::getNullValue(global.getValueType());
}
}

void isolateCodonModuleState(llvm::Module& module)
{
    auto* ensure = module.getFunction("nes_codon_ensure_module_initialized");
    if (ensure == nullptr)
    {
        return;
    }
    auto& context = module.getContext();
    const auto& layout = module.getDataLayout();
    auto* pointerType = llvm::PointerType::getUnqual(context);
    auto* int8Type = llvm::Type::getInt8Ty(context);
    auto* int32Type = llvm::Type::getInt32Ty(context);
    auto* int64Type = llvm::Type::getInt64Ty(context);

    std::vector<llvm::GlobalVariable*> globals[2];
    for (auto& global : module.globals())
    {
        if (global.isConstant() || global.isDeclaration() || global.getName().starts_with("llvm.") || global.isThreadLocal())
        {
            continue;
        }
        globals[isStatefulGlobal(global) ? StatefulKind : ResetKind].push_back(&global);
    }

    /// The blocks and their initial values (the templates that the runtime copies into a new instance).
    llvm::StructType* blockTypes[2];
    llvm::GlobalVariable* templates[2];
    for (const auto kind : {ResetKind, StatefulKind})
    {
        std::vector<llvm::Type*> fields;
        std::vector<llvm::Constant*> values;
        for (auto* global : globals[kind])
        {
            fields.push_back(global->getValueType());
            values.push_back(initializerOf(*global));
        }
        /// An empty block still has an address.
        if (fields.empty())
        {
            fields.push_back(int64Type);
            values.push_back(llvm::ConstantInt::get(int64Type, 0));
        }
        blockTypes[kind] = llvm::StructType::get(context, fields);
        templates[kind] = new llvm::GlobalVariable(
            module,
            blockTypes[kind],
            true,
            llvm::GlobalValue::InternalLinkage,
            llvm::ConstantStruct::get(blockTypes[kind], values),
            kind == ResetKind ? "nes.module.reset.template" : "nes.module.stateful.template");
    }
    /// The descriptor identifies the module instance (its address) and tells the runtime the sizes and templates. It is
    /// not constant, so that LLVM never merges the descriptors of two modules.
    /// The last field is the generation: 0 until the runtime gives this copy of the module a number. A module that a later
    /// pipeline loads at the address of a freed one thus never gets the freed module's instances.
    auto* descriptorType = llvm::StructType::get(context, {int64Type, int64Type, pointerType, pointerType, int64Type});
    auto* descriptor = new llvm::GlobalVariable(
        module,
        descriptorType,
        false,
        llvm::GlobalValue::InternalLinkage,
        llvm::ConstantStruct::get(
            descriptorType,
            {llvm::ConstantInt::get(int64Type, layout.getTypeAllocSize(blockTypes[ResetKind])),
             llvm::ConstantInt::get(int64Type, layout.getTypeAllocSize(blockTypes[StatefulKind])),
             templates[ResetKind],
             templates[StatefulKind],
             llvm::ConstantInt::get(int64Type, 0)}),
        "nes.module.descriptor");

    auto globalsFunction = module.getOrInsertFunction(
        "nes_codon_module_globals", llvm::FunctionType::get(pointerType, {pointerType, int32Type}, false));
    if (auto* declaration = llvm::dyn_cast<llvm::Function>(globalsFunction.getCallee()))
    {
        /// The result depends only on the thread: LLVM may combine and move the calls.
        declaration->setDoesNotThrow();
        declaration->setWillReturn();
        declaration->setDoesNotAccessMemory();
    }

    /// Every use becomes an instruction, so that each one has a function.
    for (const auto kind : {ResetKind, StatefulKind})
    {
        for (auto* global : globals[kind])
        {
            llvm::convertUsersOfConstantsToInstructions({global});
        }
    }

    for (const auto kind : {ResetKind, StatefulKind})
    {
        for (unsigned index = 0; index < globals[kind].size(); ++index)
        {
            auto* global = globals[kind][index];
            /// Per function: the address of the field, computed at the start of the function.
            std::map<llvm::Function*, llvm::Value*> addresses;
            llvm::SmallVector<llvm::Use*, 8> uses;
            for (auto& use : global->uses())
            {
                uses.push_back(&use);
            }
            for (auto* use : uses)
            {
                auto* instruction = llvm::dyn_cast<llvm::Instruction>(use->getUser());
                if (instruction == nullptr)
                {
                    throw std::runtime_error(
                        "A constant uses the module global " + global->getName().str() + ", which NES cannot give each thread");
                }
                auto* function = instruction->getFunction();
                auto [found, inserted] = addresses.try_emplace(function, nullptr);
                if (inserted)
                {
                    auto& entry = function->getEntryBlock();
                    llvm::IRBuilder<> builder(&entry, entry.getFirstNonPHIOrDbgOrAlloca());
                    auto* base = builder.CreateCall(
                        globalsFunction, {descriptor, llvm::ConstantInt::get(int32Type, kind)}, "nes.module.block");
                    found->second = builder.CreateStructGEP(blockTypes[kind], base, index, global->getName() + ".address");
                }
                use->set(found->second);
            }
        }
    }
    for (const auto kind : {ResetKind, StatefulKind})
    {
        for (auto* global : globals[kind])
        {
            global->eraseFromParent();
        }
    }

    /// nes_codon_ensure_module_initialized(initializer, initialized, error) -> nes_codon_enter_module(descriptor, ...).
    auto enter = module.getOrInsertFunction(
        "nes_codon_enter_module", llvm::FunctionType::get(int8Type, {pointerType, pointerType, pointerType, pointerType}, false));
    llvm::SmallVector<llvm::CallInst*, 2> calls;
    for (auto* user : ensure->users())
    {
        if (auto* call = llvm::dyn_cast<llvm::CallInst>(user))
        {
            calls.push_back(call);
        }
    }
    for (auto* call : calls)
    {
        llvm::IRBuilder<> builder(call);
        auto* replacement
            = builder.CreateCall(enter, {descriptor, call->getArgOperand(0), call->getArgOperand(1), call->getArgOperand(2)});
        call->replaceAllUsesWith(replacement);
        call->eraseFromParent();
    }
    if (ensure->use_empty())
    {
        ensure->eraseFromParent();
    }

    /// The top-level code of `random` and `numpy.random` allocates in the stateful area.
    auto begin = module.getOrInsertFunction("nes_codon_stateful_begin", llvm::FunctionType::get(llvm::Type::getVoidTy(context), false));
    auto end = module.getOrInsertFunction("nes_codon_stateful_end", llvm::FunctionType::get(llvm::Type::getVoidTy(context), false));
    for (auto& function : module)
    {
        if (function.isDeclaration() || !isStatefulImport(function))
        {
            continue;
        }
        auto& entry = function.getEntryBlock();
        llvm::IRBuilder<>(&entry, entry.getFirstNonPHIOrDbgOrAlloca()).CreateCall(begin);
        for (auto& block : function)
        {
            if (auto* ret = llvm::dyn_cast<llvm::ReturnInst>(block.getTerminator()))
            {
                llvm::IRBuilder<>(ret).CreateCall(end);
            }
        }
    }
}
}
