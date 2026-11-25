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

#include <map>
#include <stdexcept>
#include <string>
#include <vector>
#include <llvm/ADT/SmallVector.h>
#include <llvm/IR/Constants.h>
#include <llvm/IR/DerivedTypes.h>
#include <llvm/IR/Function.h>
#include <llvm/IR/GlobalVariable.h>
#include <llvm/IR/IRBuilder.h>
#include <llvm/IR/Instructions.h>
#include <llvm/IR/Module.h>
#include <llvm/IR/ReplaceConstant.h>
#include <llvm/Support/Casting.h>

namespace NES
{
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
    auto* int64Type = llvm::Type::getInt64Ty(context);

    std::vector<llvm::GlobalVariable*> globals;
    for (auto& global : module.globals())
    {
        if (!global.isConstant() && !global.isDeclaration() && !global.getName().starts_with("llvm.") && !global.isThreadLocal())
        {
            globals.push_back(&global);
        }
    }

    /// The block and its initial values (the template that the runtime copies into a new instance).
    std::vector<llvm::Type*> fields;
    std::vector<llvm::Constant*> values;
    for (auto* global : globals)
    {
        fields.push_back(global->getValueType());
        values.push_back(global->hasInitializer() ? global->getInitializer() : llvm::Constant::getNullValue(global->getValueType()));
    }
    /// An empty block still has an address.
    if (fields.empty())
    {
        fields.push_back(int64Type);
        values.push_back(llvm::ConstantInt::get(int64Type, 0));
    }
    auto* blockType = llvm::StructType::get(context, fields);
    auto* blockTemplate = new llvm::GlobalVariable(
        module, blockType, true, llvm::GlobalValue::InternalLinkage, llvm::ConstantStruct::get(blockType, values), "nes.module.template");

    /// The descriptor identifies the module instance (its address) and tells the runtime the block's size and template. It
    /// is not constant, so that LLVM never merges the descriptors of two modules. The last field is the generation: 0 until
    /// the runtime gives this copy of the module a number. A module that a later pipeline loads at the address of a freed
    /// one thus never gets the freed module's instances.
    auto* descriptorType = llvm::StructType::get(context, {int64Type, pointerType, int64Type});
    auto* descriptor = new llvm::GlobalVariable(
        module,
        descriptorType,
        false,
        llvm::GlobalValue::InternalLinkage,
        llvm::ConstantStruct::get(
            descriptorType,
            {llvm::ConstantInt::get(int64Type, layout.getTypeAllocSize(blockType)), blockTemplate, llvm::ConstantInt::get(int64Type, 0)}),
        "nes.module.descriptor");

    auto globalsFunction
        = module.getOrInsertFunction("nes_codon_module_globals", llvm::FunctionType::get(pointerType, {pointerType}, false));
    if (auto* declaration = llvm::dyn_cast<llvm::Function>(globalsFunction.getCallee()))
    {
        /// The result depends only on the thread: LLVM may combine and move the calls.
        declaration->setDoesNotThrow();
        declaration->setWillReturn();
        declaration->setDoesNotAccessMemory();
    }

    /// Every use becomes an instruction, so that each one has a function.
    for (auto* global : globals)
    {
        llvm::convertUsersOfConstantsToInstructions({global});
    }

    /// Per function: the address of this thread's block, computed at the start of the function.
    std::map<llvm::Function*, llvm::Value*> blocks;
    for (unsigned index = 0; index < globals.size(); ++index)
    {
        auto* global = globals[index];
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
            auto& entry = function->getEntryBlock();
            auto [block, newBlock] = blocks.try_emplace(function, nullptr);
            if (newBlock)
            {
                llvm::IRBuilder<> builder(&entry, entry.getFirstNonPHIOrDbgOrAlloca());
                block->second = builder.CreateCall(globalsFunction, {descriptor}, "nes.module.block");
            }
            auto [address, newAddress] = addresses.try_emplace(function, nullptr);
            if (newAddress)
            {
                llvm::IRBuilder<> builder(llvm::cast<llvm::Instruction>(block->second)->getNextNode());
                address->second = builder.CreateStructGEP(blockType, block->second, index, global->getName() + ".address");
            }
            use->set(address->second);
        }
    }
    for (auto* global : globals)
    {
        global->eraseFromParent();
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
}
}
