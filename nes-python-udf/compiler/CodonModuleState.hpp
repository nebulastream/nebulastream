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

namespace llvm
{
class Module;
}

namespace NES
{
/// Gives each worker thread its own instance of the module-level state of a Codon UDF module, and makes each call start
/// from the state after the module's initialization (PythonUdfRuntime.cpp, ModuleInstance).
///
/// The mutable global variables of the module move into two blocks per thread: the reset block, which the runtime restores
/// before each call, and the stateful block, which keeps its values (the generators of `random` and `numpy.random`). Each
/// function gets the address of its thread's blocks from `nes_codon_module_globals`. The import functions of `random` and
/// `numpy.random` allocate in the stateful area. The call of `nes_codon_ensure_module_initialized` in the entry point becomes
/// a call of `nes_codon_enter_module`, which initializes the instance of the thread or restores its reset area.
void isolateCodonModuleState(llvm::Module& module);
}
