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

#include <DataTypeRegistry.hpp>

namespace NES
{
/// A named INT32. Due to the name, it should only be able to be joined with other NamedInt values.
/// It is eligible for Add_NamedInt_NamedIntPhysicalFunction, an add function exclusively implement for arguments of this type.
/// IsNumeric() does still apply, so it is also eligible for e.g. SQRTPhysicalFunction, even if there is no specialized physical function implemented for it.
/// However, it cannot be an argument in a binary function if the other argument is not of type NamedInt (resolved via type join).
///
DataTypeRegistryReturnType provideNamedIntDataType(DataTypeRegistryArguments args);
}
