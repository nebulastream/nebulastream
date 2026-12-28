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
/// A composite data type by the name of TestStructFlatNested.
/// It contains the subfields "Id": UINT16, "Position": TestStructFlat
/// As TestStructFlat is flat, this struct is flat as well. Writing the nested struct exercises the fast path of copying a nested flat struct.
DataTypeRegistryReturnType provideTestStructFlatNestedDataType(DataTypeRegistryArguments args);
}
