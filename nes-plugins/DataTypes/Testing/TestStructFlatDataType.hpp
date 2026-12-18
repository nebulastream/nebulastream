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
/// A composite data type by the name of TestStructFlat.
/// It contains the subfields "X": INT32, "Y": FLOAT64, "Valid": BOOLEAN
/// As all subfields are fixed-sized, the struct is flat, which exercises the fast path of copying it with a single memcpy.
/// Comparing and hashing still work field by field. The FLOAT64 subfield checks this, as e.g. 0.0 and -0.0 are equal but differ bytewise.
DataTypeRegistryReturnType provideTestStructFlatDataType(DataTypeRegistryArguments args);
}
