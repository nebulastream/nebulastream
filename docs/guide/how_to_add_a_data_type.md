# How to add a `Data Type`

## What is a Data Type

Each data value that NES processes is of a certain data type.
Each field of a data stream holds values of exactly one data type.
A data type determines properties of a value, such as its physical size or castability, and decides whether the value is eligible as an operand of a function.

A data type is represented as an instance of the `DataType` struct in our system (`nes-data-types/include/DataTypes/DataType.hpp`). It is characterized by the following members:

### Type
The `type` member describes which data type the `DataType` instance encapsulates.
Out of the box, NES supports the following `basic` data types:
- `UINT8`
- `UINT16`
- `UINT32`
- `UINT64`
- `INT8`
- `INT16`
- `INT32`
- `INT64`
- `FLOAT32`
- `FLOAT64`
- `CHAR`
- `BOOL`
- `VARSIZED`

Additionally, a `DataType` instance can describe a `composite` data type. In this case, `type` holds the variant `STRUCT`.
Unlike the `basic` data types, a field or constant cannot simply be declared as `STRUCT`.
Instead, users register a specific `STRUCT` data type as a `plugin` and use its plugin key to type fields and constants.

Each `type` variant currently has a fixed physical representation within a buffer. It cannot be altered via plugins at the moment.

### TypeName
`typeName` is an `optional` member of a `DataType` instance.
It can be used to give a DataType `plugin` a strong identity of its own and thus introduce nominal typing for type inference in functions.
For example, users can register a `MyInt` DataType `plugin`, which constructs an `INT32` DataType with its `typeName` member set to `MyInt`.
This data type can no longer be joined with any unnamed integer DataType. It can only be joined with DataTypes that are also named `MyInt` and hold `INT32` as `type`.
Additionally, users can now create `LogicalFunction` plugins that specifically check for `MyInt`-typed operands and do not accept unnamed `INT32` operands.

`typeName` is mandatory for `STRUCT` DataType instances, so we can differentiate between `STRUCT` types with the same `fields`.

```
If typeName is set, it should ALWAYS correspond to the registry key of the corresponding DataType plugin, since the member is used to fetch the DataType from the registry at multiple points.
```

### Fields
`fields` is a vector of `<Identifier, DataType>` pairs and represents the fields of a composite `STRUCT` data type.
For other data type variants, it should be empty.

### Nullable
The `nullable` member of a DataType instance stores whether the corresponding field may hold NULL values.
Currently, we do not allow the data types of `STRUCT` fields to be nullable. That is, a whole `STRUCT` value may be NULL, but never only a subset of its fields.

## Registering DataType plugins
This section explains how to register DataType plugins.
In general, there are three use cases that a DataType plugin can cover:
- Registering an `alias` for an existing data type.
- Registering a `named basic` data type of unique identity.
- Registering a `STRUCT` data type of unique identity.

We will demonstrate the registration process by creating a new DataType plugin named `DemoType`.

### 1. File Creation
DataType plugins are implemented in the `nes-plugins/DataTypes/` directory.
For each new data type, create a new directory, such as `nes-plugins/DataTypes/DemoType/`.
The plugin's files should be named `<PluginKey>DataType.hpp` and `<PluginKey>DataType.cpp`.

```
nes-plugins/
├── DataTypes/
│   ├── DemoType/
│   │   ├── CMakeLists.txt
│   │   ├── DemoTypeDataType.hpp
│   │   └──  DemoTypeDataType.cpp
│   └── ...
├── Rules/
├── Sinks/
├── Sources/
└── ...
```

### 2. Plugin Registration
The plugin's `CMakeLists.txt` builds one static library and declares the entry in the `DataType` registry of `nes-data-types`.

CMakeLists.txt for `DemoType`:
```cmake
include(${PROJECT_SOURCE_DIR}/cmake/PluginRegistrationUtil.cmake)

add_library(demo_datatype_plugins STATIC
        DemoTypeDataType.cpp)
target_link_libraries(demo_datatype_plugins PRIVATE nes-data-types)
target_include_directories(demo_datatype_plugins PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})

link_plugin_library(nes-data-types demo_datatype_plugins)
add_registry_entry(DataType DemoType)
```

To activate the plugin, add the line `add_plugin("DataTypes/DemoType")` to `nes-plugins/CMakeLists.txt`.

For a detailed explanation of the plugin system, CMake macros, and how registries work, see [guide/extensibility.md](extensibility.md).

### 3. Constructor Implementation
The implementation of a DataType plugin is relatively lean, since only the constructor function `provide<PluginKey>DataType` has to be written.

`DemoTypeDataType.hpp` would look like this:
```cpp
#pragma once

#include <DataTypeRegistry.hpp>

namespace NES
{
DataTypeRegistryReturnType provideDemoTypeDataType(DataTypeRegistryArguments args);
}
```

The actual implementation of the constructor in `DemoTypeDataType.cpp` differs depending on the purpose of the plugin.

If `DemoType` is supposed to be an alias of an existing data type, e.g. `UINT8`, the constructor fetches the aliased data type from the registry and returns it:
```cpp
#include <DemoTypeDataType.hpp>

#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <DataTypeRegistry.hpp>

namespace NES
{
DataTypeRegistryReturnType provideDemoTypeDataType(const DataTypeRegistryArguments args)
{
    return DataTypeProvider::provideDataType(DataType::Type::UINT8, args.nullable);
}
}
```

If `DemoType` is supposed to be a named basic data type with its own identity, e.g. a `UINT8` named `DemoType`, use the `DataType` constructor to construct the type.
It is pivotal that the type name (the constructor's third argument) is set to `DemoType`, i.e. the plugin key:

```cpp
#include <DemoTypeDataType.hpp>

#include <DataTypes/DataType.hpp>
#include <DataTypeRegistry.hpp>

namespace NES
{
DataTypeRegistryReturnType provideDemoTypeDataType(const DataTypeRegistryArguments args)
{
    return DataType{DataType::Type::UINT8, args.nullable, "DemoType"};
}
}
```

If `DemoType` is supposed to be a composite `STRUCT` data type, the constructor must first create the vector of fields that `DemoType` is composed of.
This requires fetching the data types of the fields from the DataType registry.

`STRUCT` data types may be nested, so struct fields can be structs themselves.

It is pivotal that the data types of the struct's fields are configured as not nullable. As for named basic types, the type name must be set to `DemoType`.
Assuming that `DemoType` is composed of a `UINT8` field named `Field1`, a `FLOAT64` field named `Field2`, and a `VARSIZED` field named `Field3`, we would implement the constructor like this:

```cpp
#include <DemoTypeDataType.hpp>

#include <string>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <Identifiers/Identifier.hpp>
#include <DataTypeRegistry.hpp>

namespace NES
{
DataTypeRegistryReturnType provideDemoTypeDataType(const DataTypeRegistryArguments args)
{
    /// Quoted (case-sensitive) field names keep their mixed-case spelling as canonical name, e.g. as JSON keys.
    std::vector<std::pair<Identifier, DataType>> fields;
    fields.emplace_back(
        Identifier::parse("\"Field1\""), DataTypeProvider::provideDataType(DataType::Type::UINT8, DataType::NULLABLE::NOT_NULLABLE));
    fields.emplace_back(
        Identifier::parse("\"Field2\""), DataTypeProvider::provideDataType(DataType::Type::FLOAT64, DataType::NULLABLE::NOT_NULLABLE));
    fields.emplace_back(
        Identifier::parse("\"Field3\""), DataTypeProvider::provideDataType(DataType::Type::VARSIZED, DataType::NULLABLE::NOT_NULLABLE));

    /// This constructor automatically sets the type of the DataType to STRUCT.
    return DataType{args.nullable, "DemoType", std::move(fields)};
}
}
```

## Using a Registered DataType in Queries
The `registry key` of a registered DataType, e.g. `DemoType` from the previous section, can be used to type fields in the schema declaration.
Keep in mind that some input and output formats, like `CSV`, do not support `STRUCT` types natively.
Thus, there is currently no default deserializer or serializer for `STRUCT` values in `CSV`. Use a format like `JSON` instead.
```sql
CREATE LOGICAL SOURCE stream(field2 DemoType NOT NULL);
```

At the same time, the `registry key` serves as the name of the constructor function for constants defined in queries.
The constructor of a named basic type takes a single argument of its underlying type, e.g. `DemoType(UINT8(1))`.
The constructor of a `STRUCT` type takes one argument per struct field, in field order. The i-th argument must be an expression of exactly the i-th field's data type, which also means that it must not be nullable.
A value of the composite `DemoType` can be constructed as follows:

```sql
SELECT DemoType(UINT8(1), FLOAT64(34.2), 'Hello World') AS constantField FROM stream INTO streamSink;
```

## Checking for a Registered DataType in Logical Functions
During type inference in a logical function, you might want to check whether the data type of a child expression corresponds to a registered type.
The easiest way to check this is the `DataType::join` function. For named types, which include all `STRUCT` types, it only returns a joined type if the `typeName`, `type`, and `fields` members of both data types are equal.

For the composite `DemoType`, we would perform the check like this:
```cpp
auto joinedType = child.getDataType().join(DataTypeProvider::provideDataType("DemoType"));
if (not joinedType.has_value())
{
    /// Throw error
}
/// Continue type inference
```

## Interacting with StructData in Physical Functions
Values of `STRUCT` data types are internally represented as `StructData` instances, which wrap the address of the struct's byte-aligned field values in memory.

### Accessing Values of Struct Fields
`StructData` exposes the `at()` function, which fetches the value of a struct field either by field index or by field name.

Here is an example for a `DemoType` value:
```cpp
const VarVal leftValue = leftPhysicalFunction.execute(record, arena);
/// Cast to StructData
const StructData structData = leftValue.getRawValueAs<StructData>();
/// Fetch field value by index
VarVal field1Val = structData.at(0);
/// Fetch field value by name
field1Val = structData.at(Identifier::parse("\"Field1\""));
```

### Constructing new StructData values
A physical function might have to construct a new `StructData` value, e.g. as a function result.

To create a new `StructData` value, you first have to allocate a buffer via the `Arena`.
It must be large enough to hold all field values of the desired data type. The number of bytes needed can be fetched via `DataType::getSizeInBytesWithoutNull()`.
Afterward, the buffer pointer can be wrapped into a new `StructData` instance.
`StructData` exposes the `writeAt()` functions to write the field values into the buffer in place.

`WARNING`: Aside from the initial `StructData` construction, we strongly discourage using `writeAt()` to modify struct memory in place.
It may even lead to an error, depending on the origin of the `StructData` instance.

In the following example, we create a new `StructData` instance for a value of the composite `DemoType` data type.
It receives `9` as the value of `Field1`, `42.2` as the value of `Field2`, and copies the value of `Field3` from a different `DemoType` `StructData` instance, `otherStruct`:

```cpp
const nautilus::val<int8_t*> structBuffer = arena.allocateMemory(outputType.getSizeInBytesWithoutNull());

/// Set inPlaceModifiable parameter to true so that the writeAt functions are usable.
StructData newStructData{structBuffer, outputType.fields, true, inlineVarSizedLoader(), inlineVarSizedStore()};

newStructData.writeAt(0, nautilus::val<uint8_t>{9});
newStructData.writeAt(1, nautilus::val<double>{42.2});
newStructData.writeAt(2, otherStruct.at(2));

/// Wrap into VarVal
VarVal structVal{newStructData, false, false};
```

### Parameter-Data-Type-Specific Physical Function Implementations
It is possible to override the physical function implementation of a logical function based on the data types of its input parameters.
For more information, refer to [guide/how_to_add_a_function.md](how_to_add_a_function.md).
