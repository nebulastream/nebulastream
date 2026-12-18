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
// Test cases for nautilus-traced-branch-returns. Every line that must produce a warning ends with `// WARN`.

#include <cstdint>
#include <variant>

namespace nautilus
{
template <typename T>
struct val
{
    val(T) { }

    val() = default;

    operator bool() const { return true; }
};

template <typename T>
val<bool> operator<(const val<T>&, const val<T>&);
template <typename T>
val<T> operator*(const val<T>&, const val<T>&);
}

using nautilus::val;

// Like NebulaStream's VarVal: a variant of vals with an explicit conversion to bool
struct VarVal
{
    std::variant<val<int64_t>, val<double>> value;
    explicit operator bool() const;
    VarVal operator<(const VarVal&) const;
    VarVal operator*(const VarVal&) const;
    VarVal castToType(int) const;
};

bool isSigned();

// Main's ABS before the fix: a traced condition chooses between two returned values
val<int64_t> absTwoReturns(val<int64_t> x)
{
    if (x < val<int64_t>(0))
    {
        return x * val<int64_t>(-1); // WARN
    }
    return x;
}

// Philipp's fix: one value on every path, returned once
val<int64_t> absOneValue(val<int64_t> x)
{
    val<int64_t> result = x;
    if (x < val<int64_t>(0))
    {
        result = x * val<int64_t>(-1);
    }
    return result;
}

// Early return decided by a plain C++ bool: each trace contains only one path
val<int64_t> absStaticReturn(val<int64_t> x, bool isUnsigned)
{
    if (isUnsigned)
    {
        return x;
    }
    val<int64_t> result = x;
    if (x < val<int64_t>(0))
    {
        result = x * val<int64_t>(-1);
    }
    return result;
}

// The shape of AbsolutePhysicalFunction::execute on main: one static early return, then two returns behind a VarVal condition
VarVal absVarVal(const VarVal& value, const VarVal& zero, const VarVal& negativeOne)
{
    if (!isSigned())
    {
        return value.castToType(1);
    }
    auto widenedValue = value.castToType(2);
    if (widenedValue < zero)
    {
        return (widenedValue * negativeOne).castToType(2); // WARN
    }
    return widenedValue;
}

// The same with the fix
VarVal absVarValFixed(const VarVal& value, const VarVal& zero, const VarVal& negativeOne)
{
    if (!isSigned())
    {
        return value.castToType(1);
    }
    const auto widenedValue = value.castToType(2);
    auto magnitude = widenedValue;
    if (widenedValue < zero)
    {
        magnitude = (widenedValue * negativeOne).castToType(2);
    }
    return magnitude;
}

// Static and traced condition combined with &&: still traced
val<int64_t> mixedCondition(val<int64_t> x, bool flag)
{
    if (flag && x < val<int64_t>(0))
        return x * val<int64_t>(-1); // WARN
    return x;
}

// The same variable on every path keeps the same value alive
val<int64_t> sameVariable(val<int64_t> x)
{
    val<int64_t> result = x;
    if (x < val<int64_t>(0))
    {
        result = x * val<int64_t>(-1);
        return result;
    }
    return result;
}

// A function returning no traced value is not affected
int plainReturns(val<int64_t> x)
{
    if (x < val<int64_t>(0))
        return 1;
    return 2;
}

// A traced switch
val<int64_t> tracedSwitch(val<int64_t> x, val<int64_t> k)
{
    switch (static_cast<int>(0))
    {
        case 0:
            return x;
        default:
            return k;
    }
}

// Returns inside a lambda belong to the lambda
val<int64_t> lambdaReturns(val<int64_t> x)
{
    auto pick = [](val<int64_t> a, val<int64_t> b) -> val<int64_t>
    {
        if (a < b)
            return a; // WARN
        return b;
    };
    return pick(x, x);
}

namespace std
{
template <typename T>
struct optional
{
    T value;
    explicit operator bool() const;
    const T* operator->() const;
};
}

// Like ChainedHashMapRef::findChain: the optional's operator bool is a plain C++ test, even though BloomRef holds a val
struct BloomRef
{
    val<int64_t> state;
    val<bool> mightContain(val<int64_t>) const;
};

val<int64_t> lookup(val<int64_t>);

val<int64_t> optionalCheck(const std::optional<BloomRef>& bloom, val<int64_t> hash)
{
    if (not bloom)
    {
        return lookup(hash);
    }
    val<int64_t> chain = 0;
    if (bloom->mightContain(hash))
    {
        chain = lookup(hash);
    }
    return chain;
}
