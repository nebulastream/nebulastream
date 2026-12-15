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
// Test cases for nautilus-traced-branch-tail-collision. Every line that must produce a warning ends with `// WARN`.
// Expected results follow measurements with Nautilus bee5f272 at host -O2 (see the README).

#include <cstdint>
#include <functional>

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
val<T> operator-(const val<T>&, const val<T>&);
template <typename T>
val<T> operator+(const val<T>&, int);
template <typename T>
val<bool> operator<(const val<T>&, const val<T>&);
template <typename R, typename... Args, typename... Vals>
val<R> invoke(R (*)(Args...), const Vals&...);
}

using nautilus::val;

int64_t minusProxy(int64_t, int64_t);
int64_t otherProxy(int64_t, int64_t);
val<int64_t> big(const val<int64_t>& a, const val<int64_t>& b);

val<int64_t> wrapper(const val<int64_t>& a, const val<int64_t>& b)
{
    return big(a, b);
}

__attribute__((noinline)) val<int64_t> noInlineWrapper(const val<int64_t>& a, const val<int64_t>& b)
{
    return big(a, b);
}

val<int64_t> other(const val<int64_t>& a, const val<int64_t>& b);
void writeInto(const val<int64_t>& a, const val<int64_t>& b);
void writeOther(const val<int64_t>& a, const val<int64_t>& b);

val<int64_t> sameFunction(val<int64_t> a, val<int64_t> b, val<bool> swap)
{
    if (swap)
        return big(b, a); // WARN
    return big(a, b);
}

val<int64_t> ifElse(val<int64_t> a, val<int64_t> b, val<bool> swap)
{
    if (swap)
    {
        return big(b, a); // WARN
    }
    else
    {
        return big(a, b);
    }
}

val<int64_t> inlinableWrapper(val<int64_t> a, val<int64_t> b, val<bool> swap)
{
    if (swap)
        return wrapper(b, a); // WARN
    return big(a, b);
}

val<int64_t> noInline(val<int64_t> a, val<int64_t> b, val<bool> swap)
{
    if (swap)
        return noInlineWrapper(b, a); // a real call: the return addresses differ
    return big(a, b);
}

val<int64_t> differentFunctions(val<int64_t> a, val<int64_t> b, val<bool> swap)
{
    if (swap)
        return other(b, a);
    return big(a, b);
}

val<int64_t> sameArguments(val<int64_t> a, val<int64_t> b, val<bool> swap)
{
    if (swap)
        return big(a, b); // the same operation with the same values: merging is correct
    return big(a, b);
}

val<int64_t> staticCondition(val<int64_t> a, val<int64_t> b, bool swap)
{
    if (swap)
        return big(b, a); // each trace contains one path
    return big(a, b);
}

val<int64_t> invokeSwapped(val<int64_t> a, val<int64_t> b, val<bool> swap)
{
    if (swap)
        return nautilus::invoke(minusProxy, b, a); // WARN
    return nautilus::invoke(minusProxy, a, b);
}

val<int64_t> invokeOtherFunction(val<int64_t> a, val<int64_t> b, val<bool> swap)
{
    if (swap)
        return nautilus::invoke(otherProxy, a, b); // WARN
    return nautilus::invoke(minusProxy, a, b);
}

val<int64_t> operatorSwapped(val<int64_t> a, val<int64_t> b, val<bool> swap)
{
    if (swap)
        return b - a; // WARN
    return a - b;
}

val<int64_t> freshInputs(val<int64_t> a, val<int64_t> b, val<bool> swap)
{
    if (swap)
        return big(b + 1, a); // b + 1 is a new value on this path: the alive sets differ
    return big(a + 1, b);
}

val<int64_t> assignThenCommon(val<int64_t> a, val<int64_t> b, val<bool> swap)
{
    val<int64_t> r = 0;
    if (swap)
        r = b - a;
    else
        r = a - b;
    return r;
}

void voidCalls(val<int64_t> a, val<int64_t> b, val<bool> swap)
{
    if (swap)
        writeInto(b, a); // WARN
    else
        writeInto(a, b);
}

val<int64_t> lambdaSwapped(val<int64_t> a, val<int64_t> b, val<bool> swap)
{
    const auto minus = [](const val<int64_t>& x, const val<int64_t>& y) { return x - y; };
    if (swap)
        return minus(b, a); // WARN
    return minus(a, b);
}

val<int64_t> lambdaCaptures(val<int64_t> a, val<int64_t> b, val<bool> swap)
{
    const auto ab = [&a, &b]() { return a - b; };
    const auto ba = [&a, &b]() { return b - a; };
    if (swap)
        return ba(); // WARN
    return ab();
}

val<int64_t> lambdasDifferentOperations(val<int64_t> a, val<int64_t> b, val<bool> swap)
{
    const auto f = [&a, &b]() { return big(a, b); };
    const auto g = [&a, &b]() { return other(a, b); };
    if (swap)
        return g();
    return f();
}

val<int64_t> conditionalOperator(val<int64_t> a, val<int64_t> b, val<bool> swap)
{
    return swap ? big(b, a) : big(a, b); // WARN
}

template <typename T>
val<T> operator+(const val<T>&, long);

struct Stream
{
    val<int64_t> state;
};

Stream& operator<<(Stream&, const char*);

val<int64_t> differentConstants(val<int64_t> a, val<bool> swap)
{
    if (swap)
        return a + 2L; // the constants become new traced values: the alive sets differ
    return a + 1L;
}

void differentLiterals(Stream& ss, val<bool> differ)
{
    if (differ)
    {
        ss << " != "; // like NautilusTestUtils::compareRecords; measured correct
    }
    else
    {
        ss << " == ";
    }
}

// else-if chains: the first and the last path can collide like an if and its else (T7)
val<int64_t> chainReturns(val<int64_t> a, val<int64_t> b, val<int64_t> k)
{
    if (k < a)
        return big(b, a); // WARN
    else if (k < b)
        return other(a, b);
    else
        return big(a, b);
}

void chainVoid(val<int64_t> a, val<int64_t> b, val<int64_t> k)
{
    if (k < a)
        writeInto(b, a); // WARN
    else if (k < b)
        nautilus::invoke(minusProxy, a, b);
    else
        writeInto(a, b);
}

void chainLambda(val<int64_t> a, val<int64_t> b, val<int64_t> k)
{
    const auto write = [](const val<int64_t>& x, const val<int64_t>& y) { writeInto(x, y); };
    if (k < a)
    {
        write(b, a); // WARN
    }
    else if (k < b)
    {
        writeOther(a, a); // another operation
    }
    else
    {
        write(a, b);
    }
}

void chainInputsDeclaredInBranch(val<int64_t> a, val<int64_t> b, val<int64_t> k)
{
    const auto write = [](const val<int64_t>& x, const val<int64_t>& y) { writeInto(x, y); };
    if (k < a)
    {
        const val<int64_t> x = b + 0; // declared in the branch: a new value on this path, as in PR 2507
        write(x, a);
    }
    else if (k < b)
    {
        writeOther(a, a); // another operation
    }
    else
    {
        const val<int64_t> x = a + 0;
        write(x, b);
    }
}

void chainStaticInnerCondition(val<int64_t> a, val<int64_t> b, val<bool> traced, bool plain)
{
    if (traced)
        writeOther(a, a); // another operation
    else if (plain)
        writeInto(b, a); // only one of this path and the next is in a trace
    else
        writeInto(a, b);
}

void chainElseBlock(val<int64_t> a, val<int64_t> b, val<int64_t> k)
{
    if (k < a)
    {
        writeInto(b, a); // WARN
    }
    else
    {
        if (k < b)
        {
            writeOther(a, a); // another operation
        }
        else
        {
            writeInto(a, b);
        }
    }
}
