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
// Test cases for nautilus-jump-over-traced-destructor. Every line that must produce a warning ends with `// WARN`.

#include <cstdint>

namespace nautilus
{
template <typename T>
struct val
{
    val(T) { }

    val() = default;

    ~val() { } // the real val<T> traces a `destruct` for class types that are not trivially destructible

    operator bool() const { return true; }
};

template <typename T>
val<bool> operator<(const val<T>&, const val<T>&);
template <typename T>
val<T> operator+(const val<T>&, int);
template <typename R, typename... Args>
void invoke(R (*)(Args...), ...);
}

using nautilus::val;

struct TupleBuffer
{
    ~TupleBuffer(); // not trivially destructible
};

struct Trivial
{
};

// Like NebulaStream's OwnedNautilusBuffer: no own destructor, but a member val<class with destructor>
struct OwnedBuffer
{
    val<TupleBuffer> buffer;
};

// Contains an OwnedBuffer, like PagedVectorRef
struct PagedRef
{
    int size = 0;
    OwnedBuffer owned;
};

// User destructor that calls invoke, like Owned in the reproducer
void release(int64_t*);

struct Owned
{
    int64_t* ptr;

    ~Owned() { nautilus::invoke(release, ptr); }
};

// Opt-in annotation for destructors defined in another translation unit
struct [[clang::annotate("nautilus::traced_destructor")]] Annotated
{
    ~Annotated();
};

// Not traced: val of a trivial class, val of a pointer, a reference
struct NotTraced
{
    val<Trivial> trivial;
    val<TupleBuffer*> pointer;
};

val<bool> cond();
bool staticFlag();

void breakOverMember(val<int> n)
{
    for (val<int> i = 0; i < n; i = i + 1)
    {
        OwnedBuffer buffer;
        if (cond())
            break; // WARN
    }
}

void breakOverNestedMember(val<int> n)
{
    for (val<int> i = 0; i < n; i = i + 1)
    {
        PagedRef ref;
        if (cond())
            break; // WARN
    }
}

void breakOverAnnotated(val<int> n)
{
    for (val<int> i = 0; i < n; i = i + 1)
    {
        Annotated a;
        if (cond())
            break; // WARN
    }
}

void breakOverUserDestructor(val<int> n)
{
    for (val<int> i = 0; i < n; i = i + 1)
    {
        Owned o{nullptr};
        if (cond())
            break; // WARN
    }
}

void breakOverNotTraced(val<int> n)
{
    for (val<int> i = 0; i < n; i = i + 1)
    {
        NotTraced t;
        Trivial trivial;
        if (cond())
            break;
    }
}

void breakUnderStaticCondition(val<int> n)
{
    for (val<int> i = 0; i < n; i = i + 1)
    {
        OwnedBuffer buffer;
        if (staticFlag()) // plain C++ bool: each trace sees only one of the two paths
            break;
    }
}

void breakBeforeDeclaration(val<int> n)
{
    for (val<int> i = 0; i < n; i = i + 1)
    {
        if (cond())
            break; // the buffer is not alive yet
        OwnedBuffer buffer;
    }
}

void breakAfterInnerScope(val<int> n)
{
    for (val<int> i = 0; i < n; i = i + 1)
    {
        val<bool> matched = false;
        {
            OwnedBuffer buffer;
            matched = cond();
        }
        if (matched)
            break; // the buffer's scope ended before the jump
    }
}

void continueOverBody(val<int> n)
{
    for (val<int> i = 0; i < n; i = i + 1)
    {
        OwnedBuffer buffer;
        if (cond())
            continue; // continues where the body's normal end continues
        Trivial t;
    }
}

void continueOutOfInnerBlock(val<int> n)
{
    for (val<int> i = 0; i < n; i = i + 1)
    {
        {
            OwnedBuffer buffer;
            if (cond())
                continue; // WARN
        }
        Trivial afterBlock; // the inner block's normal end continues here, not at the increment
    }
}

void continueOutOfLastInnerBlock(val<int> n)
{
    for (val<int> i = 0; i < n; i = i + 1)
    {
        Trivial before;
        {
            OwnedBuffer buffer;
            if (cond())
                continue; // the block is the last statement, so its normal end also reaches the increment
        }
    }
}

void returnFromLoop(val<int> n)
{
    for (val<int> i = 0; i < n; i = i + 1)
    {
        OwnedBuffer buffer;
        if (cond())
            return; // WARN
    }
}

val<int> returnAtTopLevel()
{
    OwnedBuffer buffer;
    if (cond())
        return 1; // both returns leave the function
    return 2;
}

void returnFromInnerBlock()
{
    {
        OwnedBuffer buffer;
        if (cond())
            return; // WARN
    }
    Trivial afterBlock;
}

void breakOutOfWhile()
{
    while (cond())
    {
        OwnedBuffer buffer;
        if (cond())
            break; // WARN
    }
}

void breakOverForInit(val<int> n)
{
    for (OwnedBuffer buffer; cond();)
    {
        if (cond())
            break; // the for-init variable ends after the loop either way
    }
}

void returnOverForInit()
{
    for (OwnedBuffer buffer; cond();)
    {
        if (cond())
            return; // WARN
    }
    Trivial afterLoop;
}

struct Range
{
    OwnedBuffer* begin();
    OwnedBuffer* end();
};

void breakOverRangeForVariable(Range& range)
{
    for (OwnedBuffer buffer : range)
    {
        if (cond())
            break; // WARN
    }
}

void breakOverRangeForReference(Range& range)
{
    for (OwnedBuffer& buffer : range)
    {
        if (cond())
            break; // a reference owns nothing
    }
}

void breakInSwitch(int k)
{
    for (;;)
    {
        switch (k)
        {
            case 0: {
                OwnedBuffer buffer;
                if (cond())
                    break; // WARN
                Trivial afterIf;
                break; // unconditional: no traced branch between the declaration and this break
            }
            default:
                break;
        }
    }
}

void lambdaReturn(val<int> n)
{
    auto body = [&]()
    {
        OwnedBuffer buffer;
        if (cond())
            return; // leaves the lambda like its normal end
    };
    for (val<int> i = 0; i < n; i = i + 1)
        body();
}

template <typename Buffer>
void templateBreak(val<int> n)
{
    for (val<int> i = 0; i < n; i = i + 1)
    {
        Buffer buffer;
        if (cond())
            break; // WARN
    }
}

template void templateBreak<OwnedBuffer>(val<int>);
