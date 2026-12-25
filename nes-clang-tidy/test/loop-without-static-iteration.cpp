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
// Test cases for nautilus-loop-without-static-iteration. Every line that must produce a warning ends with `// WARN`.

#include <cstdint>
#include <vector>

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
val<T> operator+(const val<T>&, int);
template <typename R, typename... Args>
void invoke(R (*)(Args...), ...);

template <typename T>
struct static_val
{
    static_val(T) { }

    operator T() const { return T{}; }

    static_val& operator++() { return *this; }
};

template <typename Iterator>
struct static_iterator
{
    Iterator it;

    auto& operator*() const { return *it; }

    static_iterator& operator++()
    {
        ++it;
        return *this;
    }

    bool operator!=(const static_iterator& other) const { return it != other.it; }
};

template <typename Container>
struct static_iterable
{
    Container& container;

    explicit static_iterable(Container& c) : container(c) { }

    auto begin() { return static_iterator<decltype(container.begin())>{container.begin()}; }

    auto end() { return static_iterator<decltype(container.end())>{container.end()}; }
};
}

using nautilus::val;

// Like VarVal / Record: holds a val, so calls on it trace operations
struct Record
{
    val<int64_t> value;
    void write(int field, val<int64_t> v);
    val<int64_t> read(int field) const;
};

void release(int64_t*);
val<bool> cond();

void plainRangeFor(Record& record, const std::vector<int>& fields)
{
    for (const int field : fields) // WARN
        record.write(field, record.read(field) + 1);
}

void plainIndexFor(Record& record, const std::vector<int>& fields)
{
    for (size_t i = 0; i < fields.size(); ++i) // WARN
        record.write(fields[i], 0);
}

void plainLoopWithInvoke(const std::vector<int64_t*>& pointers)
{
    for (int64_t* p : pointers) // WARN
        nautilus::invoke(release, p);
}

void plainWhile(Record& record, std::vector<int> fields)
{
    while (!fields.empty()) // WARN
    {
        record.write(fields.back(), 0);
        fields.pop_back();
    }
}

void staticIterable(Record& record, std::vector<int>& fields)
{
    for (const int field : nautilus::static_iterable(fields))
        record.write(field, 0);
}

void staticValCounter(Record& record, const std::vector<int>& fields)
{
    for (nautilus::static_val<uint64_t> i = 0; i < fields.size(); ++i)
        record.write(fields[i], 0);
}

void tracedLoop(Record& record, val<int64_t> n)
{
    for (val<int64_t> i = 0; i < n; i = i + 1) // a traced loop stays a loop in the trace
        record.write(0, i);
}

void plainLoopWithoutTracing(const std::vector<int>& fields, std::vector<int>& out)
{
    for (const int field : fields) // traces nothing: plain C++ work while tracing
        out.push_back(field * 2);
}

void plainLoopInLambda(Record& record, const std::vector<int>& fields)
{
    auto body = [&]()
    {
        for (const int field : fields) // WARN
            record.write(field, 0);
    };
    body();
}

template <typename R>
void templateLoop(R& record, const std::vector<int>& fields)
{
    for (const int field : fields) // WARN
        record.write(field, 0);
}

template void templateLoop<Record>(Record&, const std::vector<int>&);

template <typename F>
void runTraced(F&& f);

void loopDefinesLambdas(Record& record, const std::vector<int>& fields)
{
    for (const int field : fields) // defines a lambda per iteration, traces nothing itself
        runTraced([&]() { record.write(field, 0); });
}

#define LOG_RECORD(r) \
    do \
    { \
        (r).write(0, 0); \
    } while (0)

void macroDoWhileZero(Record& record)
{
    LOG_RECORD(record); // do-while(0) runs once
}
