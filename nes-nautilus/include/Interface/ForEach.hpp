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

#include <nautilus/control_flow.hpp>

namespace NES
{

/// The explicit counterpart of `for (const auto element : range)` for the ranges of traced code, such as a ChainedHashMapRef or a PagedVectorRef.
/// Nautilus traces the body once. nautilus::Break() and nautilus::Continue() leave the loop and the iteration.
/// See docs/technical/nautilus_branches.md for the rules that the body has to follow.
template <typename Range, typename BodyFn>
void ForEach(const Range& range, const BodyFn& body) /// NOLINT(readability-identifier-naming) named like the nautilus constructs
{
    auto iterator = range.begin();
    const auto end = range.end();
    nautilus::For([] { }, [&] { return iterator != end; }, [&] { ++iterator; }, [&] { body(*iterator); });
}

}
