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

#include <optional>

#include <Codecs/DecoderDescriptor.hpp>
#include <PhysicalOperator.hpp>

namespace NES
{

/// A decoder of the source at the start of its pipeline.
/// It generates no code: the source thread runs the decoders of its pipeline on the bytes that it reads.
class DecoderPhysicalOperator final : public PhysicalOperatorConcept
{
public:
    explicit DecoderPhysicalOperator(DecoderDescriptor descriptor);
    [[nodiscard]] std::optional<PhysicalOperator> getChild() const override;
    void setChild(PhysicalOperator child) override;

    [[nodiscard]] const DecoderDescriptor& getDescriptor() const;

    bool operator==(const DecoderPhysicalOperator& other) const;

private:
    std::optional<PhysicalOperator> child;
    DecoderDescriptor descriptor;
};

}
