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

#include <memory>
#include <utility>
#include <vector>
#include <InferenceRuntime.hpp>
#include <Model.hpp>
#include <RuntimeBackend.hpp>

namespace NES
{

/// The backend's part of a shared model: the compiled model, and how to create a runtime backend (one concurrent inference) on it.
struct SharedInferenceModel::Impl
{
    explicit Impl(std::vector<TensorSpec> inputs) : inputs(std::move(inputs)) { }

    Impl(const Impl&) = delete;
    Impl& operator=(const Impl&) = delete;
    Impl(Impl&&) = delete;
    Impl& operator=(Impl&&) = delete;
    virtual ~Impl() = default;

    /// A backend for one concurrent inference of `model`, whose implementation this is. The backend keeps `model` alive.
    [[nodiscard]] virtual std::unique_ptr<RuntimeBackend> createBackend(std::shared_ptr<const SharedInferenceModel> model) const = 0;

    std::vector<TensorSpec> inputs;
};

}
