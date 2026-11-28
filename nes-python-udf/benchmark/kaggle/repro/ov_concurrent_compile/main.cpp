// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Milestone M4: reproduces the heap corruption of concurrent OpenVINO compiles of one shared ov::Model, as
// OpenVinoRuntimeBackend.cpp did when the compile ran outside its lock. Reads each model as NES does (XML text and a
// weights tensor, batch dimension 1), then compiles it from THREADS threads at the same time with NES's compile hints.
// MODE "shared" passes the same ov::Model to every compile, "clone" gives each compile its own clone.
// Usage: ov_concurrent_compile MODE THREADS MODEL.xml [MODEL.xml...]

#include <cstdint>
#include <cstdio>
#include <fstream>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <openvino/openvino.hpp>

static std::string readFile(const std::string& path)
{
    std::ifstream in(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

int main(int argc, char** argv)
{
    if (argc < 4)
    {
        std::fprintf(stderr, "Usage: %s shared|clone THREADS MODEL.xml...\n", argv[0]);
        return 2;
    }
    const std::string mode = argv[1];
    const int threads = std::stoi(argv[2]);
    ov::Core core;
    std::mutex mutex;
    for (int m = 3; m < argc; ++m)
    {
        const std::string xmlPath = argv[m];
        const auto xml = readFile(xmlPath);
        const auto bin = readFile(xmlPath.substr(0, xmlPath.size() - 4) + ".bin");
        ov::Tensor weights(ov::element::u8, {bin.size()});
        std::memcpy(weights.data<std::uint8_t>(), bin.data(), bin.size());
        auto model = core.read_model(xml, weights);
        std::map<ov::Output<ov::Node>, ov::PartialShape> shapes;
        for (const auto& input : model->inputs())
        {
            auto shape = input.get_partial_shape();
            if (shape.rank().is_static() && shape.size() > 1 && shape[0].is_dynamic())
            {
                shape[0] = 1;
            }
            shapes.emplace(input, shape);
        }
        model->reshape(shapes);
        std::fprintf(stderr, "%s: compiling %d times (%s)\n", xmlPath.c_str(), threads, mode.c_str());
        std::vector<std::jthread> compilers;
        for (int t = 0; t < threads; ++t)
        {
            compilers.emplace_back(
                [&]
                {
                    std::shared_ptr<ov::Model> own = model;
                    if (mode == "clone")
                    {
                        const std::scoped_lock lock(mutex);
                        own = model->clone();
                    }
                    auto compiled = core.compile_model(
                        own,
                        "CPU",
                        ov::hint::execution_mode(ov::hint::ExecutionMode::ACCURACY),
                        ov::hint::performance_mode(ov::hint::PerformanceMode::LATENCY),
                        ov::hint::enable_cpu_pinning(false));
                    auto request = compiled.create_infer_request();
                });
        }
    }
    std::fprintf(stderr, "done\n");
    return 0;
}
