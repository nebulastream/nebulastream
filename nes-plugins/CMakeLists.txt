# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

include(${PROJECT_SOURCE_DIR}/cmake/PluginRegistrationUtil.cmake)

# Support libraries shared by several plugins. Not plugins themselves (they register nothing), so
# they are added directly and must be configured before the plugins that link them.
add_subdirectory("Common/ODBCConnection")

# NOTE: Since these plugins are part of the main NebulaStream repo,
#       we apply the same care and test coverage requirements to these plugins that we apply to the rest of the system.

# add plugin directories to the build (adding all dependencies of each plugin)
add_plugin("Sources/TCPSource")
add_plugin("Sources/MQTTSource")
add_plugin("Sources/GeneratorSource")
add_plugin("Sinks/VoidSink")
add_plugin("Sinks/MQTTSink")
add_plugin("Sinks/KafkaSink")
add_plugin("Sinks/TCPSink")
add_plugin("InputFormatters/JSONInputFormatter")
add_plugin("OutputFormatters/JSONOutputFormatter")
add_plugin("Rules/RedundantUnionRemovalRule")
add_plugin("Functions/Conditional")
add_plugin("OutputFormatters/JSONOutputFormatter/Serializers")
add_plugin("InputFormatters/JSONInputFormatter/Deserializers")
add_plugin("Sources/ODBCSource")
add_plugin("Sinks/HTTPSink")
add_plugin("Functions/IsNaN")
add_plugin("Functions/ValueOrNull")
add_plugin("Functions/Fmt")
add_plugin("Functions/Lookback")

if (NES_ENABLES_TESTS)
  # ChecksumSink depends on Checksum.cpp from systest which is only added when tests are enabled.
  add_plugin("Sinks/ChecksumSink")
endif()
