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

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <ostream>
#include <stop_token>
#include <string>
#include <string_view>
#include <unordered_map>

#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <DataTypes/UnboundField.hpp>
#include <DataTypes/UnboundSchema.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Sources/Source.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

struct Context;

/// Named DB_HOST/DB_PORT rather than HOST/PORT because HOST is the generic placement key of every source.
struct ODBCSourceConfig
{
    std::string dbHost;
    std::string dbPort;
    std::string database;
    std::string username;
    std::string password;
    std::string driver;
    int64_t pollIntervalMs{};
    /// Must contain exactly one `?`: the lower watermark bound of the incremental poll.
    std::string query;
    /// Only the SQL Server dialect of the connection string uses it: Microsoft's ODBC Driver 18 defaults to
    /// Encrypt=Mandatory, so a server with a self-signed certificate needs TrustServerCertificate=yes.
    bool trustServerCertificate{};
    /// The UTC offset of the source's timestamp column in whole hours, in [-24, 24]. The poller starts its watermark at
    /// the UTC wall clock shifted by this offset, so it lines up with a column that stores local time.
    int64_t timezoneOffsetHours{};
    /// Milliseconds since the epoch (UTC) where the first poll starts instead of now; 0 means now. For catching up on
    /// rows a query missed, or evaluating a new query over the past.
    int64_t startAfterMs{};

    static std::expected<ODBCSourceConfig, Exception> fromConfig(const InstantiatedConfig& config);
};

class ODBCSource : public Source
{
public:
    static constexpr std::string_view NAME = "ODBC";

    ODBCSource(const ODBCSourceConfig& config, const SourceDescriptor& sourceDescriptor);
    ~ODBCSource() override;

    ODBCSource(const ODBCSource&) = delete;
    ODBCSource& operator=(const ODBCSource&) = delete;
    ODBCSource(ODBCSource&&) = delete;
    ODBCSource& operator=(ODBCSource&&) = delete;

    FillTupleBufferResult fillTupleBuffer(TupleBuffer& tupleBuffer, const std::stop_token& stoken) override;

    /// Open ODBC connection.
    void open(std::shared_ptr<AbstractBufferProvider> bufferProviderPtr) override;
    /// Close ODBC connection.
    void close() override;

    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

    [[nodiscard]] bool addsMetadata() const override { return false; }

    [[nodiscard]] std::ostream& toString(std::ostream& str) const override;

private:
    size_t pollIntervalMs;
    std::string query;
    Schema<UnqualifiedUnboundField, Ordered> schema;
    std::chrono::hours timezoneOffset;
    size_t startAfterMs;
    std::shared_ptr<AbstractBufferProvider> bufferProvider;

    std::unique_ptr<Context> sourceContext;
};


}
