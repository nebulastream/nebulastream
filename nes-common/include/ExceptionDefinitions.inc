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

/// NOTE: we have to omitt the pragma once to enable macro triggering mutliple times

/// NOLINT(clang-diagnostic-error)
#ifndef EXCEPTION
#    error "This file should not be included directly! Include it via <ErrorHandling.hpp>"
#endif

/// 1XXX Configuration Errors
EXCEPTION(InvalidConfigParameter, 1000, "invalid config parameter")
EXCEPTION(CannotLoadConfig, 1001, "cannot load config")
EXCEPTION(SLTUnexpectedToken, 1002, "unexpected token in sql logic test file")
EXCEPTION(SLTWrongSchema, 1003, "schema is not equal to query result schema")
EXCEPTION(InvalidUUID, 1004, "invalid UUID")

/// 2XXX Errors during query registration, optimization, and compilation
EXCEPTION(InvalidQuerySyntax, 2000, "invalid query syntax")
EXCEPTION(CannotSerialize, 2001, "cannot serialize")
EXCEPTION(CannotDeserialize, 2002, "cannot deserialize")
EXCEPTION(CannotInferSchema, 2003, "cannot infer schema")
EXCEPTION(FieldNotFound, 2004, "field not found")
EXCEPTION(FieldAlreadyExists, 2005, "field already exists")
EXCEPTION(DifferentFieldTypeExpected, 2006, "different field type expected")
EXCEPTION(CannotInferStamp, 2007, "cannot infer stamp")
EXCEPTION(UnsupportedQuery, 2008, "specified query is (currently) not supported")
EXCEPTION(InvalidIdentifier, 2009, "invalid identifier")
EXCEPTION(InvalidLiteral, 2010, "invalid literal")
EXCEPTION(UnknownWindowType, 2011, "unknown window type")
EXCEPTION(UnknownPhysicalType, 2012, "unknown physical type")
EXCEPTION(UnknownJoinStrategy, 2013, "unknown join strategy")
EXCEPTION(UnknownPluginType, 2014, "unknown plugin type")
EXCEPTION(UnknownFunctionType, 2015, "unknown function type")
EXCEPTION(UnknownSinkType, 2016, "unknown sink type")
EXCEPTION(UnknownSourceType, 2017, "unknown source type")
EXCEPTION(UnknownSinkFormat, 2018, "unknown sink format")
EXCEPTION(UnknownAggregationType, 2019, "unknown aggregation type")
EXCEPTION(UnknownOperation, 2020, "tried to execute an unsupported operation")
EXCEPTION(UnknownInputFormatterType, 2021, "unknown input formatter type")
EXCEPTION(UnknownOptimizerRule, 2022, "unknown optimizer rule")
EXCEPTION(UnknownDataType, 2023, "unknown data type")
EXCEPTION(QueryDescriptionNotReadable, 2024, "could not read query description")
EXCEPTION(QueryDescriptionNotParsable, 2025, "could not parse query description")
EXCEPTION(QueryInvalid, 2026, "query is invalid")
EXCEPTION(LogicalSourceNotFoundInQueryDescription, 2027, "logical source was not found in the query description")
EXCEPTION(TypeInferenceException, 2028, "failed to apply type inference")
EXCEPTION(InvalidStatement, 2029, "invalid statement")
EXCEPTION(UnknownSourceName, 2030, "unknown source name")
EXCEPTION(SourceAlreadyExists, 2031, "source already exists")
EXCEPTION(QueryCompilerError, 2032, "query compiler / backend throwed an error")
EXCEPTION(UnknownSinkName, 2033, "unknown sink name")
EXCEPTION(SinkAlreadyExists, 2034, "sink already exists")
EXCEPTION(QueryAlreadyRegistered, 2035, "query already registered")
EXCEPTION(UnknownOutputFormatterType, 2036, "unknown output formatter type")
EXCEPTION(InvalidOptimizerRuleset, 2037, "invalid optimizer ruleset")
EXCEPTION(UnknownModelName, 2040, "unknown model name")
EXCEPTION(ModelAlreadyExists, 2041, "model already exists")
EXCEPTION(CannotLoadModel, 2042, "cannot load model")
EXCEPTION(CannotLoadPlugin, 2043, "cannot load plugin")
EXCEPTION(UnknownValueSerializerType, 2044, "unknown value serializer type")
EXCEPTION(UnknownValueDeserializerType, 2045, "unknown value deserializer type")
EXCEPTION(ForbiddenStructInPlaceModification, 2046, "forbidden in-place modification of struct data")
EXCEPTION(ForbiddenStructName, 2047, "forbidden struct name")

/// 23XX Distributed
EXCEPTION(PlacementFailure, 2300, "placement failure")
EXCEPTION(InvalidTopology, 2301, "invalid topology")
EXCEPTION(UnknownWorker, 2302, "unknown worker")
EXCEPTION(DistributedFailure, 2303, "distributed failure")
EXCEPTION(WorkerUnreachable, 2304, "worker could not be reached")
EXCEPTION(WorkerAlreadyExists, 2305, "worker already exists")

/// 3XXX Errors during query runtime
EXCEPTION(BufferAllocationFailure, 3000, "buffer allocation failure")
EXCEPTION(QueryNotRegistered, 3001, "query not registered")
EXCEPTION(CannotFormatMalformedStringValue, 3002, "cannot format malformed string value")
EXCEPTION(CannotAllocateBuffer, 3003, "cannot allocate buffer")
EXCEPTION(SkippingDelayedTaskDuringShutdown, 3004, "skipping delayed task during shutdown")
EXCEPTION(TuplesTooLargeForPipelineBufferSize, 3005, "tuples too large for pipeline buffer size")
EXCEPTION(InferenceRuntimeFailure, 3006, "inference runtime failure")
EXCEPTION(ArithmeticalError, 3013, "arithmetical error")
EXCEPTION(WindowingError, 3014, "windowing error")
EXCEPTION(IOError, 3015, "I/O error")
EXCEPTION(OutOfRangeAccess, 3016, "out of range access")

/// 4XXX Errors interpreting data stream, sources and sinks
EXCEPTION(CannotFormatSourceData, 4000, "cannot format source data")
EXCEPTION(RunningRoutineFailure, 4001, "error in running routine of SourceThread") /// TODO #237: Improve error handling in sources
EXCEPTION(CannotOpenSource, 4002, "failed to open a source")
EXCEPTION(FormattingError, 4003, "error during formatting")
EXCEPTION(CannotOpenSink, 4004, "failed to open a sink")
EXCEPTION(CannotWriteToSink, 4005, "failed to write to a sink")
EXCEPTION(CannotReadFromSource, 4006, "failed to read from a source")

/// 5XXX API errors
EXCEPTION(QueryNotFound, 5000, "query is not registered")
EXCEPTION(QueryStartFailed, 5002, "query start call failed")
EXCEPTION(QueryStopFailed, 5003, "query stop call failed")
EXCEPTION(QueryUnregistrationFailed, 5004, "query unregistration call failed")
EXCEPTION(QueryStatusFailed, 5005, "query status call failed")
EXCEPTION(QueryWaitTimeout, 5006, "timed out waiting for a query to reach the requested state")
EXCEPTION(QueryWaitCancelled, 5007, "the wait for a query was cancelled")

/// 6XXX Errors reading or writing the coordinator's catalog
EXCEPTION(CatalogUnavailable, 6000, "catalog is unavailable")
EXCEPTION(CatalogWriteRejected, 6001, "catalog rejected the write")

/// 9XXX Internal errors (e.g. bugs)
EXCEPTION(FunctionNotImplemented, 9000, "function not implemented")
EXCEPTION(InvalidRefCountForBuffer, 9001, "invalid reference counter for buffer")
EXCEPTION(InvalidDynamicCast, 9002, "Invalid dynamic cast")
EXCEPTION(NotImplemented, 9003, "not implemented")

/// Special errors
EXCEPTION(UnknownException, 9999, "unknown exception")

/// Test Exception is thrown in testing related code, to differentiate between system errors and errors during test setup/cleanup
EXCEPTION(TestException, 10000, "exception in test code")
