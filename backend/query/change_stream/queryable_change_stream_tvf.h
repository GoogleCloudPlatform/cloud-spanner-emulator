//
// Copyright 2020 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//

#ifndef THIRD_PARTY_CLOUD_SPANNER_EMULATOR_BACKEND_QUERY_CHANGE_STREAM_QUERYABLE_CHANGE_STREAM_TVF_H_
#define THIRD_PARTY_CLOUD_SPANNER_EMULATOR_BACKEND_QUERY_CHANGE_STREAM_QUERYABLE_CHANGE_STREAM_TVF_H_

#include <memory>
#include <string>
#include <vector>

#include "googlesql/public/table_valued_function.h"
#include "googlesql/base/status_macros.h"

namespace google {
namespace spanner {
namespace emulator {
namespace backend {
class QueryableChangeStreamTvf : public googlesql::TableValuedFunction {
 public:
  explicit QueryableChangeStreamTvf(
      std::vector<std::string> function_name_path,
      const googlesql::FunctionSignature& signature,
      const googlesql::TVFRelation& result_schema)
      : googlesql::TableValuedFunction(function_name_path, /*group=*/"",
                                       {signature}),
        result_schema_(result_schema) {}

  static absl::StatusOr<std::unique_ptr<QueryableChangeStreamTvf>> Create(
      const std::string& tvf_name, googlesql::AnalyzerOptions options,
      googlesql::Catalog* catalog, googlesql::TypeFactory* type_factory,
      bool is_pg, bool is_mutable_key_range);

  static constexpr char kChangeStreamTvfStartTimestamp[] = "start_timestamp";
  static constexpr char kChangeStreamTvfEndTimestamp[] = "end_timestamp";
  static constexpr char kChangeStreamTvfPartitionToken[] = "partition_token";
  static constexpr char kChangeStreamTvfReadOptions[] = "read_options";
  static constexpr char kChangeStreamTvfHeartbeatMilliseconds[] =
      "heartbeat_milliseconds";
  ~QueryableChangeStreamTvf() override = default;

  // Resolves the output schema which is fixed for change stream TVFs.
  // See details at `googlesql::TableValuedFunction`
  absl::Status Resolve(
      const googlesql::AnalyzerOptions* analyzer_options,
      const std::vector<googlesql::TVFInputArgumentType>& actual_arguments,
      const googlesql::FunctionSignature& concrete_signature,
      googlesql::Catalog* catalog, googlesql::TypeFactory* type_factory,
      std::shared_ptr<googlesql::TVFSignature>* output_tvf_signature)
      const final {
    GOOGLESQL_ASSIGN_OR_RETURN(
        *output_tvf_signature,
        googlesql::TVFSignature::Create(actual_arguments, result_schema_));
    return absl::OkStatus();
  }

  googlesql::TVFRelation result_schema() const { return result_schema_; }

 private:
  // Output schema of the TVF.
  const googlesql::TVFRelation result_schema_;
};
}  // namespace backend
}  // namespace emulator
}  // namespace spanner
}  // namespace google

#endif  // THIRD_PARTY_CLOUD_SPANNER_EMULATOR_BACKEND_QUERY_CHANGE_STREAM_QUERYABLE_CHANGE_STREAM_TVF_H_
