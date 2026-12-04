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

#include "backend/schema/catalog/change_stream.h"

#include <algorithm>
#include <optional>
#include <string>
#include <vector>

#include "googlesql/public/options.pb.h"
#include "googlesql/public/type.pb.h"
#include "absl/memory/memory.h"
#include "absl/status/status.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "absl/strings/string_view.h"
#include "absl/strings/substitute.h"
#include "absl/types/span.h"
#include "backend/datamodel/types.h"
#include "backend/schema/catalog/table.h"
#include "backend/schema/ddl/operations.pb.h"
#include "backend/schema/graph/schema_graph_editor.h"
#include "backend/schema/graph/schema_node.h"
#include "backend/schema/parser/ddl_parser.h"
#include "backend/schema/updater/schema_validation_context.h"
#include "common/errors.h"
#include "common/limits.h"
#include "googlesql/base/status_macros.h"
#include "google/protobuf/repeated_ptr_field.h"
#include "absl/status/status.h"

namespace google {
namespace spanner {
namespace emulator {
namespace backend {

bool ChangeStream::TracksWholeTable(absl::string_view table_name) const {
  if (track_all_) {
    return true;
  }
  if (!for_clause_.has_value()) {
    return false;
  }
  for (const auto& entry : for_clause_->tracked_tables().table_entry()) {
    if (entry.table_name() == table_name) {
      return entry.has_all_columns();
    }
  }
  return false;
}

std::string JoinChangeStreamNames(
    absl::Span<const ChangeStream* const> change_streams) {
  return absl::StrJoin(change_streams, ",",
                       [](std::string* out, const ChangeStream* change_stream) {
                         absl::StrAppend(out, change_stream->Name());
                       });
}

absl::Status ChangeStream::Validate(SchemaValidationContext* context) const {
  return validate_(this, context);
}

absl::Status ChangeStream::ValidateUpdate(
    const SchemaNode* old, SchemaValidationContext* context) const {
  return validate_update_(this, old->template As<const ChangeStream>(),
                          context);
}

std::string ChangeStream::DebugString() const {
  return absl::Substitute("I:$0[$1]", name_, change_stream_data_table_->Name());
}

::google::protobuf::RepeatedPtrField<ddl::SetOption> ChangeStream::options() const {
  ::google::protobuf::RepeatedPtrField<ddl::SetOption> options;
  auto add_string_option = [&options](absl::string_view name,
                                      const std::optional<std::string>& value) {
    if (!value.has_value()) return;
    ddl::SetOption* option = options.Add();
    option->set_option_name(name);
    option->set_string_value(*value);
  };
  auto add_bool_option = [&options](absl::string_view name,
                                    std::optional<bool> value) {
    if (!value.has_value()) return;
    ddl::SetOption* option = options.Add();
    option->set_option_name(name);
    option->set_bool_value(*value);
  };
  add_string_option(ddl::kChangeStreamValueCaptureTypeOptionName,
                    value_capture_type_);
  add_string_option(ddl::kChangeStreamRetentionPeriodOptionName,
                    retention_period_);
  add_bool_option(ddl::kChangeStreamExcludeInsertOptionName, exclude_insert_);
  add_bool_option(ddl::kChangeStreamExcludeUpdateOptionName, exclude_update_);
  add_bool_option(ddl::kChangeStreamExcludeDeleteOptionName, exclude_delete_);
  add_bool_option(ddl::kChangeStreamAllowTxnExclusionOptionName,
                  allow_txn_exclusion_);
  add_bool_option(ddl::kChangeStreamExcludeTtlDeletesOptionName,
                  exclude_ttl_deletes_);
  add_string_option(ddl::kChangeStreamPartitionModeOptionName, partition_mode_);
  return options;
}

absl::Status ChangeStream::DeepClone(SchemaGraphEditor* editor,
                                     const SchemaNode* orig) {
  GOOGLESQL_ASSIGN_OR_RETURN(const auto* change_stream_data_table,
                   editor->Clone(change_stream_data_table_));
  change_stream_data_table_ = change_stream_data_table->As<const Table>();
  GOOGLESQL_ASSIGN_OR_RETURN(const auto* change_stream_partition_table,
                   editor->Clone(change_stream_partition_table_));
  change_stream_partition_table_ =
      change_stream_partition_table->As<const Table>();
  return absl::OkStatus();
}

}  // namespace backend
}  // namespace emulator
}  // namespace spanner
}  // namespace google
