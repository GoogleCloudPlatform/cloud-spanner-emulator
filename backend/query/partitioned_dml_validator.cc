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

#include "backend/query/partitioned_dml_validator.h"

#include "googlesql/resolved_ast/resolved_ast.h"
#include "googlesql/resolved_ast/resolved_ast_visitor.h"
#include "googlesql/resolved_ast/resolved_node_kind.pb.h"
#include "absl/status/status.h"
#include "common/errors.h"

namespace google {
namespace spanner {
namespace emulator {
namespace backend {

absl::Status PartitionedDMLValidator::DefaultVisit(
    const googlesql::ResolvedNode* node) {
  if (node->node_kind() == googlesql::RESOLVED_INSERT_STMT) {
    return error::NoInsertForPartitionedDML();
  }
  // For other kinds of DML statements, visit the full tree to collect
  // the number of tables involved.
  return googlesql::ResolvedASTVisitor::DefaultVisit(node);
}

absl::Status PartitionedDMLValidator::VisitResolvedTableScan(
    const googlesql::ResolvedTableScan* scan) {
  num_tables_++;
  // Partitioned DML does not support more than 1 table.
  if (num_tables_ > 1) {
    return error::PartitionedDMLOnlySupportsSimpleQuery();
  }
  // Continue to visit the rest of the tree.
  return googlesql::ResolvedASTVisitor::DefaultVisit(scan);
}

}  // namespace backend
}  // namespace emulator
}  // namespace spanner
}  // namespace google
