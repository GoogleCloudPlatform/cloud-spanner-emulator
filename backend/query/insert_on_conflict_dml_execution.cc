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

#include "backend/query/insert_on_conflict_dml_execution.h"

#include <iterator>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "googlesql/public/analyzer_options.h"
#include "googlesql/public/catalog.h"
#include "googlesql/public/function_signature.h"
#include "googlesql/public/id_string.h"
#include "googlesql/public/options.pb.h"
#include "googlesql/public/type.h"
#include "googlesql/public/types/type.h"
#include "googlesql/resolved_ast/resolved_ast.h"
#include "googlesql/resolved_ast/resolved_column.h"
#include "googlesql/resolved_ast/rewrite_utils.h"
#include "absl/algorithm/container.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/log/log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "backend/access/read.h"
#include "backend/access/write.h"
#include "backend/datamodel/key.h"
#include "backend/query/catalog.h"
#include "backend/query/function_catalog.h"
#include "backend/query/query_engine_util.h"
#include "backend/schema/catalog/table.h"
#include "common/constants.h"
#include "common/errors.h"
#include "googlesql/base/ret_check.h"
#include "googlesql/base/status_macros.h"

namespace google {
namespace spanner {
namespace emulator {
namespace backend {

constexpr char kReservedIndexNameForPrimaryKey[] = "PRIMARY_KEY";

namespace {
using InsertRow = std::vector<googlesql::Value>;
using googlesql::MakeResolvedUpdateItem;
using googlesql::ResolvedColumnRef;
using googlesql::ResolvedDMLValue;
using googlesql::ResolvedInsertStmt;
using googlesql::ResolvedOnConflictClauseEnums;
using googlesql::ResolvedSubqueryExpr;
}  // namespace

absl::Status InsertOnConflictDoUpdateRewriter::VisitResolvedColumnRef(
    const ResolvedColumnRef* node) {
  // If the column reference is not from the insert row i.e. it is not of the
  // form `excluded.<column_name>` then no rewrite is needed.
  if (!column_ids_referenced_from_insert_row_.contains(
          node->column().column_id())) {
    return CopyVisitResolvedColumnRef(node);
  }

  // Return error if the column reference has commit timestamp value.
  // It is not allowed to read columns with commit timestamp value in SET or
  // WHERE clauses (except a caveat that is already handled before calling
  // this rewriter).
  if (column_ids_with_commit_timestamp_value_.contains(
          node->column().column_id())) {
    return error::PendingCommitTimestampDmlValueOnly();
  }
  std::pair<const googlesql::Type*, int> column_info =
      column_ids_referenced_from_insert_row_.at(node->column().column_id());
  auto array_element_column_ref = googlesql::MakeResolvedColumnRef(
      struct_column_holder_->type(), *struct_column_holder_,
      node->is_correlated());
  // Build RESOLVED_GET_STRUCT_FIELD to extract the column value from the
  // source STRUCT column.
  auto get_struct_field = googlesql::MakeResolvedGetStructField(
      column_info.first, std::move(array_element_column_ref),
      column_info.second);
  PushNodeToStack(std::move(get_struct_field));
  return absl::OkStatus();
}

absl::Status InsertOnConflictDoUpdateRewriter::VisitResolvedSubqueryExpr(
    const ResolvedSubqueryExpr* node) {
  std::vector<std::unique_ptr<ResolvedColumnRef>> parameter_list;
  parameter_list.reserve(node->parameter_list_size());
  bool added_struct_column_holder = false;
  for (const auto& parameter : node->parameter_list()) {
    if (column_ids_referenced_from_insert_row_.contains(
            parameter->column().column_id())) {
      // Replace references from insert row via `excluded.<column_name>` with
      // the struct with name `excluded` that holds the insert row values.
      if (!added_struct_column_holder) {
        parameter_list.push_back(googlesql::MakeResolvedColumnRef(
            struct_column_holder_->type(), *struct_column_holder_,
            parameter->is_correlated()));
        GOOGLESQL_RET_CHECK(struct_column_holder_->name() == "excluded");
        added_struct_column_holder = true;
      }
      continue;
    }
    GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<ResolvedColumnRef> parameter_copy,
                     ProcessNode(parameter.get()));
    parameter_list.push_back(std::move(parameter_copy));
  }

  GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedExpr> in_expr,
                   ProcessNode(node->in_expr()));
  GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedScan> subquery,
                   ProcessNode(node->subquery()));

  auto copy = googlesql::MakeResolvedSubqueryExpr(
      node->type(), node->subquery_type(), std::move(parameter_list),
      std::move(in_expr), std::move(subquery));
  copy->set_type_annotation_map(node->type_annotation_map());
  copy->set_in_collation(node->in_collation());

  GOOGLESQL_ASSIGN_OR_RETURN(
      std::vector<std::unique_ptr<googlesql::ResolvedOption>> hint_list,
      ProcessNodeList(node->hint_list()));
  copy->set_hint_list({std::make_move_iterator(hint_list.begin()),
                       std::make_move_iterator(hint_list.end())});

  const auto parse_location = node->GetParseLocationRangeOrNULL();
  if (parse_location != nullptr) {
    copy->SetParseLocationRange(*parse_location);
  }
  const auto operator_keyword_parse_location =
      node->GetOperatorKeywordLocationRangeOrNULL();
  if (operator_keyword_parse_location != nullptr) {
    copy->SetOperatorKeywordLocationRange(*operator_keyword_parse_location);
  }

  PushNodeToStack(std::move(copy));
  return absl::OkStatus();
}

absl::Status InsertOnConflictToInsertOrIgnoreRewriter::VisitResolvedInsertStmt(
    const ResolvedInsertStmt* node) {
  GOOGLESQL_RETURN_IF_ERROR(CopyVisitResolvedInsertStmt(node));
  googlesql::ResolvedInsertStmt* insert_stmt =
      GetUnownedTopOfStack<googlesql::ResolvedInsertStmt>();
  insert_stmt->set_on_conflict_clause(nullptr);
  insert_stmt->set_insert_mode(ResolvedInsertStmt::OR_IGNORE);
  return absl::OkStatus();
}

absl::StatusOr<std::unique_ptr<const googlesql::ResolvedInsertStmt>>
BuildInsertOrIgnoreStmtFromInsertOnConflictStmt(
    const ResolvedInsertStmt* insert_on_conflict_stmt) {
  GOOGLESQL_RET_CHECK_NE(insert_on_conflict_stmt->on_conflict_clause(), nullptr);
  InsertOnConflictToInsertOrIgnoreRewriter rewriter;
  GOOGLESQL_RETURN_IF_ERROR(insert_on_conflict_stmt->Accept(&rewriter));
  return rewriter.ConsumeRootNode<googlesql::ResolvedInsertStmt>();
}

absl::Status ExtractColumnInfoAndRowsForInsertOrUpdateAction(
    const googlesql::ResolvedInsertStmt* insert_stmt,
    const std::vector<std::string>& conflict_target_key_columns,
    const ExecuteUpdateResult& all_insert_rows_in_dml,
    const std::set<Key>& original_table_row_keys,
    std::map<Key, InsertRow>* insert_row_map, std::vector<Key>* existing_rows,
    std::vector<Key>* new_rows, std::vector<std::string>* columns_in_mutation,
    absl::flat_hash_set<int>* insert_column_index_in_mutation_for_insert,
    absl::flat_hash_set<int>* insert_column_index_in_mutation_for_update) {
  GOOGLESQL_RET_CHECK_NE(insert_stmt, nullptr);
  GOOGLESQL_RET_CHECK(!conflict_target_key_columns.empty());
  GOOGLESQL_RET_CHECK_EQ(all_insert_rows_in_dml.mutation.ops().size(), 1);
  GOOGLESQL_RET_CHECK(all_insert_rows_in_dml.mutation.ops().at(0).type ==
            MutationOpType::kInsert);
  const MutationOp& mutation_op = all_insert_rows_in_dml.mutation.ops().at(0);

  GOOGLESQL_RET_CHECK_NE(insert_row_map, nullptr);
  GOOGLESQL_RET_CHECK_NE(existing_rows, nullptr);
  GOOGLESQL_RET_CHECK_NE(new_rows, nullptr);
  GOOGLESQL_RET_CHECK_NE(columns_in_mutation, nullptr);
  GOOGLESQL_RET_CHECK_NE(insert_column_index_in_mutation_for_insert, nullptr);
  GOOGLESQL_RET_CHECK_NE(insert_column_index_in_mutation_for_update, nullptr);

  absl::flat_hash_set<std::string> insert_column_list_for_insert;
  for (const auto& column : insert_stmt->insert_column_list()) {
    insert_column_list_for_insert.insert(column.name());
  }

  absl::flat_hash_set<std::string> insert_row_column_list_for_update;
  for (const auto& column : insert_stmt->table_scan()->column_list()) {
    insert_row_column_list_for_update.insert(column.name());
  }

  absl::flat_hash_map<std::string, int> key_column_index_in_mutation;
  for (int i = 0; i < mutation_op.columns.size(); ++i) {
    std::string column = mutation_op.columns[i];
    columns_in_mutation->push_back(column);
    if (insert_column_list_for_insert.contains(column)) {
      insert_column_index_in_mutation_for_insert->insert(i);
    }
    if (insert_row_column_list_for_update.contains(column)) {
      insert_column_index_in_mutation_for_update->insert(i);
    }
    if (absl::c_find(conflict_target_key_columns, column) ==
        conflict_target_key_columns.end()) {
      continue;
    }
    key_column_index_in_mutation[column] = i;
  }

  std::set<Key> seen_keys;
  bool has_duplicate_keys = false;
  // If a key part has commit timestamp value then that insert row is a new row
  // and should be added to the list of new rows `new_rows` below.
  // Note that the key part is still the commit timestamp placeholder constant
  // that will be replaced with PENDING_COMMIT_TIMESTAMP() function eventually.
  bool key_has_commit_timestamp_value = false;
  for (const auto& insert_row : mutation_op.rows) {
    Key insert_row_key;
    for (const auto& key_column : conflict_target_key_columns) {
      googlesql::Value key_column_value =
          insert_row.at(key_column_index_in_mutation.at(key_column));
      if (key_column_value.Equals(
              googlesql::Value::StringValue(kCommitTimestampIdentifier))) {
        key_has_commit_timestamp_value = true;
      }
      insert_row_key.AddColumn(key_column_value);
    }
    // We do not allow duplicate insert rows in INSERT ON CONFLICT DO
    // UPDATE.
    if (insert_stmt->on_conflict_clause()->conflict_action() ==
            ResolvedOnConflictClauseEnums::UPDATE &&
        seen_keys.find(insert_row_key) != seen_keys.end()) {
      return error::CannotInsertDuplicateKeyInsertOrUpdateDml(
          insert_row_key.DebugString());
    }
    if (insert_row_map->find(insert_row_key) == insert_row_map->end()) {
      insert_row_map->insert({insert_row_key, insert_row});
    } else {
      has_duplicate_keys = true;
    }

    if (!key_has_commit_timestamp_value &&
        original_table_row_keys.find(insert_row_key) !=
            original_table_row_keys.end()) {
      existing_rows->push_back(insert_row_key);
    } else {
      // Returning error on duplicate keys in ON CONFLICT DO UPDATE is handled
      // above.
      // Skip duplicate keys in ON CONFLICT DO NOTHING as allowed by the
      // semantics
      if (seen_keys.find(insert_row_key) != seen_keys.end()) {
        continue;
      }
      new_rows->push_back(insert_row_key);
    }
    seen_keys.insert(insert_row_key);
  }

  if (!has_duplicate_keys) {
    GOOGLESQL_RET_CHECK_EQ(existing_rows->size() + new_rows->size(),
                 insert_row_map->size());
    if (insert_stmt->query() == nullptr) {
      GOOGLESQL_RET_CHECK_EQ(insert_row_map->size(),
                   all_insert_rows_in_dml.modify_row_count);
    }
  }
  return absl::OkStatus();
}

bool UniqueConstraintMatchesWithConflictTargetColumns(
    const absl::flat_hash_set<std::string>& pk_or_index_constraint_columns,
    const googlesql::ResolvedColumnList& ast_conflict_target_column_list) {
  absl::flat_hash_set<std::string> matched_conflict_target_columns;
  for (const googlesql::ResolvedColumn& column :
       ast_conflict_target_column_list) {
    if (pk_or_index_constraint_columns.contains(column.name())) {
      matched_conflict_target_columns.insert(column.name());
    } else {
      // This column is not in the unique constraint, this is not our match.
      // Return.
      return false;
    }
  }

  return (matched_conflict_target_columns.size() ==
          pk_or_index_constraint_columns.size());
}

absl::Status ResolveConflictTarget(
    const Table* table,
    const googlesql::ResolvedOnConflictClause* on_conflict_clause,
    std::vector<std::string>& conflict_target_key_columns,
    std::string* conflict_target_unique_constraint_name) {
  // Empty conflict target is not supported.
  if (on_conflict_clause->conflict_target_column_list_size() == 0 &&
      on_conflict_clause->unique_constraint_name().empty()) {
    return error::UnsupportedUpsertQueries(
        "ON CONFLICT clause with empty conflict target in INSERT");
  }

  if (!on_conflict_clause->unique_constraint_name().empty()) {
    const Index* index = table->FindIndex(table->FindIndexQualifiedName(
        on_conflict_clause->unique_constraint_name()));
    if (index == nullptr) {
      return error::IndexNotFound(on_conflict_clause->unique_constraint_name(),
                                  table->Name());
    }
    if (!index->is_unique() || index->is_vector_index() ||
        index->is_search_index()) {
      return error::UnsupportedUpsertQueries(
          "ON CONFLICT clause with non-unique index in INSERT");
    }
    // Found the unique index.
    *conflict_target_unique_constraint_name = index->Name();
    for (const auto& key : index->key_columns()) {
      conflict_target_key_columns.push_back(key->column()->Name());
    }
    return absl::OkStatus();
  }

  // 1. Check if the conflict target is the primary key.
  absl::flat_hash_set<std::string> pk_or_index_constraint_columns;
  for (int i = 0; i < table->primary_key().size(); i++) {
    pk_or_index_constraint_columns.insert(
        table->primary_key()[i]->column()->Name());
  }
  if (UniqueConstraintMatchesWithConflictTargetColumns(
          pk_or_index_constraint_columns,
          on_conflict_clause->conflict_target_column_list())) {
    // Conflict target is PK.
    *conflict_target_unique_constraint_name = kReservedIndexNameForPrimaryKey;
    for (const auto& column : table->primary_key()) {
      conflict_target_key_columns.push_back(column->column()->Name());
    }
    return absl::OkStatus();
  }

  // 2. Conflict target columns still not matched. Check if the conflict
  // target is a unique index.
  for (const auto& index : table->indexes()) {
    if (!index->is_unique() || index->is_vector_index() ||
        index->is_search_index()) {
      continue;
    }
    pk_or_index_constraint_columns.clear();
    for (int i = 0; i < index->key_columns().size(); ++i) {
      pk_or_index_constraint_columns.insert(
          index->key_columns()[i]->column()->Name());
    }
    if (UniqueConstraintMatchesWithConflictTargetColumns(
            pk_or_index_constraint_columns,
            on_conflict_clause->conflict_target_column_list())) {
      if (index->is_null_filtered() ||
          !index->null_filtered_columns().empty()) {
        return error::NullFilteredIndexAsConflictTargetIsNotFound(
            index->Name());
      }
      // Set the matched UNIQUE index as the conflict target.
      *conflict_target_unique_constraint_name = index->Name();
      for (const auto& index_key : index->key_columns()) {
        conflict_target_key_columns.push_back(index_key->column()->Name());
      }
      break;
    }
  }
  if ((*conflict_target_unique_constraint_name).empty()) {
    return error::ConflictTargetNotFound();
  }
  GOOGLESQL_RET_CHECK(!conflict_target_key_columns.empty());
  GOOGLESQL_RET_CHECK(!conflict_target_unique_constraint_name->empty());
  return absl::OkStatus();
}

absl::StatusOr<std::set<Key>> GetOriginalTableRows(
    const Table* table, const std::string& unique_constraint_name,
    const std::vector<std::string>& key_columns, RowReader* reader) {
  std::set<Key> original_table_row_keys;
  ReadArg read_arg;
  read_arg.table = table->Name();
  if (unique_constraint_name != kReservedIndexNameForPrimaryKey) {
    read_arg.index = unique_constraint_name;
  }
  read_arg.key_set = KeySet::All();
  read_arg.columns = key_columns;
  std::unique_ptr<RowCursor> cursor;
  GOOGLESQL_RETURN_IF_ERROR(reader->Read(read_arg, &cursor));
  GOOGLESQL_RET_CHECK(cursor->Status().ok());
  while (cursor->Next()) {
    Key row_key;
    for (int i = 0; i < cursor->NumColumns(); ++i) {
      row_key.AddColumn(cursor->ColumnValue(i));
    }
    original_table_row_keys.insert(row_key);
  }
  return original_table_row_keys;
}

inline absl::StatusOr<std::unique_ptr<const googlesql::ResolvedTableScan>>
CopyTableScanAST(const googlesql::ResolvedTableScan* table_scan) {
  std::vector<googlesql::ResolvedColumn> column_list;
  for (int i = 0; i < table_scan->column_list().size(); ++i) {
    googlesql::ResolvedColumn elem = table_scan->column_list()[i];
    column_list.push_back(elem);
  }
  auto table_scan_copy = MakeResolvedTableScan(column_list, table_scan->table(),
                                               nullptr, table_scan->alias());

  table_scan_copy->set_column_index_list(table_scan->column_index_list());
  return std::move(table_scan_copy);
}

inline absl::StatusOr<std::unique_ptr<const googlesql::ResolvedReturningClause>>
CopyReturningClause(const googlesql::ResolvedInsertStmt* insert_stmt) {
  if (insert_stmt->returning() == nullptr) {
    return nullptr;
  }
  // `excluded` alias is not allowed in returning clause. It is also not allowed
  // to return pending commit timestamp value that is already verified. All
  // input arguments are empty.
  InsertOnConflictDoUpdateRewriter rewriter(
      /*column_ids_referenced_from_insert_row=*/{},
      /*column_ids_with_commit_timestamp_value=*/{},
      /*struct_column_holder=*/nullptr);
  GOOGLESQL_RETURN_IF_ERROR(insert_stmt->returning()->Accept(&rewriter));
  return rewriter.ConsumeRootNode<googlesql::ResolvedReturningClause>();
}

inline absl::Status CopyGeneratedColumnExprs(
    const googlesql::ResolvedInsertStmt* insert_stmt,
    std::vector<std::unique_ptr<const googlesql::ResolvedExpr>>&
        generated_column_exprs) {
  // Columns in `excluded` alias is not referenced in generated column exprs.
  // All input arguments are empty.
  InsertOnConflictDoUpdateRewriter rewriter(
      /*column_ids_referenced_from_insert_row=*/{},
      /*column_ids_with_commit_timestamp_value=*/{},
      /*struct_column_holder=*/nullptr);
  for (const auto& expr : insert_stmt->generated_column_expr_list()) {
    GOOGLESQL_RETURN_IF_ERROR(expr->Accept(&rewriter));
    GOOGLESQL_ASSIGN_OR_RETURN(auto expr_copy,
                     rewriter.ConsumeRootNode<googlesql::ResolvedExpr>());
    generated_column_exprs.push_back(std::move(expr_copy));
  }
  return absl::OkStatus();
}

absl::Status InsertColumnListMatches(
    const std::vector<googlesql::ResolvedColumn>& insert_column_list,
    const std::vector<googlesql::ResolvedColumn>& new_insert_column_list) {
  GOOGLESQL_RET_CHECK_EQ(insert_column_list.size(), new_insert_column_list.size());
  absl::flat_hash_set<std::string> insert_column_names;
  for (const auto& column : insert_column_list) {
    insert_column_names.insert(column.name());
  }
  for (const auto& column : new_insert_column_list) {
    GOOGLESQL_RET_CHECK(insert_column_names.contains(column.name()))
        << "Insert column " << column.name()
        << " not found in original insert column list";
  }
  return absl::OkStatus();
}

absl::StatusOr<std::unique_ptr<const googlesql::ResolvedInsertStmt>>
BuildInsertDMLForNewRows(
    const googlesql::ResolvedInsertStmt* insert_stmt,
    googlesql::TypeFactory& type_factory, googlesql::Catalog& catalog,
    const std::vector<Key>& new_rows,
    const std::map<Key, InsertRow>& insert_rows_map,
    const std::vector<std::string>& mutation_column_names,
    const absl::flat_hash_set<int>& insert_column_index_in_row) {
  GOOGLESQL_RET_CHECK(insert_stmt->on_conflict_clause() != nullptr);

  // Copy table scan for new insert statement.
  GOOGLESQL_ASSIGN_OR_RETURN(auto table_scan_copy,
                   CopyTableScanAST(insert_stmt->table_scan()));

  absl::flat_hash_map<std::string, googlesql::ResolvedColumn>
      insert_column_name_to_type_map;
  for (const auto& column : insert_stmt->insert_column_list()) {
    insert_column_name_to_type_map[column.name()] = column;
  }

  // Build insert row list for the new INSERT statement from `new_rows`.
  std::vector<std::unique_ptr<const googlesql::ResolvedInsertRow>>
      new_insert_row_list;
  // Re-build the insert column list to ensure that the columns and
  // corresponding values in the insert row are in the same order.
  // The value in `new_row` are in the natural order of columns in the table.
  bool populate_insert_column_list = true;
  std::vector<googlesql::ResolvedColumn> insert_column_list;
  for (const auto& new_row : new_rows) {
    GOOGLESQL_RET_CHECK(insert_rows_map.find(new_row) != insert_rows_map.end());
    InsertRow insert_row = insert_rows_map.at(new_row);
    std::vector<std::unique_ptr<const googlesql::ResolvedDMLValue>> row_values;
    for (int i = 0; i < insert_row.size(); ++i) {
      // Skip columns from the input row that are not part of
      // insert column list.
      if (!insert_column_index_in_row.contains(i)) {
        continue;
      }
      std::string insert_column_name = mutation_column_names[i];
      GOOGLESQL_RET_CHECK(insert_column_name_to_type_map.contains(insert_column_name));
      if (populate_insert_column_list) {
        insert_column_list.push_back(
            insert_column_name_to_type_map[insert_column_name]);
      }
      // If the insert row value is a commit timestamp identifier, replace it
      // with PENDING_COMMIT_TIMESTAMP() function call.
      if (insert_row[i].Equals(
              googlesql::Value::String(kCommitTimestampIdentifier))) {
        GOOGLESQL_ASSIGN_OR_RETURN(
            auto pending_commit_timestamp_expr,
            BuildPendingCommitTimestampFunction(type_factory, catalog));
        row_values.push_back(googlesql::MakeResolvedDMLValue(
            std::move(pending_commit_timestamp_expr)));
      } else {
        row_values.push_back(
            googlesql::MakeResolvedDMLValue(googlesql::MakeResolvedLiteral(
                insert_column_name_to_type_map[insert_column_name].type(),
                insert_row[i])));
      }
    }
    populate_insert_column_list = false;
    new_insert_row_list.push_back(
        googlesql::MakeResolvedInsertRow(std::move(row_values)));
  }
  // Insert column list of the new INSERT statement must match with
  // the insert column list in the original ON CONFLICT statement.
  GOOGLESQL_RETURN_IF_ERROR(InsertColumnListMatches(insert_stmt->insert_column_list(),
                                          insert_column_list));

  // Copy returning clause and generated column exprs in the new insert
  // statement.
  GOOGLESQL_ASSIGN_OR_RETURN(auto returning_clause, CopyReturningClause(insert_stmt));
  std::vector<std::unique_ptr<const googlesql::ResolvedExpr>>
      generated_column_exprs;
  GOOGLESQL_RETURN_IF_ERROR(
      CopyGeneratedColumnExprs(insert_stmt, generated_column_exprs));

  auto insert_stmt_copy = googlesql::MakeResolvedInsertStmt(
      std::move(table_scan_copy), insert_stmt->insert_mode(),
      /*assert_rows_modified=*/nullptr,
      /*returning=*/std::move(returning_clause), insert_column_list, {},
      /*query=*/nullptr,
      /*query_output=*/{}, std::move(new_insert_row_list),
      /*on_conflict_clause=*/nullptr,
      insert_stmt->topologically_sorted_generated_column_id_list(),
      std::move(generated_column_exprs));
  std::vector<googlesql::ResolvedStatement::ObjectAccess> object_access(
      insert_stmt->table_scan()->column_list().size(),
      googlesql::ResolvedStatement::READ_WRITE);
  insert_stmt_copy->set_column_access_list(object_access);

  GOOGLESQL_VLOG(1) << "Executed INSERT statement: " << insert_stmt_copy->DebugString();
  return std::move(insert_stmt_copy);
}

absl::StatusOr<std::unique_ptr<const googlesql::ResolvedArrayScan>>
BuildFromArrayScanClause(
    googlesql::TypeFactory& type_factory, googlesql::Catalog& catalog,
    const googlesql::ResolvedInsertStmt* insert_stmt,
    const std::vector<Key>& existing_rows,
    const std::map<Key, InsertRow>& insert_rows_map,
    const std::vector<std::string>& mutation_column_names,
    const absl::flat_hash_set<int>& from_array_scan_column_index_in_row,
    absl::flat_hash_map<std::string, std::pair<const googlesql::Type*, int>>&
        struct_field_info_by_name,
    std::set<std::string>& insert_columns_with_commit_timestamp_value) {
  absl::flat_hash_map<std::string, googlesql::ResolvedColumn>
      table_scan_column_name_to_type_map;
  for (const auto& column : insert_stmt->table_scan()->column_list()) {
    table_scan_column_name_to_type_map[column.name()] = column;
  }

  // All table scan columns are included in the struct.
  std::vector<googlesql::StructType::StructField> struct_fields;
  for (const auto& column : insert_stmt->table_scan()->column_list()) {
    struct_fields.push_back(
        googlesql::StructType::StructField(column.name(), column.type()));
    struct_field_info_by_name[column.name()] =
        std::make_pair(column.type(), struct_fields.size() - 1);
  }
  const googlesql::StructType* struct_type;
  GOOGLESQL_RETURN_IF_ERROR(type_factory.MakeStructType(struct_fields, &struct_type));
  googlesql::AnalyzerOptions analyzer_options;
  googlesql::FunctionCallBuilder function_builder(analyzer_options, catalog,
                                                  type_factory);

  // Construct STRUCT value for each row in `existing_rows`.
  std::vector<std::unique_ptr<const googlesql::ResolvedExpr>> array_elements;
  for (const auto& existing_row : existing_rows) {
    GOOGLESQL_RET_CHECK(insert_rows_map.find(existing_row) != insert_rows_map.end());
    InsertRow insert_row = insert_rows_map.at(existing_row);
    std::vector<std::unique_ptr<const googlesql::ResolvedExpr>>
        field_value_exprs;
    for (int i = 0; i < insert_row.size(); ++i) {
      if (!from_array_scan_column_index_in_row.contains(i)) {
        continue;
      }
      std::string column_name = mutation_column_names[i];
      GOOGLESQL_RET_CHECK(table_scan_column_name_to_type_map.contains(column_name));
      if (insert_row[i].Equals(
              googlesql::Value::String(kCommitTimestampIdentifier))) {
        insert_columns_with_commit_timestamp_value.insert(column_name);
        GOOGLESQL_ASSIGN_OR_RETURN(
            auto pending_commit_timestamp_expr,
            BuildPendingCommitTimestampFunction(type_factory, catalog));
        field_value_exprs.push_back(std::move(pending_commit_timestamp_expr));
      } else {
        field_value_exprs.push_back(googlesql::MakeResolvedLiteral(
            table_scan_column_name_to_type_map[column_name].type(),
            insert_row[i]));
      }
    }
    array_elements.push_back(googlesql::MakeResolvedMakeStruct(
        struct_type, std::move(field_value_exprs)));
  }

  // Construct ARRAY<STRUCT> value with each row in `existing_rows` as the array
  // element.
  const googlesql::Type* array_of_structs_type = nullptr;
  GOOGLESQL_RETURN_IF_ERROR(
      type_factory.MakeArrayType(struct_type, &array_of_structs_type));
  GOOGLESQL_ASSIGN_OR_RETURN(
      auto array_of_structs_expr,
      function_builder.MakeArray(struct_type, std::move(array_elements)));

  // Construct array element column holder.
  // Emulator does not maintain column_id allocator. Choose an arbitrary large
  // value to avoid collision with existing column ids.
  int array_element_column_id = 100000;
  auto array_element_column = googlesql::ResolvedColumn(
      array_element_column_id, googlesql::IdString::MakeGlobal("$array"),
      googlesql::IdString::MakeGlobal("excluded"), array_of_structs_type);

  auto element_column = googlesql::ResolvedColumn(
      array_element_column_id, googlesql::IdString::MakeGlobal("$array"),
      googlesql::IdString::MakeGlobal("excluded"), struct_type);

  return googlesql::MakeResolvedArrayScan(
      {array_element_column}, /*input_scan=*/nullptr,
      /*array_expr=*/std::move(array_of_structs_expr), element_column,
      /*array_offset_column=*/nullptr, /*join_expr=*/nullptr,
      /*is_outer=*/false);
}

inline std::unique_ptr<const googlesql::ResolvedExpr>
BuildExprForColumnValueFromInsertRow(
    const googlesql::ResolvedColumn& array_element_column,
    const std::pair<const googlesql::Type*, int>& excluded_column_info) {
  auto array_element_column_ref = googlesql::MakeResolvedColumnRef(
      array_element_column.type(), array_element_column, false);
  auto get_struct_field = googlesql::MakeResolvedGetStructField(
      excluded_column_info.first, std::move(array_element_column_ref),
      excluded_column_info.second);
  return std::move(get_struct_field);
}

inline std::unique_ptr<const googlesql::ResolvedExpr>
BuildExprForColumnValueFromTableScan(
    absl::flat_hash_map<std::string, googlesql::ResolvedColumn>&
        table_scan_column_name_to_type_map,
    const std::string& key_column_name) {
  auto column_ref = googlesql::MakeResolvedColumnRef(
      table_scan_column_name_to_type_map[key_column_name].type(),
      table_scan_column_name_to_type_map[key_column_name], false);
  return std::move(column_ref);
}

absl::StatusOr<std::unique_ptr<const googlesql::ResolvedUpdateStmt>>
BuildUpdateDMLForExistingRows(
    const googlesql::ResolvedInsertStmt* insert_stmt,
    googlesql::TypeFactory& type_factory, googlesql::Catalog& catalog,
    const std::vector<Key>& existing_rows,
    const std::map<Key, InsertRow>& insert_rows_map,
    const std::vector<std::string>& mutation_column_names,
    const absl::flat_hash_set<int>& insert_column_index_in_row,
    const std::vector<std::string>& conflict_target_key_columns) {
  GOOGLESQL_RET_CHECK(insert_stmt->on_conflict_clause() != nullptr);

  // Build FROM clause of the output UPDATE statement.
  // This is a ResolvedArrayScan node of the form:
  // FROM UNNEST([STRUCT(col_val1 as col_name1, col_val2 as col_name2, ...),
  //              ...]) as alias
  // The struct must include all table scan columns in the original INSERT
  // statement.
  absl::flat_hash_map<std::string, std::pair<const googlesql::Type*, int>>
      struct_field_info_by_name;
  std::set<std::string> insert_columns_with_commit_timestamp_value;
  GOOGLESQL_ASSIGN_OR_RETURN(auto from_array_scan,
                   BuildFromArrayScanClause(
                       type_factory, catalog, insert_stmt, existing_rows,
                       insert_rows_map, mutation_column_names,
                       insert_column_index_in_row, struct_field_info_by_name,
                       insert_columns_with_commit_timestamp_value));
  GOOGLESQL_RET_CHECK(from_array_scan != nullptr);
  GOOGLESQL_RET_CHECK_EQ(from_array_scan->element_column_list_size(), 1);
  const googlesql::ResolvedColumn& array_element_column =
      from_array_scan->element_column_list(0);

  // Map of column id referenced via excluded alias (i.e reference value from
  // the insert row of original INSERT ON CONFLICT statement) in the DO UPDATE
  // clause.
  // Used in InsertOnConflictDoUpdateRewriter to replace ColumnRef
  // `excluded.column_name` in SET and WHERE expression with corresponding
  // column expression from FROM clause.
  absl::flat_hash_map<int, std::pair<const googlesql::Type*, int>>
      excluded_alias_column_ids;
  // Set of column ids of columns referenced from the insert row (i.e. of the
  // form `excluded.<column_name>`) and having commit timestamp value.
  // Used to either disallow column access if it is used in
  // SET value expression/WHERE clause expression or rewrite it to
  // PENDING_COMMIT_TIMESTAMP() function call if set directly as column
  // reference in SET clause.
  absl::flat_hash_set<int>
      excluded_alias_column_ids_with_commit_timestamp_value;
  if (insert_stmt->on_conflict_clause()->insert_row_scan() != nullptr) {
    for (const auto& column :
         insert_stmt->on_conflict_clause()->insert_row_scan()->column_list()) {
      excluded_alias_column_ids[column.column_id()] =
          struct_field_info_by_name[column.name()];
      if (insert_columns_with_commit_timestamp_value.find(column.name()) !=
          insert_columns_with_commit_timestamp_value.end()) {
        excluded_alias_column_ids_with_commit_timestamp_value.insert(
            column.column_id());
      }
    }
  }

  // Build WHERE clause for the output UPDATE statement.
  absl::flat_hash_map<std::string, googlesql::ResolvedColumn>
      table_scan_column_name_to_type_map;
  for (const auto& column : insert_stmt->table_scan()->column_list()) {
    table_scan_column_name_to_type_map[column.name()] = column;
  }

  googlesql::AnalyzerOptions analyzer_options;
  googlesql::FunctionCallBuilder function_builder(analyzer_options, catalog,
                                                  type_factory);
  // Includes join condition between FROM and table scan on conflict target
  // key columns.
  // Optionally AND's with the condition in ON CONFLICT DO UPDATE WHERE
  // clause if present.
  std::vector<std::unique_ptr<const googlesql::ResolvedExpr>>
      where_expr_predicates;
  for (const auto& key_column_name : conflict_target_key_columns) {
    // Table scan must have the key column.
    GOOGLESQL_RET_CHECK(table_scan_column_name_to_type_map.contains(key_column_name));
    std::pair<const googlesql::Type*, int> excluded_column_info =
        struct_field_info_by_name[key_column_name];

    // If the key value in insert row is NULL then establish equality
    // by checking that the table row value is also NULL using `IS NULL`
    // function. Otherwise build regular equality expression using `=` function:
    // IF(excluded.<key_column_name> IS NULL,
    //    <key_column_name> IS NULL,
    //    excluded.<key_column_name> = <key_column_name>)
    GOOGLESQL_ASSIGN_OR_RETURN(
        auto if_condition,
        function_builder.IsNull(BuildExprForColumnValueFromInsertRow(
            array_element_column, excluded_column_info)));
    GOOGLESQL_ASSIGN_OR_RETURN(
        auto if_true_expr,
        function_builder.IsNull(BuildExprForColumnValueFromTableScan(
            table_scan_column_name_to_type_map, key_column_name)));
    GOOGLESQL_ASSIGN_OR_RETURN(
        auto if_false_expr,
        function_builder.Equal(
            BuildExprForColumnValueFromInsertRow(array_element_column,
                                                 excluded_column_info),
            BuildExprForColumnValueFromTableScan(
                table_scan_column_name_to_type_map, key_column_name)));
    GOOGLESQL_ASSIGN_OR_RETURN(
        auto predicate,
        function_builder.If(std::move(if_condition), std::move(if_true_expr),
                            std::move(if_false_expr)));
    GOOGLESQL_VLOG(1) << "Key join predicate: " << predicate->DebugString();
    where_expr_predicates.push_back(std::move(predicate));
  }

  // If ON CONFLICT DO UPDATE WHERE is present, add the condition to the
  // predicate list.
  if (insert_stmt->on_conflict_clause()->update_where_expression() != nullptr) {
    InsertOnConflictDoUpdateRewriter rewriter(
        excluded_alias_column_ids,
        excluded_alias_column_ids_with_commit_timestamp_value,
        &array_element_column);
    GOOGLESQL_RETURN_IF_ERROR(
        insert_stmt->on_conflict_clause()->update_where_expression()->Accept(
            &rewriter));
    GOOGLESQL_ASSIGN_OR_RETURN(auto rewritten_where_expr,
                     rewriter.ConsumeRootNode<googlesql::ResolvedExpr>());
    where_expr_predicates.push_back(std::move(rewritten_where_expr));
  }

  std::unique_ptr<const googlesql::ResolvedExpr> update_where_expr;
  if (where_expr_predicates.size() > 1) {
    GOOGLESQL_ASSIGN_OR_RETURN(update_where_expr,
                     function_builder.And(std::move(where_expr_predicates)));
  } else {
    update_where_expr = std::move(where_expr_predicates[0]);
  }
  GOOGLESQL_VLOG(1) << "Output UPDATE WHERE expression: "
          << update_where_expr->DebugString();

  // Build SET clause for the output UPDATE statement from the DO UPDATE SET
  // clause in the original INSERT ON CONFLICT statement.
  std::vector<std::unique_ptr<const googlesql::ResolvedUpdateItem>>
      rewritten_update_item_list;
  for (const auto& update_item :
       insert_stmt->on_conflict_clause()->update_item_list()) {
    bool set_value_is_column_ref =
        update_item->set_value() != nullptr &&
        update_item->set_value()->Is<ResolvedDMLValue>() &&
        update_item->set_value()
            ->GetAs<ResolvedDMLValue>()
            ->value()
            ->Is<ResolvedColumnRef>();
    bool column_references_commit_timestamp_value =
        set_value_is_column_ref &&
        excluded_alias_column_ids_with_commit_timestamp_value.contains(
            update_item->set_value()
                ->GetAs<ResolvedDMLValue>()
                ->value()
                ->GetAs<ResolvedColumnRef>()
                ->column()
                .column_id());
    // Typically, the update items are validated to ensure that it contains only
    // non-pending commit timestamp columns references and is then rewritten to
    // replace column references with excluded alias with actual column values.
    // This is done by using `InsertOnConflictDoUpdateRewriter` rewriter.
    //
    // However, if the SET value is a column reference with commit timestamp
    // value, then we can skip the rewriter and directly rewrite it to
    // PENDING_COMMIT_TIMESTAMP() function call, because it is a valid SET
    // value. E.g. Below DML
    // INSERT INTO T(k, ts_col) VALUES (1, PENDING_COMMIT_TIMESTAMP())
    // ON CONFLICT(k) DO UPDATE SET ts_col = excluded.ts_col`
    // is rewritten to
    // INSERT INTO T(k, ts_col) VALUES (1, PENDING_COMMIT_TIMESTAMP())
    // ON CONFLICT(k) DO UPDATE SET ts_col = PENDING_COMMIT_TIMESTAMP()`
    if (!column_references_commit_timestamp_value) {
      InsertOnConflictDoUpdateRewriter rewriter(
          excluded_alias_column_ids,
          excluded_alias_column_ids_with_commit_timestamp_value,
          &array_element_column);
      GOOGLESQL_RETURN_IF_ERROR(update_item->Accept(&rewriter));
      GOOGLESQL_ASSIGN_OR_RETURN(
          auto new_update_item,
          rewriter.ConsumeRootNode<googlesql::ResolvedUpdateItem>());
      GOOGLESQL_VLOG(1) << "Output UPDATE SET item: " << new_update_item->DebugString();
      rewritten_update_item_list.push_back(std::move(new_update_item));
    } else {
      const googlesql::Type* timestamp_type = googlesql::types::TimestampType();
      GOOGLESQL_ASSIGN_OR_RETURN(
          auto pct_function_call,
          BuildPendingCommitTimestampFunction(type_factory, catalog));
      auto update_item_with_pct_function_call = MakeResolvedUpdateItem(
          googlesql::MakeResolvedColumnRef(
              timestamp_type,
              update_item->target()
                  ->GetAs<googlesql::ResolvedColumnRef>()
                  ->column(),
              false),
          googlesql::MakeResolvedDMLValue(std::move(pct_function_call)),
          /*element_column=*/nullptr, /*array_update_list=*/{},
          /*delete_list=*/{}, /*update_list=*/{}, /*insert_list=*/{});
      GOOGLESQL_VLOG(1) << "Output UPDATE SET item: "
              << update_item_with_pct_function_call->DebugString();
      rewritten_update_item_list.push_back(
          std::move(update_item_with_pct_function_call));
    }
  }

  GOOGLESQL_ASSIGN_OR_RETURN(auto table_scan_copy,
                   CopyTableScanAST(insert_stmt->table_scan()));

  // Copy returning clause and generated column exprs in the update
  // statement.
  GOOGLESQL_ASSIGN_OR_RETURN(auto returning_clause, CopyReturningClause(insert_stmt));
  std::vector<std::unique_ptr<const googlesql::ResolvedExpr>>
      generated_column_exprs;
  GOOGLESQL_RETURN_IF_ERROR(
      CopyGeneratedColumnExprs(insert_stmt, generated_column_exprs));

  auto update_stmt = googlesql::MakeResolvedUpdateStmt(
      std::move(table_scan_copy), /*assert_rows_modified=*/nullptr,
      /*returning=*/std::move(returning_clause),
      /*array_offset_column=*/nullptr, std::move(update_where_expr),
      std::move(rewritten_update_item_list), std::move(from_array_scan),
      insert_stmt->topologically_sorted_generated_column_id_list(),
      std::move(generated_column_exprs));
  std::vector<googlesql::ResolvedStatement::ObjectAccess> object_access(
      update_stmt->table_scan()->column_list().size(),
      googlesql::ResolvedStatement::READ_WRITE);
  update_stmt->set_column_access_list(object_access);
  GOOGLESQL_VLOG(1) << "Output UPDATE statement: " << update_stmt->DebugString();

  return std::move(update_stmt);
}

absl::Status CollectReturningRows(
    std::unique_ptr<RowCursor> returning_row_cursor,
    InsertOnConflictReturningRows& returning_rows) {
  if (returning_row_cursor == nullptr) {
    return absl::OkStatus();
  }

  while (returning_row_cursor->Next()) {
    // Collect the names of the columns in the returning row cursor.
    bool collect_column_metadata = returning_rows.column_names.empty();
    std::vector<googlesql::Value> row;
    row.reserve(returning_row_cursor->NumColumns());
    for (int i = 0; i < returning_row_cursor->NumColumns(); ++i) {
      if (collect_column_metadata) {
        returning_rows.column_names.push_back(
            returning_row_cursor->ColumnName(i));
        returning_rows.column_types.push_back(
            returning_row_cursor->ColumnType(i));
      }
      row.push_back(returning_row_cursor->ColumnValue(i));
    }
    returning_rows.rows.push_back(row);
  }
  return absl::OkStatus();
}

absl::StatusOr<bool> CanTranslateToInsertOrUpdateMode(
    const googlesql::ResolvedInsertStmt& insert_stmt) {
  const googlesql::ResolvedOnConflictClause* on_conflict_clause =
      insert_stmt.on_conflict_clause();
  GOOGLESQL_RET_CHECK_NE(on_conflict_clause, nullptr);
  GOOGLESQL_RET_CHECK_NE(on_conflict_clause->conflict_action(),
               ResolvedOnConflictClauseEnums::NOTHING);

  // Rules for translating ON CONFLICT DO UPDATE to INSERT OR UPDATE statement.
  // 1. Conflict target must be a primary key.
  // 2. Update should not be conditional ie. DO UPDATE should not have a WHERE
  //    clause.
  // 3. SET clause has all columns that are in the INSERT column list including
  //    primary key columns.
  // 4. SET expression is same as the insert row value and set using
  //    `excluded`.<column_name> expression.
  //
  // E.g.
  //   INSERT INTO T(key, val) VALUES (1, 2)
  //   ON CONFLICT(key) DO UPDATE SET key = excluded.key, val = excluded.val;
  // is equivalent to
  //   INSERT OR UPDATE T(key, val) VALUES (1, 2);
  //
  // Few examples of queries that are not INSERT OR UPDATE equivalent.
  //   1. Columns are not updated to their insert row value.
  //   INSERT INTO T(key, val) VALUES (1, 2)
  //   ON CONFLICT(key) DO UPDATE SET val = excluded.val + 1,
  //                                  key = excluded.key;
  // or
  //   2. Update is conditional.
  //   INSERT INTO T(key, val) VALUES (1, 2)
  //   ON CONFLICT(key) DO UPDATE SET key = excluded.key, val = excluded.val
  //   WHERE val > 0;
  // or
  //   3. Subset of insert columns are updated.
  //   INSERT INTO T(key, val, stringval) VALUES (1, 2, '2')
  //   ON CONFLICT(key) DO UPDATE SET key = excluded.key, val = excluded.val;

  if (on_conflict_clause->update_where_expression() != nullptr) {
    return false;
  }

  // Conflict target is a UNIQUE index.
  if (!on_conflict_clause->unique_constraint_name().empty()) {
    return false;
  }

  // All INSERT columns are not updated.
  if (insert_stmt.insert_column_list_size() !=
      on_conflict_clause->update_item_list().size()) {
    return false;
  }

  // `insert_row_scan` has columns from the insert row that were referenced
  // in SET...WHERE clause using the `excluded` alias.
  //
  // No insert row columns were referenced.
  if (on_conflict_clause->insert_row_scan() == nullptr) {
    return false;
  }

  // Set of INSERT columns for fast lookup.
  absl::flat_hash_set<std::string> insert_columns;
  for (const auto& insert_column : insert_stmt.insert_column_list()) {
    insert_columns.insert(insert_column.name());
  }
  // Map of referenced columns expression.
  absl::flat_hash_map<std::string, const googlesql::ResolvedColumn*>
      insert_row_column_name_to_column;
  for (const auto& insert_tuple_column :
       on_conflict_clause->insert_row_scan()->column_list()) {
    insert_row_column_name_to_column[insert_tuple_column.name()] =
        &insert_tuple_column;
  }

  // Return TRUE only if update target columns are set to its column value from
  // the insert row.
  for (const auto& update_item : on_conflict_clause->update_item_list()) {
    // Subscript/nested updates cannot be translated to INSERT OR UPDATE mode.
    if (update_item->element_column() != nullptr) {
      return false;
    }
    // Target may be a proto update.
    if (!update_item->target()->Is<ResolvedColumnRef>()) {
      return false;
    }

    // Update column list is not in the insert column list.
    const googlesql::ResolvedColumn& update_column =
        update_item->target()->GetAs<ResolvedColumnRef>()->column();
    if (!insert_columns.contains(update_column.name())) {
      return false;
    }

    // Update column is not read from the insert row in SET clause. Such
    // columns will then not be in `on_conflict_clause->insert_row_scan()`.
    if (!insert_row_column_name_to_column.contains(update_column.name())) {
      return false;
    }

    // SET RHS value is not a column reference.
    if (!update_item->set_value()->Is<ResolvedDMLValue>() ||
        !update_item->set_value()
             ->GetAs<ResolvedDMLValue>()
             ->value()
             ->Is<ResolvedColumnRef>()) {
      return false;
    }

    // Column is not updated its own column value from the insert row.
    if (update_item->set_value()
            ->GetAs<ResolvedDMLValue>()
            ->value()
            ->GetAs<ResolvedColumnRef>()
            ->column() !=
        *insert_row_column_name_to_column[update_column.name()]) {
      return false;
    }
  }
  return true;
}

absl::StatusOr<std::unique_ptr<const googlesql::AnalyzerOutput>>
AnalyzeAsInsertOrUpdateDML(const std::string& sql, Catalog* catalog,
                           googlesql::AnalyzerOptions& analyzer_options,
                           googlesql::TypeFactory* type_factory,
                           const FunctionCatalog* function_catalog) {
  // Defer to OR_IGNORE translation of ON CONFLICT DO NOTHING DML in
  // PostgreSQL.
  analyzer_options.mutable_language()->DisableLanguageFeature(
      googlesql::FEATURE_INSERT_ON_CONFLICT_CLAUSE);
  auto analyzer_output = AnalyzePostgreSQL(sql, catalog, analyzer_options,
                                           type_factory, function_catalog);
  // Re-enable after the step for the rest of the execution.
  analyzer_options.mutable_language()->EnableLanguageFeature(
      googlesql::FEATURE_INSERT_ON_CONFLICT_CLAUSE);
  return analyzer_output;
}

}  // namespace backend
}  // namespace emulator
}  // namespace spanner
}  // namespace google
