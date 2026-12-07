//
// PostgreSQL is released under the PostgreSQL License, a liberal Open Source
// license, similar to the BSD or MIT licenses.
//
// PostgreSQL Database Management System
// (formerly known as Postgres, then as Postgres95)
//
// Portions Copyright © 1996-2020, The PostgreSQL Global Development Group
//
// Portions Copyright © 1994, The Regents of the University of California
//
// Portions Copyright 2023 Google LLC
//
// Permission to use, copy, modify, and distribute this software and its
// documentation for any purpose, without fee, and without a written agreement
// is hereby granted, provided that the above copyright notice and this
// paragraph and the following two paragraphs appear in all copies.
//
// IN NO EVENT SHALL THE UNIVERSITY OF CALIFORNIA BE LIABLE TO ANY PARTY FOR
// DIRECT, INDIRECT, SPECIAL, INCIDENTAL, OR CONSEQUENTIAL DAMAGES, INCLUDING
// LOST PROFITS, ARISING OUT OF THE USE OF THIS SOFTWARE AND ITS DOCUMENTATION,
// EVEN IF THE UNIVERSITY OF CALIFORNIA HAS BEEN ADVISED OF THE POSSIBILITY OF
// SUCH DAMAGE.
//
// THE UNIVERSITY OF CALIFORNIA SPECIFICALLY DISCLAIMS ANY WARRANTIES,
// INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
// FITNESS FOR A PARTICULAR PURPOSE. THE SOFTWARE PROVIDED HEREUNDER IS ON AN
// "AS IS" BASIS, AND THE UNIVERSITY OF CALIFORNIA HAS NO OBLIGATIONS TO PROVIDE
// MAINTENANCE, SUPPORT, UPDATES, ENHANCEMENTS, OR MODIFICATIONS.
//------------------------------------------------------------------------------

#ifndef TRANSFORMER_FORWARD_TRANSFORMER_H_
#define TRANSFORMER_FORWARD_TRANSFORMER_H_

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "googlesql/public/analyzer_options.h"
#include "googlesql/public/catalog.h"
#include "googlesql/public/coercer.h"
#include "googlesql/public/function_signature.h"
#include "googlesql/public/id_string.h"
#include "googlesql/public/input_argument_type.h"
#include "googlesql/public/table_valued_function.h"
#include "googlesql/public/types/type.h"
#include "googlesql/public/types/type_factory.h"
#include "googlesql/resolved_ast/resolved_ast.h"
#include "googlesql/resolved_ast/resolved_column.h"
#include "googlesql/resolved_ast/resolved_node.h"
#include "absl/container/flat_hash_map.h"
#include "absl/flags/declare.h"
#include "absl/flags/flag.h"
#include "absl/log/check.h"
#include "absl/log/log.h"
#include "absl/memory/memory.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "third_party/spanner_pg/catalog/catalog_adapter.h"
#include "third_party/spanner_pg/catalog/function.h"
#include "third_party/spanner_pg/datatypes/extended/pg_jsonb_type.h"
#include "third_party/spanner_pg/interface/bootstrap_catalog_data.pb.h"
#include "third_party/spanner_pg/transformer/expr_transformer_helper.h"
#include "third_party/spanner_pg/transformer/transformer_helper.h"
#include "third_party/spanner_pg/src/include/access/attnum.h"
#include "third_party/spanner_pg/src/include/c.h"
#include "third_party/spanner_pg/src/include/catalog/pg_proc.h"
#include "third_party/spanner_pg/src/include/nodes/nodes.h"
#include "third_party/spanner_pg/src/include/nodes/parsenodes.h"
#include "third_party/spanner_pg/src/include/nodes/pg_list.h"
#include "third_party/spanner_pg/src/include/nodes/primnodes.h"
#include "third_party/spanner_pg/src/include/postgres.h"
#include "third_party/spanner_pg/src/include/postgres_ext.h"

ABSL_DECLARE_FLAG(bool, spangres_include_invalid_statement_parse_locations);
ABSL_DECLARE_FLAG(int64_t, spangres_expression_recursion_limit);
ABSL_DECLARE_FLAG(int64_t, spangres_set_operation_recursion_limit);
ABSL_DECLARE_FLAG(bool, spangres_use_emulator_ordinality_transformer);

namespace postgres_translator {

using ObjectAccess = ::googlesql::ResolvedStatement::ObjectAccess;
using ::postgres_translator::CatalogAdapter;
// A type of different GoogleSQL joins. This is used to distinguish GoogleSQL
// from PostgreSQL join types below.
using GsqlJoinType = ::googlesql::ResolvedJoinScan::JoinType;
// A type of different PostgreSQL joins.
using PgJoinType = JoinType;

// Lifetime of Postgres objects:
// For BuildPg transformations, the functions will create Postgres objects
// and return them as raw pointers. The lifetimes of these created objects are
// controlled by `MemoryContextManager`, which wraps the underlying Postgres
// memmory management: Ultimately it's Postgres that allocates and owns the
// objects at a lower layer.
//
// BuildPg and BuildGsql functions have a single output object and one or more
// input objects. The output object must be uninitialized when passed in.
// It will be constructed and fully populated before the function returns.
// The output should not be re-modified outside of the function.
// It is not a requirement that the inputs be fully exhausted when creating
// the output.
// In some cases, helper methods are required which partially populate an output
// object. Their names should be prefixed with BuildPartialPg or
// BuildPartialGsql.

class ForwardTransformer {
 public:
  struct TargetEntryIndex {
    // The select list index. 0 if the TargetEntry is not in the SELECT list.
    int select_index;
    const TargetEntry* target_entry;
  };

  // Modeled after the GoogleSQL SetOperationResolver::ResolvedInputResult.
  struct SetOperationInput {
    std::unique_ptr<googlesql::ResolvedSetOperationItem> node;
    std::vector<std::string> output_column_names;
  };

  // NOTE: `create_func_arg_names` is only used for DDL statements to indicate
  // that parameters are named.
  // `type_factory` must be non-null and outlive any ResolvedAST nodes produced
  // by this transformer (e.g., to own AnnotationMaps created during
  // transformation).
  ForwardTransformer(std::unique_ptr<CatalogAdapter> catalog_adapter,
                     googlesql::TypeFactory* type_factory,
                     std::vector<std::string> create_func_arg_names = {},
                     bool is_create_function_stmt = false)
      : catalog_adapter_(std::move(catalog_adapter)),
        type_factory_(type_factory),
        is_create_function_stmt_(is_create_function_stmt),
        create_func_arg_names_(create_func_arg_names) {
    ABSL_CHECK(catalog_adapter_ != nullptr);
    ABSL_CHECK(type_factory_ != nullptr);
    ABSL_CHECK(catalog_adapter_->analyzer_options().id_string_pool() != nullptr);
      ABSL_CHECK(catalog_adapter_->GetEngineSystemCatalog() != nullptr);
      ABSL_CHECK(catalog_adapter_->GetEngineSystemCatalog()->type_factory() !=
            nullptr);
      coercer_ = std::make_unique<googlesql::Coercer>(
          catalog_adapter_->GetEngineSystemCatalog()->type_factory(),
          &catalog_adapter_->analyzer_options().language(),
          catalog_adapter_->GetEngineSystemCatalog());
  }
  ForwardTransformer(ForwardTransformer&&) = default;
  virtual ~ForwardTransformer() = default;

  std::unique_ptr<CatalogAdapter> ReleaseCatalogAdapter() {
    return absl::WrapUnique(catalog_adapter_.release());
  }

  CatalogAdapter& catalog_adapter() { return *catalog_adapter_; }

  std::map<std::string, const googlesql::Type*>& query_parameter_types() {
    return query_parameter_types_;
  }

  std::map<std::string, const googlesql::Type*>& create_func_arg_types() {
    return create_func_arg_types_;
  }

  // Query =====================================================================

  absl::StatusOr<const googlesql::Table*> GetTableFromRTE(
      const RangeTblEntry& rte);

  // Builds a `ResolvedTableScan` from the `rte` by querying the catalog.
  // Requires that `rte.rtekind` is RTE_RELATION.
  // `rtindex` is used for MapVarIndexToColumn.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedTableScan>>
  BuildGsqlResolvedTableScan(const RangeTblEntry& rte,
                             const TransformerInfo* transformer_info,
                             int rtindex, VarIndexScope* output_scope);

  // Builds a `ResolvedFilterScan` object. `where_clause` is taken from the
  // `quals` node in a PostgreSQL query's `jointree`. `current_scan` should
  // already be built by call sites.
  // Modeled after GoogleSQL's ResolveWhereClauseAndCreateScan function.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFilterScan>>
  BuildGsqlResolvedFilterScan(
      const Node& where_clause, const VarIndexScope* from_scan_scope,
      std::unique_ptr<googlesql::ResolvedScan> current_scan);

  // Builds a `ResolvedLimitOffsetScan` object.`limit_clause` is taken from
  // query.limitCount, while `offset_clause` is taken from query.limitOffset.
  // The function is modeled after GoogleSQL's ResolveLimitOffsetScan. In
  // addition, this function adds logic that allows LIMIT/OFFSET to assume
  // PostgreSQL behavior such as allowing OFFSET to be used on its own and
  // allowing the usage of input types other than integers.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedLimitOffsetScan>>
  BuildGsqlResolvedLimitOffsetScan(
      const Node* limit_clause, const Node* offset_clause,
      std::unique_ptr<const googlesql::ResolvedScan> current_scan);

  // Builds a `ResolvedLockMode` object. `row_mark_clause` is taken from
  // query.rowMarks. Currently we only support FOR UPDATE as the only lock
  // strength. If support for other lock strengths or associated options are
  // supported later, this function can be modified to populate the LockMode
  // node appropriately.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedLockMode>>
  BuildGsqlResolvedLockMode(const RowMarkClause* row_mark_clause);

  // Same as above, except creates a copy of the given lock mode.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedLockMode>>
  BuildGsqlResolvedLockMode(const googlesql::ResolvedLockMode* lock_mode);

  // Builds a nested `ResolvedScan` object for the FROM clause of this query.
  // Returns a SingleRowScan if there is no FROM  clause.
  // Modeled after the GoogleSQL ResolveFromClauseAndCreateScan function.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
  BuildGsqlResolvedScanForFromClause(const Query& query,
                                     const TransformerInfo* transformer_info,
                                     const VarIndexScope* external_scope,
                                     VarIndexScope* output_scope);

  // Builds a nested `ResolvedScan` for this query or subquery.
  // Modeled after the GoogleSQL ResolveQueryExpression and
  // ResolveQueryAfterWith functions.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
  BuildGsqlResolvedScanForQueryExpression(
      const Query& query, bool is_top_level_query, const VarIndexScope* scope,
      absl::string_view alias, std::vector<NamedColumn>* output_name_list);

  // Builds a `ResolvedArrayScan` for UNNEST.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedArrayScan>>
  BuildGsqlResolvedArrayScan(const RangeTblEntry& rte, int rtindex,
                             const VarIndexScope* external_scope,
                             VarIndexScope* output_scope);

  // Builds a `ResolvedArrayScan` for Set Returning Functions (SRF).
  // Currently only `jsonb_object_keys` is supported.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedArrayScan>>
  BuildGsqlResolvedArrayScanForSetReturningFunction(
      const RangeTblEntry& rte, FuncExpr* func_expr, int rtindex,
      const VarIndexScope* external_scope, VarIndexScope* output_scope);

  // Builds a `ResolvedTVFScan` for a TVF in the FROM clause.
  // Currently this is just the Change Streams TVF.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedTVFScan>>
  BuildGsqlResolvedTVFScan(
      const RangeTblEntry& rte, int rtindex,
      const VarIndexScope* external_scope,
      const googlesql::TableValuedFunction* tvf_catalog_entry,
      VarIndexScope* output_scope);

  // Builds a nested `ResolvedScan` object for this SELECT `query` or subquery.
  // Note that this is a LOSSY conversion!  In particular, only some of the
  // information on `query->targetList` can be stored in the resulted
  // `ResolvedScan`.
  // `alias` is used as the table name for computed columns.
  // Modeled after the GoogleSQL ResolveSelect function.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
  BuildGsqlResolvedScanForSelect(const Query& query, bool is_top_level_query,
                                 const VarIndexScope* external_scope,
                                 absl::string_view alias,
                                 std::vector<NamedColumn>* output_name_list);

  // Note that this is a LOSSY conversion!  In particular, only some of the
  // information on `query->targetList` can be stored on a `ResolvedScan`.
  //
  // `query->targetList` can be stored on a ResolvedQueryStmt object.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
  BuildGsqlResolvedScan(const Query& query);

  // Maps the WITH clause alias to the WITH clause metadata.
  absl::Status MapWithClauseAliasToMetadata(
      const std::string& with_alias,
      const std::vector<googlesql::ResolvedColumn>& column_list,
      const std::vector<NamedColumn>& with_column_aliases);

  // Get the metadata for a WITH clause subquery.
  absl::StatusOr<const NamedSubquery*> GetWithClauseMetadata(
      absl::string_view with_alias);

  absl::StatusOr<
      std::vector<std::unique_ptr<const googlesql::ResolvedWithEntry>>>
  BuildGsqlWithEntriesIfPresent(const Query& query, bool is_top_level_query);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedWithScan>>
  BuildGsqlResolvedWithScan(
      const Query& query,
      std::vector<std::unique_ptr<const googlesql::ResolvedWithEntry>>
          with_entries,
      std::unique_ptr<googlesql::ResolvedScan> input_scan);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedQueryStmt>>
  BuildPartialGsqlResolvedQueryStmt(const Query& query, bool is_top_level_query,
                                    const VarIndexScope* scope,
                                    const std::string& query_alias);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedStatement>>
  BuildGsqlResolvedStatement(const Query& query);

  // Builds a list of generated column expressions rewritten to replace the
  // ResolvedExpressionColumns to corresponding ResolvedColumnRefs.
  // This is modeled after the GoogleSQL function
  // RewriteGeneratedColumnExpressions.
  absl::StatusOr<std::vector<std::unique_ptr<const googlesql::ResolvedExpr>>>
  BuildRewrittenGsqlGeneratedColumnResolvedExprList(
      const googlesql::Table& table, const VarIndexScope& target_table_scope,
      std::vector<int>* out_generated_column_ids);

  // Returns an unimplemented error if a query feature is not yet supported.
  // Query features that are partially supported are handled seperately.
  absl::Status CheckForUnsupportedFeatures(const Query& query,
                                           bool is_top_level_query) const;

  // Returns an unimplemented error with the feature and field names if a field
  // that is not supported is populated (not nullptr).
  absl::Status CheckForUnsupportedFields(const void* field,
                                         absl::string_view feature_name,
                                         absl::string_view field_name) const;

  // Builds a list of ResolvedColumn objects from the argument list of
  // `function_call`.
  std::vector<googlesql::ResolvedColumn> BuildGsqlSelectedColumnList(
      const googlesql::ResolvedFunctionCall& function_call);

 private:
  // Copied from GoogleSQL's Resolver::RecordColumnAccess.
  void RecordColumnAccess(
      const googlesql::ResolvedColumn& column,
      googlesql::ResolvedStatement::ObjectAccess access_flags =
          googlesql::ResolvedStatement::READ);

  // Copied from GoogleSQL's Resolver::RecordColumnAccess.
  void RecordColumnAccess(
      const std::vector<googlesql::ResolvedColumn>& columns,
      googlesql::ResolvedStatement::ObjectAccess access_flags =
          googlesql::ResolvedStatement::READ);

  // Copied from GoogleSQL's Resolver::SetColumnAccessList.
  absl::Status SetColumnAccessList(googlesql::ResolvedStatement* statement);

  // Modeled off of GoogleSQL's Resolver::PruneColumnLists.
  absl::Status PruneColumnLists(const googlesql::ResolvedNode* node);

  // Helper function to instantiate a new `ResolvedColumn`. A new column ID will
  // be allocated and assigned to the returned `ResolvedColumn`.
  absl::StatusOr<googlesql::ResolvedColumn> BuildNewGsqlResolvedColumn(
      absl::string_view table_name, absl::string_view column_name,
      const googlesql::Type* column_type,
      const googlesql::AnnotationMap* annotation_map);

  // Given a Postgres Node, builds a corresponding GoogleSQL ResolvedScan
  // object. Modeled after the GoogleSQL ResolveTableExpression function.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
  BuildGsqlResolvedScanForTableExpression(
      const Node& node, const List& rtable,
      const TransformerInfo* transformer_info,
      const VarIndexScope* external_scope, const VarIndexScope* local_scope,
      VarIndexScope* output_scope);

  // Build a GoogleSQL ResolvedScan from the sample clause.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
  BuildGsqlResolvedScanForTableSampleClause(
      const TableSampleClause* sample_clause,
      std::unique_ptr<const googlesql::ResolvedScan> input_scan);

  // Helper to BuildGsqlResolvedScanForTableExpression for validating and
  // dispatching the various RTE_FUNCTION cases. Currently supported are:
  // UNNEST, Change Stream TVF.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
  BuildGsqlResolvedScanForFunctionCall(const RangeTblEntry* rte,
                                       const Index rtindex,
                                       const VarIndexScope* external_scope,
                                       VarIndexScope* output_scope);

  // This function converts a zero-based "offset" column to a one-based
  // "ordinality" column by wrapping the ResolvedArrayScan in a ProjectScan that
  // adds one to the offset column.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedProjectScan>>
  ConvertZeroBasedOffsetToOneBasedOrdinal(
      std::unique_ptr<googlesql::ResolvedArrayScan> array_scan,
      const int rtindex, VarIndexScope* output_scope);

  // Simplified version of the GoogleSQL analyzer function of the same name.
  // This version only supports scalar arguments, which eliminates the need for
  // the permissive TVFFunctionArg wrapper, which exists to support Scans, etc.
  // This version also skips signature matching since that was performed by the
  // Postgres analyzer.
  absl::Status PrepareTVFInputArguments(
      const FuncExpr& func_expr,
      const googlesql::TableValuedFunction* tvf_catalog_entry,
      const VarIndexScope* external_scope,
      std::unique_ptr<googlesql::FunctionSignature>* result_signature,
      std::vector<std::unique_ptr<const googlesql::ResolvedFunctionArgument>>*
          resolved_tvf_args,
      std::vector<googlesql::TVFInputArgumentType>* tvf_input_arguments);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedWithRefScan>>
  BuildGsqlResolvedWithRefScan(absl::string_view with_alias, int rtindex,
                               VarIndexScope* output_scope);

  // Returns a GoogleSQL join type corresponding to the input PostgreSQL
  // join type.
  absl::StatusOr<GsqlJoinType> BuildGsqlJoinType(PgJoinType pg_join_type);

  // Given a PostgreSQL JoinExpr object, builds a corresponding GoogleSQL
  // ResolvedScan object that's either a ResolvedJoinScan or ResolvedArrayScan.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
  BuildGsqlResolvedJoinScan(const JoinExpr& join_expr, const List& rtable,
                            const TransformerInfo* transformer_info,
                            const VarIndexScope* external_scope,
                            const VarIndexScope* local_scope,
                            VarIndexScope* output_scope,
                            bool has_using = false);

  // Builds a GoogleSQL ResolvedJoinScan object based on the GoogleSQL inputs.
  // The resulted ResolvedJoinScan has type INNER and does not have any join
  // expression.
  // Call sites don't have to build a ResolvedColumn list and call
  // MakeResolvedJoinScan() directly.
  std::unique_ptr<googlesql::ResolvedJoinScan>
  BuildGsqlCommaJoinResolvedJoinScan(
      std::unique_ptr<googlesql::ResolvedScan> left_scan,
      std::unique_ptr<googlesql::ResolvedScan> right_scan);

  // Builds GoogleSQL `ResolvedJoinScan` objects from items in `fromlist`.
  // Calls BuildGsqlResolvedScanForTableExpression on each item in the
  // `fromlist` and joins them in a left deep tree.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
  BuildGsqlResolvedScanForFromList(const List& fromlist, const List& rtable,
                                   const TransformerInfo* transformer_info,
                                   const VarIndexScope* external_scope,
                                   VarIndexScope* output_scope);

  // Build a ResolvedProjectScan from the inputs. Its column list is built
  // by concatenating the input_scan's column list and the ResolvedColumn
  // objects inside expr_list.
  // This function should only be used to add an intermediate (not top-level)
  // ProjectScan for computed columns. It should not be used to build the
  // top-level ProjectScan for a query or subquery.
  std::unique_ptr<googlesql::ResolvedProjectScan>
  AddGsqlProjectScanForComputedColumns(
      std::unique_ptr<const googlesql::ResolvedScan> input_scan,
      std::vector<std::unique_ptr<const googlesql::ResolvedComputedColumn>>
          expr_list);

  // Wrap the subquery in another ProjectScan. For each column in the subquery,
  // compute a comparison expression for that column as needed.
  // For example, convert `select x FROM t` into
  // `select comparison_function(x) FROM (select x FROM t)`.
  // For now, only supports single column subqueries whose SELECT column
  // requires a comparison expression.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedProjectScan>>
  AddGsqlProjectScanForInSubqueries(
      std::unique_ptr<const googlesql::ResolvedScan> subquery);

  // Transform the expr for each SELECT column.
  // Modeled off of GoogleSQL's ResolveSelectListExprsFirstPass.
  absl::Status BuildGsqlSelectListResolvedExprsFirstPass(
      const List* targetList, const VarIndexScope* from_scan_scope,
      TransformerInfo* transformer_info);

  // Add aggregate functions to the aggregate_computed_columns list.
  // In GoogleSQL, this happens when resolving an expression so that aggregate
  // functions that are nested inside of non-aggregate functions are supported.
  // However, Spangres does not support this yet because TransformerInfo is not
  // passed into BuildGsqlResolvedExpr.
  // TODO: add support for nested aggregate functions.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedColumnRef>>
  BuildGsqlAggregateColumnRef(
      googlesql::IdString column_name, const Aggref* aggregate_func_expr,
      std::unique_ptr<const googlesql::ResolvedExpr> aggregate_expr,
      TransformerInfo* transformer_info);

  // Transform select columns that must be pre-computed before aggregation.
  // Modeled off of GoogleSQL's
  // AnalyzeSelectColumnsToPrecomputeBeforeAggregation.
  absl::Status BuildGsqlSelectColumnsToPrecomputeBeforeAggregation(
      TransformerInfo* transformer_info);

  // Finalize the select column list -- each column reference will have a
  // ResolvedColumn and each computed column will have a ResolvedComputedColumn.
  // Modeled off of GoogleSQL's FinalizeSelectColumnStateList.
  absl::Status FinalizeSelectListTransformState(
      absl::string_view query_alias, TransformerInfo* transformer_info,
      SelectListTransformState* select_list_transform_state);

  // Re-transform the select column list so that GROUP BY column dependencies
  // in the SELECT list are accounted for.
  // Modeled off of GoogleSQL's ResolveSelectListExprsSecondPass.
  absl::Status BuildGsqlSelectListResolvedExprsSecondPass(
      const List* targetList, absl::string_view query_alias,
      const VarIndexScope* group_by_scope,
      std::vector<NamedColumn>* final_project_name_list,
      TransformerInfo* transformer_info);

  // Modeled off of GoogleSQL's ResolveSelectColumnSecondPass, but does not
  // update final_project_name_list -- that work is done by
  // BuildGsqlSelectListResolvedExprsSecondPass.
  absl::Status BuildGsqlSelectColumnSecondPass(
      absl::string_view query_alias, const VarIndexScope* group_by_scope,
      SelectColumnTransformState* select_column_state,
      TransformerInfo* transformer_info);

  // Transform the expr for each GROUP BY column.
  // Modeled off of GoogleSQL's ResolveGroupByExprs.
  absl::Status BuildGsqlGroupByList(List* groupClause,
                                    const VarIndexScope* from_clause_scope,
                                    TransformerInfo* transformer_info);

  // Transform a GROUP BY column that is also a SELECT column.
  // Modeled off of part of GoogleSQL's HandleGroupBySelectColumn, but does not
  // compute the ResolvedExpr or update the column state.
  absl::StatusOr<googlesql::ResolvedColumn> BuildGsqlGroupBySelectColumn(
      const SelectColumnTransformState* select_column_state,
      TransformerInfo* transformer_info);

  // Update the SelectColumnTransformState for a GROUP BY column that is also a
  // SELECT column.
  // Modeled off of part of GoogleSQL's HandleGroupBySelectColumn, but does not
  // compute the ResolvedColumn or ResolvedExpr.
  absl::Status UpdateGroupBySelectColumnTransformState(
      const googlesql::ResolvedColumn& group_by_column,
      SelectColumnTransformState* select_column_state);

  // Transform a GROUP BY column that is not a SELECT column.
  // May overwrite resolved_expr.
  // Modeled off of GoogleSQL's HandleGroupByExpression.
  absl::StatusOr<googlesql::ResolvedColumn> BuildGsqlGroupByColumn(
      const TargetEntry* entry, const googlesql::ResolvedExpr* resolved_expr,
      const VarIndexScope* from_clause_scope,
      TransformerInfo* transformer_info);

  absl::StatusOr<std::unique_ptr<const googlesql::ResolvedExpr>>
  BuildGsqlHavingClause(const Expr& having_expr,
                        const VarIndexScope* having_and_order_by_scope,
                        const VarIndexScope* select_list_and_from_scan_scope,
                        TransformerInfo* transformer_info);

  // Transform the ORDER BY list.
  // Modeled off of GoogleSQL's ResolveOrderByExprs.
  absl::Status BuildGsqlOrderByList(
      const List* sortClause, const VarIndexScope* having_and_order_by_scope,
      const VarIndexScope* select_list_and_from_scan_scope,
      bool is_post_distinct, TransformerInfo* transformer_info);

  // Transform the expr, null order, and sort direction for the ORDER BY
  // item.
  // Modeled off of GoogleSQL's ResolveOrderingExprs.
  absl::StatusOr<OrderByItemTransformInfo> BuildGsqlOrderByItem(
      const SortGroupClause& sort_item,
      ExprTransformerInfo* expr_transformer_info);

  // Finalize the sort order list -- each column reference will have a
  // ResolvedColumn and each computed column will have a ResolvedComputedColumn.
  // For now, only column references are supported.
  // Modeled off of GoogleSQL's AddColumnsForOrderByExprs.
  absl::Status FinalizeOrderByTransformState(
      std::vector<OrderByItemTransformInfo>* order_by_info,
      std::vector<std::unique_ptr<const googlesql::ResolvedComputedColumn>>*
          computed_columns);

  // Build the remaining scans for this query.
  // Modeled off of GoogleSQL's AddRemainingScansForSelect.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
  BuildGsqlRemainingScansForSelect(
      const List* sort_clause, const Node* limit_clause,
      const Node* offset_clause, const VarIndexScope* having_and_order_by_scope,
      std::unique_ptr<const googlesql::ResolvedExpr> resolved_having_expr,
      std::unique_ptr<googlesql::ResolvedScan> current_scan,
      TransformerInfo* transformer_info,
      std::vector<NamedColumn>* output_name_list);

  // Build a ResolvedAggregateScan.
  // Modeled off of GoogleSQL's AddAggregateScan.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedAggregateScan>>
  BuildGsqlResolvedAggregateScan(
      std::unique_ptr<googlesql::ResolvedScan> current_scan,
      TransformerInfo* transformer_info);

  // Resolve the 'SELECT DISTINCT ...' part of the query.
  // Modeled off of GoogleSQL's ResolveSelectDistinct.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedAggregateScan>>
  BuildGsqlResolvedSelectDistinct(
      std::unique_ptr<googlesql::ResolvedScan> current_scan,
      TransformerInfo* transformer_info,
      std::vector<NamedColumn>* output_name_list);

  // Build a ResolvedOrderByScan.
  // Modeled off of GoogleSQL's MakeResolvedOrderByScan and ResolveOrderByItems.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedOrderByScan>>
  BuildGsqlResolvedOrderByScan(
      googlesql::ResolvedColumnList output_column_list,
      std::unique_ptr<googlesql::ResolvedScan> current_scan,
      TransformerInfo* transformer_info);

  // Build a ResolvedOrderByScan after a set operation.
  // Modeled off of GoogleSQL's ResolveOrderByAfterSetOperation
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedOrderByScan>>
  BuildGsqlResolvedOrderByScanAfterSetOperation(
      List* sortClause, const VarIndexScope* scope,
      std::unique_ptr<googlesql::ResolvedScan> current_scan);

  // Build a ResolvedSetOperationScan.
  // `is_top_level_query` is used to run CheckForUnsupportedFeatures since some
  // features are only disallowed in subqueries.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
  BuildGsqlResolvedSetOperationScan(const Query& query,
                                    const VarIndexScope* scope,
                                    bool is_top_level_query,
                                    std::vector<NamedColumn>* output_name_list,
                                    VarIndexScope* output_scope);

  // Build a ResolvedSetOperationScan
  // Modeled off of GoogleSQL's SetOperationResolver::Resolve.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
  BuildGsqlResolvedSetOperationScan(const SetOperationStmt& set_operation,
                                    const List& rtable,
                                    const VarIndexScope* scope,
                                    VarIndexScope* output_scope);

  // Transform a PostgreSQL set operation type to GoogleSQL.
  absl::StatusOr<googlesql::ResolvedSetOperationScan::SetOperationType>
  BuildGsqlSetOperationType(SetOperation set_op, bool all);

  // Get the set operation query alias.
  // Modeled off of GoogleSQL's SetOperationResolver constructor.
  std::string BuildGsqlSetOperationString(
      googlesql::ResolvedSetOperationScan::SetOperationType set_op) const;

  // Transform a PostgreSQL set operation input.
  // Modeled off of GoogleSQL's SetOperationResolver::ResolveInputQuery but
  // returns the Transformer::SetOperationInput instead of the
  // SetOperationResolver::ResolvedInputResult.
  absl::StatusOr<SetOperationInput> BuildGsqlSetOperationInput(
      const Node& input, const List& rtable, absl::string_view op_type_str,
      const VarIndexScope* scope, int query_index, VarIndexScope* output_scope);

  // Determines whether this expr (which may not even be a FuncExpr) is for a
  // set-returning function (SRF). This is used to provide better error messages
  // and determine if a function needs to be wrapped in an array scan.
  bool IsSetReturningFunction(const Expr* expr) const;

 public:
  // DML =======================================================================
  absl::flat_hash_map<int, const googlesql::Column*> GetUnwritableColumns(
      const googlesql::Table* table);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedInsertStmt>>
  BuildPartialGsqlResolvedInsertStmt(const Query& query);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedUpdateStmt>>
  BuildPartialGsqlResolvedUpdateStmt(const Query& query);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedDMLDefault>>
  BuildGsqlResolvedDMLDefault(const SetToDefault& set_to_default);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedDeleteStmt>>
  BuildPartialGsqlResolvedDeleteStmt(const Query& query);

  // CALL ======================================================================
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedCallStmt>>
  BuildPartialGsqlResolvedCallStmt(const FuncExpr& func);

 private:
  // A list of subscript updates for a single column. For example, given,
  //   SET jsonb_col['foo']['bar'] = '5', jsonb_col['baz'] = '6'
  //
  // Then SubscriptUpdates would have two elements for jsonb_col:
  //   {{"foo", "bar"}, "5"} and {{"baz"}, "6"}
  using SubscriptUpdates =
      std::vector<std::pair<const SubscriptingRef*,
                            std::unique_ptr<googlesql::ResolvedExpr>>>;

  // Builds a list of GoogleSQL ResolvedDMLValue from a PostgreSQL list of
  // Expr objects
  absl::StatusOr<
      std::vector<std::unique_ptr<const googlesql::ResolvedDMLValue>>>
  BuildGsqlResolvedDMLValueList(
      List* expr_list,
      const absl::flat_hash_map<int, const googlesql::Column*>&
          unwritable_insert_list_columns,
      const VarIndexScope* var_index_scope);

  // Builds a GoogleSQL ResolvedDMLValue from a PostgreSQL Expr object.
  absl::StatusOr<std::unique_ptr<const googlesql::ResolvedDMLValue>>
  BuildGsqlResolvedDMLValue(Expr& expr, const VarIndexScope* var_index_scope,
                            const char* clause_name);

  // Builds a GoogleSQL ResolvedExpr for the WHERE clause of UPDATE and DELETE
  // statements, using the input PostgreSQL `pg_quals`. If the input is nullptr,
  // the function builds a ResolvedExpr representing the "WHERE true" clause.
  // The transformer needs to build such a clause during forward transformation
  // of UPDATE and DELETE statements because PostgreSQL doesn't require a WHERE
  // clause, but GoogleSQL does.
  absl::StatusOr<std::unique_ptr<const googlesql::ResolvedExpr>>
  BuildGsqlWhereClauseExprForDML(Node* pg_where_clause,
                                 const VarIndexScope* var_index_scope);

  // Builds a GoogleSQL ResolvedAssertRowsModified for DML statements using the
  // input PostgreSQL `pg_assert_rows_modified`. If the input is nullptr, the
  // function returns a null value for ResolvedAssertRowsModified.
  absl::StatusOr<std::unique_ptr<const googlesql::ResolvedAssertRowsModified>>
  BuildGsqlAssertRowsModifiedExprForDML(Node* pg_assert_rows_modified,
                                        const VarIndexScope* var_index_scope);

  // Builds a GoogleSQL ResolvedReturningClause for the DML statements, using
  // the input PostgreSQL query `returningList`. If the input is nullptr, the
  // function return a null value for ResolvedReturningClause. It's modeled
  // after the GoogleSQL analyzer's ResolveReturningClause function.
  absl::StatusOr<std::unique_ptr<const googlesql::ResolvedReturningClause>>
  BuildGsqlReturningClauseForDML(const List* pg_returning_list,
                                 absl::string_view table_alias,
                                 const VarIndexScope* target_table_scope);

  // Builds a list of GoogleSQL ResolvedUpdateItem from a PostgreSQL list of
  // TargetEntry objects for UPDATE SET clause in UPDATE DML or
  // INSERT ON CONFLICT DO UPDATE DML.
  absl::Status PopulateUpdateSetItemListFromUpdateSetClause(
      const googlesql::Table& table, Index table_rtindex,
      const List* update_set_clause, const VarIndexScope& update_column_scope,
      const VarIndexScope& update_value_scope, const std::string& clause_name,
      std::vector<std::unique_ptr<const googlesql::ResolvedUpdateItem>>&
          update_item_list);

  // Helper function to explicitly collect information about subscript updates
  // from a list of TargetEntry objects.
  absl::StatusOr<SubscriptUpdates> CollectSubscriptUpdates(
      const std::vector<TargetEntry*>& entries,
      const VarIndexScope& update_value_scope, const std::string& clause_name);

  // Unrolls a subscripting ref created by the postgres analyzer and populates
  // the path_elements when forward transforming an `UPDATE` jsonb subscript
  // assignment.
  //
  // For example:
  // UPDATE table_with_jsonb SET jsonb_column['a']['b'] = '1'
  // will have a `TargetEntry` with a `SubscriptingRef` containing
  // the elements stored in a `refupperindexpr`.
  //
  // TARGETEXPR:
  //   expr: SUBSCRIPTINGREF
  //     refupperindexpr ({CONST}, {CONST})
  //
  // `path_elements` will then be populated as {"a", "b"}.
  absl::Status UnrollJsonbSubscriptPath(
      const SubscriptingRef& ref, ExprTransformerInfo* info,
      std::vector<std::unique_ptr<googlesql::ResolvedExpr>>* path_elements);

  // Builds a span_jsonb_set function call with a list of updates.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
  BuildGsqlSpanJsonbSetFunctionCall(
      std::unique_ptr<googlesql::ResolvedExpr> original_jsonb,
      SubscriptUpdates updates, ExprTransformerInfo* expr_transformer_info);

  // Builds a GoogleSQL ResolvedOnConflictClause for the INSERT DML statements,
  // using the input PostgreSQL `OnConflictExpr`. `pg_on_conflict` must be a
  // non-null pointer.
  // `rte_for_excluded_alias` is the RangeTblEntry node for the excluded alias
  // in the ON CONFLICT DO UPDATE DML
  // `target_table_scope` is the VarIndexScope for the target table used to
  // resolve ON CONFLICT DO UPDATE SET and WHERE expressions.
  absl::StatusOr<std::unique_ptr<const googlesql::ResolvedOnConflictClause>>
  BuildGsqlOnConflictClauseForInsertDML(
      const googlesql::Table& table, const OnConflictExpr* pg_on_conflict,
      RangeTblEntry* rte_for_excluded_alias, Index insert_table_rtindex,
      Index excluded_alias_rtindex, const List* rteperminfos,
      const VarIndexScope* target_table_scope);


  // Expression ================================================================
 public:
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedLiteral>>
  BuildGsqlResolvedLiteral(const Const& _const);

  // Builds a new PG Const from the const_type, const_value, and const_is_null,
  // and then transforms it into a GoogleSQL literal.
  // Only used when transforming casts from the PG Query*.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedLiteral>>
  BuildGsqlResolvedLiteral(Oid const_type, Datum const_value,
                           bool const_is_null, CoercionForm cast_format);

  // Builds a googlesql::Value from a string and then transforms it into a
  // GoogleSQL literal. The string should be in the format:
  // 1) 'value'::type for literals that require quotes.
  //    (e.g. '{}'::jsonb or 'literal'::text)
  // 2) value::type for numeric types that don't require quotes.
  //    (e.g. 123::bigint or 123.456::real)
  // 3) null::type for null literals.
  //    (e.g. null::text or null::bigint)
  // The type name should be the formatted output type name.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedLiteral>>
  BuildGsqlResolvedLiteralForDefaultArgument(Oid arg_type,
                                             const std::string& default_value);

  // Transforms an ArrayExpr (array literal) to the appropriate GoogleSQL
  // ResolvedExpr depending on array contents:
  //   Const-only arrays transform to ResolvedLiterals like other Const types.
  //   Arrays that have non-const values (like vars or other exprs) transform to
  //   a make_array function call.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
  BuildGsqlResolvedExpr(const ArrayExpr& expr,
                        ExprTransformerInfo* expr_transformer_info);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedParameter>>
  BuildGsqlResolvedParameter(const Param& pg_param);

  // Transform a PostgreSQL SubLink.
  // Returns a ResolvedExpr instead of a ResolvedSubqueryExpr because
  // `x != ALL (select y)` is transformed into `NOT(x IN (select y))` and
  // NOT(...) is a ResolvedFunctionCall.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
  BuildGsqlResolvedSubqueryExpr(const SubLink& pg_sublink,
                                ExprTransformerInfo* expr_transformer_info);

  // in_testexpr is only populated for IN subquery expressions, nullptr
  // otherwise.
  // hint_list may be populated for IN subquery expressions. It is nullptr for
  // other expressions.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedSubqueryExpr>>
  BuildGsqlResolvedSubqueryExpr(
      const Query& pg_subquery, const Expr* in_testexpr, const List* hint_list,
      const googlesql::Type* output_type,
      googlesql::ResolvedSubqueryExpr::SubqueryType subquery_type,
      ExprTransformerInfo* expr_transformer_info);

  absl::StatusOr<
      std::vector<std::unique_ptr<const googlesql::ResolvedColumnRef>>>
  BuildGsqlCorrelatedSubqueryParameters(
      const CorrelatedColumnsSet& correlated_columns_set);

  // Transform an expr without support for aggregate functions.
  // Modeled after the GoogleSQL ResolveScalarExpr function.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
  BuildGsqlResolvedScalarExpr(const Expr& expr,
                              const VarIndexScope* var_index_scope,
                              const char* clause_name);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
  BuildGsqlResolvedExpr(const Expr& expr,
                        ExprTransformerInfo* expr_transformer_info);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
  BuildGsqlResolvedExpr(const FuncExpr& func_expr,
                        ExprTransformerInfo* expr_transformer_info);

  // Cast a literal with an unsupported type to a supported type using a
  // PostgreSQL casting function. The output type must be supported.
  // The typmod and explicit_cast are optional values.
  // This function should not be used to cast literals with supported types
  // since those can be cast during query execution.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedLiteral>>
  BuildGsqlResolvedLiteralFromCast(Oid cast_function,
                                   const Const& input_literal,
                                   const Const* typmod,
                                   const Const* explicit_cast, Oid output_type,
                                   CoercionForm cast_format);

  // Constructs either a ResolvedCast or a ResolvedFunctionCall that performs
  // the casting operation.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
  BuildGsqlCastExpression(Oid result_type, const Expr& input, int32_t typmod,
                          ExprTransformerInfo* expr_transformer_info);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
  BuildGsqlResolvedExpr(const CoerceViaIO& coerce_via_io,
                        ExprTransformerInfo* expr_transformer_info);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
  BuildGsqlResolvedExpr(const RelabelType& relabel_type,
                        ExprTransformerInfo* expr_transformer_info);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
  BuildGsqlResolvedExpr(const NamedArgExpr& named_arg,
                        ExprTransformerInfo* expr_transformer_info);

  absl::Status UnsupportedCastError(Oid source_type_oid, Oid target_type_oid);

  // Transforms a list of DefElem nodes containing query hints into a vector of
  // equivalent ResolvedOption nodes. This list can then be consumed by
  // ResolvedScan::set_hint_list() or similar.
  absl::StatusOr<std::vector<std::unique_ptr<const googlesql::ResolvedOption>>>
  BuildGsqlResolvedOptionList(const List& pg_hint_list,
                              const VarIndexScope* var_index_scope);

  googlesql::IdString GetColumnAliasForTopLevelExpression(
      ExprTransformerInfo* expr_transformer_info, const Expr* ast_expr);

  // Function ==================================================================
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
  BuildGsqlResolvedFunctionCall(Oid funcid, List* args,
                                ExprTransformerInfo* expr_transformer_info);

  // Transform a PG function into a built in function.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
  BuildGsqlResolvedFunctionCall(const FuncExpr& func,
                                ExprTransformerInfo* expr_transformer_info);

  // Transform a PG operator into a built in function.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
  BuildGsqlResolvedFunctionCall(const OpExpr& op,
                                ExprTransformerInfo* expr_transformer_info);

  // Transform a PG aggregate function into a built in aggregate function.
  // If the aggregate function is a SELECT column and also appears in the HAVING
  // or ORDER BY clause, returns a column reference the second time this is
  // called.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
  BuildGsqlResolvedAggregateFunctionCall(
      const Aggref& agg_function, ExprTransformerInfo* expr_transformer_info);

  // Transform a PG expression into a built in function.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
  BuildGsqlResolvedFunctionCall(NodeTag expr_node_tag, List* args,
                                ExprTransformerInfo* expr_transformer_info);

  // Build a substr function call with position = 0. Should only be used to
  // transform casts to varchar(<length>).
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
  BuildGsqlSubstrFunctionCall(std::unique_ptr<googlesql::ResolvedExpr> value,
                              int length);

  // Transform a PG Case expression into a built in function.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
  BuildGsqlResolvedCaseFunctionCall(const CaseExpr& case_expr,
                                    ExprTransformerInfo* expr_transformer_info);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
  BuildGsqlResolvedCaseNoValueFunctionCall(
      const CaseExpr& case_expr, ExprTransformerInfo* expr_transformer_info);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
  BuildGsqlResolvedCaseWithValueFunctionCall(
      const CaseExpr& case_expr, ExprTransformerInfo* expr_transformer_info);

  // Transform a PG boolean expression into a built in function.
  // Special cased because there isn't a single built in function for all
  // BoolExprs. The BoolExprType on the BoolExpr must be examined to find the
  // matching builtin function.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
  BuildGsqlResolvedBoolFunctionCall(const BoolExpr& bool_expr,
                                    ExprTransformerInfo* expr_transformer_info);

  // Wrap a NOT function around the provided argument.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
  BuildGsqlResolvedNotFunctionCall(
      std::unique_ptr<googlesql::ResolvedExpr> arg);

  // Transform a PG min max expression into a built in function.
  // Special cased because there isn't a single built in function for all
  // MixMaxExpr. The MinMaxOp in the MixMaxExpr must be examined to find the
  // matching builtin function.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
  BuildGsqlResolvedGreatestLeastFunctionCall(
      const MinMaxExpr& min_max_expr,
      ExprTransformerInfo* expr_transformer_info);

  // Transform a PG NullTest expression into a builtin function.
  // Special cased because the NullTestType on the NulLTest must be examined to
  // find the matching builtin function.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
  BuildGsqlResolvedNullTestFunctionCall(
      const NullTest& null_test, ExprTransformerInfo* expr_transformer_info);

  // Transform a PG BooleanTest expression into a GoogleSQL IS TRUE/IS FALSE
  // function call. This may be an expression -- GoogeSQL doesn't have "X IS NOT
  // TRUE" as an atomic function, so that's turned into the expression
  // "NOT (X IS TRUE)".
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
  BuildGsqlResolvedBooleanTestExpr(const BooleanTest& boolean_test,
                                   ExprTransformerInfo* expr_transformer_info);

  // Construct a list of arguments for a function call. This does not support
  // named or default arguments. It should only be used for expression function
  // calls (e.g. operators) and aggregate functions as these cannot support
  // named or default arguments.
  absl::StatusOr<std::vector<std::unique_ptr<googlesql::ResolvedExpr>>>
  BuildGsqlFunctionArgumentList(List* args,
                                ExprTransformerInfo* expr_transformer_info);

  // Construct a list of arguments for a built-in function call. This supports
  // named and default arguments by parsing information from PostgreSQL's
  // `pg_proc` data.
  absl::StatusOr<std::vector<std::unique_ptr<googlesql::ResolvedExpr>>>
  BuildGsqlFunctionArgumentList(const PgProcData& proc_data, List* args,
                                ExprTransformerInfo* expr_transformer_info);

  // Construct a list of arguments for a user-defined function (UDF) call. This
  // supports named and default arguments by using default values from the
  // GoogleSQL function signature.
  absl::StatusOr<std::vector<std::unique_ptr<googlesql::ResolvedExpr>>>
  BuildGsqlFunctionArgumentList(const FormData_pg_proc* pg_proc,
                                const googlesql::FunctionSignature* signature,
                                List* args,
                                ExprTransformerInfo* expr_transformer_info);

  // Construct a list of order by items for an aggregate function call. For
  // example, `y DESC` in `ARRAY_AGG(x ORDER BY y DESC)`.
  absl::StatusOr<
      std::vector<std::unique_ptr<const googlesql::ResolvedOrderByItem>>>
  BuildGsqlAggregateOrderByList(
      List* sortClause,
      const std::vector<std::unique_ptr<googlesql::ResolvedExpr>>& arguments,
      ExprTransformerInfo* expr_transformer_info);

  std::vector<googlesql::InputArgumentType> GetInputArgumentTypes(
      const std::vector<std::unique_ptr<googlesql::ResolvedExpr>>&
          argument_list) const;

  // Transform a ScalarOpExpr into a built in function. Currently only supports
  // the IN  and NOT IN function. Postgres uses ScalarOpExpr for IN, NOT IN,
  // ANY/SAME and ALL.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
  BuildGsqlResolvedScalarArrayFunctionCall(
      const ScalarArrayOpExpr& scalar_array,
      ExprTransformerInfo* expr_transformer_info);

  // Transform a SQLValueFunction into a built in function.
  // Special cased because the SQLValueFunctionOp on the SQLValueFunction must
  // be examined to find the matching builtin function.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
  BuildGsqlResolvedSQLValueFunctionCall(const SQLValueFunction& function);

  // Transform a SubscriptingRef into a function call for array element
  // accesses (e.g., array_value[4]) and array slicing (e.g., array_value[1:4]).
  // Supports only read-only accesses (SELECT), not writable accesses (UPDATE).
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>> BuildGsqlArrayAccess(
      const SubscriptingRef& subscripting_ref,
      ExprTransformerInfo* expr_transformer_info);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
  BuildGsqlJsonbSubscript(std::unique_ptr<googlesql::ResolvedExpr> base_expr,
                          std::unique_ptr<googlesql::ResolvedExpr> index_expr);

  // Transform a SubscriptingRef into a function call for array element
  // accesses: array_value[4]. Supports only read-only accesses (SELECT), not
  // writable accesses (UPDATE).
  //
  // We use safe_array_at_ordinal to match two PostgreSQL behaviors: 1-based
  // indexing (ordinal), and NULL return values for out-of-bounds accesses
  // (safe).
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
  BuildGsqlResolvedSafeArrayAtOrdinalFunctionCall(
      const SubscriptingRef& subscripting_ref,
      ExprTransformerInfo* expr_transformer_info);

  // Transform a SubscriptingRef into a function call for array slicing:
  // array_value[1:4]. Supports only read-only accesses (SELECT), not writable
  // accesses (UPDATE).
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
  BuildGsqlResolvedArraySliceFunctionCall(
      const SubscriptingRef& subscripting_ref,
      ExprTransformerInfo* expr_transformer_info);

  // Transform an ArrayExpr into a $make_array function call after recursively
  // transforming the element expressions. This supports any kind of
  // otherwise-supported element expression. To match GoogleSQL's analyzer, this
  // should only be called when the elements are not all Const.
  // BuildGsqlResolvedExpr(const ArrayExpr& expr) makes this determination.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
  BuildGsqlResolvedMakeArrayFunctionCall(
      const ArrayExpr& array_expr, ExprTransformerInfo* expr_transformer_info);

  // Transform the postgres NOT IN operation into two GoogleSQL functions (NOT
  // function and IN function). The NOT function wraps around the IN function.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
  BuildGsqlInFunctionCall(const ScalarArrayOpExpr& scalar_array,
                          ExprTransformerInfo* expr_transformer_info);

  // Transform the postgres `a IS DISTINCT FROM b` expression into GoogleSQL
  // $is_distinct_from(a, b) function call.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
  BuildGsqlIsDistinctFromFunctionCall(
      const DistinctExpr& distinct_expr,
      ExprTransformerInfo* expr_transformer_info);

  // Append the array expressions for the googlesql function call to the
  // argument list. Returns true if the caller should invoke GoogleSQL's
  // $in_array function instead of $in i.e., if this function appends an array
  // argument instead of appending the array values individually.
  absl::StatusOr<bool> AppendGsqlInFunctionCallArrayArg(
      void* array_argument, ExprTransformerInfo* expr_transformer_info,
      bool cast_float_to_double,
      std::vector<std::unique_ptr<googlesql::ResolvedExpr>>& argument_list);

  // Transform postgres ScalarArrayOpExpr that represent ALL into an
  // appropriate GoogleSQL function call.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
  BuildGsqlAllFunctionCall(const ScalarArrayOpExpr& scalar_array,
                           ExprTransformerInfo* expr_transformer_info);

  // Append the array expressions for the googlesql function call to the
  // argument list.
  absl::Status AppendGsqlAllFunctionCallArrayArg(
      void* array_argument, ExprTransformerInfo* expr_transformer_info,
      std::vector<std::unique_ptr<googlesql::ResolvedExpr>>& argument_list);

  // Type ======================================================================
  // If the result PostgresTypeMapping has mapped_type, returns the
  // mapped_type. Otherwise returns a PostgresTypeMapping.
  absl::StatusOr<const googlesql::Type*> BuildGsqlType(const Oid pg_type_oid);

  // Other =====================================================================
  // Populates `ressortgroupref_to_target_entry_maps_` from the inputs.
  absl::Status BuildSortGroupIndexToTargetEntryMap(const List* target_list);

  // Returns a TargetEntryIndex keyed by the input `sort_group_index` in
  // `ressortgroupref_to_target_entry_maps_`. The TargetEntryIndex represents
  // a GROUP BY or an ORDER BY column with the SELECT list index where
  // applicable.
  absl::StatusOr<TargetEntryIndex> GetPgSortGroupTargetEntry(
      Index sort_group_index);

  // Rewrites the OrderByScan with transformations on ORDER BY columns if
  // needed. The transformations are applied on the ORDER BY columns to make
  // sure that they follow Postgres' comparison semantics.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedOrderByScan>>
  RewriteResolvedOrderByScanIfNeeded(
      std::unique_ptr<googlesql::ResolvedOrderByScan> order_by_scan);

  // Checks if any of the column in ORDER BY clause requires transformation for
  // comparison.
  bool IsTransformationRequiredForOrderByScan(
      const googlesql::ResolvedOrderByScan& order_by_scan);

  // Adds transformations on the `order_by_items` and build a
  // ResolvedOrderByScan.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedOrderByScan>>
  BuildGsqlResolvedOrderByScanWithTransformations(
      const std::vector<googlesql::ResolvedColumn>& column_list,
      std::unique_ptr<const googlesql::ResolvedScan> input_scan,
      std::vector<std::unique_ptr<const googlesql::ResolvedOrderByItem>>
          order_by_items);

  // Builds a computed column by wrapping `order_by_column`
  // with appropriate transformation.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedComputedColumn>>
  BuildGsqlResolvedComputedColumnForOrderByClause(
      const googlesql::ResolvedColumn& order_by_column, int column_index);

  // Check if the insert or update query is supported by Spangres.
  // This is done by inspecting alias tables and onConflict expressions in the
  // parsed tree `query`.
  absl::Status CheckForUnsupportedOnConflictClause(
      const Query& query, Index rte_index, const googlesql::Table& table,
      const std::vector<googlesql::ResolvedColumn>& insert_column_list,
      VarIndexScope* scope, bool is_ignore_mode);

 private:
  // Folds the cast function and return a resolved literal.
  // - If `force_casting` is true, cast function is always folded to return a
  //   resolved literal.
  // - If `force_casting` is false, cast function is only folded if the input
  //   literal is *not* supported. Supported literals can be casted by the
  //   storage engine during query execution and should not use this function
  //   because it will return an error.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedLiteral>>
  InternalBuildGsqlResolvedLiteralFromCast(
      Oid cast_function, const Const& input_literal, const Const* typmod,
      const Const* explicit_cast, Oid output_type, CoercionForm cast_format,
      bool force_casting);

  // Folds the cast function and return a resolved literal.
  // - The casting is executed regardless of the input literal's type.
  // - The output type must be supported.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedLiteral>>
  ForceBuildGsqlResolvedLiteralFromCast(
      Oid cast_function, const Const& input_literal, const Const* typmod,
      const Const* explicit_cast, Oid output_type, CoercionForm cast_format);

  absl::StatusOr<int> GetEndLocationForStartLocation(int start_location);

  // Returns if the `func_expr` is a cast function.
  absl::StatusOr<bool> IsCastFunction(const FuncExpr& func_expr);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedColumnRef>>
  BuildGsqlResolvedColumnRef(const Var& var,
                             const VarIndexScope& var_index_scope);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedColumnRef>>
  BuildGsqlResolvedColumnRefWithCorrelation(
      const googlesql::ResolvedColumn& column,
      const CorrelatedColumnsSetList& correlated_columns_sets,
      googlesql::ResolvedStatement::ObjectAccess access_flags =
          googlesql::ResolvedStatement::READ);

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedColumnRef>>
  BuildGsqlResolvedColumnRef(
      const googlesql::ResolvedColumn& column, bool is_correlated = false,
      googlesql::ResolvedStatement::ObjectAccess access_flags =
          googlesql::ResolvedStatement::READ);

  // Maps `VarIndex` to corresponding `googlesql::ResolvedColumn` for the given
  // `scan`.
  //
  // When a ResolvedColumn transformed from a Var is built either because the
  // Transformer builds a TableScan (for a table) or a ProjectScan
  // (for a subquery), it should be added to the VarIndex -> ResolvedColumn map.
  // This function helps adding all ResolvedColumns of `scan` to the map.
  // `rtindex` is the index of `scan`'s corresponding PostgreSQL RangeTblEntry
  // object.
  //
  // This is used for the forward transformation.
  absl::Status MapVarIndexToColumn(const googlesql::ResolvedScan& scan,
                                   int rtindex,
                                   VarIndexScope* var_index_scope);
  // Builds a synthetic limit node from a provided offset
  // if a limit is not provided.
  absl::StatusOr<Node*> BuildLimitConst(const Node* offset_node);

  // Checks that the LIMIT/OFFSET clause is valid.
  absl::Status ValidateLimitOffset(const Node* limitoffset_node,
                                   absl::string_view clause) const;

  // Maps `VarIndex` to corresponding `googlesql::ResolvedColumn` for the
  // given RangeTblEntry object representing a join. `rtindex` should be the
  // index of of `rte` in its containing rtable.
  //
  // Call sites should have already called MapVarIndexToColumn() for all
  // other non-join RangeTblEntry objects, so that their ResolvedColumns are
  // already indexed in the map.
  absl::Status MapVarIndexToColumnForJoin(const RangeTblEntry& rte,
                                          int rtindex,
                                          VarIndexScope* var_index_scope);

  // This is used for the forward transformation.
  absl::StatusOr<googlesql::ResolvedColumn> GetResolvedColumn(
      const VarIndexScope& var_index_scope, int varno, AttrNumber varattno,
      int var_levels_up,
      CorrelatedColumnsSetList* correlated_columns_sets = nullptr);

  // Returns true if `gsql_expr` requires a comparison/ordering wrapper
  // transformation (e.g., pg.map_double_to_int / pg.map_float_to_int). Returns
  // false for double/float expressions when `use_googlesql_double_comparison_`
  // is enabled.
  bool IsTransformationRequiredForComparison(
      const googlesql::ResolvedExpr& gsql_expr) const;

  // Wraps `gsql_expr` with any required comparison/ordering transformations
  // unless `use_googlesql_double_comparison_` is enabled, in which case
  // double/float expressions are left unwrapped (or cast from float to double
  // when `cast_float_to_double` is true for cross-type float4/float8
  // comparisons).
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
  GetResolvedExprForComparison(
      std::unique_ptr<googlesql::ResolvedExpr> gsql_expr,
      bool cast_float_to_double);

  // Returns the remapped comparison function OID for `funcid` if remapping is
  // needed, or std::nullopt if the original operator OID should be used as-is.
  // When `use_googlesql_double_comparison_` is enabled, returns std::nullopt
  // for same-type float8/float4 comparisons and remaps cross-type
  // float48/float84 comparisons to float8 comparisons.
  std::optional<Oid> GetMappedOidForComparisonFuncid(Oid funcid) const;

  absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
  MakeResolvedFunctionCall(
      FunctionAndSignature function_and_signature,
      std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list);

  std::unique_ptr<CatalogAdapter> catalog_adapter_;
  // Non-owning pointer; must outlive any ResolvedAST nodes produced by this
  // transformer.
  googlesql::TypeFactory* type_factory_;
  // True if the source DDL statement is a create function statement.
  const bool is_create_function_stmt_;
  // Names of input arguments in the order seen in the DDL statement. Passed in
  // to the constructor.
  const std::vector<std::string> create_func_arg_names_;
  // Types of input arguments keyed by name. Set during the forward
  // transformation.
  std::map<std::string, const googlesql::Type*> create_func_arg_types_;

  const VarIndexScope empty_var_index_scope_;

  // Query-level internal data structures --------------------------------------
  // The following data structures are used to keep track of the transformer's
  // internal states during forward/reverse transformation. They are defined
  // as vectors to accommodate multi-level queries. E.g. a top-level query
  // state is an element of the vector, a subquery has another element.

  // A map from PostgreSQL a sort group index to a TargetEntryIndex with the
  // TargetEntry pointer and SELECT list index where applicable.
  // This is used to replace query.sortClause and query.groupClause
  // when the forward transformer needs to look up a TargetEntry from a
  // sort group index.
  std::vector<absl::flat_hash_map<Index, TargetEntryIndex>>
      ressortgroupref_to_target_entry_maps_;

  // End of query-level internal data structures -------------------------------

  // Depth of the current PostgreSQL expression tree that the transformer is
  // translating. Used to prevent stack overflow when the tree grows too deep.
  int expression_recursion_tree_depth_ = 0;

  // Depth of the current PostgreSQL set operation tree that the transformer is
  // translating. Used to prevent stack overflow when the tree grows too deep.
  int set_operation_recursion_tree_depth_ = 0;

  // Track the columns of named subqueries, from WITH clauses.
  absl::flat_hash_map<std::string, std::unique_ptr<NamedSubquery>>
      named_subquery_map_;

  // Track the parameter names and types in the statement.
  std::map<std::string, const googlesql::Type*> query_parameter_types_;

  // Store how columns have actually been referenced in the query.
  // Once we transform the full query, this will be used to prune column_lists
  // of unreferenced columns. It is also used to populate column_access_list,
  // which indicates whether columns were read and/or written.
  std::map<googlesql::ResolvedColumn,
           googlesql::ResolvedStatement::ObjectAccess>
      referenced_column_access_;

  // Space for streamz flags
  // Flags if a from clause contains both implicit and explicit joins
  bool is_mixed_joins_query_ = false;

  // True if the statement hint use_googlesql_double_comparison=true is set.
  bool use_googlesql_double_comparison_ = false;

  // The coercer defines common supertypes for individual types (including
  // n-ary supertypes) and whether one type can be coerced to another type.
  std::unique_ptr<googlesql::Coercer> coercer_;
};

}  // namespace postgres_translator

#endif  // TRANSFORMER_FORWARD_TRANSFORMER_H_
