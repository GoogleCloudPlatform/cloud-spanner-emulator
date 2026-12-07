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

#include <string.h>

#include <climits>
#include <memory>
#include <numeric>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "googlesql/analyzer/expr_matching_helpers.h"
#include "googlesql/public/analyzer_options.h"
#include "googlesql/public/catalog.h"
#include "googlesql/public/function_signature.h"
#include "googlesql/public/id_string.h"
#include "googlesql/public/input_argument_type.h"
#include "googlesql/public/language_options.h"
#include "googlesql/public/parse_location.h"
#include "googlesql/public/table_valued_function.h"
#include "googlesql/public/types/array_type.h"
#include "googlesql/public/types/type.h"
#include "googlesql/public/types/type_factory.h"
#include "googlesql/public/value.h"
#include "googlesql/resolved_ast/resolved_ast.h"
#include "googlesql/resolved_ast/resolved_ast_enums.pb.h"
#include "googlesql/resolved_ast/resolved_column.h"
#include "absl/cleanup/cleanup.h"
#include "absl/container/flat_hash_map.h"
#include "absl/flags/flag.h"
#include "absl/log/log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "third_party/spanner_pg/bootstrap_catalog/bootstrap_catalog.h"
#include "third_party/spanner_pg/catalog/catalog_adapter.h"
#include "third_party/spanner_pg/catalog/engine_system_catalog.h"
#include "third_party/spanner_pg/catalog/engine_user_catalog.h"
#include "third_party/spanner_pg/catalog/function.h"
#include "third_party/spanner_pg/catalog/table_name.h"
#include "third_party/spanner_pg/postgres_includes/all.h"
#include "third_party/spanner_pg/shims/error_shim.h"
#include "third_party/spanner_pg/transformer/expr_transformer_helper.h"
#include "third_party/spanner_pg/transformer/forward_transformer.h"
#include "third_party/spanner_pg/transformer/transformer_helper.h"
#include "third_party/spanner_pg/util/nodetag_to_string.h"
#include "third_party/spanner_pg/util/pg_list_iterators.h"
#include "third_party/spanner_pg/util/postgres.h"
#include "third_party/spanner_pg/src/include/nodes/nodes.h"
#include "third_party/spanner_pg/src/include/nodes/primnodes.h"
#include "googlesql/base/ret_check.h"
#include "googlesql/base/status_macros.h"

// TODO: Augment ParserOutput with the query string length data to
// fill in the statement end location in the case where PG puts an end location
// of 0 to mean "rest of string."  Once that's done, remove this flag.
ABSL_FLAG(bool, spangres_include_invalid_statement_parse_locations, true,
          "Include a start parse location for statements even when the end "
          "location is not known.  By convention, the end location will be set "
          "to 0 to indicate that it is the remainder of the query string.");

ABSL_FLAG(int64_t, spangres_expression_recursion_limit, 1'000,
          "The maximum depth of expression recursion tree in a SQL query. The "
          "transformer will return an error if it sees a tree depth higher "
          "than the limit.");

ABSL_FLAG(
    int64_t, spangres_set_operation_recursion_limit, 100,
    "The maximum depth of set operation recursion tree in a SQL query. The "
    "transformer will return an error if it sees a tree depth higher "
    "than the limit.");

ABSL_FLAG(bool, spangres_use_emulator_ordinality_transformer, false,
          "When true, array scans with array_offset_column will be wrapped in "
          "a ProjectScan that adds one to the offset column to convert "
          "zero-based offset to one-based ordinal values");

namespace postgres_translator {

using ::postgres_translator::internal::PostgresCastNodeTemplate;
using ::postgres_translator::internal::PostgresCastToExpr;
using ::postgres_translator::internal::PostgresCastToNode;
using ::postgres_translator::internal::PostgresConstCastNodeTemplate;
using ::postgres_translator::internal::PostgresConstCastToExpr;

namespace {

absl::Status CheckTypeSupportsGrouping(
    const Oid& group_by_column_pg_type_oid,
    const googlesql::Type* group_by_column_type,
    const googlesql::LanguageOptions& language_options) {
  if (!group_by_column_type->SupportsGrouping(language_options,
                                              /*type_description=*/nullptr)) {
    GOOGLESQL_ASSIGN_OR_RETURN(const char* pg_type_name,
                     PgBootstrapCatalog::Default()->GetFormattedTypeName(
                         group_by_column_pg_type_oid));
    return absl::UnimplementedError(
        absl::StrFormat("Queries containing a GROUP BY clause on column "
                        "with Type %s are not supported",
                        pg_type_name));
  }
  return absl::OkStatus();
}

absl::Status CheckTypeSupportsOrdering(
    const Oid& sort_item_pg_type_oid,
    const googlesql::Type* sort_item_gsql_type,
    const googlesql::LanguageOptions& language_options) {
  if (!sort_item_gsql_type->SupportsOrdering(language_options,
                                             /*type_description=*/nullptr)) {
    GOOGLESQL_ASSIGN_OR_RETURN(const char* pg_type_name,
                     PgBootstrapCatalog::Default()->GetFormattedTypeName(
                         sort_item_pg_type_oid));
    return absl::UnimplementedError(
        absl::StrFormat("Queries containing a ORDER BY clause on column "
                        "with Type %s are not supported",
                        pg_type_name));
  }
  return absl::OkStatus();
}

bool ShouldUseGoogleSqlDoubleComparison(const List* statement_hints) {
  if (statement_hints == nullptr) {
    return false;
  }
  for (DefElem* hint : StructList<DefElem*>(statement_hints)) {
    if (hint != nullptr && hint->defname != nullptr &&
        (hint->defnamespace == nullptr ||
         absl::EqualsIgnoreCase(hint->defnamespace, kSpannerHintQualifier)) &&
        absl::EqualsIgnoreCase(hint->defname,
                               kHintUseGoogleSqlDoubleComparison) &&
        hint->arg != nullptr && IsA(hint->arg, Const)) {
      const Const* const_arg = PostgresConstCastNode(Const, hint->arg);
      if (const_arg->consttype == BOOLOID && !const_arg->constisnull) {
        return DatumGetBool(const_arg->constvalue);
      }
    }
  }

  return false;
}
}  // namespace

absl::StatusOr<googlesql::ResolvedColumn> ForwardTransformer::GetResolvedColumn(
    const VarIndexScope& var_index_scope, int varno, AttrNumber varattno,
    int var_levels_up, CorrelatedColumnsSetList* correlated_columns_sets) {
  VarIndex var_index{.varno = varno, .varattno = varattno};
  googlesql::ResolvedColumn result;
  GOOGLESQL_ASSIGN_OR_RETURN(bool var_index_found, var_index_scope.LookupVarIndex(
                                             var_index, var_levels_up, &result,
                                             correlated_columns_sets));
  if (!var_index_found) {
    ABSL_LOG(INFO) << absl::StrFormat(
        "Unable to look up var index for (varno, varattno, varlevelsup): (%d, "
        "%d, %d) in scope: \ncurrent_scope: %s",
        varno, varattno, var_levels_up, var_index_scope.DebugString());
    return absl::InvalidArgumentError(
        "Column reference is unsupported in this context");
  }
  return result;
}

absl::StatusOr<googlesql::ResolvedColumn>
ForwardTransformer::BuildNewGsqlResolvedColumn(
    absl::string_view table_name, absl::string_view column_name,
    const googlesql::Type* column_type,
    const googlesql::AnnotationMap* annotation_map) {
  GOOGLESQL_ASSIGN_OR_RETURN(int column_id, catalog_adapter_->AllocateColumnId());
  return googlesql::ResolvedColumn(
      column_id,
      /*table_name=*/
      catalog_adapter_->analyzer_options().id_string_pool()->Make(table_name),
      /*name=*/
      catalog_adapter_->analyzer_options().id_string_pool()->Make(
          column_name),
      /*annotated_type=*/{column_type, annotation_map});
}

absl::StatusOr<const googlesql::Table*> ForwardTransformer::GetTableFromRTE(
    const RangeTblEntry& rte) {
  GOOGLESQL_RET_CHECK_EQ(rte.rtekind, RTE_RELATION);
  Oid table_oid = rte.relid;
  // PostgreSQL query tree doesn't contain the actual table name, just alias.
  // So look it up in the catalog adapter using the table oid.
  GOOGLESQL_ASSIGN_OR_RETURN(const TableName table_name,
                   catalog_adapter_->GetTableNameFromOid(table_oid));

  const googlesql::Table* table;
  GOOGLESQL_RETURN_IF_ERROR(catalog_adapter_->GetEngineUserCatalog()->FindTable(
      table_name.AsSpan(), &table));
  return table;
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedTableScan>>
ForwardTransformer::BuildGsqlResolvedTableScan(
    const RangeTblEntry& rte, const TransformerInfo* transformer_info,
    int rtindex, VarIndexScope* output_scope) {
  GOOGLESQL_ASSIGN_OR_RETURN(const googlesql::Table* table, GetTableFromRTE(rte));

  absl::string_view table_alias =
      (rte.alias != nullptr) ? absl::string_view(rte.alias->aliasname) : "";
  int numcolumns = table->NumColumns();
  GOOGLESQL_RET_CHECK_EQ(list_length(rte.eref->colnames), numcolumns);
  std::vector<googlesql::ResolvedColumn> column_list;
  column_list.reserve(numcolumns);
  std::vector<int> column_index_list(numcolumns);
  std::iota(column_index_list.begin(), column_index_list.end(), 0);

  for (int i = 0; i < numcolumns; ++i) {
    const googlesql::Column* column = table->GetColumn(i);

    // Table columns are always new (we only build TableScan once per table).
    // So we always build new ResolvedColumns and new column IDs for them.
    GOOGLESQL_ASSIGN_OR_RETURN(googlesql::ResolvedColumn resolved_column,
                     BuildNewGsqlResolvedColumn(
                         table->Name(), column->Name(),
                         column->GetType(), column->GetTypeAnnotationMap()));
    column_list.push_back(resolved_column);
    output_scope->MapCatalogColumnToResolvedColumn(*column, resolved_column);

    // Add each column to the var_index_scope.
    // Fail if the entry already exists.
    GOOGLESQL_RET_CHECK(output_scope->MapVarIndexToColumn(
        {.varno = rtindex, .varattno = i + 1}, resolved_column));
  }

  std::unique_ptr<googlesql::ResolvedTableScan> table_scan =
      googlesql::MakeResolvedTableScan(column_list, table,
                                       /*for_system_time_expr=*/nullptr,
                                       std::string(table_alias));
  table_scan->set_column_index_list(column_index_list);

  if (transformer_info->has_lock_mode()) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::unique_ptr<const googlesql::ResolvedLockMode> lock_mode,
        BuildGsqlResolvedLockMode(transformer_info->get_lock_mode()));
    table_scan->set_lock_mode(std::move(lock_mode));
  }

  if (rte.tableHints) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::vector<std::unique_ptr<const googlesql::ResolvedOption>> hint_list,
        BuildGsqlResolvedOptionList(*rte.tableHints, output_scope));
    table_scan->set_hint_list(std::move(hint_list));
  }

  return table_scan;
}

absl::Status ForwardTransformer::MapVarIndexToColumn(
    const googlesql::ResolvedScan& scan, int rtindex,
    VarIndexScope* var_index_scope) {
  GOOGLESQL_RET_CHECK(var_index_scope != nullptr);
  for (int i = 0; i < scan.column_list_size(); ++i) {
    // var_index_scope may be overwritten as multiple scope inputs are combined.
    var_index_scope->MapVarIndexToColumn(
        VarIndex{.varno = rtindex, .varattno = i + 1}, scan.column_list(i),
        /*allow_override=*/true);
  }
  return absl::OkStatus();
}

absl::Status ForwardTransformer::MapVarIndexToColumnForJoin(
    const RangeTblEntry& rte, int rtindex, VarIndexScope* var_index_scope) {
  GOOGLESQL_RET_CHECK_EQ(rte.rtekind, RTE_JOIN);
  int var_index = 1;

  // Iterate through joinaliasvars to retrieve the varno and varattrno from the
  // PG Vars inside. These are references to actual Vars of tables or
  // subqueries, or another Var references inside a child join. Either way, add
  // an entry to the map here, so the final output_column_list of QueryStmt is
  // built correctly.
  for (Node* join_alias_var : StructList<Node*>(rte.joinaliasvars)) {
    // We add the coalesce expr vars which come from full join with using at
    // their time of creation so continue here.
    if (join_alias_var->type == T_CoalesceExpr) {
      ++var_index;
      continue;
    }
    // When JOIN ... USING merges binary-compatible columns or columns with
    // different typmods (such as varchar(10) and varchar(20), or varchar and
    // text), PostgreSQL's buildMergedJoinVar wraps the input Var in a
    // RelabelType node in joinaliasvars. Unwrap no-op RelabelType nodes to
    // resolve the underlying Var.
    while (join_alias_var->type == T_RelabelType) {
      RelabelType* relabel = PostgresCastNode(RelabelType, join_alias_var);
      GOOGLESQL_ASSIGN_OR_RETURN(Oid source_type_oid,
                       CheckedPgExprType(PostgresCastToNode(relabel->arg)));
      GOOGLESQL_ASSIGN_OR_RETURN(const googlesql::Type* source_type,
                       BuildGsqlType(source_type_oid));
      GOOGLESQL_ASSIGN_OR_RETURN(const googlesql::Type* target_type,
                       BuildGsqlType(relabel->resulttype));
      if (!source_type->Equals(target_type)) {
        return UnsupportedCastError(source_type_oid, relabel->resulttype);
      }
      join_alias_var = PostgresCastToNode(relabel->arg);
    }
    if (join_alias_var->type != T_Var) {
      return absl::UnimplementedError(
          absl::StrCat("Unsupported PostgreSQL node type: ",
                       NodeTagToNodeString(nodeTag(join_alias_var))));
    }
    Var* alias_var = PostgresCastNode(Var, join_alias_var);
    GOOGLESQL_ASSIGN_OR_RETURN(
        googlesql::ResolvedColumn column,
        GetResolvedColumn(*var_index_scope, alias_var->varno,
                          alias_var->varattno, alias_var->varlevelsup));

    // Fail if the entry already exists.
    GOOGLESQL_RET_CHECK(var_index_scope->MapVarIndexToColumn(
        {.varno = rtindex, .varattno = var_index}, column));
    ++var_index;
  }
  return absl::OkStatus();
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
ForwardTransformer::BuildGsqlResolvedScanForTableExpression(
    const Node& node, const List& rtable,
    const TransformerInfo* transformer_info,
    const VarIndexScope* external_scope, const VarIndexScope* local_scope,
    VarIndexScope* output_scope) {
  // Modeled after the GoogleSQL ResolveTableExpression function.
  if (IsA(&node, RangeTblRef)) {
    Index rtindex = PostgresConstCastNode(RangeTblRef, &node)->rtindex;
    RangeTblEntry* rte = rt_fetch(rtindex, &rtable);
    std::unique_ptr<googlesql::ResolvedScan> current_scan;
    switch (rte->rtekind) {
      case RTE_RELATION: {
        GOOGLESQL_ASSIGN_OR_RETURN(current_scan,
                         BuildGsqlResolvedTableScan(*rte, transformer_info,
                                                    rtindex, output_scope));
        break;
      }
      case RTE_SUBQUERY: {
        if (rte->lateral) {
          return absl::UnimplementedError("Lateral subqueries are not "
                                          "supported");
        }
        GOOGLESQL_RET_CHECK_NE(rte->subquery, nullptr);
        const std::string scan_name = (rte->alias != nullptr)
                                          ? rte->alias->aliasname
                                          : rte->eref->aliasname;

        // GoogleSQL does not create another scope here because it is only
        // concerned with whether a column is correlated or not.
        // Spangres needs to create a new scope for each subquery level because
        // the scope level must match varlevelsup.
        CorrelatedColumnsSet correlated_columns_set;
        VarIndexScope subquery_scope(external_scope, &correlated_columns_set);

        // Output columns are not constructed for subqueries, so there is no
        // need to collect the output_name_list.
        GOOGLESQL_ASSIGN_OR_RETURN(current_scan,
                         BuildGsqlResolvedScanForQueryExpression(
                             *rte->subquery, /*is_top_level_query=*/false,
                             &subquery_scope, scan_name,
                             /*output_name_list=*/nullptr));
        GOOGLESQL_RETURN_IF_ERROR(
            MapVarIndexToColumn(*current_scan, rtindex, output_scope));
        // Every ResolvedOrderByScan is initially constructed with is_ordered
        // set to true. However, a subquery never preserves order, so we clear
        // is_ordered on the top level scan of the subquery, even if it is a
        // ResolvedOrderByScan.
        current_scan->set_is_ordered(false);
        break;
      }
      // Error cases to cover the remaining enum variants. We handle each
      // individually to provide helpful error messages.
      case RTE_JOIN: {
        // Shouldn't happen because this is for RangeTblRef from clause items.
        return absl::InvalidArgumentError("Unsupported JOIN in FROM clause");
      }
      case RTE_FUNCTION: {
        // Hand off to a function-call helper.
        return BuildGsqlResolvedScanForFunctionCall(
            rte, rtindex, external_scope, output_scope);
      }
      case RTE_TABLEFUNC: {
        // NB: This is really just for XML functions.
        return absl::UnimplementedError(
            "Unsupported function call in FROM clause");
      }
      case RTE_VALUES: {
        return absl::UnimplementedError(
            "VALUES lists in FROM clause are not supported");
      }
      case RTE_CTE: {
        GOOGLESQL_ASSIGN_OR_RETURN(
            current_scan,
            BuildGsqlResolvedWithRefScan(rte->ctename, rtindex, output_scope));
        GOOGLESQL_RETURN_IF_ERROR(
            MapVarIndexToColumn(*current_scan, rtindex, output_scope));
        break;
      }
      default:
        return absl::InternalError(
            absl::StrCat("Unsupported RangeTblEntry type in the from list: ",
                         internal::RTEKindToString(rte->rtekind)));
    }

    if (rte->tablesample) {
        // When there is a tablesample clause, encapsulate the current scan in a
        // tablesample scan and return that.
        return BuildGsqlResolvedScanForTableSampleClause(
            rte->tablesample, std::move(current_scan));
    }

    return current_scan;
  } else if (IsA(&node, JoinExpr)) {
    JoinExpr* join_expr = PostgresCastNode(JoinExpr, (void*)&node);
    std::unique_ptr<googlesql::ResolvedScan> join_scan;
    if (list_length(join_expr->usingClause) > 0) {
      GOOGLESQL_ASSIGN_OR_RETURN(join_scan, BuildGsqlResolvedJoinScan(
                                      *join_expr, rtable, transformer_info,
                                      external_scope, local_scope, output_scope,
                                      /*has_using=*/true));
    } else {
      GOOGLESQL_ASSIGN_OR_RETURN(
          join_scan,
          BuildGsqlResolvedJoinScan(*join_expr, rtable, transformer_info,
                                    external_scope, local_scope, output_scope));
    }
    return join_scan;
  } else {
    return absl::UnimplementedError(absl::StrCat(
        "Node type ", NodeTagToNodeString(node.type), " is unsupported"));
  }
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
ForwardTransformer::BuildGsqlResolvedScanForTableSampleClause(
    const TableSampleClause* sample_clause,
    std::unique_ptr<const googlesql::ResolvedScan> input_scan) {
  // Get the sampling method name.
  GOOGLESQL_ASSIGN_OR_RETURN(
      const FormData_pg_proc* proc,
      PgBootstrapCatalog::Default()->GetProc(sample_clause->tsmhandler));
  std::string qualified_sample_method = NameStr(proc->proname);
  if (proc->pronamespace != PG_CATALOG_NAMESPACE) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        const char* namespace_name,
        PgBootstrapCatalog::Default()->GetNamespaceName(proc->pronamespace));
    qualified_sample_method =
        absl::StrCat(namespace_name, ".", qualified_sample_method);
  }
  GOOGLESQL_RET_CHECK(
      catalog_adapter_->GetEngineSystemCatalog()->IsSamplingMethodSupported(
          qualified_sample_method))
      << "Unsupported sampling method: " << qualified_sample_method;

  // Spanner does not support REPEATABLE clause. This is checked in the modified
  // PG analyzer, so this should never happen.
  GOOGLESQL_RET_CHECK_EQ(sample_clause->repeatable, nullptr)
      << "Spanner does not support REPEATABLE in TABLESAMPLE clause.";

  // Find the corresponding GoogleSQL sampling size unit.
  googlesql::ResolvedSampleScan::SampleUnit resolved_unit;
  if (absl::EqualsIgnoreCase(qualified_sample_method, "bernoulli")) {
    resolved_unit = googlesql::ResolvedSampleScan::PERCENT;
  } else if (absl::EqualsIgnoreCase(qualified_sample_method,
                                    "spanner.reservoir")) {
    resolved_unit = googlesql::ResolvedSampleScan::ROWS;
  } else {
    // This error should never happen because the modified PG analyzer has
    // validated the sampling method.
    return absl::InvalidArgumentError(absl::StrCat(
        "tablesample method ", qualified_sample_method, " does not exist."));
  }

  // There are 3 supported cases for the sampling size:
  // 1. Type casting of literal to int64_t/float64.
  // 2. Literal of int64_t/float64.
  // 3. Parameter of int64_t/float64.
  // Each case is handled separately and the resolved size is built if the case
  // is valid. If resolved_size is a nullptr in the end, an error is returned.
  std::unique_ptr<const googlesql::ResolvedExpr> resolved_size;
  if (IsA(linitial(sample_clause->args), FuncExpr)) {
    // If there is type casting of literal to int64_t/float64, cast it now.
    const FuncExpr* func_expr =
        PostgresConstCastNode(FuncExpr, linitial(sample_clause->args));
    GOOGLESQL_ASSIGN_OR_RETURN(bool is_cast_function, IsCastFunction(*func_expr));
    if (is_cast_function) {
      if (IsA(linitial(func_expr->args), Const)) {
        const Const* arg_const =
            PostgresConstCastNode(Const, linitial(func_expr->args));
        if (arg_const->constisnull) {
          return absl::InvalidArgumentError(
              "TABLESAMPLE parameter cannot be null.");
        }
        if (func_expr->funcresulttype == FLOAT8OID) {
          GOOGLESQL_ASSIGN_OR_RETURN(resolved_size,
                           ForceBuildGsqlResolvedLiteralFromCast(
                               func_expr->funcid, *arg_const, nullptr, nullptr,
                               FLOAT8OID, CoercionForm::COERCE_IMPLICIT_CAST));
        } else if (func_expr->funcresulttype == INT8OID) {
          GOOGLESQL_ASSIGN_OR_RETURN(resolved_size,
                           ForceBuildGsqlResolvedLiteralFromCast(
                               func_expr->funcid, *arg_const, nullptr, nullptr,
                               INT8OID, CoercionForm::COERCE_IMPLICIT_CAST));
        }
      }
    }
  } else if (IsA(linitial(sample_clause->args), Const)) {
    const Const* arg_const =
        PostgresConstCastNode(Const, linitial(sample_clause->args));
    if (arg_const->constisnull) {
      return absl::InvalidArgumentError(
          "TABLESAMPLE parameter cannot be null.");
    }
    GOOGLESQL_ASSIGN_OR_RETURN(resolved_size, BuildGsqlResolvedLiteral(*arg_const));
  } else if (IsA(linitial(sample_clause->args), Param)) {
    const Param* arg_param =
        PostgresConstCastNode(Param, linitial(sample_clause->args));
    GOOGLESQL_ASSIGN_OR_RETURN(
        resolved_size,
        BuildGsqlResolvedParameter(*PostgresConstCastNode(Param, arg_param)));
  }

  // Only accept int64_t/double literal/parameter for PERCENT and int64_t
  // literal/parameter for ROWS.
  if (resolved_unit == googlesql::ResolvedSampleScan::PERCENT) {
    if (resolved_size == nullptr || !(resolved_size->type()->IsDouble() ||
                                      resolved_size->type()->IsInt64())) {
      return absl::InvalidArgumentError(
          "Sample percentage must be a BIGINT or DOUBLE PRECISION literal or "
          "query parameter. Type casting to BIGINT or DOUBLE PRECISION of "
          "literals is also supported.");
    }
  } else {
    if (resolved_size == nullptr || !(resolved_size->type()->IsInt64())) {
      return absl::InvalidArgumentError(
          "Sample rows must be a BIGINT literal or query parameter. Type "
          "casting to BIGINT of literals is also supported.");
    }
  }

  if (resolved_size->node_kind() == googlesql::RESOLVED_LITERAL) {
    const googlesql::Value value =
        resolved_size->GetAs<googlesql::ResolvedLiteral>()->value();
    bool is_valid = false;
    if (resolved_unit == googlesql::ResolvedSampleScan::PERCENT) {
      if (value.type()->IsInt64()) {
        is_valid = (!value.is_null() && value.int64_value() >= 0 &&
                    value.int64_value() <= 100);
      } else if (value.type()->IsDouble()) {
        is_valid = (!value.is_null() && value.double_value() >= 0.0 &&
                    value.double_value() <= 100.0);
      }
      if (!is_valid) {
        return absl::InvalidArgumentError(
            "Sample percentage must be between 0 and 100.");
      }
    } else {
      is_valid = (!value.is_null() && value.type()->IsInt64() &&
                  value.int64_value() >= 0);
      if (!is_valid) {
        return absl::InvalidArgumentError("Sample rows must be non-negative.");
      }
    }
  }

  // PG does not support PARTITION BY.
  std::vector<std::unique_ptr<const googlesql::ResolvedExpr>> partition_by_list;

  // GoogleSQL does not support REPEATABLE.
  std::unique_ptr<const googlesql::ResolvedExpr> resolved_repeatable_argument;

  // PG does not support WITH WEIGHT.
  std::unique_ptr<googlesql::ResolvedColumnHolder> weight_column;

  const std::vector<googlesql::ResolvedColumn>& column_list =
      input_scan->column_list();

  // Mappings between supported PG function names and GoogleSQL function names:
  // - spanner.reservoir -> reservoir
  // - bernoulli -> bernoulli
  // So, we use `NameStr(proc->proname)` to get the GoogleSQL function name.
  std::unique_ptr<googlesql::ResolvedScan> resolved_sample_scan =
      MakeResolvedSampleScan(
          column_list, std::move(input_scan), NameStr(proc->proname),
          std::move(resolved_size), resolved_unit,
          std::move(resolved_repeatable_argument), std::move(weight_column),
          std::move(partition_by_list));

  return resolved_sample_scan;
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
ForwardTransformer::BuildGsqlResolvedScanForFunctionCall(
    const RangeTblEntry* rte, const Index rtindex,
    const VarIndexScope* external_scope, VarIndexScope* output_scope) {
  GOOGLESQL_RET_CHECK_EQ(rte->rtekind, RTE_FUNCTION);
  // Only a few FROM-clause function calls are supported. Determine what they
  // are and dispatch the appropriate ResolvedScan builder.
  GOOGLESQL_RET_CHECK_GE(list_length(rte->functions), 1);
  // Validate inputs: support for single function calls only.
  if (list_length(rte->functions) > 1) {
    // TODO: If we support WITH ORDINALITY but not multiple
    // unnest, suggest that customers join on the ordinality column to achieve
    // the same result.

    // PG's analyzer transforms UNNEST(a, b) the same as
    // ROWS FROM (UNNEST(a), UNNEST(b)), so we'll cover both in our error.
    return absl::InvalidArgumentError(
        "UNNEST of multiple arrays and ROWS FROM expressions are not "
        "supported");
  }

  Node* expr_node = linitial_node(RangeTblFunction, rte->functions)->funcexpr;
  // We don't support queries that generate a RangeTblFunction which contains a
  // funcexpr that is not of type FuncExpr e.g.,
  // `select * from current_date` generates a RangeTblFunction with
  // funcexpr type `SQLVALUEFUNCTION` which is not supported. However,
  // `select current_date` which has a different tree structure is supported.
  // The implication is that only a few types of functions (e.g., UNNEST()) are
  // supported in the FROM clause.
  if (!IsA(expr_node, FuncExpr)) {
    return absl::InvalidArgumentError(
        "Unsupported function call in FROM clause");
  }
  FuncExpr* func_expr = PostgresCastNode(FuncExpr, expr_node);
  GOOGLESQL_RET_CHECK_NE(func_expr, nullptr);
  GOOGLESQL_ASSIGN_OR_RETURN(Oid array_unnest_proc_oid,
                   internal::GetArrayUnnestProcOid());
  // We only support the Array 'unnest' proc: unnest(anyarray)->anyelement, not
  // the other variants (for record or range). UNNEST becomes an ArrayScan in
  // GoogleSQL.
  absl::StatusOr<std::unique_ptr<googlesql::ResolvedArrayScan>> array_scan;
  if (func_expr->funcid == array_unnest_proc_oid) {
    array_scan =
        BuildGsqlResolvedArrayScan(*rte, rtindex, external_scope, output_scope);
  } else if (auto tvf_catalog_entry =
                 catalog_adapter().GetTVFFromOid(func_expr->funcid);
             tvf_catalog_entry.ok()) {
    // Next check if the function call is a TVF. For now that's builtin TVFs or
    // Change Streams, which is user defined and assigned a temporary oid in
    // CatalogAdapter.
    return BuildGsqlResolvedTVFScan(*rte, rtindex, external_scope,
                                    *tvf_catalog_entry, output_scope);
  } else if (IsSetReturningFunction(&func_expr->xpr)) {
    // Any other set returning PostgreSQL function is transformed into a scalar
    // GoogleSQL function wrapped in an unnest.
    // BuildGsqlResolvedArrayScanForSetReturningFunction will look up the set
    // returning PG function and corresponding scalar GoogleSQL function in the
    // system catalog.
    // https://www.postgresql.org/docs/current/xfunc-sql.html#XFUNC-SQL-FUNCTIONS-RETURNING-SET
    array_scan = BuildGsqlResolvedArrayScanForSetReturningFunction(
        *rte, func_expr, rtindex, external_scope, output_scope);
  } else {
    return absl::InvalidArgumentError(
        "Unsupported function call in FROM clause");
  }

  if (array_scan.ok() &&
      (*array_scan)->array_offset_column() != nullptr) {
    // For `unnest` or set-returning functions with ordinality, convert
    // GoogleSQL's zero-based offset to a one-based ordinal column as expected
    // by postgres.
    return ConvertZeroBasedOffsetToOneBasedOrdinal(
        *std::move(array_scan), rtindex, output_scope);
  }
  return array_scan;
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedProjectScan>>
ForwardTransformer::ConvertZeroBasedOffsetToOneBasedOrdinal(
    std::unique_ptr<googlesql::ResolvedArrayScan> array_scan,
    const int rtindex, VarIndexScope* output_scope) {
  GOOGLESQL_RET_CHECK(array_scan->array_offset_column() != nullptr);

  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::ResolvedColumnRef> ordinality_column_ref,
      BuildGsqlResolvedColumnRef(array_scan->array_offset_column()->column()));

  // Create a function call that adds one to the ordinality column.
  std::unique_ptr<googlesql::ResolvedExpr> one_literal =
      googlesql::MakeResolvedLiteral(googlesql::types::Int64Type(),
                                     googlesql::Value::Int64(1));

  std::vector<googlesql::InputArgumentType> input_argument_types;
  input_argument_types.emplace_back(ordinality_column_ref->type());
  input_argument_types.emplace_back(one_literal->type());

  std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list;
  argument_list.push_back(std::move(ordinality_column_ref));
  argument_list.push_back(std::move(one_literal));

  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          F_INT8PL, input_argument_types,
          catalog_adapter_->analyzer_options().language()));

  std::unique_ptr<googlesql::ResolvedFunctionCall> function_call =
      googlesql::MakeResolvedFunctionCall(
          function_and_signature.signature().result_type().type(),
          function_and_signature.function(), function_and_signature.signature(),
          std::move(argument_list),
          googlesql::ResolvedFunctionCallBase::DEFAULT_ERROR_MODE);

  // Create a new ordinality column as a computed column with the function call
  // that adds one to the original ordinality column.
  GOOGLESQL_ASSIGN_OR_RETURN(
      googlesql::ResolvedColumn ordinality_column,
      BuildNewGsqlResolvedColumn(
          array_scan->column_list().at(1).table_name(),
          array_scan->column_list().at(1).name(),
          function_call->type(), function_call->type_annotation_map()));
  std::unique_ptr<const googlesql::ResolvedComputedColumn>
      computed_ordinality_column = googlesql::MakeResolvedComputedColumn(
          ordinality_column, std::move(function_call));

  std::vector<std::unique_ptr<const googlesql::ResolvedComputedColumn>>
      computed_columns;
  computed_columns.push_back(std::move(computed_ordinality_column));

  // Create a project scan with the original unnest column and the
  // computed ordinality column.
  std::vector<googlesql::ResolvedColumn> project_scan_columns;
  project_scan_columns.reserve(array_scan->column_list().size());
  project_scan_columns.push_back(array_scan->column_list().at(0));
  project_scan_columns.push_back(computed_columns.at(0)->column());
  output_scope->MapVarIndexToColumn({.varno = rtindex, .varattno = 2},
                                    computed_columns.at(0)->column(),
                                    /*allow_override=*/true);
  return googlesql::MakeResolvedProjectScan(
      project_scan_columns, std::move(computed_columns), std::move(array_scan));
}

absl::Status ForwardTransformer::PrepareTVFInputArguments(
    const FuncExpr& func_expr,
    const googlesql::TableValuedFunction* tvf_catalog_entry,
    const VarIndexScope* external_scope,
    std::unique_ptr<googlesql::FunctionSignature>* result_signature,
    std::vector<std::unique_ptr<const googlesql::ResolvedFunctionArgument>>*
        resolved_tvf_args,
    std::vector<googlesql::TVFInputArgumentType>* tvf_input_arguments) {
  // The structure of this function is intentionally similar in structure to
  // GoogleSQL's Resolver::PrepareTVFInputArguments, though we support only a
  // subset of the behavior here. To preserve that structure for future
  // additions, we follow the same grouping of processing steps:
  //   - Transform and validate the input argument expressions.
  //     (GoogleSQL performs this as part of MatchTVFSignature, but we have
  //     already matched signatures in the PG Analyzer)
  //   - We omit type coercion because PG has already done this for us.
  //   - Prepare the TVF-specific input argument structures required by
  //     TableValuedFunction::Resolve() (computes the TVF's output signature).

  // The PG Analyzer has already matched the signature, so we won't do it again.
  // Just extract the only signature and return it.
  GOOGLESQL_RET_CHECK_EQ(tvf_catalog_entry->NumSignatures(), 1);
  const int signature_index = 0;
  const googlesql::FunctionSignature& signature =
      *tvf_catalog_entry->GetSignature(signature_index);
  const int signature_size = signature.arguments().size();

  ExprTransformerInfo expr_transformer_info =
      ExprTransformerInfo::ForScalarFunctions(external_scope, "FROM");
  // Variadic functions may have more arguments than the signature specifies.
  const int total_args = signature_size > list_length(func_expr.args) ?
      signature_size : list_length(func_expr.args);
  resolved_tvf_args->reserve(total_args);
  googlesql::FunctionArgumentTypeList concrete_arg_types;
  concrete_arg_types.reserve(total_args);
  absl::flat_hash_map<int, std::unique_ptr<googlesql::ResolvedExpr>>
  index_to_arg;
  int arg_index = 0;
  for (Expr* arg : StructList<Expr*>(func_expr.args)) {
    if (arg->type == T_NamedArgExpr) {
      NamedArgExpr* named_arg_expr =
          internal::PostgresCastNode(NamedArgExpr, arg);
      GOOGLESQL_ASSIGN_OR_RETURN(
          index_to_arg[named_arg_expr->argnumber],
          BuildGsqlResolvedExpr(*named_arg_expr->arg, &expr_transformer_info));
    } else {
      GOOGLESQL_ASSIGN_OR_RETURN(index_to_arg[arg_index++],
                       BuildGsqlResolvedExpr(*arg, &expr_transformer_info));
    }
  }
  for (int i = 0; i < total_args; ++i) {
    std::unique_ptr<googlesql::ResolvedExpr> expr;
    const googlesql::FunctionArgumentType& arg = signature.argument(i);
    if (!index_to_arg.contains(i)) {
      expr = googlesql::MakeResolvedLiteral(arg.type(),
                                            arg.GetDefault().value());
    } else {
      expr = std::move(index_to_arg[i]);
    }
    concrete_arg_types.emplace_back(expr->type(), arg.options(),
                                    /*num_occurrences=*/1);
    resolved_tvf_args->push_back(googlesql::MakeResolvedTVFArgument(
        std::move(expr), /*scan=*/nullptr,
        /*model=*/nullptr, /*connection=*/nullptr,
        /*descriptor_arg=*/nullptr,
        /*argument_column_list=*/{}));
  }

  // Prepare the input argument list for calling TableValuedFunction::Resolve.
  // GoogleSQL supports a wide range of argument types, including full
  // relations. We only support scalar expressions.
  tvf_input_arguments->reserve(total_args);
  for (int i = 0; i < total_args; ++i) {
    const std::unique_ptr<const googlesql::ResolvedFunctionArgument>&
        resolved_arg = (*resolved_tvf_args)[i];
    GOOGLESQL_RET_CHECK_NE(resolved_arg->expr(), nullptr);
    if (resolved_arg->expr()->node_kind() == googlesql::RESOLVED_LITERAL) {
      const googlesql::Value& value =
          resolved_arg->expr()->GetAs<googlesql::ResolvedLiteral>()->value();
      tvf_input_arguments->push_back(
          googlesql::TVFInputArgumentType(googlesql::InputArgumentType(value)));
    } else {
      tvf_input_arguments->push_back(googlesql::TVFInputArgumentType(
          googlesql::InputArgumentType(resolved_arg->expr()->type())));
    }
    tvf_input_arguments->back().set_scalar_expr(resolved_arg->expr());
  }

  // We're not going to resolve templated types here, just make sure there
  // aren't any.
  GOOGLESQL_RET_CHECK(signature.IsConcrete());
  *result_signature = std::make_unique<googlesql::FunctionSignature>(
      signature.result_type(), std::move(concrete_arg_types),
      signature.context_id());

  return absl::OkStatus();
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedWithRefScan>>
ForwardTransformer::BuildGsqlResolvedWithRefScan(absl::string_view with_alias,
                                                 int rtindex,
                                                 VarIndexScope* output_scope) {
  // The GoogleSQL ResolvedWithRefScan is used whenever a WITH clause subquery
  // is referenced in the primary query or in another WITH clause subquery.
  //
  // The original subquery is represented as a ResolvedWithEntry and has the
  // original columns with the original column names.
  // The subquery reference that is represented by the ResolvedWithRefScan has
  // new columns with the column aliases.
  //
  // When the transformer was constructing the ResolvedWithEntry for this WITH
  // clause subquery, it also stored a mapping of the WITH clause alias to the
  // original columns and the column aliases. Now we look up the stored metadata
  // to construct the ResolvedWithRefScan.
  GOOGLESQL_ASSIGN_OR_RETURN(const NamedSubquery* named_subquery,
                   GetWithClauseMetadata(with_alias));

  // For each new column produced in the WithRefScan, we want to name it
  // using the WITH alias, not the original column name.  e.g. In
  //   WITH Q AS (SELECT Key K FROM KeyValue)
  //   SELECT * FROM Q;
  // we want to call the new column Q.K, not Q.Key.  Since the column_list
  // may not map 1:1 with select-list column names, we need to build a map.
  std::map<googlesql::ResolvedColumn, googlesql::IdString> with_column_to_alias;
  for (const NamedColumn& named_column : named_subquery->column_aliases) {
    googlesql_base::InsertIfNotPresent(&with_column_to_alias, named_column.column,
                            named_column.name);
  }

  // Make a new ResolvedColumn for each column from the WITH scan.
  // This is necessary so that if the WITH subquery is referenced twice,
  // we get distinct column names for each scan.
  std::vector<googlesql::ResolvedColumn> column_list;
  for (int i = 0; i < named_subquery->column_list.size(); ++i) {
    const googlesql::ResolvedColumn& column = named_subquery->column_list[i];

    // Get the alias for the column produced by the WITH reference,
    // using the first alias for that column in the WITH subquery.
    // Every column in the column_list should correspond to at least one column
    // in the WITH subquery's NameList.
    googlesql::IdString new_column_alias;
    const googlesql::IdString* found =
        googlesql_base::FindOrNull(with_column_to_alias, column);
    GOOGLESQL_RET_CHECK(found != nullptr) << column.DebugString();
    new_column_alias = *found;

    GOOGLESQL_ASSIGN_OR_RETURN(
        googlesql::ResolvedColumn new_column,
        BuildNewGsqlResolvedColumn(
            with_alias, new_column_alias.ToStringView(),
            named_subquery->column_list[i].type(),
            named_subquery->column_list[i].type_annotation_map()));
    column_list.push_back(new_column);
    RecordColumnAccess(column_list.back());

    // Add each column to the var_index_scope.
    // Fail if the entry already exists.
    GOOGLESQL_RET_CHECK(output_scope->MapVarIndexToColumn(
        {.varno = rtindex, .varattno = i + 1}, new_column));
  }

  return googlesql::MakeResolvedWithRefScan(column_list,
                                            std::string(with_alias));
}

absl::StatusOr<GsqlJoinType> ForwardTransformer::BuildGsqlJoinType(
    PgJoinType pg_join_type) {
  switch (pg_join_type) {
    case JOIN_INNER: {
      return googlesql::ResolvedJoinScan::INNER;
    }
    case JOIN_LEFT: {
      return googlesql::ResolvedJoinScan::LEFT;
    }
    case JOIN_RIGHT: {
      return googlesql::ResolvedJoinScan::RIGHT;
    }
    case JOIN_FULL: {
      return googlesql::ResolvedJoinScan::FULL;
    }
    default: {
      return absl::UnimplementedError(
          absl::StrCat("Unsupported join type: ",
                       internal::PostgresJoinTypeToString(pg_join_type)));
    }
  }
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
ForwardTransformer::BuildGsqlResolvedJoinScan(
    const JoinExpr& join_expr, const List& rtable,
    const TransformerInfo* transformer_info,
    const VarIndexScope* external_scope, const VarIndexScope* local_scope,
    VarIndexScope* output_scope, bool has_using) {
  GOOGLESQL_ASSIGN_OR_RETURN(GsqlJoinType gsql_join_type,
                   BuildGsqlJoinType(join_expr.jointype));
  VarIndexScope output_scope_lhs;
  GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedScan> left_scan,
                   BuildGsqlResolvedScanForTableExpression(
                       *(join_expr.larg), rtable, transformer_info,
                       external_scope, local_scope, &output_scope_lhs));

  bool is_right_or_full_join =
      gsql_join_type == googlesql::ResolvedJoinScan::RIGHT ||
      gsql_join_type == googlesql::ResolvedJoinScan::FULL;

  // A clean scope only includes external names (and none of the names
  // introduced locally in the same FROM clause). There are two cases where we
  // need a "clean" scope on the right hand side of the JOIN:
  //
  // 1. The right hand side is a parenthesized join.
  // 2. The rhs is not a parenthesized join (e.g. table names, path
  // expressions, table subqueries) and the current JOIN type is RIGHT JOIN or
  // FULL JOIN.
  //
  // Otherwise, the lhs name scope is still needed because it is allowed to
  // have names correlated to the lhs of the JOIN.
  VarIndexScope scope_for_rhs(external_scope);
  if (!is_right_or_full_join) {
    scope_for_rhs.MergeFrom(output_scope_lhs);
  }

  bool rhs_is_unnest_expr = false;
  // Check whether RHS is unnest
  if (IsA(join_expr.rarg, RangeTblRef)) {
    Index rtindex = PostgresConstCastNode(RangeTblRef, join_expr.rarg)->rtindex;
    RangeTblEntry* rte = rt_fetch(rtindex, &rtable);
    // Only single-function FuncExpr RTEs can be rewritten as an UNNEST or
    // set-returning function scan here. Multi-function RTEs (such as
    // UNNEST(a, b) or ROWS FROM) and non-FuncExpr RTEs (such as
    // SQLValueFunction `current_date`) are left with `rhs_is_unnest_expr =
    // false` so `BuildGsqlResolvedScanForFunctionCall` returns the appropriate
    // user-facing error.
    if (rte->rtekind == RTE_FUNCTION && list_length(rte->functions) == 1) {
      Node* expr_node =
          linitial_node(RangeTblFunction, rte->functions)->funcexpr;
      if (IsA(expr_node, FuncExpr)) {
        FuncExpr* func_expr = PostgresCastNode(FuncExpr, expr_node);
        GOOGLESQL_RET_CHECK_NE(func_expr, nullptr);
        GOOGLESQL_ASSIGN_OR_RETURN(const Oid array_unnest_proc_oid,
                         internal::GetArrayUnnestProcOid());
        // Most set returning functions are converted to a scalar function
        // wrapped in an UNNEST call when converted to GoogleSQL.
        // e.g. jsonb_object_keys(jsonb) -> UNNEST(pg.jsonb_object_keys(jsonb)).
        // The only exceptions are ones that are implemented as a TVF, for
        // example jsonb_array_elements.
        bool is_set_returning_rewrite =
            IsSetReturningFunction(&func_expr->xpr) &&
            !catalog_adapter().GetTVFFromOid(func_expr->funcid).ok();
        rhs_is_unnest_expr = (func_expr->funcid == array_unnest_proc_oid) ||
                             is_set_returning_rewrite;
      }
    }
  }
  std::unique_ptr<googlesql::ResolvedScan> result;
  if (rhs_is_unnest_expr && !is_right_or_full_join) {
    bool is_left_outer = false;
    switch (gsql_join_type) {
      case googlesql::ResolvedJoinScan::INNER:
        break;
      case googlesql::ResolvedJoinScan::LEFT:
        is_left_outer = true;
        break;
      case googlesql::ResolvedJoinScan::RIGHT:
      case googlesql::ResolvedJoinScan::FULL:
        return absl::UnimplementedError(
            "UNNEST and Set Returning Functions are not supported with RIGHT "
            "or FULL joins.");
    }
    GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedScan> right_scan,
                     BuildGsqlResolvedScanForTableExpression(
                         *(join_expr.rarg), rtable, transformer_info,
                         &scope_for_rhs, &scope_for_rhs, &scope_for_rhs));
    std::vector<googlesql::ResolvedColumn> output_columns =
        left_scan->column_list();
    output_columns.insert(output_columns.end(),
                          right_scan->column_list().begin(),
                          right_scan->column_list().end());

    // Build a join expression representing an ON or USING clause. Note that
    // both PostgreSQL and GoogleSQL represent these clauses the same way, so
    // the transformer can just take a PostgreSQL Expr and transform it to a
    // GoogleSQL ResolvedExpr.
    output_scope->MergeFrom(scope_for_rhs);
    VarIndexScope join_expr_scope(external_scope, *output_scope);
    std::unique_ptr<const googlesql::ResolvedExpr> gsql_join_expr;
    if (join_expr.quals != nullptr) {
      GOOGLESQL_ASSIGN_OR_RETURN(
          gsql_join_expr,
          BuildGsqlResolvedScalarExpr(*PostgresConstCastToExpr(join_expr.quals),
                                      &join_expr_scope, "JOIN clause"));
    }
    // A join expression can only be null if gsql_join_type is INNER.
    if (gsql_join_type != googlesql::ResolvedJoinScan::INNER) {
      GOOGLESQL_RET_CHECK(gsql_join_expr != nullptr);
    }

    if (right_scan->Is<googlesql::ResolvedArrayScan>()) {
      googlesql::ResolvedArrayScan* right_array_scan =
          right_scan->GetAs<googlesql::ResolvedArrayScan>();
      // Extract UNNEST WITH ORDINALITY column in the right scan if it exists.
      std::unique_ptr<const googlesql::ResolvedColumnHolder>
          right_scan_array_offset_col_holder = nullptr;
      if (right_array_scan->array_offset_column() != nullptr) {
        right_scan_array_offset_col_holder =
            googlesql::MakeResolvedColumnHolder(
                right_array_scan->array_offset_column()->column());
      }
      result = googlesql::MakeResolvedArrayScan(
          /*column_list=*/output_columns,
          /*input_scan=*/std::move(left_scan),
          /*array_expr=*/right_array_scan->release_array_expr(),
          /*element_column=*/right_array_scan->element_column(),
          /*array_offset_column=*/std::move(right_scan_array_offset_col_holder),
          /*join_expr=*/std::move(gsql_join_expr),
          /*is_outer=*/is_left_outer);
    } else if (right_scan->Is<googlesql::ResolvedProjectScan>() &&
               right_scan->GetAs<googlesql::ResolvedProjectScan>()
                   ->input_scan()
                   ->Is<googlesql::ResolvedArrayScan>()) {
      // The Emulator's ordinality transformer wraps the ArrayScan in a
      // ProjectScan, preventing the standard logic from identifying it as an
      // array scan and acting as an opaque barrier to lateral correlation.
      // We must manually propagate the lateral join input (left_scan) into the
      // underlying ArrayScan to make the correlation visible, while keeping
      // the ProjectScan wrapper for ordinality generation.
      auto* project_scan = right_scan->GetAs<googlesql::ResolvedProjectScan>();

      std::unique_ptr<const googlesql::ResolvedScan> inner_scan_const =
          project_scan->release_input_scan();

      std::unique_ptr<googlesql::ResolvedScan> inner_scan(
          const_cast<googlesql::ResolvedScan*>(inner_scan_const.release()));

      googlesql::ResolvedArrayScan* right_array_scan =
          inner_scan->GetAs<googlesql::ResolvedArrayScan>();

      std::unique_ptr<const googlesql::ResolvedColumnHolder>
          right_scan_array_offset_col_holder = nullptr;
      if (right_array_scan->array_offset_column() != nullptr) {
        right_scan_array_offset_col_holder =
            googlesql::MakeResolvedColumnHolder(
                right_array_scan->array_offset_column()->column());
      }
      std::vector<googlesql::ResolvedColumn> array_scan_output_columns =
          left_scan->column_list();

      array_scan_output_columns.insert(array_scan_output_columns.end(),
                                       right_array_scan->column_list().begin(),
                                       right_array_scan->column_list().end());

      std::unique_ptr<const googlesql::ResolvedExpr> array_scan_join_expr =
          nullptr;
      std::unique_ptr<const googlesql::ResolvedExpr> filter_scan_join_expr =
          nullptr;

      // If the join is INNER, we can move the join expression to a FilterScan
      // on top of the ProjectScan. This is necessary if the join expression
      // references the ordinality column, which is produced by the ProjectScan
      // and not visible inside the ArrayScan.
      // For LEFT/RIGHT/FULL joins, we cannot easily move the condition up,
      // so we try to push it into the ArrayScan (which may fail if it
      // references ordinality).
      if (gsql_join_type == googlesql::ResolvedJoinScan::INNER) {
        filter_scan_join_expr = std::move(gsql_join_expr);
      } else {
        array_scan_join_expr = std::move(gsql_join_expr);
      }

      std::unique_ptr<googlesql::ResolvedArrayScan> new_array_scan =
          googlesql::MakeResolvedArrayScan(
              /*column_list=*/array_scan_output_columns,
              /*input_scan=*/std::move(left_scan),
              /*array_expr=*/right_array_scan->release_array_expr(),
              /*element_column=*/right_array_scan->element_column(),
              /*array_offset_column=*/
              std::move(right_scan_array_offset_col_holder),
              /*join_expr=*/std::move(array_scan_join_expr),
              /*is_outer=*/is_left_outer);

      result = googlesql::MakeResolvedProjectScan(
          output_columns, project_scan->release_expr_list(),
          std::move(new_array_scan));

      if (filter_scan_join_expr != nullptr) {
        std::vector<googlesql::ResolvedColumn> columns = result->column_list();
        result = googlesql::MakeResolvedFilterScan(
            columns, std::move(result), std::move(filter_scan_join_expr));
      }
    } else {
      // Although the RHS is an unnest expr, it may not be a ResolvedArrayScan
      // if it represents `unnest with ordinality` and was wrapped in a
      // ProjectScan. See `ConvertZeroBasedOffsetToOneBasedOrdinal()` for
      // details.
      result = MakeResolvedJoinScan(output_columns, gsql_join_type,
      std::move(left_scan), std::move(right_scan), std::move(gsql_join_expr));
    }
  } else {
    // Now we're in the normal table-scan case.
    GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedScan> right_scan,
                     BuildGsqlResolvedScanForTableExpression(
                         *(join_expr.rarg), rtable, transformer_info,
                         external_scope, &scope_for_rhs, &scope_for_rhs));

    // Merge the lhs and rhs into output_scope.
    output_scope->MergeFrom(output_scope_lhs);
    output_scope->MergeFrom(scope_for_rhs);

    // The to-be-built JoinScan uses all columns from the left and right scans.
    std::vector<googlesql::ResolvedColumn> columns(
        left_scan->column_list().begin(), left_scan->column_list().end());
    columns.insert(columns.end(), right_scan->column_list().begin(),
                   right_scan->column_list().end());

    // Build a join expression representing an ON or USING clause. Note that
    // both PostgreSQL and GoogleSQL represent these clauses the same way, so
    // the transformer can just take a PostgreSQL Expr and transform it to a
    // GoogleSQL ResolvedExpr.
    VarIndexScope join_expr_scope(external_scope, *output_scope);
    std::unique_ptr<const googlesql::ResolvedExpr> gsql_join_expr;
    if (join_expr.quals != nullptr) {
      GOOGLESQL_ASSIGN_OR_RETURN(
          gsql_join_expr,
          BuildGsqlResolvedScalarExpr(*PostgresConstCastToExpr(join_expr.quals),
                                      &join_expr_scope, "JOIN clause"));
    }
    // A join expression can only be null if gsql_join_type is INNER.
    if (gsql_join_type != googlesql::ResolvedJoinScan::INNER) {
      GOOGLESQL_RET_CHECK(gsql_join_expr != nullptr);
    }
    result = MakeResolvedJoinScan(columns, gsql_join_type, std::move(left_scan),
                             std::move(right_scan), std::move(gsql_join_expr));
  }

  if (join_expr.joinHints != nullptr) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::vector<std::unique_ptr<const googlesql::ResolvedOption>> hint_list,
        BuildGsqlResolvedOptionList(*join_expr.joinHints, external_scope));
    result->set_hint_list(std::move(hint_list));
  }

  // The VarIndex -> ResolvedColumn map is used when transforming PostgreSQL Var
  // expressions that reference RangeTblEntry objects. The Var expressions
  // typically reference a RangeTblEntry that represents an actual table or a
  // named subquery.
  //
  // However, `SELECT *` queries with a JoinExpr will also have Var expressions
  // that reference the RangeTblEntry representing the JoinExpr.
  //
  // Populate the map with the JoinExpr/JoinScan data now so that the Vars can
  // be successfully transformed later.
  RangeTblEntry* rte = rt_fetch(join_expr.rtindex, &rtable);
  GOOGLESQL_RETURN_IF_ERROR(
      MapVarIndexToColumnForJoin(*rte, join_expr.rtindex, output_scope));
  return result;
}

std::unique_ptr<googlesql::ResolvedJoinScan>
ForwardTransformer::BuildGsqlCommaJoinResolvedJoinScan(
    std::unique_ptr<googlesql::ResolvedScan> left_scan,
    std::unique_ptr<googlesql::ResolvedScan> right_scan) {
  std::vector<googlesql::ResolvedColumn> columns(
      left_scan->column_list().begin(), left_scan->column_list().end());
  columns.insert(columns.end(), right_scan->column_list().begin(),
                 right_scan->column_list().end());
  return MakeResolvedJoinScan(columns, googlesql::ResolvedJoinScan::INNER,
                              std::move(left_scan), std::move(right_scan),
                              /*join_expr=*/nullptr);
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
ForwardTransformer::BuildGsqlResolvedScanForFromList(
    const List& fromlist, const List& rtable,
    const TransformerInfo* transformer_info,
    const VarIndexScope* external_scope, VarIndexScope* output_scope) {
  std::unique_ptr<googlesql::ResolvedScan> current_tree;
  bool contains_explicit_join = false;

  // If there are more than one Node in the list, then build nested
  // ResolvedJoinScan objects, with the first node in the innermost JoinScan.
  // The result is a left-deep tree.
  for (Node* listnode : StructList<Node*>(&fromlist)) {
    GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedScan> current_scan,
                     BuildGsqlResolvedScanForTableExpression(
                         *listnode, rtable, transformer_info, external_scope,
                         external_scope, output_scope));

    // Connect the newly built JoinScan to the current tree, forming a left-deep
    // join tree.
    if (current_tree != nullptr) {
      // See if we should combine this comma join into the unnest (ArrayScan) we
      // just created. GoogleSQL requires that we do this due to name visibility
      // such as in the following query:
      //   ... FROM <table>, UNNEST(<table>.array_col)
      // If we resolved this as a comma join between a TableScan and ArrayScan,
      // <table> is not visible to ArrayScan because they are on different
      // subtrees:
      //
      // JoinScan
      // - left input: TableScan(<table>)
      // - right input: ArrayScan(<table>.array_col) --ERROR: cannot see <table>
      //
      // Instead, we follow GoogleSQL's model and move the TableScan under the
      // ArrayScan node (having ArrayScan perform the join operation):
      //
      // ArrayScan
      // - array: UNNEST(<table>.array_col)
      // - input scan: TableScan(<table>)
      //
      // Note: there are many edge cases and caveats not covered in this
      // example, but our comma join case can ignore those.
      if (current_scan->Is<googlesql::ResolvedArrayScan>()) {
        googlesql::ResolvedArrayScan* array_scan =
            current_scan->GetAs<googlesql::ResolvedArrayScan>();

        std::vector<googlesql::ResolvedColumn> output_columns(
            current_tree->column_list().begin(),
            current_tree->column_list().end());
        output_columns.insert(output_columns.end(),
                              array_scan->column_list().begin(),
                              array_scan->column_list().end());
        array_scan->set_column_list(output_columns);
        array_scan->set_input_scan(std::move(current_tree));
      } else if (current_scan->Is<googlesql::ResolvedProjectScan>() &&
                 current_scan->GetAs<googlesql::ResolvedProjectScan>()
                     ->input_scan()
                     ->Is<googlesql::ResolvedArrayScan>()) {
        // Handle the comma-join equivalent of the opaque barrier issue
        // described above. We inject the left-side tree into the underlying
        // ArrayScan of the ProjectScan to enable correct lateral correlation
        // for UNNEST ... WITH ORDINALITY in comma joins. Get the ProjectScan
        // from the current scan (which is the right side of the comma join).
        googlesql::ResolvedProjectScan* project_scan =
            current_scan->GetAs<googlesql::ResolvedProjectScan>();

        googlesql::ResolvedArrayScan* array_scan =
            const_cast<googlesql::ResolvedArrayScan*>(
                project_scan->input_scan()
                    ->GetAs<googlesql::ResolvedArrayScan>());

        std::vector<googlesql::ResolvedColumn> output_columns(
            current_tree->column_list().begin(),
            current_tree->column_list().end());

        output_columns.insert(output_columns.end(),
                              project_scan->column_list().begin(),
                              project_scan->column_list().end());

        project_scan->set_column_list(output_columns);

        std::vector<googlesql::ResolvedColumn> array_scan_output_columns(
            current_tree->column_list().begin(),
            current_tree->column_list().end());

        array_scan_output_columns.insert(array_scan_output_columns.end(),
                                         array_scan->column_list().begin(),
                                         array_scan->column_list().end());

        array_scan->set_column_list(array_scan_output_columns);

        array_scan->set_input_scan(std::move(current_tree));
      } else {
        if (current_scan->Is<googlesql::ResolvedJoinScan>()) {
          contains_explicit_join = true;
        }
        // Call the helper function, but don't add the resulted JoinScan to
        // var_index_to_resolved_column_maps_, since it represents a comma
        // join, which is never referred to by any TargetEntry object.
        current_scan = BuildGsqlCommaJoinResolvedJoinScan(
            std::move(current_tree), std::move(current_scan));
      }
    }
    current_tree = std::move(current_scan);
  }
  is_mixed_joins_query_ = contains_explicit_join && fromlist.length > 1;
  return current_tree;
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFilterScan>>
ForwardTransformer::BuildGsqlResolvedFilterScan(
    const Node& where_clause, const VarIndexScope* from_scan_scope,
    std::unique_ptr<googlesql::ResolvedScan> current_scan) {
  if (internal::IsExpr(where_clause)) {
    // reinterpret_cast is safe here because we have already checked that
    // where_clause is an Expr. We also can't use PostgresCastToExpr here
    // because it doesn't work on const objects.
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::unique_ptr<googlesql::ResolvedExpr> resolved_where,
        BuildGsqlResolvedScalarExpr(reinterpret_cast<const Expr&>(where_clause),
                                    from_scan_scope, "WHERE clause"));

    const std::vector<googlesql::ResolvedColumn>& tmp_column_list =
        current_scan->column_list();
    return MakeResolvedFilterScan(tmp_column_list, std::move(current_scan),
                                  std::move(resolved_where));
  } else {
    return absl::UnimplementedError(
        absl::StrCat("Node type ", NodeTagToNodeString(nodeTag(&where_clause)),
                     " is unsupported in WHERE clauses."));
  }
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedLimitOffsetScan>>
ForwardTransformer::BuildGsqlResolvedLimitOffsetScan(
    const Node* limit_clause, const Node* offset_clause,
    std::unique_ptr<const googlesql::ResolvedScan> current_scan) {
  std::unique_ptr<const googlesql::ResolvedExpr> limit_expr;
  std::unique_ptr<const googlesql::ResolvedExpr> offset_expr;
  Node* offset_node = const_cast<Node*>(offset_clause);
  Node* limit_node = const_cast<Node*>(limit_clause);

  GOOGLESQL_RET_CHECK(limit_node != nullptr || offset_node != nullptr);

  // From PG16, a missing LIMIT clause with an OFFSET clause is represented as a
  // NULL Const. We want to synthesize a LIMIT to prevent int64_t overflow by
  // falling into the else branch.
  if (limit_node != nullptr && offset_node != nullptr &&
      IsA(limit_node, Const)) {
    const Const* limit_const = PostgresConstCastNode(Const, limit_node);
    if (limit_const->constisnull) {
      limit_node = nullptr;
    }
  }

  // If a limit clause is provided then we validate it and also validate an
  // offset clause if it is provided.
  if (limit_node != nullptr) {
    GOOGLESQL_RETURN_IF_ERROR(ValidateLimitOffset(limit_node, "LIMIT"));
    if (offset_node != nullptr) {
      GOOGLESQL_RETURN_IF_ERROR(ValidateLimitOffset(offset_node, "OFFSET"));
    }
  } else {
    if (IsA(offset_node, Param)) {
      // If OFFSET is a parameter then the value cannot be computed by Spangres.
      // In this case, Spangres cannot compute a valid LIMIT so we return an
      // error saying that the user must provide a LIMIT.
      return absl::UnimplementedError(
          "Queries containing parameters in the OFFSET clause must contain a "
          "LIMIT clause.");
    } else {
      GOOGLESQL_RETURN_IF_ERROR(ValidateLimitOffset(offset_node, "OFFSET"));
      // If OFFSET is not a parameter then the only other valid node type is a
      // Const. We can use that Const integer value to compute a valid LIMIT for
      // the user such that the LIMIT value + OFFSET value = INT64MAX.
      GOOGLESQL_ASSIGN_OR_RETURN(limit_node, BuildLimitConst(offset_node));
    }
  }
  // After we validate and possibly assign the limit and offset nodes, we build
  // the actual expressions.
  if (offset_node != nullptr) {
    GOOGLESQL_ASSIGN_OR_RETURN(offset_expr, BuildGsqlResolvedScalarExpr(
                                      *PostgresCastToExpr(offset_node),
                                      &empty_var_index_scope_, "OFFSET"));
  }
  GOOGLESQL_ASSIGN_OR_RETURN(limit_expr, BuildGsqlResolvedScalarExpr(
                                   *PostgresCastToExpr(limit_node),
                                   &empty_var_index_scope_, "LIMIT"));
  const std::vector<googlesql::ResolvedColumn>& column_list =
      current_scan->column_list();
  return googlesql::MakeResolvedLimitOffsetScan(
      column_list, std::move(current_scan), std::move(limit_expr),
      std::move(offset_expr));
}

absl::StatusOr<Node*> ForwardTransformer::BuildLimitConst(
    const Node* offset_node) {
  GOOGLESQL_RET_CHECK(IsA(offset_node, Const));
  const Const* offset_const = PostgresConstCastNode(Const, offset_node);
  int64_t limit_value = LONG_MAX - DatumGetInt64(offset_const->constvalue);
  GOOGLESQL_ASSIGN_OR_RETURN(Const * max_const,
                   internal::makeScalarConst(INT8OID, limit_value, false));
  return PostgresCastToNode(max_const);
}

// The Spangres analyzer will never hand us a const which is not an int8_t or a
// const parameter which is not an int8_t as it type casts for other types
// resulting in either an error or a FunctionCall instead of a Const or
// Parameter. Therefore, we can call GOOGLESQL_RET_CHECK when validating the
// const/parameter types.
absl::Status ForwardTransformer::ValidateLimitOffset(
    const Node* limitoffset_node, absl::string_view clause) const {
  if (IsA(limitoffset_node, Const)) {
    const Const* limitoffset_const =
        PostgresConstCastNode(Const, limitoffset_node);
    GOOGLESQL_RET_CHECK_EQ(limitoffset_const->consttype, INT8OID);

    // Check if LIMIT/OFFSET is NULL.
    if (limitoffset_const->constisnull == true) {
      return absl::UnimplementedError(absl::StrCat(
          clause, " clauses that are NULL values are not supported."));
    }

    const int64_t limitoffset_val =
        DatumGetInt64(limitoffset_const->constvalue);

    // Check if LIMIT/OFFSET is negative.
    if (limitoffset_val < 0) {
      return absl::UnimplementedError(absl::StrCat(
          clause, " clauses that are negative values are not supported."));
    }

    return absl::OkStatus();
  }

  if (IsA(limitoffset_node, Param)) {
    const Param* limitoffset_param =
        PostgresConstCastNode(Param, limitoffset_node);
    GOOGLESQL_RET_CHECK_EQ(limitoffset_param->paramtype, INT8OID);
    return absl::OkStatus();
  }

  return absl::UnimplementedError(
      absl::StrCat(clause,
                   " clauses that are not integer literals or parameters are "
                   "not supported."));
}

std::unique_ptr<googlesql::ResolvedProjectScan>
ForwardTransformer::AddGsqlProjectScanForComputedColumns(
    std::unique_ptr<const googlesql::ResolvedScan> input_scan,
    std::vector<std::unique_ptr<const googlesql::ResolvedComputedColumn>>
        expr_list) {
  std::vector<googlesql::ResolvedColumn> project_scan_columns(
      input_scan->column_list());
  project_scan_columns.reserve(input_scan->column_list().size() +
                               expr_list.size());
  for (auto& computed_column : expr_list) {
    project_scan_columns.push_back(computed_column->column());
  }
  return googlesql::MakeResolvedProjectScan(
      project_scan_columns, std::move(expr_list), std::move(input_scan));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedProjectScan>>
ForwardTransformer::AddGsqlProjectScanForInSubqueries(
    std::unique_ptr<const googlesql::ResolvedScan> subquery) {
  // As of now, this is only supported for single column IN subquery expressions
  // that require an additional query layer for comparisons.
  // The additional query layer will turn `select x FROM t` into
  // `select comparison_function(x) FROM (select x FROM t)`
  GOOGLESQL_RET_CHECK_EQ(subquery->column_list_size(), 1);
  const googlesql::ResolvedColumn subquery_column = subquery->column_list(0);

  // Create a computed column for the comparison_function expression.
  // First build the wrapped expression. Then allocate a column_id for the
  // new column and create a ResolvedColumn with the same alias as the subquery
  // column and the type from the wrapped expression.
  // Finally, combine the expression and column in a ResolvedComputedColumn.
  GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedColumnRef> column_ref,
                   BuildGsqlResolvedColumnRef(subquery_column));
  // `AddGsqlProjectScanForInSubqueries` is only called when
  // `GetMappedOidForComparisonFuncid` returned a value. When
  // `use_googlesql_double_comparison_` is enabled, that only happens for
  // cross-type float4/float8 IN subqueries, so a float4 subquery column must
  // be cast to float8.
  GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedExpr> comparison_expr,
                   GetResolvedExprForComparison(std::move(column_ref),
                                                /*cast_float_to_double=*/true));

  GOOGLESQL_ASSIGN_OR_RETURN(
      googlesql::ResolvedColumn column,
      BuildNewGsqlResolvedColumn(
          kAnonymousExprSubquery, subquery_column.name(),
          comparison_expr->type(), comparison_expr->type_annotation_map()));
  std::unique_ptr<const googlesql::ResolvedComputedColumn> computed_column =
      googlesql::MakeResolvedComputedColumn(column, std::move(comparison_expr));

  // Mark the new column as used in the query so that column pruning
  // doesn't remove it.
  RecordColumnAccess(column);

  // Create another query level with the comparison expression by wrapping
  // the subquery in a ProjectScan.
  std::vector<std::unique_ptr<const googlesql::ResolvedComputedColumn>>
      computed_columns;
  computed_columns.push_back(std::move(computed_column));
  return googlesql::MakeResolvedProjectScan(
      {column}, std::move(computed_columns), std::move(subquery));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
ForwardTransformer::BuildGsqlResolvedScanForFromClause(
    const Query& query, const TransformerInfo* transformer_info,
    const VarIndexScope* external_scope, VarIndexScope* output_scope) {
  GOOGLESQL_RET_CHECK_NE(query.jointree, nullptr);
  if (query.jointree->fromlist != nullptr) {
    return BuildGsqlResolvedScanForFromList(*query.jointree->fromlist,
                                            *query.rtable, transformer_info,
                                            external_scope, output_scope);
  } else {
    // No-from-clause query has special rules about what else can exist.
    // These errors are modeled after the errors for no-from-clause queries in
    // the GoogleSQL Resolver::ResolveFromClauseAndCreateScan function.
    if (query.jointree->quals != nullptr) {
      return absl::UnimplementedError(
          "Queries containing a WHERE clause without a FROM clause are not "
          "supported");
    }

    if (query.distinctClause != nullptr) {
      return absl::UnimplementedError(
          "Queries containing a DISTINCT clause without a FROM clause are not "
          "supported");
    }

    if (query.groupClause != nullptr) {
      return absl::UnimplementedError(
          "Queries containing a GROUP BY clause without a FROM clause are not "
          "supported");
    }

    if (query.havingQual != nullptr) {
      return absl::UnimplementedError(
          "Queries containing a HAVING clause without a FROM clause are not "
          "supported");
    }

    if (query.windowClause != nullptr) {
      return absl::UnimplementedError(
          "Queries containing a WINDOW clause without a FROM clause are not "
          "supported");
    }

    if (query.sortClause != nullptr) {
      return absl::UnimplementedError(
          "Queries containing an ORDER BY clause without a FROM clause are not "
          "supported");
    }

    // SELECT with no FROM clause is a single-row SELECT.
    return googlesql::MakeResolvedSingleRowScan();
  }
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
ForwardTransformer::BuildGsqlResolvedScanForQueryExpression(
    const Query& query, bool is_top_level_query, const VarIndexScope* scope,
    absl::string_view alias, std::vector<NamedColumn>* output_name_list) {
  if (query.setOperations == nullptr) {
    return BuildGsqlResolvedScanForSelect(query, is_top_level_query, scope,
                                          alias, output_name_list);
  } else {
    std::unique_ptr<googlesql::ResolvedScan> current_scan;
    VarIndexScope output_scope;
    GOOGLESQL_ASSIGN_OR_RETURN(current_scan, BuildGsqlResolvedSetOperationScan(
                                       query, scope, is_top_level_query,
                                       output_name_list, &output_scope));
    if (list_length(query.sortClause) > 0) {
      auto temporary_index_to_targetentry_map =
          TemporaryVectorElement(ressortgroupref_to_target_entry_maps_);
      VarIndexScope query_expression_scope(scope, output_scope);

      GOOGLESQL_RETURN_IF_ERROR(BuildSortGroupIndexToTargetEntryMap(query.targetList));
      GOOGLESQL_ASSIGN_OR_RETURN(current_scan,
                       BuildGsqlResolvedOrderByScanAfterSetOperation(
                           query.sortClause, &query_expression_scope,
                           std::move(current_scan)));
    }

    if (query.limitOffset != nullptr || query.limitCount != nullptr) {
      GOOGLESQL_ASSIGN_OR_RETURN(current_scan, BuildGsqlResolvedLimitOffsetScan(
                                         query.limitCount, query.limitOffset,
                                         std::move(current_scan)));
    }

    return current_scan;
  }
}

// ArrayScan is used by GoogleSQL to also handle joins where an input looks like
// an array (including repeated proto values).
absl::StatusOr<std::unique_ptr<googlesql::ResolvedArrayScan>>
ForwardTransformer::BuildGsqlResolvedArrayScan(
    const RangeTblEntry& rte, int rtindex,
    const VarIndexScope* external_scope, VarIndexScope* output_scope) {
  // Caller has already verified that this is an UNNEST function call. We only
  // need to verify it's a supported kind of UNNEST.
  FuncExpr* func_expr = PostgresCastNode(
      FuncExpr, linitial_node(RangeTblFunction, rte.functions)->funcexpr);
  if (list_length(func_expr->args) > 1) {
    return absl::InvalidArgumentError(
        "UNNEST of multiple arrays is not supported");
  }
  GOOGLESQL_RET_CHECK_GE(list_length(func_expr->args), 1);
  Expr* array_input_expr =
      internal::PostgresCastToExpr(linitial(func_expr->args));
  GOOGLESQL_RET_CHECK_NE(array_input_expr, nullptr);

  // If the UNNEST call depends on a Table prior to it in the comma join, we
  // need to combine the external_scope and output_scope so that the UNNEST
  // can access VarIndex's from the Table in the output_scope.
  // If there is no Table prior to the UNNEST call in the comma join,
  // output_scope will be empty, which is ok.
  VarIndexScope expr_scope(external_scope, *output_scope);
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::ResolvedExpr> resolved_array_expr_argument,
      BuildGsqlResolvedScalarExpr(*array_input_expr, &expr_scope, "UNNEST"));
  // Sanity check: input must be an array. PG's analyzer should have already
  // checked this for us, but verify in case they support UNNEST for non-array
  // types someday.
  if (!resolved_array_expr_argument->type()->IsArray()) {
    return absl::InvalidArgumentError("Input to UNNEST must be an array");
  }

  // Ok, done validating input, build the array scan.

  // Build element_column and register in the scope
  GOOGLESQL_RET_CHECK_NE(rte.eref, nullptr);
  GOOGLESQL_RET_CHECK_GE(list_length(rte.eref->colnames), 1);
  Node* column_name =
      internal::PostgresCastToNode(list_nth(rte.eref->colnames, 0));
  GOOGLESQL_RET_CHECK(IsA(column_name, String));
  std::string column_name_str(strVal(column_name));
  const googlesql::Type* element_type =
      resolved_array_expr_argument->type()->AsArray()->element_type();
  const googlesql::AnnotationMap* element_annotation_map =
      resolved_array_expr_argument->type_annotation_map() != nullptr &&
              resolved_array_expr_argument->type_annotation_map()->IsArrayMap()
          ? resolved_array_expr_argument->type_annotation_map()
                ->AsArrayMap()
                ->element()
          : resolved_array_expr_argument->type_annotation_map();
  GOOGLESQL_ASSIGN_OR_RETURN(
      const googlesql::ResolvedColumn array_element_column,
      BuildNewGsqlResolvedColumn(
          rte.eref->aliasname, column_name_str,
          element_type, element_annotation_map));
  // We register one output Var under the assumption that UNNEST always produces
  // exactly one output column from this RTE. This is true as long as we are
  // unnesting only a single array (checked above) and not supporting WITH
  // ORDINALITY/WITH OFFSET (checked below).
  output_scope->MapVarIndexToColumn({.varno = rtindex, .varattno = 1},
                                    array_element_column,
                                    /*allow_override=*/true);

  // Placeholder for explicit joins
  // Build output column_list. If there is an input scan (when array comes
  // from an explicit join), initialize from there. Else create a new one.
  // TODO: Handle explicit joins.
  std::unique_ptr<const googlesql::ResolvedScan> resolved_input_scan;
  googlesql::ResolvedColumnList output_column_list;
  if (resolved_input_scan != nullptr) {
    output_column_list = resolved_input_scan->column_list();
  }
  output_column_list.emplace_back(array_element_column);

  // Handle WITH ORDINALITY mapping to GSQL WITH OFFSET.
  std::unique_ptr<googlesql::ResolvedColumnHolder> array_offset_column;
  if (rte.funcordinality) {
    GOOGLESQL_RET_CHECK_NE(rte.eref, nullptr);
    GOOGLESQL_RET_CHECK_GE(list_length(rte.eref->colnames), 2);
    Node* ordinality_column_name =
        internal::PostgresCastToNode(list_nth(rte.eref->colnames, 1));
    GOOGLESQL_RET_CHECK(IsA(ordinality_column_name, String));
    std::string ordinality_column_name_str(strVal(ordinality_column_name));

    GOOGLESQL_ASSIGN_OR_RETURN(const googlesql::ResolvedColumn ordinality_column,
                     BuildNewGsqlResolvedColumn(
                         rte.eref->aliasname, ordinality_column_name_str,
                         googlesql::types::Int64Type(),
                         /*annotation_map=*/nullptr));
    output_scope->MapVarIndexToColumn({.varno = rtindex, .varattno = 2},
                                      ordinality_column,
                                      /*allow_override=*/true);
    output_column_list.emplace_back(ordinality_column);
    array_offset_column =
        googlesql::MakeResolvedColumnHolder(ordinality_column);
  }

  // Placeholder for join condition expressions. No plans to support this today.
  std::unique_ptr<const googlesql::ResolvedExpr> resolved_condition;

  // is_outer_scan only applies when joining an array (GoogleSQLism).
  const bool is_outer_scan = false;

  return MakeResolvedArrayScan(
      output_column_list, std::move(resolved_input_scan),
      std::move(resolved_array_expr_argument), array_element_column,
      std::move(array_offset_column), std::move(resolved_condition),
      is_outer_scan);
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedArrayScan>>
ForwardTransformer::BuildGsqlResolvedArrayScanForSetReturningFunction(
    const RangeTblEntry& rte, FuncExpr* func_expr, int rtindex,
    const VarIndexScope* external_scope, VarIndexScope* output_scope) {
  // If the function call depends on a Table prior to it in the comma join, we
  // need to combine the external_scope and output_scope so that the function
  // can access VarIndex's from the Table in the output_scope.
  // If there is no Table prior to the function call in the comma join,
  // output_scope will be empty, which is ok.
  VarIndexScope expr_scope(external_scope, *output_scope);
  // Build an ExprTransformerInfo that disallows aggregation.
  ExprTransformerInfo expr_transformer_info =
      ExprTransformerInfo::ForScalarFunctions(&expr_scope, "FROM clause");

  // Transform the input arguments.
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list,
      BuildGsqlFunctionArgumentList(func_expr->args, &expr_transformer_info));
  std::vector<googlesql::InputArgumentType> input_argument_types =
      GetInputArgumentTypes(argument_list);

  // Look up the function and signature.
  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          func_expr->funcid, input_argument_types,
          catalog_adapter_->analyzer_options().language()));
  const googlesql::Type* result_type =
      function_and_signature.signature().result_type().type();
  GOOGLESQL_RET_CHECK(result_type->IsArray());
  std::unique_ptr<googlesql::ResolvedFunctionCall> function_call =
      googlesql::MakeResolvedFunctionCall(
          result_type, function_and_signature.function(),
          function_and_signature.signature(), std::move(argument_list),
          googlesql::ResolvedFunctionCallBase::DEFAULT_ERROR_MODE);

  GOOGLESQL_RET_CHECK_NE(rte.eref, nullptr);
  GOOGLESQL_RET_CHECK_GE(list_length(rte.eref->colnames), 1);
  Node* column_name =
      internal::PostgresCastToNode(list_nth(rte.eref->colnames, 0));
  GOOGLESQL_RET_CHECK(IsA(column_name, String));
  std::string column_name_str(strVal(column_name));
  GOOGLESQL_ASSIGN_OR_RETURN(
      const googlesql::ResolvedColumn array_element_column,
      BuildNewGsqlResolvedColumn(rte.eref->aliasname, column_name_str,
                                 result_type->AsArray()->element_type(),
                                 function_call->type_annotation_map()));

  // Register the input columns to the output scope.
  output_scope->MapVarIndexToColumn({.varno = rtindex, .varattno = 1},
                                    array_element_column,
                                    /*allow_override=*/true);

  googlesql::ResolvedColumnList output_column_list;
  output_column_list.emplace_back(array_element_column);

  // Handle WITH ORDINALITY mapping to GSQL WITH OFFSET.
  std::unique_ptr<googlesql::ResolvedColumnHolder> array_offset_column;
  if (rte.funcordinality) {
    GOOGLESQL_RET_CHECK_GE(list_length(rte.eref->colnames), 2);
    Node* ordinality_column_name =
        internal::PostgresCastToNode(list_nth(rte.eref->colnames, 1));
    GOOGLESQL_RET_CHECK(IsA(ordinality_column_name, String));
    std::string ordinality_column_name_str(strVal(ordinality_column_name));

    GOOGLESQL_ASSIGN_OR_RETURN(const googlesql::ResolvedColumn ordinality_column,
                     BuildNewGsqlResolvedColumn(
                         rte.eref->aliasname, ordinality_column_name_str,
                         googlesql::types::Int64Type(),
                         /*annotation_map=*/nullptr));
    output_scope->MapVarIndexToColumn({.varno = rtindex, .varattno = 2},
                                      ordinality_column,
                                      /*allow_override=*/true);
    output_column_list.emplace_back(ordinality_column);
    array_offset_column =
        googlesql::MakeResolvedColumnHolder(ordinality_column);
  }

  std::vector<std::unique_ptr<const googlesql::ResolvedExpr>> srf_expr_list;
  srf_expr_list.push_back(std::move(function_call));
  std::vector<googlesql::ResolvedColumn> element_column_list;
  element_column_list.push_back(array_element_column);

  // is_outer_scan only applies when joining an array (GoogleSQLism).
  const bool is_outer_scan = false;
  // Note: input_scan and join_expr are intentionally left null since explicit
  // joins are handled elsewhere.
  return MakeResolvedArrayScan(
      output_column_list, /*input_scan=*/nullptr, std::move(srf_expr_list),
      std::move(element_column_list), std::move(array_offset_column),
      /*join_expr=*/nullptr, is_outer_scan,
      /*array_zip_mode=*/nullptr);
}

// Resolve the TVF into a TVFScan following GoogleSQL's ResolveTVF with a few
// limitations (these cases cause an internal error):
//   - Templated (recursive) functions are not supported
//   - Value tables are not supported for the output schema
//   - Pseudo columns are not supported in the output schema
//   - TVF Arguments are scalar only (never relation or model)
absl::StatusOr<std::unique_ptr<googlesql::ResolvedTVFScan>>
ForwardTransformer::BuildGsqlResolvedTVFScan(
    const RangeTblEntry& rte, int rtindex,
    const VarIndexScope* external_scope,
    const googlesql::TableValuedFunction* tvf_catalog_entry,
    VarIndexScope* output_scope) {
  GOOGLESQL_RET_CHECK_NE(tvf_catalog_entry, nullptr);
  GOOGLESQL_RET_CHECK_EQ(tvf_catalog_entry->NumSignatures(), 1);

  // Caller already verified the structure here is correct.
  const FuncExpr* func_expr = PostgresConstCastNode(
      FuncExpr, linitial_node(RangeTblFunction, rte.functions)->funcexpr);
  GOOGLESQL_RET_CHECK_NE(func_expr, nullptr);

  // Transform the TVF arguments, match the signature, and generate the input
  // arguments for resolving the TVF's output signature.
  std::unique_ptr<googlesql::FunctionSignature> result_signature;
  std::vector<std::unique_ptr<const googlesql::ResolvedFunctionArgument>>
      resolved_tvf_args;
  std::vector<googlesql::TVFInputArgumentType> tvf_input_arguments;
  GOOGLESQL_RETURN_IF_ERROR(PrepareTVFInputArguments(
      *func_expr, tvf_catalog_entry, external_scope, &result_signature,
      &resolved_tvf_args, &tvf_input_arguments));

  std::shared_ptr<googlesql::TVFSignature> tvf_signature;
  // Note for non-Spanner engines: Spanner makes *very* limited use of TVF
  // complexity. The TVF this code was tested against had only a single, fixed
  // output signature and ignores most of the arguments to Resolve() below. They
  // are passed faithfully, but testing (and support) of more complex TVF
  // resolution rules is limited as a result.
  GOOGLESQL_RETURN_IF_ERROR(tvf_catalog_entry->Resolve(
      &catalog_adapter().analyzer_options(), tvf_input_arguments,
      *result_signature, catalog_adapter().GetEngineUserCatalog(),
      GetTypeFactory(), &tvf_signature));
  GOOGLESQL_RET_CHECK(!tvf_signature->result_schema().is_value_table());
  GOOGLESQL_RET_CHECK_NE(tvf_signature->result_schema().num_columns(), 0);

  std::vector<googlesql::ResolvedColumn> resolved_column_list;
  resolved_column_list.reserve(tvf_signature->result_schema().num_columns());
  for (int i = 0; i < tvf_signature->result_schema().num_columns(); ++i) {
    const googlesql::TVFRelation::Column& column =
        tvf_signature->result_schema().column(i);
    GOOGLESQL_RET_CHECK(!column.is_pseudo_column);
    GOOGLESQL_ASSIGN_OR_RETURN(
        googlesql::ResolvedColumn resolved_column,
        BuildNewGsqlResolvedColumn(
            tvf_catalog_entry->FullName(),
            !column.name.empty() ? column.name : absl::StrCat("$col", i),
            column.type, column.annotation_map));

    // Add each column to the var_index_scope.
    // Fail if the entry already exists.
    GOOGLESQL_RET_CHECK(output_scope->MapVarIndexToColumn(
        {.varno = rtindex, .varattno = i + 1}, resolved_column));

    resolved_column_list.push_back(std::move(resolved_column));
  }

  std::vector<int> column_index_list(
      tvf_signature->result_schema().columns().size());
  // Fill column_index_list with 0, 1, 2, ..., column_list.size()-1.
  std::iota(column_index_list.begin(), column_index_list.end(), 0);

  std::string alias = rte.alias == nullptr ? "" : rte.alias->aliasname;
  return googlesql::MakeResolvedTVFScan(
      resolved_column_list, tvf_catalog_entry, tvf_signature,
      std::move(resolved_tvf_args), column_index_list, alias,
      std::move(result_signature));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedLockMode>>
ForwardTransformer::BuildGsqlResolvedLockMode(
    const RowMarkClause* row_mark_clause) {
  googlesql::ResolvedLockModeEnums::LockStrengthType strength;
  switch (row_mark_clause->strength) {
    case LockClauseStrength::LCS_FORUPDATE:
      strength = googlesql::ResolvedLockModeEnums::UPDATE;
      break;
    default:
      // Shouldn't get here.
      GOOGLESQL_RET_CHECK_FAIL() << "Unsupported lock mode strength: "
                       << row_mark_clause->strength;
  }
  return MakeResolvedLockMode(strength);
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedLockMode>>
ForwardTransformer::BuildGsqlResolvedLockMode(
    const googlesql::ResolvedLockMode* lock_mode) {
  GOOGLESQL_RET_CHECK(lock_mode != nullptr);
  return MakeResolvedLockMode(lock_mode->strength());
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
ForwardTransformer::BuildGsqlResolvedScanForSelect(
    const Query& query, bool is_top_level_query,
    const VarIndexScope* external_scope, absl::string_view alias,
    std::vector<NamedColumn>* output_name_list) {
  // Returns an unimplemented error if a query feature is not yet supported.
  // Query features that are partially supported are handled seperately.
  GOOGLESQL_RETURN_IF_ERROR(CheckForUnsupportedFeatures(query, is_top_level_query));

  // Build a new map for this level of Query.
  auto temporary_index_to_targetentry_map =
      TemporaryVectorElement(ressortgroupref_to_target_entry_maps_);

  VarIndexScope from_scan_output_scope;
  auto transformer_info = std::make_unique<TransformerInfo>();
  if (query.rowMarks != nullptr && list_length(query.rowMarks) != 0) {
    // There can be multiple rowMarkClauses, e.g. for joins, there is one for
    // each rtable. But we just pick the first one because in Spanner we don't
    // allow setting locking clauses for individual tables. In fact, we have
    // updated the PG parser to not allow locking clauses at a table-level. In
    // the CheckForUnsupportedFeatures, we also reject queries that have
    // locking clauses or options other than FOR UPDATE. So at this point in
    // the code, we would never see inconsistent locking clauses if there were
    // multiples specified in the query. For joins, Spanner will explicitly add
    // a LockMode node for each table scanned. This logic needs to be updated
    // if other kinds of locking clauses and options are supported in Spanner
    // in the future.
    auto row_mark_clause =
        *(StructList<RowMarkClause*>(query.rowMarks).begin());
    // Verify that the query had a locking clause at this level or it was
    // pushed down from above.
    GOOGLESQL_RET_CHECK(query.hasForUpdate || row_mark_clause->pushedDown);
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::unique_ptr<const googlesql::ResolvedLockMode> lock_mode,
        BuildGsqlResolvedLockMode(row_mark_clause));
    transformer_info->set_lock_mode(std::move(lock_mode));
  }
  // Postgres Query corresponds to nested ResolvedScan in GoogleSQL AST.
  std::unique_ptr<googlesql::ResolvedScan> current_scan = nullptr;
  GOOGLESQL_ASSIGN_OR_RETURN(current_scan, BuildGsqlResolvedScanForFromClause(
                                     query, transformer_info.get(),
                                     external_scope, &from_scan_output_scope));

  VarIndexScope from_scan_scope(external_scope, from_scan_output_scope);
  // The WHERE clause depends only on the FROM clause, so we resolve it before
  // looking at the SELECT-list or GROUP BY.
  if (query.jointree->quals != nullptr) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        current_scan,
        BuildGsqlResolvedFilterScan(*(query.jointree->quals), &from_scan_scope,
                                    std::move(current_scan)));
  }

  transformer_info->set_has_group_by(list_length(query.groupClause) > 0);
  transformer_info->set_has_having(query.havingQual != nullptr);
  transformer_info->set_has_order_by(list_length(query.sortClause) > 0);
  transformer_info->set_has_select_distinct(list_length(query.distinctClause) >
                                            0);

  // Populate an internal map that keep track of sort group indexes and
  // PostgreSQL TargetEntry objects. The map is used to look up TargetEntry
  // from sort group indexes when we transform GROUP BY and ORDER BY items.
  if (transformer_info->has_order_by() || transformer_info->has_group_by()) {
    GOOGLESQL_RETURN_IF_ERROR(BuildSortGroupIndexToTargetEntryMap(query.targetList));
  }

  // Transform the TargetEntry expr for each select column in the target list.
  GOOGLESQL_RETURN_IF_ERROR(BuildGsqlSelectListResolvedExprsFirstPass(
      query.targetList, &from_scan_scope, transformer_info.get()));

  if (transformer_info->HasGroupByOrAggregation() &&
      transformer_info->HasHavingOrOrderBy()) {
    GOOGLESQL_RETURN_IF_ERROR(BuildGsqlSelectColumnsToPrecomputeBeforeAggregation(
        transformer_info.get()));
  }

  // Transform GROUP BY column exprs
  if (transformer_info->has_group_by()) {
    GOOGLESQL_RETURN_IF_ERROR(BuildGsqlGroupByList(query.groupClause, &from_scan_scope,
                                         transformer_info.get()));
  }

  if (!transformer_info->HasGroupByOrAggregation()) {
    // There is no GROUP BY, and no aggregation functions in the
    // SELECT list, so the initial resolution pass on the SELECT list is
    // final.  This will create ResolvedColumns for the SELECT columns, and
    // identify any columns necessary to precompute.
    GOOGLESQL_RETURN_IF_ERROR(FinalizeSelectListTransformState(
        alias, transformer_info.get(),
        transformer_info->select_list_transform_state()));
  }

  // Do a second pass on resolving SELECT list expressions. This second pass
  // accounts for dependencies between the SELECT list and GROUP BY clause.
  //
  // The from_clause_or_group_by_scope is derived from the FROM clause scope but
  // reflects what Vars are and are not available post-GROUP BY by invalidating
  // all column references that are not GROUPED BY and overriding all column
  // references that are GROUPED BY to the GROUPED versions of the columns.
  std::unique_ptr<const VarIndexScope> group_by_scope;
  const VarIndexScope* from_clause_or_group_by_scope = &from_scan_scope;
  if (transformer_info->HasGroupByOrAggregation()) {
    group_by_scope = from_scan_scope.CreatePostGroupByScope(
        transformer_info->group_by_map());
    from_clause_or_group_by_scope = group_by_scope.get();
  }

  std::vector<NamedColumn> final_project_name_list;
  GOOGLESQL_RETURN_IF_ERROR(BuildGsqlSelectListResolvedExprsSecondPass(
      query.targetList, alias, from_clause_or_group_by_scope,
      &final_project_name_list, transformer_info.get()));

  if (output_name_list != nullptr) {
    *output_name_list = final_project_name_list;
  }

  // Create two more scopes for HAVING and ORDER BY clauses.
  // The having_and_order_by_scope is for general HAVING and ORDER BY
  // transformation and the select_list_and_from_scan_scope is for
  // transforming aggregate functions in the HAVING and ORDER BY clauses.
  //
  // The having_and_order_by_scope is derived from the GROUP BY scope but
  // overrides column references to the SELECT list post-grouping versions of
  // the columns.
  // The select_list_and_from_scan_scope is derived from the
  // from_scan_scope but overrides column references to the SELECT list
  // pre-grouping versions of the columns.
  VarIndexMap having_and_order_by_override;
  VarIndexMap select_list_and_from_scan_override;
  for (const std::unique_ptr<SelectColumnTransformState>& select_column_state :
       transformer_info->select_list_transform_state()
           ->select_column_state_list()) {
    const TargetEntry* entry = select_column_state->target_entry;
    if (IsA(entry->expr, Var)) {
      Var* var = PostgresCastNode(Var, entry->expr);
      if (var->varlevelsup == 0) {
        VarIndex var_index = {.varno = var->varno, .varattno = var->varattno};
        having_and_order_by_override.insert(
            {var_index, select_column_state->resolved_select_column});
        // When aggregation is HAVING/ORDER-BY-only, no distinct pre-grouping
        // version exists, so fallback to resolved_select_column.
        const googlesql::ResolvedColumn& pre_group_by_column =
            select_column_state->resolved_pre_group_by_select_column
                    .IsInitialized()
                ? select_column_state->resolved_pre_group_by_select_column
                : select_column_state->resolved_select_column;
        select_list_and_from_scan_override.insert(
            {var_index, pre_group_by_column});
      }
    }
  }
  std::unique_ptr<VarIndexScope> having_and_order_by_scope =
      from_clause_or_group_by_scope->CopyVarIndexScopeWithOverridingMap(
          having_and_order_by_override);
  std::unique_ptr<VarIndexScope> select_list_and_from_scan_scope =
      from_scan_scope.CopyVarIndexScopeWithOverridingMap(
          select_list_and_from_scan_override);

  std::unique_ptr<const googlesql::ResolvedExpr> resolved_having_expr = nullptr;
  if (query.havingQual != nullptr) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        resolved_having_expr,
        BuildGsqlHavingClause(*PostgresCastToExpr(query.havingQual),
                              having_and_order_by_scope.get(),
                              select_list_and_from_scan_scope.get(),
                              transformer_info.get()));
  }

  // The GoogleSQL analyzer typically does some additional computation for
  // aggregate functions, GROUP BY clauses, ORDER BY clauses, and Analytic
  // functions here.
  // If we have SELECT DISTINCT, we will transform the ORDER BY expressions
  // after transforming the DISTINCT since we must transform the ORDER BY
  // against post-DISTINCT versions of columns.
  if (transformer_info->has_order_by() &&
      !transformer_info->has_select_distinct()) {
    GOOGLESQL_RETURN_IF_ERROR(BuildGsqlOrderByList(
        query.sortClause, having_and_order_by_scope.get(),
        select_list_and_from_scan_scope.get(),
        /*is_post_distinct=*/false, transformer_info.get()));
  }

  // We are done with analysis and can now build the remaining scans.
  // The <current_scan> covers the FROM and WHERE clauses.  The remaining
  // scans are built on top of the <current_scan>.
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::ResolvedScan> output_scan,
      BuildGsqlRemainingScansForSelect(
          query.sortClause, query.limitCount, query.limitOffset,
          having_and_order_by_scope.get(), std::move(resolved_having_expr),
          std::move(current_scan), transformer_info.get(), output_name_list));

  // Any columns produced in a SELECT list (for the final query or any subquery)
  // count as referenced and cannot be pruned.
  RecordColumnAccess(output_scan->column_list());

  return output_scan;
}

bool ForwardTransformer::IsSetReturningFunction(const Expr* expr) const {
  if (expr->type != T_FuncExpr) {
    return false;
  }
  return PostgresConstCastNode(FuncExpr, expr)->funcretset;
}

absl::Status ForwardTransformer::BuildGsqlSelectListResolvedExprsFirstPass(
    const List* targetList, const VarIndexScope* from_scan_scope,
    TransformerInfo* transformer_info) {
  for (TargetEntry* entry : StructList<TargetEntry*>(targetList)) {
    if (entry->resjunk) {
      // This is not a select list column.
      continue;
    }

    if (IsSetReturningFunction(entry->expr)) {
      // Set-returning functions are allowed in SELECT in PostgreSQL, but not in
      // GoogleSQL. We check this before looking up the function to give a
      // better error message when the function is valid in another context
      // (e.g. UNNEST).
      return absl::InvalidArgumentError(
          "Set-returning functions are not allowed in SELECT");
    }

    // Build an ExprTransformerInfo that allows aggregation and transform the
    // expr.
    // NOTE: PostgreSQL does not assign column names for UDF return columns, but
    // GoogleSQL ResolvedColumns require column names. Create a dummy output
    // column name for the GoogleSQL ResolvedColumn.
    googlesql::IdString column_name =
        catalog_adapter_->analyzer_options().id_string_pool()->Make(
            is_create_function_stmt_ ? "_unused_name" : entry->resname);
    ExprTransformerInfo expr_transformer_info =
        ExprTransformerInfo::ForAggregation(from_scan_scope, transformer_info,
                                            entry->expr, column_name);
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::unique_ptr<const googlesql::ResolvedExpr> resolved_expr,
        BuildGsqlResolvedExpr(*entry->expr, &expr_transformer_info));

    // Track the select column in transformer_info.
    SelectColumnTransformState* select_column_state =
        transformer_info->select_list_transform_state()->AddSelectColumn(
            entry, column_name, expr_transformer_info.has_aggregation,
            std::move(resolved_expr));

    // Aggregate functions are pulled into the aggregate column list of the
    // AggregateScan and the select column is a ColumnRef pointing to the
    // aggregate function call.
    if (select_column_state->resolved_expr
            ->Is<googlesql::ResolvedAggregateFunctionCall>()) {
      GOOGLESQL_RET_CHECK_EQ(entry->expr->type, T_Aggref);
      GOOGLESQL_ASSIGN_OR_RETURN(
          select_column_state->resolved_expr,
          BuildGsqlAggregateColumnRef(
              select_column_state->alias, PostgresCastNode(Aggref, entry->expr),
              std::move(select_column_state->resolved_expr), transformer_info));
    }
  }
  return absl::OkStatus();
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedColumnRef>>
ForwardTransformer::BuildGsqlAggregateColumnRef(
    googlesql::IdString column_name, const Aggref* aggregate_func_expr,
    std::unique_ptr<const googlesql::ResolvedExpr> aggregate_expr,
    TransformerInfo* transformer_info) {
  GOOGLESQL_ASSIGN_OR_RETURN(int column_id, catalog_adapter_->AllocateColumnId());
  googlesql::IdString table_name =
      catalog_adapter_->analyzer_options().id_string_pool()->Make(
          kAnonymousAggregateQuery);
  googlesql::ResolvedColumn aggregate_column(column_id, table_name, column_name,
                                             aggregate_expr->annotated_type());

  transformer_info->AddAggregateComputedColumn(
      PostgresConstCastToExpr(aggregate_func_expr),
      googlesql::MakeResolvedComputedColumn(aggregate_column,
                                            std::move(aggregate_expr)));
  return BuildGsqlResolvedColumnRef(aggregate_column);
}

absl::Status
ForwardTransformer::BuildGsqlSelectColumnsToPrecomputeBeforeAggregation(
    TransformerInfo* transformer_info) {
  for (const std::unique_ptr<SelectColumnTransformState>& select_column_state :
       transformer_info->select_list_transform_state()
           ->select_column_state_list()) {
    // If the column has aggregate functions, then we do not compute this
    // before the AggregateScan.
    if (select_column_state->has_aggregation) {
      continue;
    }

    GOOGLESQL_RET_CHECK(select_column_state->resolved_expr != nullptr);
    googlesql::ResolvedColumn pre_group_by_column;
    if (select_column_state->resolved_expr
            ->Is<googlesql::ResolvedColumnRef>()) {
      // The expression already resolved to a column, so just use it.
      pre_group_by_column = select_column_state->resolved_expr
                                ->GetAs<googlesql::ResolvedColumnRef>()
                                ->column();
    } else {
      // The expression is not a simple column reference, it is a more
      // complicated expression that must be computed before aggregation
      // so that we can GROUP BY that computed column.
      GOOGLESQL_ASSIGN_OR_RETURN(int column_id, catalog_adapter_->AllocateColumnId());
      pre_group_by_column = googlesql::ResolvedColumn(
          column_id,
          catalog_adapter_->analyzer_options().id_string_pool()->Make(
              kPreGroupByPrefix),
          select_column_state->alias,
          select_column_state->resolved_expr->annotated_type());

      select_column_state->pre_group_by_expr =
          select_column_state->resolved_expr.get();
      transformer_info->select_list_columns_to_compute_before_aggregation()
          ->push_back(googlesql::MakeResolvedComputedColumn(
              pre_group_by_column,
              std::move(select_column_state->resolved_expr)));
      // This column reference will be used when resolving the GROUP BY
      // expressions.
      GOOGLESQL_ASSIGN_OR_RETURN(select_column_state->resolved_expr,
                       BuildGsqlResolvedColumnRef(pre_group_by_column));
    }
    select_column_state->resolved_pre_group_by_select_column =
        pre_group_by_column;
  }

  return absl::OkStatus();
}

absl::Status ForwardTransformer::FinalizeSelectListTransformState(
    absl::string_view query_alias, TransformerInfo* transformer_info,
    SelectListTransformState* select_list_transform_state) {
  // For each select column, finalize its ResolvedColumn and if applicable,
  // its ResolvedComputedColumn.
  for (const std::unique_ptr<SelectColumnTransformState>& select_column_state :
       select_list_transform_state->select_column_state_list()) {
    if (select_column_state->resolved_expr
            ->Is<googlesql::ResolvedColumnRef>() &&
        !select_column_state->resolved_expr
             ->GetAs<googlesql::ResolvedColumnRef>()
             ->is_correlated()) {
      // The expression was already resolved to a column, just use it.
      const googlesql::ResolvedColumn& select_column =
          select_column_state->resolved_expr
              ->GetAs<googlesql::ResolvedColumnRef>()
              ->column();
      select_column_state->resolved_select_column = select_column;
    } else {
      // This is a computed column. Allocate a new column id and create its
      // ResolvedColumn.
      GOOGLESQL_ASSIGN_OR_RETURN(int column_id, catalog_adapter_->AllocateColumnId());
      googlesql::ResolvedColumn select_column(
          column_id,
          catalog_adapter_->analyzer_options().id_string_pool()->Make(
              query_alias),
          select_column_state->alias,
          select_column_state->resolved_expr->annotated_type());
      select_column_state->resolved_select_column = select_column;

      // Create the ResolvedComputedColumn using the Expr that was previously
      // transformed.
      std::unique_ptr<const googlesql::ResolvedComputedColumn>
          resolved_computed_column = googlesql::MakeResolvedComputedColumn(
              select_column, std::move(select_column_state->resolved_expr));
      select_column_state->resolved_computed_column =
          resolved_computed_column.get();
      transformer_info->select_list_columns_to_compute()->push_back(
          std::move(resolved_computed_column));
    }
  }
  return absl::OkStatus();
}

absl::Status ForwardTransformer::BuildGsqlSelectListResolvedExprsSecondPass(
    const List* targetList, absl::string_view query_alias,
    const VarIndexScope* group_by_scope,
    std::vector<NamedColumn>* final_project_name_list,
    TransformerInfo* transformer_info) {
  for (const std::unique_ptr<SelectColumnTransformState>& select_column_state :
       transformer_info->select_list_transform_state()
           ->select_column_state_list()) {
    GOOGLESQL_RETURN_IF_ERROR(BuildGsqlSelectColumnSecondPass(query_alias, group_by_scope,
                                                    select_column_state.get(),
                                                    transformer_info));
    // Some sanity checks.
    GOOGLESQL_RET_CHECK(select_column_state->GetType() != nullptr);
    GOOGLESQL_RET_CHECK(select_column_state->resolved_select_column.IsInitialized());

    // In the GoogleSQL analyzer, final_project_name_list is updated in
    // ResolveSelectColumnSecondPass, which is the basis for
    // ForwardTransformer::BuildGsqlSelectColumnSecondPass. However,
    // BuildGsqlSelectColumnSecondPass is structured a little differently from
    // ResolveSelectColumnSecondPass, making it easier to update
    // final_project_name_list here rather than in
    // BuildGsqlSelectColumnSecondPass.
    final_project_name_list->push_back(
        {select_column_state->alias,
         select_column_state->resolved_select_column});
  }
  return absl::OkStatus();
}

absl::Status ForwardTransformer::BuildGsqlSelectColumnSecondPass(
    absl::string_view query_alias, const VarIndexScope* group_by_scope,
    SelectColumnTransformState* select_column_state,
    TransformerInfo* transformer_info) {
  if (select_column_state->resolved_select_column.IsInitialized()) {
    // The column is already initialized, continue.
    return absl::OkStatus();
  }

  ExprTransformerInfo expr_transformer_info(
      group_by_scope, group_by_scope,
      /*allows_aggregation_in=*/true,
      transformer_info->HasGroupByOrAggregation(), "SELECT list",
      transformer_info, select_column_state->target_entry->expr,
      select_column_state->alias);

  // Try to get the corresponding GROUP BY column if it exists.
  // We need to compare the transformed expr instead of relying on the PG
  // ressortgroupref because of queries like
  // "select key + 1 as col1, key + 1 as col2 from keyvalue group by col1"
  // PostgreSQL creates a separate TargetEntry for each SELECT column and
  // only assigns a ressortgroupref to the first column so that the first
  // column is linked to the GROUP BY clause but the second column is not.
  // GoogleSQL links both columns to the GROUP BY clause.
  if (select_column_state->resolved_expr != nullptr) {
    bool found_group_by_expression = false;
    for (const std::unique_ptr<const googlesql::ResolvedComputedColumn>&
             resolved_computed_column :
         transformer_info->group_by_columns_to_compute()) {
      // Compare the pre-GROUP BY expressions rather than the `$pre_groupby`
      // ColumnRefs produced when HAVING or ORDER BY is present. Spangres
      // intentionally diverges from GoogleSQL here because Spangres wants to
      // support duplicate SELECT expressions in GROUP BY queries with HAVING
      // or ORDER BY (e.g., "select key + 1 as col1, key + 1 as col2 from
      // keyvalue group by 1 order by 1"), whereas GoogleSQL will return an
      // error for these queries.
      GOOGLESQL_ASSIGN_OR_RETURN(bool is_same_expr,
                       googlesql::IsSameExpressionForGroupBy(
                           select_column_state->GetPreGroupByResolvedExpr(),
                           transformer_info->GetGroupByColumnPreGroupByExpr(
                               resolved_computed_column.get())));
      if (is_same_expr) {
        // We matched this SELECT list expression to a GROUP BY
        // expression.
        // Update the select_column_state to point at the GROUP BY
        // computed column.
        select_column_state->resolved_select_column =
            resolved_computed_column->column();
        found_group_by_expression = true;
        break;
      }
    }
    if (found_group_by_expression) {
      return absl::OkStatus();
    }
  }

  // Re-transform the expr for this SELECT column so that we use the original
  // expression rather than the pre-aggregation expression, which may have been
  // wrapped in a ColumnRef in
  // `BuildGsqlSelectColumnsToPrecomputeBeforeAggregation`
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<const googlesql::ResolvedExpr> resolved_expr,
      BuildGsqlResolvedExpr(*select_column_state->target_entry->expr,
                            &expr_transformer_info));

  if (resolved_expr->Is<googlesql::ResolvedColumnRef>() &&
      !resolved_expr->GetAs<googlesql::ResolvedColumnRef>()->is_correlated()) {
    // The expression was already resolved to a column, just use it.
    const googlesql::ResolvedColumn& select_column =
        select_column_state->resolved_expr
            ->GetAs<googlesql::ResolvedColumnRef>()
            ->column();
    select_column_state->resolved_select_column = select_column;
    return absl::OkStatus();
  }

  // This is a computed column. Allocate a new column id and create its
  // ResolvedColumn.
  GOOGLESQL_ASSIGN_OR_RETURN(int column_id, catalog_adapter_->AllocateColumnId());
  googlesql::ResolvedColumn select_column(
      column_id,
      catalog_adapter_->analyzer_options().id_string_pool()->Make(query_alias),
      select_column_state->alias, resolved_expr->annotated_type());
  select_column_state->resolved_select_column = select_column;

  // Create the ResolvedComputedColumn using the Expr that was previously
  // transformed.
  std::unique_ptr<const googlesql::ResolvedComputedColumn>
      resolved_computed_column = googlesql::MakeResolvedComputedColumn(
          select_column, std::move(resolved_expr));
  transformer_info->select_list_columns_to_compute()->push_back(
      std::move(resolved_computed_column));

  return absl::OkStatus();
}

absl::Status ForwardTransformer::BuildGsqlGroupByList(
    List* groupClause, const VarIndexScope* from_clause_scope,
    TransformerInfo* transformer_info) {
  // For each GROUP BY item, transform the expr and build the GROUP BY column
  // and computed column as needed.
  for (SortGroupClause* group_item :
       StructList<SortGroupClause*>(groupClause)) {
    // Get the TargetEntry associated with this sort item.
    GOOGLESQL_ASSIGN_OR_RETURN(ForwardTransformer::TargetEntryIndex target_entry_index,
                     GetPgSortGroupTargetEntry(group_item->tleSortGroupRef));
    const TargetEntry* entry = target_entry_index.target_entry;
    GOOGLESQL_ASSIGN_OR_RETURN(Oid group_column_pg_type,
                     CheckedPgExprType(PostgresCastToNode(entry->expr)));

    std::unique_ptr<const googlesql::ResolvedExpr> resolved_expr;
    const googlesql::ResolvedExpr* pre_group_by_expr = nullptr;
    googlesql::ResolvedColumn group_by_column;
    if (target_entry_index.select_index != 0) {
      // This is a GROUP BY column and a SELECT column. Get the current state
      // of the column.
      SelectColumnTransformState* select_column_state =
          transformer_info->GetSelectColumnState(
              target_entry_index.select_index);
      GOOGLESQL_RETURN_IF_ERROR(CheckTypeSupportsGrouping(
          group_column_pg_type, select_column_state->resolved_expr->type(),
          catalog_adapter_->analyzer_options().language()));

      // Build the ResolvedColumn for the GROUP BY column.
      GOOGLESQL_ASSIGN_OR_RETURN(
          group_by_column,
          BuildGsqlGroupBySelectColumn(select_column_state, transformer_info));

      pre_group_by_expr = select_column_state->pre_group_by_expr;
      // Take ownership of the old SELECT expr, which will be overridden by
      // the new GROUP BY expr and used to build the computed column.
      resolved_expr = std::move(select_column_state->resolved_expr);
      // We are grouping by a SELECT column so we must update the
      // SelectColumnTransformState to reflect it is being grouped by.
      GOOGLESQL_RETURN_IF_ERROR(UpdateGroupBySelectColumnTransformState(
          group_by_column, select_column_state));
    } else {
      // This is not a SELECT column.
      GOOGLESQL_RET_CHECK(entry->resjunk);

      // Transform the expression.
      GOOGLESQL_ASSIGN_OR_RETURN(resolved_expr,
                       BuildGsqlResolvedScalarExpr(
                           *entry->expr, from_clause_scope, "GROUP BY"));

      GOOGLESQL_RETURN_IF_ERROR(CheckTypeSupportsGrouping(
          group_column_pg_type, resolved_expr->type(),
          catalog_adapter_->analyzer_options().language()));

      // Build the GROUP BY column. When ORDER BY + GROUP BY are supported in
      // the same query, resolved_expr may be overwritten.
      // If the expr is a Var, override the VarIndex -> ResolvedColumn mapping
      // to point to the group_by_column.
      GOOGLESQL_ASSIGN_OR_RETURN(
          group_by_column,
          BuildGsqlGroupByColumn(entry, resolved_expr.get(), from_clause_scope,
                                 transformer_info));
    }

    if (IsA(entry->expr, Var)) {
      // Track the GROUP BY VarIndex -> ResolvedColumn mapping so that it can be
      // used in future GROUP BY scopes
      Var* var = PostgresCastNode(Var, entry->expr);
      transformer_info->AddGroupByVarIndexColumn(var, group_by_column);
    }

    if (resolved_expr == nullptr) {
      return absl::InternalError("Unexpected resolved_expr = nullptr");
    }

    transformer_info->AddGroupByComputedColumnIfNeeded(
        group_by_column, std::move(resolved_expr), pre_group_by_expr);
  }
  return absl::OkStatus();
}

absl::StatusOr<googlesql::ResolvedColumn>
ForwardTransformer::BuildGsqlGroupBySelectColumn(
    const SelectColumnTransformState* select_column_state,
    TransformerInfo* transformer_info) {
  // When there are redundant GROUP BY select columns, the GoogleSQL
  // analyzer de-duplicates them by looking for an equivalent computed column
  // and referencing it instead of creating a new column.
  // The Spangres forward transformer keeps all the duplicate columns separate.
  return BuildNewGsqlResolvedColumn(
      /*table_name=*/kGroupByPrefix,
      /*column_name=*/select_column_state->alias.ToStringView(),
      select_column_state->resolved_expr->type(),
      select_column_state->resolved_expr->type_annotation_map());
}

absl::Status ForwardTransformer::UpdateGroupBySelectColumnTransformState(
    const googlesql::ResolvedColumn& group_by_column,
    SelectColumnTransformState* select_column_state) {
  GOOGLESQL_ASSIGN_OR_RETURN(select_column_state->resolved_expr,
                   BuildGsqlResolvedColumnRef(group_by_column));
  select_column_state->is_group_by_column = true;
  // Update the SelectColumnTransformState to reflect the grouped by version
  // of the column.
  select_column_state->resolved_select_column = group_by_column;
  return absl::OkStatus();
}

absl::StatusOr<googlesql::ResolvedColumn>
ForwardTransformer::BuildGsqlGroupByColumn(
    const TargetEntry* entry, const googlesql::ResolvedExpr* resolved_expr,
    const VarIndexScope* from_clause_scope, TransformerInfo* transformer_info) {
  // GoogleSQL tries to look up a SELECT column here with the same expr as the
  // GROUP BY expr because GoogleSQL stores SELECT columns and GROUP BY
  // columns separately in its non-resolved AST. Since PostgreSQL stores the
  // SELECT and GROUP BY columns in the same TargetEntry, they have already
  // been matched and handled in BuildGsqlGroupBySelectColumn. The GROUP BY
  // columns here are not SELECT columns.

  // Assign a table name and column name that match GoogleSQL
  // behavior.
  std::string column_name;
  if (entry->resname != nullptr) {
    column_name = entry->resname;
  } else if (IsA(entry->expr, Var)) {
    // A Var TargetEntry means this a simple table column. GoogleSQL uses
    // the column name for the ResolvedComputedColumn built below. So we are
    // doing the same here. A ResolvedColumn should already be built for it,
    // retrieve the column and get its name.
    Var* var = PostgresCastNode(Var, entry->expr);
    GOOGLESQL_ASSIGN_OR_RETURN(const googlesql::ResolvedColumn old_column,
                     GetResolvedColumn(*from_clause_scope, var->varno,
                                       var->varattno, var->varlevelsup));
    column_name = old_column.name();
  } else {
    // This TargetEntry represents an expression. Generate a column name.
    int computed_column_index =
        transformer_info->group_by_columns_to_compute().size() + 1;
    column_name = absl::StrCat(kGroupByColumn, computed_column_index);
  }

  GOOGLESQL_ASSIGN_OR_RETURN(
      googlesql::ResolvedColumn group_by_column,
      BuildNewGsqlResolvedColumn(
          /*table_name=*/kGroupByPrefix, column_name,
           resolved_expr->type(), resolved_expr->type_annotation_map()));

  return group_by_column;
}

// Modeled after GoogleSQL's Resolver::ResolveHavingExpr.
absl::StatusOr<std::unique_ptr<const googlesql::ResolvedExpr>>
ForwardTransformer::BuildGsqlHavingClause(
    const Expr& having_expr, const VarIndexScope* having_and_order_by_scope,
    const VarIndexScope* select_list_and_from_scan_scope,
    TransformerInfo* transformer_info) {
  // GoogleSQL does a lot of validation here about the presence of GROUP BY or
  // aggregation clauses. The PostgreSQL analyzer should have already validated
  // the statement so we can just transform the expr.
  ExprTransformerInfo expr_transformer_info(
      having_and_order_by_scope, select_list_and_from_scan_scope,
      /*allows_aggregation_in=*/true,
      transformer_info->HasGroupByOrAggregation(), "HAVING clause",
      transformer_info);
  return BuildGsqlResolvedExpr(having_expr, &expr_transformer_info);
}

absl::Status ForwardTransformer::BuildGsqlOrderByList(
    const List* sortClause, const VarIndexScope* having_and_order_by_scope,
    const VarIndexScope* select_list_and_from_scan_scope, bool is_post_distinct,
    TransformerInfo* transformer_info) {
  ExprTransformerInfo expr_transformer_info(
      having_and_order_by_scope, select_list_and_from_scan_scope,
      /*allows_aggregation_in=*/!is_post_distinct,
      transformer_info->HasGroupByOrAggregation(), "ORDER BY clause",
      transformer_info);

  // Transform the expr, null order, and sort direction for each ORDER BY
  // item.
  std::vector<OrderByItemTransformInfo>* order_by_item_list =
      transformer_info->mutable_order_by_item_transform_info();
  for (SortGroupClause* sort_item : StructList<SortGroupClause*>(sortClause)) {
    GOOGLESQL_ASSIGN_OR_RETURN(OrderByItemTransformInfo order_by_item,
                     BuildGsqlOrderByItem(*sort_item, &expr_transformer_info));
    order_by_item_list->emplace_back(std::move(order_by_item));
  }

  // Finalize the sort order list -- each column reference will have a
  // ResolvedColumn and each computed column will have a
  // ResolvedComputedColumn. For now, only column references are supported.
  GOOGLESQL_RETURN_IF_ERROR(FinalizeOrderByTransformState(
      transformer_info->mutable_order_by_item_transform_info(),
      transformer_info->order_by_columns_to_compute()));
  return absl::OkStatus();
}

absl::StatusOr<OrderByItemTransformInfo>
ForwardTransformer::BuildGsqlOrderByItem(
    const SortGroupClause& sort_item,
    ExprTransformerInfo* expr_transformer_info) {
  // Get the TargetEntry associated with this sort item.
  GOOGLESQL_ASSIGN_OR_RETURN(ForwardTransformer::TargetEntryIndex target_entry_index,
                   GetPgSortGroupTargetEntry(sort_item.tleSortGroupRef));
  const TargetEntry* entry = target_entry_index.target_entry;

  if (nodeTag(entry->expr) == T_Const && entry->resjunk == true) {
    return absl::UnimplementedError(
        "Literals are not supported as ORDER BY items");
  }

  GOOGLESQL_ASSIGN_OR_RETURN(Oid sort_item_type,
                   CheckedPgExprType(PostgresCastToNode(entry->expr)));
  GOOGLESQL_ASSIGN_OR_RETURN(const googlesql::Type* sort_item_gsql_type,
                   BuildGsqlType(sort_item_type));
  GOOGLESQL_RETURN_IF_ERROR(CheckTypeSupportsOrdering(
      sort_item_type, sort_item_gsql_type,
      catalog_adapter_->analyzer_options().language()));

  // Transform the null order.
  googlesql::ResolvedOrderByItemEnums::NullOrderMode null_order =
      googlesql::ResolvedOrderByItemEnums::ORDER_UNSPECIFIED;
  if (sort_item.nulls_first) {
    null_order = googlesql::ResolvedOrderByItemEnums::NULLS_FIRST;
  } else {
    null_order = googlesql::ResolvedOrderByItemEnums::NULLS_LAST;
  }

  // Transform the sort direction, inspired by PostgreSQL get_rule_orderby()
  GOOGLESQL_ASSIGN_OR_RETURN(const TypeCacheEntry* type_entry,
                   CheckedPgLookupTypeCache(
                       sort_item_type, TYPECACHE_LT_OPR | TYPECACHE_GT_OPR));
  bool is_descending;
  if (sort_item.sortop == type_entry->lt_opr) {
    is_descending = false;
  } else if (sort_item.sortop == type_entry->gt_opr) {
    is_descending = true;
  } else {
    return absl::UnimplementedError(
        "Only < and > are supported operators for ORDER BY items.");
  }

  if (target_entry_index.select_index != 0) {
    // This is a SELECT column. Track the SELECT index since all SELECT exprs
    // have already been transformed and can be reused.
    GOOGLESQL_RET_CHECK(!entry->resjunk);
    return OrderByItemTransformInfo(target_entry_index.select_index,
                                    is_descending, null_order);
  } else {
    // This is not a SELECT column. Transform the expr.
    GOOGLESQL_RET_CHECK(entry->resjunk);
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::unique_ptr<googlesql::ResolvedExpr> resolved_expr,
        BuildGsqlResolvedExpr(*entry->expr, expr_transformer_info));

    return OrderByItemTransformInfo(std::move(resolved_expr), is_descending,
                                    null_order);
  }
}

absl::Status ForwardTransformer::FinalizeOrderByTransformState(
    std::vector<OrderByItemTransformInfo>* order_by_info,
    std::vector<std::unique_ptr<const googlesql::ResolvedComputedColumn>>*
        computed_columns) {
  for (int order_by_item_idx = 0; order_by_item_idx < order_by_info->size();
       ++order_by_item_idx) {
    OrderByItemTransformInfo& item_info = (*order_by_info)[order_by_item_idx];

    if (item_info.select_list_index > 0) {
      // This is a SELECT column that has already been fully transformed.
      continue;
    }

    if (item_info.order_expression->Is<googlesql::ResolvedColumnRef>() &&
        !item_info.order_expression->GetAs<googlesql::ResolvedColumnRef>()
             ->is_correlated()) {
      // The expression was already resolved to a column, just use it.
      // Based on the GoogleSQL analyzer, all columns will be wrapped in a
      // ResolvedColumnRef when the OrderByScan is created. Non-computed
      // columns are extracted from their ResolvedColumnRef here so that they
      // aren't double wrapped later on.
      item_info.order_column =
          item_info.order_expression->GetAs<googlesql::ResolvedColumnRef>()
              ->column();
    } else {
      // This is a computed column.
      // Assign a table name and column name that match GoogleSQL behavior.
      std::string order_by_column_name =
          absl::StrCat(kOrderByColumn, order_by_item_idx + 1);
      GOOGLESQL_ASSIGN_OR_RETURN(item_info.order_column,
                       BuildNewGsqlResolvedColumn(
                           /*table_name=*/kOrderByPrefix, order_by_column_name,
                           item_info.order_expression->type(),
                           item_info.order_expression->type_annotation_map()));
      computed_columns->emplace_back(googlesql::MakeResolvedComputedColumn(
          item_info.order_column, std::move(item_info.order_expression)));
    }
  }
  return absl::OkStatus();
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
ForwardTransformer::BuildGsqlRemainingScansForSelect(
    const List* sort_clause, const Node* limit_clause,
    const Node* offset_clause, const VarIndexScope* having_and_order_by_scope,
    std::unique_ptr<const googlesql::ResolvedExpr> resolved_having_expr,
    std::unique_ptr<googlesql::ResolvedScan> current_scan,
    TransformerInfo* transformer_info,
    std::vector<NamedColumn>* output_name_list) {
  if (!transformer_info->select_list_columns_to_compute_before_aggregation()
           ->empty()) {
    current_scan = AddGsqlProjectScanForComputedColumns(
        std::move(current_scan),
        transformer_info
            ->release_select_list_columns_to_compute_before_aggregation());
  }

  if (transformer_info->HasGroupByOrAggregation()) {
    // Create an AggregateScan.
    GOOGLESQL_ASSIGN_OR_RETURN(current_scan,
                     BuildGsqlResolvedAggregateScan(std::move(current_scan),
                                                    transformer_info));
  }

  if (resolved_having_expr != nullptr) {
    // GoogleSQL allows the HAVING clause to reference SELECT aliases, and
    // pre-computes the aliases here. PostgreSQL does not allow the HAVING
    // clause to reference SELECT aliases so we can skip that step and just
    // build the ResolvedFilterScan.
    const auto& tmp_column_list = current_scan->column_list();
    current_scan = googlesql::MakeResolvedFilterScan(
        tmp_column_list, std::move(current_scan),
        std::move(resolved_having_expr));
  }

  if (transformer_info->has_select_distinct()) {
    // If there are (aliased or non-aliased) select list columns to compute
    // then add a projection first.
    if (!transformer_info->select_list_columns_to_compute()->empty()) {
      current_scan = AddGsqlProjectScanForComputedColumns(
          std::move(current_scan),
          transformer_info->release_select_list_columns_to_compute());
    }

    // Note: The DISTINCT processing is very similar to the GROUP BY
    // processing.  The output of GROUP BY is used for transforming subsequent
    // clauses and expressions (e.g., the SELECT list), and the output of
    // DISTINCT is used for transforming the subsequent ORDER BY expressions.
    GOOGLESQL_ASSIGN_OR_RETURN(current_scan, BuildGsqlResolvedSelectDistinct(
                                       std::move(current_scan),
                                       transformer_info, output_name_list));
  }

  if (transformer_info->has_order_by()) {
    if (transformer_info->has_select_distinct()) {
      // Check expected state.  If DISTINCT is present, then we already
      // computed any necessary SELECT list columns before processing the
      // DISTINCT.
      GOOGLESQL_RET_CHECK(transformer_info->select_list_columns_to_compute()->empty());

      // If DISTINCT is present, then the ORDER BY expressions have *not*
      // been resolved yet.  Resolve the ORDER BY expressions to reference
      // the post-DISTINCT versions of columns.  Note that the DISTINCT
      // processing already updated <transformer_info> with the
      // mapping from pre-DISTINCT to post-DISTINCT versions of columns
      // and expressions, so we simply need to resolve the ORDER BY
      // expressions with the updated <transformer_info> and
      // post-distinct VarIndexScope.  Resolution of ORDER BY expressions
      // against the output of DISTINCT has the same characteristics
      // as post-GROUP BY expression resolution.  ORDER BY expressions
      // resolve successfully to columns and path expressions that were
      // output from DISTINCT.  As such, any column reference that is
      // not in the SELECT list is an error.

      // Create a new VarIndexScope for what comes out of the DISTINCT
      // AggregateScan.  It is derived from the <having_and_order_by_scope>,
      // and allows column references to resolve to the post-DISTINCT versions
      // of the columns.
      std::unique_ptr<const VarIndexScope> distinct_scope;
      distinct_scope = having_and_order_by_scope->CreatePostGroupByScope(
          transformer_info->group_by_map());

      // The second 'distinct_scope' VarIndexScope argument is only
      // used for resolving the arguments to aggregate functions, but when
      // DISTINCT is present then aggregate functions are not allowed in
      // ORDER BY so we will always get an error regardless of whether or
      // not the name is visible post-DISTINCT.
      GOOGLESQL_RETURN_IF_ERROR(BuildGsqlOrderByList(
          sort_clause, distinct_scope.get(), distinct_scope.get(),
          /*is_post_distinct=*/true, transformer_info));
    } else {
      // DISTINCT is *not* present so we have already transformed the ORDER BY
      // expressions in BuildGsqlResolvedScanForSelect() and do not transform
      // them here.
      // Also, the ORDER BY might have computed columns to compute so
      // add a wrapper ProjectScan to compute them if necessary.
      if (!transformer_info->select_list_columns_to_compute()->empty()) {
        current_scan = AddGsqlProjectScanForComputedColumns(
            std::move(current_scan),
            transformer_info->release_select_list_columns_to_compute());
      }
    }

    // If there are computed SELECT columns, add a ProjectScan for them.
    if (!transformer_info->select_list_columns_to_compute()->empty()) {
      current_scan = AddGsqlProjectScanForComputedColumns(
          std::move(current_scan),
          transformer_info->release_select_list_columns_to_compute());
    }

    // If there are computed ORDER BY columns, add a ProjectScan for them.
    if (!transformer_info->order_by_columns_to_compute()->empty()) {
      current_scan = AddGsqlProjectScanForComputedColumns(
          std::move(current_scan),
          transformer_info->release_order_by_columns_to_compute());
    }

    GOOGLESQL_ASSIGN_OR_RETURN(current_scan,
                     BuildGsqlResolvedOrderByScan(
                         transformer_info->select_list_transform_state()
                             ->resolved_column_list(),
                         std::move(current_scan), transformer_info));
  }

  if (!transformer_info->has_order_by()) {
    // GoogleSQL always adds the ProjectScan if there is no ORDER BY
    // clause and no DISTINCT clause.
    // Spangres adds the ProjectScan if there is no ORDER BY clause. This means
    // that queries with a DISTINCT clause but no ORDER BY clause will look
    // different in Spangres than GoogleSQL, which is ok. An extra ProjectScan
    // in Spangres does not affect the semantics of the query and it helps
    // simplify the reverse transformer logic.
    current_scan = googlesql::MakeResolvedProjectScan(
        transformer_info->select_list_transform_state()->resolved_column_list(),
        transformer_info->release_select_list_columns_to_compute(),
        std::move(current_scan));
  }

  if (limit_clause != nullptr || offset_clause != nullptr) {
    // If a LIMIT or OFFSET value is provided, create a LimitOffsetScan.
    GOOGLESQL_ASSIGN_OR_RETURN(current_scan,
                     BuildGsqlResolvedLimitOffsetScan(
                         limit_clause, offset_clause, std::move(current_scan)));
  }
  return current_scan;
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedAggregateScan>>
ForwardTransformer::BuildGsqlResolvedAggregateScan(
    std::unique_ptr<googlesql::ResolvedScan> current_scan,
    TransformerInfo* transformer_info) {
  googlesql::ResolvedColumnList column_list;
  for (const std::unique_ptr<const googlesql::ResolvedComputedColumn>&
           group_by_column : transformer_info->group_by_columns_to_compute()) {
    column_list.push_back(group_by_column->column());
  }
  for (const std::unique_ptr<const googlesql::ResolvedComputedColumn>&
           aggregate_column :
       transformer_info->aggregate_columns_to_compute()) {
    column_list.push_back(aggregate_column->column());
  }

  // Aggregate features that are not supported yet, but required to construct
  // a ResolvedAggregateScan.
  std::vector<std::unique_ptr<const googlesql::ResolvedGroupingSet>>
      grouping_set_list;
  std::vector<std::unique_ptr<const googlesql::ResolvedColumnRef>>
      rollup_column_list;

  return googlesql::MakeResolvedAggregateScan(
      column_list, std::move(current_scan),
      transformer_info->release_group_by_columns_to_compute(),
      transformer_info->release_aggregate_columns_to_compute(),
      std::move(grouping_set_list), std::move(rollup_column_list));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedAggregateScan>>
ForwardTransformer::BuildGsqlResolvedSelectDistinct(
    std::unique_ptr<googlesql::ResolvedScan> current_scan,
    TransformerInfo* transformer_info,
    std::vector<NamedColumn>* output_name_list) {
  // For DISTINCT processing, we will build and maintain a mapping from
  // SELECT list expressions to post-DISTINCT versions of columns.  This
  // mapping will be used when transforming ORDER BY expression after the
  // DISTINCT.

  // DISTINCT processing will re-use the GROUP BY information, so clear out
  // any old GROUP BY information that may exist.  But first, we must
  // preserve the mapping from SELECT list expressions to post-GROUP BY
  // columns so that we can update it during DISTINCT processing to capture the
  // mapping from SELECT list expressions to post-DISTINCT columns instead.
  transformer_info->ClearGroupByInfo();

  std::vector<std::unique_ptr<SelectColumnTransformState>>&
      select_column_state_list = transformer_info->select_list_transform_state()
                                     ->select_column_state_list();

  std::vector<NamedColumn> name_list;

  for (int column_pos = 0; column_pos < select_column_state_list.size();
       ++column_pos) {
    const std::unique_ptr<SelectColumnTransformState>& select_column_state =
        select_column_state_list.at(column_pos);
    const googlesql::ResolvedColumn& column =
        select_column_state->resolved_select_column;

    if (!select_column_state->GetType()->SupportsGrouping(
            catalog_adapter_->analyzer_options().language())) {
      GOOGLESQL_ASSIGN_OR_RETURN(Oid column_pg_type_oid,
                       CheckedPgExprType(PostgresCastToNode(
                           select_column_state->target_entry->expr)));
      GOOGLESQL_ASSIGN_OR_RETURN(const char* pg_type_name,
                       PgBootstrapCatalog::Default()->GetFormattedTypeName(
                           column_pg_type_oid));
      return absl::UnimplementedError(absl::StrFormat(
          "Column %s of type %s cannot be used in SELECT DISTINCT",
          column.name(), pg_type_name));
    }

    const googlesql::ResolvedExpr* resolved_expr =
        select_column_state->resolved_expr.get();
    if (resolved_expr == nullptr) {
      GOOGLESQL_RET_CHECK_NE(select_column_state->resolved_computed_column, nullptr);
      resolved_expr = select_column_state->resolved_computed_column->expr();
    }
    GOOGLESQL_RET_CHECK_NE(resolved_expr, nullptr);

    // When a query has duplicate columns in the DISTINCT clause, the GoogleSQL
    // analyzer de-duplicates them in the ResolvedAggregateScan by referencing
    // the first occurrence instead of creating a new column each time.
    // The Spangres forward transformer keeps all the duplicate columns separate
    // and always creates a new DISTINCT column.
    GOOGLESQL_ASSIGN_OR_RETURN(int column_id, catalog_adapter_->AllocateColumnId());
    googlesql::ResolvedColumn distinct_column = googlesql::ResolvedColumn(
        column_id,
        catalog_adapter_->analyzer_options().id_string_pool()->Make(
            kDistinctId),
        column.name_id(), column.annotated_type());
    GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<const googlesql::ResolvedExpr> column_ref,
                     BuildGsqlResolvedColumnRef(column));
    // Add a computed column for the new post-DISTINCT column.
    transformer_info->AddGroupByComputedColumnIfNeeded(distinct_column,
                                                       std::move(column_ref));

    if (output_name_list != nullptr) {
      name_list.push_back(
          {output_name_list->at(column_pos).name, distinct_column});
    }

    // Update the SelectListColumnState with the new post-DISTINCT
    // ResolvedColumn information.
    select_column_state->resolved_select_column = distinct_column;

    if (IsA(select_column_state->target_entry->expr, Var)) {
      // Store the mapping of pre-DISTINCT to post-DISTINCT column.
      Var* var = PostgresCastNode(Var, select_column_state->target_entry->expr);
      transformer_info->AddGroupByVarIndexColumn(var, distinct_column);
    }
  }

  if (output_name_list != nullptr) {
    *output_name_list = name_list;
  }

  // Set the query transformer context so subsequent ORDER BY expression
  // transformation will know it is in the context of post-DISTINCT processing.
  transformer_info->set_is_post_distinct(true);
  // TODO: Check all places where is_post_distinct  is called in
  // googlesql to ensure it makes sense for spangres.

  return BuildGsqlResolvedAggregateScan(std::move(current_scan),
                                        transformer_info);
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedOrderByScan>>
ForwardTransformer::BuildGsqlResolvedOrderByScan(
    googlesql::ResolvedColumnList output_column_list,
    std::unique_ptr<googlesql::ResolvedScan> current_scan,
    TransformerInfo* transformer_info) {
  // For each ORDER BY item, wrap it in a ColumnRef and build a
  // ResolvedOrderByItem.
  std::vector<std::unique_ptr<const googlesql::ResolvedOrderByItem>>
      order_by_item_list;
  for (const OrderByItemTransformInfo& order_by_item :
       transformer_info->order_by_item_transform_info()) {
    googlesql::ResolvedColumn order_by_column;
    if (order_by_item.select_list_index == 0) {
      // This is not a SELECT list column. Use the computed ORDER BY column.
      order_by_column = order_by_item.order_column;
    } else {
      // This is a SELECT list column. Switch the index back to 0-based and
      // look up the column.
      order_by_column = output_column_list[order_by_item.select_list_index - 1];
    }

    GOOGLESQL_ASSIGN_OR_RETURN(
        std::unique_ptr<const googlesql::ResolvedColumnRef> resolved_column_ref,
        BuildGsqlResolvedColumnRef(order_by_column));
    order_by_item_list.push_back(googlesql::MakeResolvedOrderByItem(
        std::move(resolved_column_ref), /*collation_name=*/nullptr,
        order_by_item.is_descending, order_by_item.null_order));
  }

  // Build the ResolvedOrderByScan.
  std::unique_ptr<googlesql::ResolvedOrderByScan> order_by_scan =
      googlesql::MakeResolvedOrderByScan(output_column_list,
                                         std::move(current_scan),
                                         std::move(order_by_item_list));
  order_by_scan->set_is_ordered(true);
  return RewriteResolvedOrderByScanIfNeeded(std::move(order_by_scan));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedOrderByScan>>
ForwardTransformer::BuildGsqlResolvedOrderByScanAfterSetOperation(
    List* sortClause, const VarIndexScope* scope,
    std::unique_ptr<googlesql::ResolvedScan> current_scan) {
  static const char clause_name[] = "ORDER BY clause after set operation";
  auto transformer_info = std::make_unique<TransformerInfo>();
  auto expr_transformer_info = ExprTransformerInfo(
      /*var_index_scope_in=*/scope,
      /*aggregate_var_index_scope_in=*/scope,
      /*allows_aggregation_in=*/false,
      /*use_post_grouping_columns_in=*/false, clause_name,
      transformer_info.get());

  std::vector<OrderByItemTransformInfo>* order_by_item_list =
      transformer_info->mutable_order_by_item_transform_info();
  for (SortGroupClause* sort_item : StructList<SortGroupClause*>(sortClause)) {
    GOOGLESQL_ASSIGN_OR_RETURN(OrderByItemTransformInfo order_by_item,
                     BuildGsqlOrderByItem(*sort_item, &expr_transformer_info));
    order_by_item_list->emplace_back(std::move(order_by_item));
  }

  GOOGLESQL_RETURN_IF_ERROR(FinalizeOrderByTransformState(
      transformer_info->mutable_order_by_item_transform_info(),
      transformer_info->order_by_columns_to_compute()));

  // The output columns of the ORDER BY are the same as the output of the
  // original input.
  const auto column_list = current_scan->column_list();

  // In googlesql a project scan for computed columns would be added here. In
  // the transformer we skip this because it is not allowed in postgresql
  // and should be caught by the analyzer.

  GOOGLESQL_RET_CHECK(
      transformer_info->select_list_columns_to_compute_before_aggregation()
          ->empty());

  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::ResolvedOrderByScan> order_by_scan,
      BuildGsqlResolvedOrderByScan(column_list, std::move(current_scan),
                                   transformer_info.get()));
  return order_by_scan;
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedOrderByScan>>
ForwardTransformer::RewriteResolvedOrderByScanIfNeeded(
    std::unique_ptr<googlesql::ResolvedOrderByScan> order_by_scan) {
  if (!IsTransformationRequiredForOrderByScan(*order_by_scan)) {
    return order_by_scan;
  }

  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::ResolvedOrderByScan> transformed_order_by_scan,
      BuildGsqlResolvedOrderByScanWithTransformations(
          order_by_scan->column_list(), order_by_scan->release_input_scan(),
          order_by_scan->release_order_by_item_list()));

  transformed_order_by_scan->set_is_ordered(true);
  return transformed_order_by_scan;
}

bool ForwardTransformer::IsTransformationRequiredForComparison(
    const googlesql::ResolvedExpr& gsql_expr) const {
  // If the query hint use_googlesql_double_comparison is set to true, we do not
  // want to transform float8/float4 expressions.
  if (use_googlesql_double_comparison_ &&
      (gsql_expr.type()->IsDouble() || gsql_expr.type()->IsFloat())) {
    return false;
  }
  return catalog_adapter_->GetEngineSystemCatalog()
      ->IsTransformationRequiredForComparison(gsql_expr);
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
ForwardTransformer::GetResolvedExprForComparison(
    std::unique_ptr<googlesql::ResolvedExpr> gsql_expr,
    bool cast_float_to_double) {
  if (use_googlesql_double_comparison_ && gsql_expr != nullptr &&
      (gsql_expr->type()->IsDouble() || gsql_expr->type()->IsFloat())) {
    if (cast_float_to_double && gsql_expr->type()->IsFloat()) {
      return googlesql::MakeResolvedCast(googlesql::types::DoubleType(),
                                         std::move(gsql_expr),
                                         /*return_null_on_error=*/false);
    }
    return gsql_expr;
  }
  return catalog_adapter_->GetEngineSystemCatalog()
      ->GetResolvedExprForComparison(
          std::move(gsql_expr),
          catalog_adapter_->analyzer_options().language());
}

// This function indicates if there is an override registered in the engine
// system catalog for the given function id.
//
// Originally we overrode float8s / float4s using int8_t comparison
// as we wrap the floating-point values with pg.map_double_to_int /
// pg.map_float_to_int functions. This was the same for cross-type comparisons
// (float8 vs float4 and vice-versa).
//
// Now, if the query hint use_googlesql_double_comparison is set to true, we
// would like for the caller to NOT use int8_t comparison, but use the native
// float8 / float4 comparisons. Because of this, we return std::nullopt
// when the same types are compared as they map neatly to comparison functions
// in the function registry. When we do cross type comparison we need to lift
// them to the same type (float8) so that we match against functions in the
// registry.
std::optional<Oid> ForwardTransformer::GetMappedOidForComparisonFuncid(
    Oid funcid) const {
  if (use_googlesql_double_comparison_) {
    switch (funcid) {
      // No remapping is done.
      case F_FLOAT8LT:
      case F_FLOAT8GT:
      case F_FLOAT8EQ:
      case F_FLOAT8LE:
      case F_FLOAT8GE:
      case F_FLOAT8NE:
      case F_FLOAT4LT:
      case F_FLOAT4GT:
      case F_FLOAT4EQ:
      case F_FLOAT4LE:
      case F_FLOAT4GE:
      case F_FLOAT4NE:
        return std::nullopt;
      // Lift comparisons to same type (float8).
      case F_FLOAT48LT:
      case F_FLOAT84LT:
        return F_FLOAT8LT;
      case F_FLOAT48GT:
      case F_FLOAT84GT:
        return F_FLOAT8GT;
      case F_FLOAT48EQ:
      case F_FLOAT84EQ:
        return F_FLOAT8EQ;
      case F_FLOAT48LE:
      case F_FLOAT84LE:
        return F_FLOAT8LE;
      case F_FLOAT48GE:
      case F_FLOAT84GE:
        return F_FLOAT8GE;
      case F_FLOAT48NE:
      case F_FLOAT84NE:
        return F_FLOAT8NE;
      default:
        // Consult the engine system catalog for Oid remappings.
        break;
    }
  }
  return catalog_adapter_->GetEngineSystemCatalog()
      ->GetMappedOidForComparisonFuncid(funcid);
}

bool ForwardTransformer::IsTransformationRequiredForOrderByScan(
    const googlesql::ResolvedOrderByScan& order_by_scan) {
  for (const std::unique_ptr<const googlesql::ResolvedOrderByItem>&
           order_by_item : order_by_scan.order_by_item_list()) {
    const googlesql::ResolvedColumnRef& column_ref =
        *(order_by_item->column_ref());
    if (IsTransformationRequiredForComparison(column_ref)) {
      return true;
    }
  }
  return false;
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedOrderByScan>>
ForwardTransformer::BuildGsqlResolvedOrderByScanWithTransformations(
    const std::vector<googlesql::ResolvedColumn>& column_list,
    std::unique_ptr<const googlesql::ResolvedScan> input_scan,
    std::vector<std::unique_ptr<const googlesql::ResolvedOrderByItem>>
        order_by_items) {
  std::vector<std::unique_ptr<const googlesql::ResolvedOrderByItem>>
      transformed_order_by_items;

  // Columns wrapping transformation over ORDER BY columns.
  std::vector<std::unique_ptr<const googlesql::ResolvedComputedColumn>>
      computed_columns;

  transformed_order_by_items.reserve(order_by_items.size());
  computed_columns.reserve(order_by_items.size());

  for (int idx = 0; idx < order_by_items.size(); ++idx) {
    std::unique_ptr<const googlesql::ResolvedOrderByItem> order_by_item =
        std::move(order_by_items[idx]);
    std::unique_ptr<const googlesql::ResolvedOrderByItem>
        transformed_order_by_item;
    if (IsTransformationRequiredForComparison(*order_by_item->column_ref())) {
      // Column requires transformation, get computed column and build
      // a column reference using it. Also add computed column to list of
      // computed columns.
      const googlesql::ResolvedColumn& order_by_column =
          order_by_item->column_ref()->column();

      GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<const googlesql::ResolvedComputedColumn>
                           computed_column,
                       BuildGsqlResolvedComputedColumnForOrderByClause(
                           order_by_column, idx + 1));

      GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<const googlesql::ResolvedColumnRef>
                           transformed_order_by_column_ref,
                       BuildGsqlResolvedColumnRef(computed_column->column()));

      computed_columns.push_back(std::move(computed_column));

      transformed_order_by_item = googlesql::MakeResolvedOrderByItem(
          std::move(transformed_order_by_column_ref),
          /*collation_name=*/nullptr, order_by_item->is_descending(),
          order_by_item->null_order());
    } else {
      // No transformation required.
      transformed_order_by_item = std::move(order_by_item);
    }

    transformed_order_by_items.push_back(std::move(transformed_order_by_item));
  }

  GOOGLESQL_RET_CHECK(!computed_columns.empty());

  // Build a project scan from computed columns.
  std::unique_ptr<const googlesql::ResolvedScan> project_scan =
      AddGsqlProjectScanForComputedColumns(std::move(input_scan),
                                           std::move(computed_columns));

  return googlesql::MakeResolvedOrderByScan(
      column_list, std::move(project_scan),
      std::move(transformed_order_by_items));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedComputedColumn>>
ForwardTransformer::BuildGsqlResolvedComputedColumnForOrderByClause(
    const googlesql::ResolvedColumn& order_by_column, int column_index) {
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::ResolvedColumnRef> resolved_column_ref,
      BuildGsqlResolvedColumnRef(order_by_column));

  // ORDER BY sorts a single expression rather than comparing two operands, so
  // cross-type float4/float8 coercion never applies.
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::ResolvedExpr> expr,
      GetResolvedExprForComparison(std::move(resolved_column_ref),
                                   /*cast_float_to_double=*/false));

  // Assign a table name and column name that match GoogleSQL behavior.
  std::string order_by_column_name = absl::StrCat(kOrderByColumn, column_index);
  GOOGLESQL_ASSIGN_OR_RETURN(
      googlesql::ResolvedColumn computed_column,
      BuildNewGsqlResolvedColumn(
          /*table_name=*/kOrderByPrefix, order_by_column_name,
          expr->type(), expr->type_annotation_map()));
  return googlesql::MakeResolvedComputedColumn(computed_column,
                                               std::move(expr));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
ForwardTransformer::BuildGsqlResolvedSetOperationScan(
    const Query& query, const VarIndexScope* scope, bool is_top_level_query,
    std::vector<NamedColumn>* output_name_list, VarIndexScope* output_scope) {
  // Returns an unimplemented error if a query feature is not yet supported.
  // Query features that are partially supported are handled seperately.
  GOOGLESQL_RETURN_IF_ERROR(CheckForUnsupportedFeatures(query, is_top_level_query));

  GOOGLESQL_RET_CHECK(query.setOperations != nullptr);

  // Build a new map for this level of Query.
  auto temporary_index_to_targetentry_map =
      TemporaryVectorElement(ressortgroupref_to_target_entry_maps_);

  GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedScan> scan,
                   BuildGsqlResolvedSetOperationScan(
                       *PostgresCastNode(SetOperationStmt, query.setOperations),
                       *query.rtable, scope, output_scope));
  if (output_name_list != nullptr) {
    // Build the name list. The names and columns come from the first input to
    // the set operation scan.
    output_name_list->reserve(scan->column_list_size());
    for (const googlesql::ResolvedColumn& column : scan->column_list()) {
      output_name_list->push_back({column.name_id(), column});
    }
  }
  return scan;
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedScan>>
ForwardTransformer::BuildGsqlResolvedSetOperationScan(
    const SetOperationStmt& set_operation, const List& rtable,
    const VarIndexScope* scope, VarIndexScope* output_scope) {
  ++set_operation_recursion_tree_depth_;

  // We only want to keep track of the set operation tree depth.
  // `set_operation_recursion_tree_depth_` will be decremented when
  // `decrement_set_operation_count` goes out of scope.
  auto decrement_set_operation_count = absl::MakeCleanup(
      [this]() { --this->set_operation_recursion_tree_depth_; });

  if (set_operation_recursion_tree_depth_ >
      absl::GetFlag(FLAGS_spangres_set_operation_recursion_limit)) {
    return absl::InvalidArgumentError(absl::StrCat(
        "SQL set operation recursion limit exceeded: ",
        absl::GetFlag(FLAGS_spangres_set_operation_recursion_limit)));
  }

  // Transform the operation type.
  GOOGLESQL_ASSIGN_OR_RETURN(
      googlesql::ResolvedSetOperationScan::SetOperationType op_type,
      BuildGsqlSetOperationType(set_operation.op, set_operation.all));
  googlesql::IdString query_alias =
      catalog_adapter_->analyzer_options().id_string_pool()->Make(
          BuildGsqlSetOperationString(op_type));

  // Transform the inputs.
  // If a query has multiple set operations, PostgreSQL nests them such that
  // each set operation only has two inputs. In GoogleSQL, if consecutive set
  // operations have the same operation type, they are combined in a single
  // set operation scan with unlimited inputs. Here, the Spangres transformer
  // maintains the PostgreSQL nested structure with two inputs instead of
  // expanding and combining nested set operations like GoogleSQL.
  GOOGLESQL_ASSIGN_OR_RETURN(ForwardTransformer::SetOperationInput left_input,
                   BuildGsqlSetOperationInput(*set_operation.larg, rtable,
                                              query_alias.ToStringView(), scope,
                                              /*query_index=*/1, output_scope));
  GOOGLESQL_ASSIGN_OR_RETURN(ForwardTransformer::SetOperationInput right_input,
                   BuildGsqlSetOperationInput(*set_operation.rarg, rtable,
                                              query_alias.ToStringView(), scope,
                                              /*query_index=*/2, output_scope));

  // Verify that the output column types are identical between the left and
  // right input. GoogleSQL requires identical column types in the resolved AST
  // and the GoogleSQL analyzer will attempt to cast the inputs to a common
  // type. PostgreSQL allows different types in the query tree.
  // For now, return an Unimplemented error if the types differ, instead of
  // attempting to perform casting in the Transformer.
  GOOGLESQL_RET_CHECK_EQ(left_input.node->output_column_list_size(),
               right_input.node->output_column_list_size());
  for (int i = 0; i < left_input.node->output_column_list_size(); ++i) {
    if (left_input.node->output_column_list(i).type() !=
        right_input.node->output_column_list(i).type()) {
      return absl::UnimplementedError(
          "Set operations with mismatched input types are not supported");
    }
  }

  // Build the column list.
  // The column list always has newly allocated columns ids, and the names are
  // based on the output column names of the larg.
  // Note that the left_input `output_column_names` accounts for aliases but
  // the left_input node's `output_column_list` does not. The final column list
  // combines the column types from the left_input `node` and the column names
  // from the left_input `output_column_names`.
  GOOGLESQL_RET_CHECK_EQ(left_input.node->output_column_list_size(),
               left_input.output_column_names.size());
  std::vector<googlesql::ResolvedColumn> final_column_list;
  for (int i = 0; i < left_input.node->output_column_list_size(); ++i) {
    GOOGLESQL_ASSIGN_OR_RETURN(int column_id, catalog_adapter_->AllocateColumnId());
    googlesql::IdString column_name =
        catalog_adapter_->analyzer_options().id_string_pool()->Make(
            left_input.output_column_names[i]);
    const googlesql::Type* column_type =
        left_input.node->output_column_list(i).type();
    googlesql::ResolvedColumn output_column(column_id, query_alias, column_name,
                                            column_type);
    RecordColumnAccess(output_column);
    final_column_list.push_back(output_column);
  }

  // Extract the ResolvedSetOperationItem from the SetOperationInput.
  std::vector<std::unique_ptr<googlesql::ResolvedSetOperationItem>>
      resolved_inputs;
  resolved_inputs.push_back(std::move(left_input.node));
  resolved_inputs.push_back(std::move(right_input.node));
  return googlesql::MakeResolvedSetOperationScan(final_column_list, op_type,
                                                 std::move(resolved_inputs));
}

absl::StatusOr<googlesql::ResolvedSetOperationScan::SetOperationType>
ForwardTransformer::BuildGsqlSetOperationType(SetOperation set_op, bool all) {
  switch (set_op) {
    case SETOP_UNION:
      return all ? googlesql::ResolvedSetOperationScan::UNION_ALL
                 : googlesql::ResolvedSetOperationScan::UNION_DISTINCT;
    case SETOP_INTERSECT:
      return all ? googlesql::ResolvedSetOperationScan::INTERSECT_ALL
                 : googlesql::ResolvedSetOperationScan::INTERSECT_DISTINCT;
    case SETOP_EXCEPT:
      return all ? googlesql::ResolvedSetOperationScan::EXCEPT_ALL
                 : googlesql::ResolvedSetOperationScan::EXCEPT_DISTINCT;
    case SETOP_NONE:
      return absl::InvalidArgumentError(
          "Set operation must have a valid operation type");
  }
}

std::string ForwardTransformer::BuildGsqlSetOperationString(
    googlesql::ResolvedSetOperationScan::SetOperationType set_op) const {
  switch (set_op) {
    case googlesql::ResolvedSetOperationScan::UNION_ALL:
      return "$union_all";
    case googlesql::ResolvedSetOperationScan::UNION_DISTINCT:
      return "$union_distinct";
    case googlesql::ResolvedSetOperationScan::INTERSECT_ALL:
      return "$intersect_all";
    case googlesql::ResolvedSetOperationScan::INTERSECT_DISTINCT:
      return "$intersect_distinct";
    case googlesql::ResolvedSetOperationScan::EXCEPT_ALL:
      return "$except_all";
    case googlesql::ResolvedSetOperationScan::EXCEPT_DISTINCT:
      return "$except_distinct";
  }
}

absl::StatusOr<ForwardTransformer::SetOperationInput>
ForwardTransformer::BuildGsqlSetOperationInput(
    const Node& input, const List& rtable, absl::string_view op_type_str,
    const VarIndexScope* scope, int query_index, VarIndexScope* output_scope) {
  GOOGLESQL_RET_CHECK(IsA(&input, RangeTblRef) || IsA(&input, SetOperationStmt));

  ForwardTransformer::SetOperationInput result;
  std::unique_ptr<const googlesql::ResolvedScan> resolved_scan;
  std::vector<googlesql::ResolvedColumn> columns;
  if (IsA(&input, SetOperationStmt)) {
    // This is a nested set operation.
    GOOGLESQL_ASSIGN_OR_RETURN(resolved_scan,
                     BuildGsqlResolvedSetOperationScan(
                         *PostgresConstCastNode(SetOperationStmt, &input),
                         rtable, scope, output_scope));
    // Nested set operations don't have aliases, so just use the column names
    // from the input scan.
    for (const googlesql::ResolvedColumn column :
         resolved_scan->column_list()) {
      result.output_column_names.push_back(column.name());
    }
    columns = resolved_scan->column_list();
  } else {
    Index rtindex = PostgresConstCastNode(RangeTblRef, &input)->rtindex;
    RangeTblEntry* rte = rt_fetch(rtindex, &rtable);
    GOOGLESQL_RET_CHECK(rte->rtekind == RTE_SUBQUERY);

    // Transform the subquery.
    CorrelatedColumnsSet correlated_columns_set;
    VarIndexScope subquery_scope(scope, &correlated_columns_set);
    std::string query_alias = absl::StrCat(op_type_str, query_index);
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::unique_ptr<googlesql::ResolvedQueryStmt> resolved_statement,
        BuildPartialGsqlResolvedQueryStmt(*rte->subquery,
                                          /*is_top_level_query=*/false,
                                          &subquery_scope, query_alias));
    resolved_scan = resolved_statement->release_query();
    GOOGLESQL_RETURN_IF_ERROR(MapVarIndexToColumn(*resolved_scan, rtindex, output_scope));

    // Subqueries can have aliases, which are in the output_column_list but not
    // the input scan. Extract the column names and columns from the
    // output_column_list.
    for (const std::unique_ptr<const googlesql::ResolvedOutputColumn>&
             output_column : resolved_statement->output_column_list()) {
      result.output_column_names.push_back(output_column->name());
      columns.push_back(output_column->column());
    }
  }

  // Build a ResolvedSetOperationItem from the input.
  result.node = googlesql::MakeResolvedSetOperationItem(
      std::move(resolved_scan), columns);
  return result;
}

absl::Status ForwardTransformer::MapWithClauseAliasToMetadata(
    const std::string& with_alias,
    const std::vector<googlesql::ResolvedColumn>& column_list,
    const std::vector<NamedColumn>& with_column_aliases) {
  named_subquery_map_.insert(
      {with_alias, std::make_unique<NamedSubquery>(with_alias, column_list,
                                                   with_column_aliases)});
  return absl::OkStatus();
}

absl::StatusOr<const NamedSubquery*> ForwardTransformer::GetWithClauseMetadata(
    absl::string_view with_alias) {
  auto it = named_subquery_map_.find(with_alias);
  GOOGLESQL_RET_CHECK(it != named_subquery_map_.end());
  return it->second.get();
}

absl::StatusOr<std::vector<std::unique_ptr<const googlesql::ResolvedWithEntry>>>
ForwardTransformer::BuildGsqlWithEntriesIfPresent(const Query& query,
                                                  bool is_top_level_query) {
  std::vector<std::unique_ptr<const googlesql::ResolvedWithEntry>> with_entries;
  if (list_length(query.cteList) == 0) {
    return with_entries;
  }
  for (CommonTableExpr* cte : StructList<CommonTableExpr*>(query.cteList)) {
    if (cte->cterecursive) {
      return absl::UnimplementedError(
          "Recursive WITH expressions are not supported");
    }

    Query* ctequery = PostgresCastNode(Query, cte->ctequery);

    if (list_length(ctequery->cteList) > 0) {
      return absl::UnimplementedError(
          "Nested WITH expressions are not supported");
    }

    // Transform the WITH clause query.
    std::vector<NamedColumn> subquery_name_list;
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::unique_ptr<const googlesql::ResolvedScan> resolved_ctequery,
        BuildGsqlResolvedScanForQueryExpression(
            *ctequery, is_top_level_query, &empty_var_index_scope_,
            cte->ctename, &subquery_name_list));

    GOOGLESQL_RETURN_IF_ERROR(MapWithClauseAliasToMetadata(
        cte->ctename, resolved_ctequery->column_list(), subquery_name_list));

    // Build the ResolvedWithEntry for this WITH clause subquery and add it to
    // the with_entries list.
    std::unique_ptr<const googlesql::ResolvedWithEntry> resolved_with_entry =
        googlesql::MakeResolvedWithEntry(cte->ctename,
                                         std::move(resolved_ctequery));
    with_entries.push_back(std::move(resolved_with_entry));
  }
  return with_entries;
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedWithScan>>
ForwardTransformer::BuildGsqlResolvedWithScan(
    const Query& query,
    std::vector<std::unique_ptr<const googlesql::ResolvedWithEntry>>
        with_entries,
    std::unique_ptr<googlesql::ResolvedScan> input_scan) {
  // Recursive WITH statements are not supported. An error is thrown when
  // building the with_entries list if any recursive WITH statements are
  // detected.
  const auto& tmp_column_list = input_scan->column_list();
  return MakeResolvedWithScan(tmp_column_list, std::move(with_entries),
                              std::move(input_scan), /*recursive=*/false);
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedQueryStmt>>
ForwardTransformer::BuildPartialGsqlResolvedQueryStmt(
    const Query& query, bool is_top_level_query, const VarIndexScope* scope,
    const std::string& query_alias) {
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::vector<std::unique_ptr<const googlesql::ResolvedWithEntry>>
          with_entries,
      BuildGsqlWithEntriesIfPresent(query, is_top_level_query));

  // Mimic the GoogleSQL behavior for anonymous table names.
  absl::string_view alias;
  if (!query_alias.empty()) {
    alias = query_alias;
  } else if (query.hasAggs) {
    alias = kAnonymousAggregateQuery;
  } else {
    alias = kAnonymousQuery;
  }

  std::vector<NamedColumn> name_list;
  GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedScan> resolved_scan,
                   BuildGsqlResolvedScanForQueryExpression(
                       query, is_top_level_query, scope, alias, &name_list));

  if (list_length(query.cteList) > 0) {
    GOOGLESQL_ASSIGN_OR_RETURN(resolved_scan,
                     BuildGsqlResolvedWithScan(query, std::move(with_entries),
                                               std::move(resolved_scan)));
  }

  std::vector<std::unique_ptr<const googlesql::ResolvedOutputColumn>>
      output_column_list;
  output_column_list.reserve(name_list.size());
  for (const NamedColumn& named_column : name_list) {
    output_column_list.push_back(googlesql::MakeResolvedOutputColumn(
        named_column.name.ToString(), named_column.column));
  }

  bool is_value_table =
      (output_column_list.size() == 1 && output_column_list[0]->name().empty());

  return googlesql::MakeResolvedQueryStmt(
      std::move(output_column_list), is_value_table, std::move(resolved_scan));
}

absl::Status ForwardTransformer::BuildSortGroupIndexToTargetEntryMap(
    const List* target_list) {
  GOOGLESQL_RET_CHECK(!ressortgroupref_to_target_entry_maps_.empty());

  int select_column_count = 0;
  // Iterate through target_list, add an entry to the temporary map if the
  // TargetEntry has a non-zero ressortgroupref:
  for (TargetEntry* entry : StructList<TargetEntry*>(target_list)) {
    if (!entry->resjunk) {
      // This is a SELECT list TargetEntry.
      ++select_column_count;
    }
    if (entry->ressortgroupref != 0) {
      int select_index = entry->resjunk ? 0 : select_column_count;
      auto insert_result = ressortgroupref_to_target_entry_maps_.back().insert(
          {entry->ressortgroupref,
           ForwardTransformer::TargetEntryIndex{.select_index = select_index,
                                                .target_entry = entry}});
      // Make sure that the insert succeeds
      GOOGLESQL_RET_CHECK(insert_result.second);
    }
  }
  return absl::OkStatus();
}

absl::StatusOr<ForwardTransformer::TargetEntryIndex>
ForwardTransformer::GetPgSortGroupTargetEntry(Index sort_group_index) {
  GOOGLESQL_RET_CHECK(!ressortgroupref_to_target_entry_maps_.empty());
  auto iter =
      ressortgroupref_to_target_entry_maps_.back().find(sort_group_index);
  if (iter == ressortgroupref_to_target_entry_maps_.back().end()) {
    return absl::InternalError(
        absl::StrCat("Cannot find a valid TargetEntry "
                     "for the sort group index ",
                     sort_group_index));
  }
  return iter->second;
}

void ForwardTransformer::RecordColumnAccess(
    const googlesql::ResolvedColumn& column,
    googlesql::ResolvedStatement::ObjectAccess access_flags) {
  googlesql::ResolvedStatement::ObjectAccess& access =
      referenced_column_access_[column];
  access = static_cast<googlesql::ResolvedStatement::ObjectAccess>(
      access_flags | access);
}

void ForwardTransformer::RecordColumnAccess(
    const std::vector<googlesql::ResolvedColumn>& columns,
    googlesql::ResolvedStatement::ObjectAccess access_flags) {
  for (const googlesql::ResolvedColumn& column : columns) {
    RecordColumnAccess(column, access_flags);
  }
}

absl::Status ForwardTransformer::PruneColumnLists(
    const googlesql::ResolvedNode* node) {
  std::vector<const googlesql::ResolvedNode*> scan_nodes;
  node->GetDescendantsSatisfying(&googlesql::ResolvedNode::IsScan, &scan_nodes);

  std::vector<googlesql::ResolvedColumn> pruned_column_list;
  std::vector<int> pruned_column_index_list;
  for (const googlesql::ResolvedNode* scan_node : scan_nodes) {
    const googlesql::ResolvedScan* scan =
        scan_node->GetAs<googlesql::ResolvedScan>();

    const std::vector<int>* column_index_list = nullptr;
    if (scan_node->node_kind() == googlesql::RESOLVED_TABLE_SCAN) {
      column_index_list =
          &scan->GetAs<googlesql::ResolvedTableScan>()->column_index_list();
    } else if (scan_node->node_kind() == googlesql::RESOLVED_TVFSCAN) {
      column_index_list =
          &scan->GetAs<googlesql::ResolvedTVFScan>()->column_index_list();
    }

    pruned_column_list.clear();
    pruned_column_index_list.clear();
    for (int i = 0; i < scan->column_list().size(); ++i) {
      const googlesql::ResolvedColumn& column = scan->column_list(i);
      if (referenced_column_access_.find(column) != referenced_column_access_.end()) {
        pruned_column_list.push_back(column);
        if (column_index_list != nullptr) {
          const int column_index = (*column_index_list)[i];
          pruned_column_index_list.push_back(column_index);
        }
      }
    }

    if (pruned_column_list.size() < scan->column_list_size()) {
      // The GoogleSQL analyzer handles pivot scans here, but they are not
      // supported in Spangres yet, so skip that step.

      // We use const_cast to mutate the column_list vector on Scan nodes.
      // This is only called right at the end, after we've done all resolving,
      // and before we transfer ownership to the caller.
      googlesql::ResolvedScan* mutable_scan =
          const_cast<googlesql::ResolvedScan*>(scan);
      mutable_scan->set_column_list(pruned_column_list);
      if (column_index_list != nullptr) {
        if (scan_node->node_kind() == googlesql::RESOLVED_TABLE_SCAN) {
          mutable_scan->GetAs<googlesql::ResolvedTableScan>()
              ->set_column_index_list(pruned_column_index_list);
        } else if (scan_node->node_kind() == googlesql::RESOLVED_TVFSCAN) {
          mutable_scan->GetAs<googlesql::ResolvedTVFScan>()
              ->set_column_index_list(pruned_column_index_list);
        }
      }
    }
  }
  return absl::OkStatus();
}

absl::Status ForwardTransformer::SetColumnAccessList(
    googlesql::ResolvedStatement* statement) {
  const googlesql::ResolvedTableScan* scan = nullptr;

  // Currently, we are only setting column access info on nodes that support it,
  // including Update, Insert, and Delete.
  std::vector<googlesql::ResolvedStatement::ObjectAccess>* mutable_access_list =
      nullptr;
  switch (statement->node_kind()) {
    case googlesql::RESOLVED_UPDATE_STMT: {
      auto update_stmt = static_cast<googlesql::ResolvedUpdateStmt*>(statement);
      scan = update_stmt->table_scan();
      mutable_access_list = update_stmt->mutable_column_access_list();
      break;
    }
    case googlesql::RESOLVED_INSERT_STMT: {
      auto insert_stmt = static_cast<googlesql::ResolvedInsertStmt*>(statement);
      scan = insert_stmt->table_scan();
      mutable_access_list = insert_stmt->mutable_column_access_list();
      break;
    }
    case googlesql::RESOLVED_DELETE_STMT: {
      auto delete_stmt = static_cast<googlesql::ResolvedDeleteStmt*>(statement);
      scan = delete_stmt->table_scan();
      mutable_access_list = delete_stmt->mutable_column_access_list();
      break;
    }
    default: {
      return absl::OkStatus();
    }
  }

  GOOGLESQL_RET_CHECK(scan != nullptr);
  GOOGLESQL_RET_CHECK(mutable_access_list != nullptr);
  // GoogleSQL records "implied access" for update and merge statements here,
  // but it doesn't seem to impact golden tests results, so it is skipped in
  // Spangres.

  std::vector<googlesql::ResolvedStatement::ObjectAccess> column_access_list;
  for (int i = 0; i < scan->column_list().size(); ++i) {
    const googlesql::ResolvedColumn& column = scan->column_list(i);
      if (referenced_column_access_.find(column) !=
            referenced_column_access_.end()) {
      column_access_list.push_back(referenced_column_access_.at(column));
    } else if (!catalog_adapter_->analyzer_options().prune_unused_columns()) {
      column_access_list.push_back(googlesql::ResolvedStatement::NONE);
    }
  }
  *mutable_access_list = column_access_list;
  return absl::OkStatus();
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedCallStmt>>
ForwardTransformer::BuildPartialGsqlResolvedCallStmt(const FuncExpr& func) {
  // Resolve the Procedure arguments.
  ExprTransformerInfo expr_transformer_info =
      ExprTransformerInfo::ForScalarFunctions(&empty_var_index_scope_,
                                              "standalone expression");
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list,
      BuildGsqlFunctionArgumentList(func.args, &expr_transformer_info));

  // Look up the procedure and signature.
  std::vector<googlesql::InputArgumentType> input_argument_types =
      GetInputArgumentTypes(argument_list);
  GOOGLESQL_ASSIGN_OR_RETURN(
      ProcedureAndSignature procedure_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetProcedureAndSignature(
          func.funcid, input_argument_types,
          catalog_adapter_->analyzer_options().language()));

  return googlesql::MakeResolvedCallStmt(procedure_and_signature.procedure(),
                                         procedure_and_signature.signature(),
                                         std::move(argument_list));
}

absl::Status ForwardTransformer::CheckForUnsupportedFields(
    const void* field, absl::string_view feature_name,
    absl::string_view field_name) const {
  if (field != nullptr) {
    return absl::UnimplementedError(absl::StrFormat(
        "%s with %s are not supported", feature_name, field_name));
  }
  return absl::OkStatus();
}

absl::Status ForwardTransformer::CheckForUnsupportedFeatures(
    const Query& query, bool is_top_level_query) const {
  std::string feature_name = "Statements";
  GOOGLESQL_RETURN_IF_ERROR(CheckForUnsupportedFields(query.groupingSets, feature_name,
                                            "GROUPING SET clauses"));
  GOOGLESQL_RETURN_IF_ERROR(CheckForUnsupportedFields(query.windowClause, feature_name,
                                            "WINDOW clauses"));
  if (query.rowMarks != nullptr && list_length(query.rowMarks) != 0) {
    for (auto row_mark_clause : StructList<RowMarkClause*>(query.rowMarks)) {
      if (row_mark_clause->strength != LockClauseStrength::LCS_FORUPDATE) {
        return absl::UnimplementedError(
            "Statements with locking clauses other than FOR UPDATE are not "
            "supported");
      }
      if (row_mark_clause->waitPolicy != LockWaitPolicy::LockWaitBlock) {
        return absl::UnimplementedError(
            "Statements with locking clauses with lock wait policies are not "
            "supported");
      }
    }
  }
  GOOGLESQL_RETURN_IF_ERROR(CheckForUnsupportedFields(query.constraintDeps, feature_name,
                                            "constraint clauses"));
  GOOGLESQL_RETURN_IF_ERROR(CheckForUnsupportedFields(
      query.withCheckOptions, feature_name, "WITH CHECK options"));

  if (query.groupDistinct) {
    return absl::UnimplementedError(
        "Statements with GROUP BY DISTINCT clauses are not supported");
  }

  if (query.isReturn && !is_create_function_stmt_) {
    return absl::UnimplementedError("RETURN statements are not supported");
  }

  if (query.hasDistinctOn) {
    return absl::UnimplementedError(
        "Statements with DISTINCT ON clauses are not supported");
  }

  if (query.override != OVERRIDING_NOT_SET) {
    return absl::UnimplementedError(
        "Statements with OVERRIDING clauses are not supported");
  }

  if (query.limitOption == LIMIT_OPTION_WITH_TIES) {
    return absl::UnimplementedError(
        "Statements with FETCH WITH TIES are not supported");
  }

  if (query.commandType == CMD_SELECT) {
    // Disallow select lists with no output columns. This only applies to SELECT
    // statements--DDL need not have a target list.
    bool all_target_entries_are_junk = true;
    for (auto target : StructList<TargetEntry*>(query.targetList)) {
      if (!target->resjunk) {
        all_target_entries_are_junk = false;
        break;
      }
    }
    if (all_target_entries_are_junk) {
      return absl::InvalidArgumentError(
          "Statement must produce at least one output column");
    }

    // Certain features are disabled in subqueries.
    if (!is_top_level_query) {
      if (list_length(query.cteList) != 0) {
        return absl::UnimplementedError(
            "WITH expressions in subqueries are not supported");
      }
    }
  } else {
    if (list_length(query.cteList) != 0) {
      return absl::UnimplementedError(
          "WITH expressions are only supported for SELECT statements");
    }
  }

  // Make sure any CTEs are SELECT queries (no DML, etc.).
  for (const CommonTableExpr* ctexpr :
       StructList<CommonTableExpr*>(query.cteList)) {
    GOOGLESQL_RET_CHECK_NE(ctexpr, nullptr);
    GOOGLESQL_RET_CHECK_NE(ctexpr->ctequery, nullptr);
    GOOGLESQL_RET_CHECK(IsA(ctexpr->ctequery, Query));
    if (PostgresCastNode(Query, ctexpr->ctequery)->commandType != CMD_SELECT) {
      return absl::UnimplementedError(
          "WITH subexpressions must be SELECT statements");
    }
  }

  if (query.onConflict != nullptr) {
    if (query.onConflict->action == ONCONFLICT_NONE) {
      return CheckForUnsupportedFields(query.onConflict, feature_name,
                                       "ON CONFLICT clauses");
    }
  }

  return absl::OkStatus();
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedStatement>>
ForwardTransformer::BuildGsqlResolvedStatement(const Query& query) {
  absl::StatusOr<char*> query_string_or_status = CheckedPgNodeToString(&query);
  if (query_string_or_status.ok()) {
    GOOGLESQL_VLOG(4) << "BuildGsqlResolvedStatement, query=\n"
            << pretty_format_node_dump(*query_string_or_status);
  }
  // Returns an unimplemented error if a query feature is not yet supported.
  // Query features that are partially supported are handled seperately.
  GOOGLESQL_RETURN_IF_ERROR(
      CheckForUnsupportedFeatures(query, /*is_top_level_query=*/true));
  GOOGLESQL_RET_CHECK(query.isReturn == is_create_function_stmt_);

  use_googlesql_double_comparison_ =
      ShouldUseGoogleSqlDoubleComparison(query.statementHints);

  std::unique_ptr<googlesql::ResolvedStatement> statement;
  switch (query.commandType) {
    // Query types
    case CMD_SELECT: {
      GOOGLESQL_ASSIGN_OR_RETURN(statement, BuildPartialGsqlResolvedQueryStmt(
                                      query, /*is_top_level_query=*/true,
                                      &empty_var_index_scope_,
                                      /*query_alias=*/""));
      break;
    }

    case CMD_UPDATE: {
      GOOGLESQL_ASSIGN_OR_RETURN(statement, BuildPartialGsqlResolvedUpdateStmt(query));
      break;
    }

    case CMD_INSERT: {
      GOOGLESQL_ASSIGN_OR_RETURN(statement, BuildPartialGsqlResolvedInsertStmt(query));
      break;
    }

    case CMD_DELETE: {
      GOOGLESQL_ASSIGN_OR_RETURN(statement, BuildPartialGsqlResolvedDeleteStmt(query));
      break;
    }

    case CMD_UTILITY: {
      GOOGLESQL_RET_CHECK(query.utilityStmt != NULL);
      switch (query.utilityStmt->type) {
        case T_CallStmt: {
          GOOGLESQL_ASSIGN_OR_RETURN(
              statement, BuildPartialGsqlResolvedCallStmt(
                             *PostgresConstCastNode(CallStmt, query.utilityStmt)
                                  ->funcexpr));
          break;
        }
        case T_CreatedbStmt:
        case T_CreateStmt:
        case T_CreateSeqStmt:
        case T_AlterSeqStmt:
        case T_AlterTableStmt:
        case T_DropStmt:
        case T_AlterDatabaseSetStmt:
        case T_IndexStmt:
        case T_CreateSchemaStmt:
        case T_AlterSpangresStatsStmt:
        case T_CreateFunctionStmt:
        case T_ViewStmt:
        case T_AlterOwnerStmt:
        case T_AlterStatsStmt:
        case T_AlterObjectSchemaStmt:
        case T_CreatePlacementStmt:
        case T_AlterPlacementStmt:
        case T_CreateSearchIndexStmt:
        case T_AlterSearchIndexStmt:
        case T_CreateLocalityGroupStmt:
        case T_CreateQueueStmt:
        case T_AlterLocalityGroupStmt:
        case T_AlterColumnLocalityGroupStmt:
        case T_ReindexStmt:
          return absl::UnimplementedError(
              "DDL statements cannot be issued as SELECT/DML statements");
        default:
          return absl::UnimplementedError(
              "Utility SQL statements are not supported");
      }
      break;
    }

    // Command types that are not queries
    case CMD_UNKNOWN:
      return absl::InternalError(absl::StrCat("Query type is unknown"));

    case CMD_NOTHING:
      return absl::InternalError(
          absl::StrCat("Placeholder query objects are not supported"));

    default:
      return absl::InternalError(
          absl::StrCat("Unknown command type: ", query.commandType));
  }

  if (query.stmt_location != -1) {
    googlesql::ParseLocationRange location_range;
    location_range.set_start(
        googlesql::ParseLocationPoint::FromByteOffset(query.stmt_location));
    if (query.stmt_len == 0) {
      if (absl::GetFlag(
              FLAGS_spangres_include_invalid_statement_parse_locations)) {
        // In PostgreSQL, stmt_len == 0 indicates rest of the query string.
        // We have no info about the query string length here, so we cannot
        // actually construct the range's end.
        // We follow PostgreSQL convention here: a range's end == 0 means rest
        // of the query string. Otherwise we set the end according to
        // stmt_len.
        location_range.set_end(
            googlesql::ParseLocationPoint::FromByteOffset(0));
        statement->SetParseLocationRange(location_range);
      } else {
        ABSL_LOG(ERROR) << "unknown length for query statement starting at "
                   << query.stmt_location << "; dropping start location";
      }
    } else {
      location_range.set_end(googlesql::ParseLocationPoint::FromByteOffset(
          query.stmt_location + query.stmt_len));
      statement->SetParseLocationRange(location_range);
    }
  }
  if (query.statementHints != nullptr) {
    VarIndexScope var_index_scope;
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::vector<std::unique_ptr<const googlesql::ResolvedOption>> hint_list,
        BuildGsqlResolvedOptionList(*query.statementHints, &var_index_scope));
    statement->set_hint_list(std::move(hint_list));
  }

  if (catalog_adapter_->analyzer_options().prune_unused_columns()) {
    GOOGLESQL_RETURN_IF_ERROR(PruneColumnLists(statement.get()));
  }
  GOOGLESQL_RETURN_IF_ERROR(SetColumnAccessList(statement.get()));

  return statement;
}

}  // namespace postgres_translator
