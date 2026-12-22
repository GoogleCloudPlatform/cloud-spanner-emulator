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

#include "third_party/spanner_pg/interface/spangres_translator.h"

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "googlesql/base/logging.h"
#include "googlesql/public/analyzer.h"
#include "googlesql/public/analyzer_options.h"
#include "googlesql/public/analyzer_output.h"
#include "googlesql/public/analyzer_output_properties.h"
#include "googlesql/public/function.h"
#include "googlesql/public/function_signature.h"
#include "googlesql/public/options.pb.h"
#include "googlesql/public/strings.h"
#include "googlesql/public/types/type.h"
#include "googlesql/resolved_ast/resolved_ast.h"
#include "googlesql/resolved_ast/resolved_ast_deep_copy_visitor.h"
#include "googlesql/resolved_ast/resolved_node.h"
#include "googlesql/resolved_ast/validator.h"
#include "absl/flags/flag.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_split.h"
#include "absl/strings/string_view.h"
#include "absl/strings/strip.h"
#include "absl/strings/substitute.h"
#include "absl/types/span.h"
#include "third_party/spanner_pg/bootstrap_catalog/bootstrap_catalog.h"
#include "third_party/spanner_pg/catalog/catalog_adapter.h"
#include "third_party/spanner_pg/catalog/catalog_adapter_holder.h"
#include "third_party/spanner_pg/catalog/engine_system_catalog.h"
#include "third_party/spanner_pg/catalog/spangres_system_catalog.h"
#include "third_party/spanner_pg/catalog/spangres_user_catalog.h"
#include "third_party/spanner_pg/interface/memory_reservation_manager.h"
#include "third_party/spanner_pg/interface/parser_interface.h"
#include "third_party/spanner_pg/interface/parser_output.h"
#include "third_party/spanner_pg/interface/pg_arena.h"
#include "third_party/spanner_pg/interface/spangres_translator_interface.h"
#include "third_party/spanner_pg/interface/sql_builder.h"
#include "third_party/spanner_pg/shims/error_shim.h"
#include "third_party/spanner_pg/shims/memory_context_pg_arena.h"
#include "third_party/spanner_pg/shims/parser_output_serialization.h"
#include "third_party/spanner_pg/shims/stub_memory_reservation_manager.h"
#include "third_party/spanner_pg/shims/timezone_helper.h"
#include "third_party/spanner_pg/transformer/forward_transformer.h"
#include "third_party/spanner_pg/transformer/transformer.h"
#include "third_party/spanner_pg/util/postgres.h"
#include "third_party/spanner_pg/src/include/nodes/pg_list.h"
#include "third_party/spanner_pg/src/include/nodes/primnodes.h"
#include "googlesql/base/ret_check.h"
#include "googlesql/base/status_macros.h"

ABSL_FLAG(int64_t, spangres_sql_length_limit, 100'000,
          "The maximum length of a supported SQL text.");
ABSL_FLAG(int64_t, spangres_stub_memory_reservation_size, 64'000'000,
          "The reservable amount of memory for the test stub memory "
          "reservation system, 0 for no limit.");

namespace postgres_translator {
namespace spangres {
using ::postgres_translator::internal::GetUdfParameterName;

namespace {
std::string FormatNode(const void* obj) {
  absl::StatusOr<char*> node_str = CheckedPgNodeToString(obj);
  if (!node_str.ok()) {
    return absl::StrCat("Failed to serialize node: ",
                        node_str.status().ToString());
  }
  absl::StatusOr<char*> formatted = CheckedPgPrettyFormatNodeDump(*node_str);
  if (!formatted.ok()) {
    return absl::StrCat("Failed to pretty-format node: ",
                        formatted.status().ToString());
  }
  return *formatted;
}

bool IsRawNullConstant(const Node* node) {
  if (node == nullptr) return false;
  if (IsA(node, A_Const)) {
    const A_Const* a_const = reinterpret_cast<const A_Const*>(node);
    return a_const->isnull;
  }
  return false;
}

const googlesql::ResolvedExpr* UnwrapCasts(
    const googlesql::ResolvedExpr* expr) {
  while (expr->node_kind() == googlesql::RESOLVED_CAST) {
    expr = expr->GetAs<googlesql::ResolvedCast>()->expr();
  }
  return expr;
}

// Returns true if the query is a simple scenario that isn't supported by the
// current implementation but can be rewritten to a supported form.
// Specifically this handles the case where there is a single target SRF in a
// SELECT statement without any FROM or JOIN clause.
// E.g. `SELECT generate_series(1, 10);`
bool IsSimpleSrfInSelect(Query* pg_query) {
  // We are looking for -
  // 1. There is a single target SRF
  // 2. There is no FROM or JOIN clause.
  // 3. The target SRF is a set-returning function call (FuncExpr with
  //    funcretset) and not a table name or scalar expression wrapping an SRF.
  return
      pg_query->hasTargetSRFs && list_length(pg_query->targetList) == 1 &&
      pg_query->rtable == nullptr && pg_query->jointree != nullptr &&
      list_length(pg_query->jointree->fromlist) == 0 &&
      IsA(linitial_node(TargetEntry, pg_query->targetList)->expr, FuncExpr) &&
      internal::PostgresCastNode(
          FuncExpr, linitial_node(TargetEntry, pg_query->targetList)->expr)
          ->funcretset;
}

// Update the query if it's a simple scenario that isn't supported by the
// current implementation but can be rewritten to a supported form.
// Specifically this handles the case where there is a single target SRF in a
// SELECT statement without any FROM or JOIN clause.
// E.g. `SELECT generate_series(1, 10);`
absl::Status RewriteSimpleSrfInSelect(Query* pg_query) {
  TargetEntry* target_entry = linitial_node(TargetEntry, pg_query->targetList);
  GOOGLESQL_RET_CHECK(IsA(target_entry->expr, FuncExpr));
  FuncExpr* func_expr =
      internal::PostgresCastNode(FuncExpr, target_entry->expr);
  GOOGLESQL_ASSIGN_OR_RETURN(RangeTblEntry * rte, CheckedPgMakeNode(RangeTblEntry));
  // Set up the RTE for the SRF
  GOOGLESQL_ASSIGN_OR_RETURN(pg_query->rtable, CheckedPgListMake1(rte));
  pg_query->hasTargetSRFs = false;
  // Set up the alias for the RTE
  GOOGLESQL_ASSIGN_OR_RETURN(rte->eref, CheckedPgMakeNode(Alias));
  // To simplify, we'll always use `$array` as the alias.
  GOOGLESQL_ASSIGN_OR_RETURN(rte->eref->aliasname, CheckedPgPstrdup("$array"));
  GOOGLESQL_RET_CHECK(target_entry->resname != nullptr) << "Unexpected return statement";
  GOOGLESQL_ASSIGN_OR_RETURN(char* resname_val, CheckedPgPstrdup(target_entry->resname));
  GOOGLESQL_ASSIGN_OR_RETURN(String * resname_str, CheckedPgMakeString(resname_val));
  GOOGLESQL_ASSIGN_OR_RETURN(rte->eref->colnames,
                   CheckedPgLappend(rte->eref->colnames, resname_str));
  rte->alias = rte->eref;
  rte->rtekind = RTE_FUNCTION;
  rte->inFromCl = true;  // Defined in the FROM clause
  // The FuncExpr is now the only entry in the rtable
  GOOGLESQL_ASSIGN_OR_RETURN(RangeTblFunction * rt_func,
                   CheckedPgMakeNode(RangeTblFunction));
  rt_func->funcexpr = reinterpret_cast<Node*>(func_expr);
  rt_func->funccolcount = 1;  // 1 output column
  GOOGLESQL_ASSIGN_OR_RETURN(rte->functions, CheckedPgListMake1(rt_func));
  // With the SRF in the FROM clause, the FromExpr needs to be updated to
  // reference the RTE.
  FromExpr* from_expr = pg_query->jointree;
  GOOGLESQL_ASSIGN_OR_RETURN(RangeTblRef * rt_ref, CheckedPgMakeNode(RangeTblRef));
  rt_ref->rtindex = 1;
  GOOGLESQL_ASSIGN_OR_RETURN(from_expr->fromlist, CheckedPgListMake1(rt_ref));
  // Update the target entry to be a var referencing the RTE
  GOOGLESQL_ASSIGN_OR_RETURN(Var * var, CheckedPgMakeNode(Var));
  var->varno = 1;     // 1st and only relation in the RangeTblEntry
  var->varattno = 1;  // 1st and only column in the relation
  var->vartype = func_expr->funcresulttype;
  var->vartypmod = -1;   // No type-specific modifier needed
  var->varnosyn = 1;     // Syntactic version of varno
  var->varattnosyn = 1;  // Syntactic version of varattno
  var->location = func_expr->location;
  target_entry->expr = reinterpret_cast<Expr*>(var);
  return absl::OkStatus();
}

absl::StatusOr<RawStmt*> CastSingleNodeToRawStmt(List* parse_tree) {
  GOOGLESQL_RET_CHECK(parse_tree != nullptr && IsA(parse_tree, List))
      << "Expected List node for parse tree";
  GOOGLESQL_RET_CHECK_EQ(list_length(parse_tree), 1)
      << "Parse tree must contain exactly one element";
  void* first_node = linitial(parse_tree);
  GOOGLESQL_RET_CHECK(first_node != nullptr && IsA(first_node, RawStmt))
      << "Expected RawStmt node in parse tree";
  RawStmt* raw_stmt = static_cast<RawStmt*>(first_node);
  GOOGLESQL_RET_CHECK_NE(raw_stmt->stmt, nullptr) << "RawStmt::stmt must not be null";
  return raw_stmt;
}

// Rewrites ZetaSQL AST to move statement-level hints to the top-level query
// scan. This is necessary because the ZetaSQL DDL parser rejects
// statement-level hints inside view definitions (e.g., `CREATE VIEW ... AS
// @{hint} SELECT ...` is invalid). Moving them to query-level hints (`SELECT
// @{hint} ...`) is syntactically valid and semantically equivalent. We use a
// deep copy visitor to construct a new AST, mutating the child scan of the
// newly copied ResolvedQueryStmt.
class ViewHintRewriter : public googlesql::ResolvedASTDeepCopyVisitor {
 public:
  absl::Status VisitResolvedQueryStmt(
      const googlesql::ResolvedQueryStmt* node) override {
    // 1. Copy the query statement and its children (the query scan tree).
    GOOGLESQL_RETURN_IF_ERROR(CopyVisitResolvedQueryStmt(node));

    // 2. Get the mutable pointer to the newly copied query statement.
    auto* query_stmt = GetUnownedTopOfStack<googlesql::ResolvedQueryStmt>();

    // 3. Move the statement-level hints to the query scan if present.
    if (!query_stmt->hint_list().empty()) {
      // It is safe to const_cast the child query scan because the deep copy
      // visitor has just allocated it on the heap, and we are mutating it
      // before finalizing the copied tree.
      // This avoids having to override the visitor methods for all concrete
      // ResolvedScan subclasses (ProjectScan, TableScan, etc.) to intercept
      // the top-level scan during traversal.
      auto* mutable_query =
          const_cast<googlesql::ResolvedScan*>(query_stmt->query());
      mutable_query->set_hint_list(query_stmt->release_hint_list());
    }

    return absl::OkStatus();
  }
};

}  // namespace

SpangresTranslator::SpangresTranslator() {}

interfaces::ParserSingleOutput SpangresTranslator::ParseQuery(
    interfaces::ParserInterface* parser, absl::string_view sql,
    std::unique_ptr<interfaces::MemoryReservationManager> res_manager,
    const std::function<void(const interfaces::ParserBatchOutput::Statistics&)>&
        parser_statistics_callback) {
  std::string sql_str(sql);
  interfaces::ParserSingleOutput output =
      parser->Parse(sql_str, std::move(res_manager));
  if (parser_statistics_callback) {
    parser_statistics_callback(output.statistics());
  }
  return output;
}

template <typename ParamsT>
std::unique_ptr<interfaces::MemoryReservationManager>
SpangresTranslator::GetMemoryReservationManager(ParamsT& params) {
  std::unique_ptr<interfaces::MemoryReservationManager> manager(
      params.TransferMemoryReservationManager());
  return manager == nullptr
             ? std::make_unique<StubMemoryReservationManager>(
                   absl::GetFlag(FLAGS_spangres_stub_memory_reservation_size))
             : std::move(manager);
}

absl::StatusOr<interfaces::ParserOutput>
SpangresTranslator::GetParserQueryOutput(
    interfaces::TranslateParsedQueryParams& params,
    std::unique_ptr<interfaces::PGArena>& arena) {
  interfaces::ParserOutput* deserialized_parser_output =
      params.mutable_parser_output();
  if (deserialized_parser_output != nullptr) {
    return std::move(*deserialized_parser_output);
  }
  const std::string* serialized_parse_tree = params.serialized_parse_tree();
  if (serialized_parse_tree != nullptr) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        arena, MemoryContextPGArena::Init(GetMemoryReservationManager(params)));
    List* parse_tree;
    GOOGLESQL_ASSIGN_OR_RETURN(parse_tree, DeserializeParseQuery(*serialized_parse_tree));
    return interfaces::ParserOutput(
        parse_tree,
        {.token_locations = {},
         .serialized_parse_tree_size = serialized_parse_tree->size()});
  }
  return absl::InternalError(
      "TranslateParsedQueryParams did not contain serialized or deserialized "
      "parser output");
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedCreateFunctionStmt>>
WrapInResolvedCreateFunctionStmt(
    const googlesql::ResolvedStatement* stmt,
    const std::vector<std::string>& input_params,
    const std::map<std::string, const googlesql::Type*>& param_types_map) {
  const googlesql::ResolvedExpr* expr = nullptr;
  std::vector<const googlesql::ResolvedNode*> child_nodes;
  stmt->GetChildNodes(&child_nodes);
  for (const googlesql::ResolvedNode* child_node : child_nodes) {
    // Get the ResolvedScan
    std::vector<const googlesql::ResolvedNode*> scan_child_nodes;
    if (child_node->IsScan()) {
      const googlesql::ResolvedScan* scan =
          child_node->GetAs<googlesql::ResolvedScan>();
      scan->GetChildNodes(&scan_child_nodes);
      if (!scan_child_nodes.empty()) {
        const googlesql::ResolvedComputedColumn* computed_column =
            scan_child_nodes[0]->GetAs<googlesql::ResolvedComputedColumn>();
        expr = computed_column->expr();
      }
    }
  }
  GOOGLESQL_RET_CHECK_NE(expr, nullptr);
  // Create a deep copy visitor
  googlesql::ResolvedASTDeepCopyVisitor deep_copy_visitor;
  // Accept the visitor on the expression
  GOOGLESQL_RETURN_IF_ERROR(expr->Accept(&deep_copy_visitor));
  // Consume the copied expression
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::ResolvedExpr> copied_expr,
      deep_copy_visitor.ConsumeRootNode<googlesql::ResolvedExpr>());

  // Get the return type from the output column list of stmt
  const googlesql::ResolvedQueryStmt* query_stmt =
      stmt->GetAs<googlesql::ResolvedQueryStmt>();
  GOOGLESQL_RET_CHECK_NE(query_stmt, nullptr);
  const googlesql::Type* return_type =
      query_stmt->output_column_list()[0]->column().type();

  googlesql::FunctionArgumentTypeList arg_list;
  for (const std::string& param_name : input_params) {
    auto it = param_types_map.find(param_name);
    if (it == param_types_map.end()) {
      return absl::InternalError(
          absl::StrCat("Could not find type for parameter: ", param_name));
    }
    arg_list.push_back(it->second);
  }
  auto signature =
      std::make_unique<googlesql::FunctionSignature>(return_type, arg_list,
                                                     /*context_id=*/0);
  // Create the ResolvedCreateFunctionStmt to validate the expression.
  std::unique_ptr<googlesql::ResolvedCreateFunctionStmt> create_function_stmt =
      googlesql::MakeResolvedCreateFunctionStmt(
          /*name_path=*/{"foo"},
          googlesql::ResolvedCreateStatement::CREATE_DEFAULT_SCOPE,
          googlesql::ResolvedCreateStatement::CREATE_DEFAULT,
          /*has_explicit_return_type=*/true, return_type, input_params,
          *signature,
          /*is_aggregate=*/false,
          /*language=*/"SQL",
          /*code=*/"",
          /*aggregate_expression_list=*/{},
          /*function_expression=*/std::move(copied_expr),
          /*option_list=*/{},
          googlesql::ResolvedCreateStatement::SQL_SECURITY_UNSPECIFIED,
          googlesql::ResolvedCreateStatement::DETERMINISM_UNSPECIFIED,
          /*is_remote=*/false,
          /*connection=*/nullptr);
  return create_function_stmt;
}

absl::StatusOr<std::unique_ptr<googlesql::AnalyzerOutput>>
SpangresTranslator::TranslateQuery(interfaces::TranslateQueryParams params) {
  GOOGLESQL_ASSIGN_OR_RETURN(interfaces::ParserSingleOutput parser_single_output,
                   GetQueryParserOutput(params));
  GOOGLESQL_ASSIGN_OR_RETURN(interfaces::ParserOutput parser_output,
                   std::move(*parser_single_output.mutable_output()));
  return TranslateParsedQuery(interfaces::TranslateParsedQueryParams(
      std::move(parser_output), params.TransferCommonParams()));
}

// Update the query if it's a simple scenario that isn't supported by the
// current implementation but can be rewritten to a supported form.
// TODO: Refactor code to remove the two function parameters.
absl::StatusOr<std::unique_ptr<googlesql::AnalyzerOutput>>
SpangresTranslator::TranslateParsedTree(
    interfaces::TranslateParsedQueryParams& params,
    std::function<decltype(GetParserQueryOutput)> parser_output_getter,
    std::function<absl::Status(Query* query)> query_deparser_callback = nullptr,
    bool enable_rewrite = true, bool is_function_body = false) {
  interfaces::TranslationProgress* progress =
      params.translation_progress_output();
  if (progress != nullptr) {
    *progress = interfaces::TranslationProgress::NONE;
  }
  GOOGLESQL_RET_CHECK_NE(params.type_factory(), nullptr) << "TypeFactory cannot be null";

  std::unique_ptr<interfaces::PGArena> arena;
  absl::StatusOr<interfaces::ParserOutput> parser_output(
      parser_output_getter(params, arena));
  GOOGLESQL_RETURN_IF_ERROR(parser_output.status());
  if (list_length(parser_output->parse_tree()) != 1) {
    return absl::InvalidArgumentError(
        "SQL queries are limited to single statements");
  }

  GOOGLESQL_ASSIGN_OR_RETURN(RawStmt* raw_stmt,
                   CastSingleNodeToRawStmt(parser_output->parse_tree()));
  if (IsA(raw_stmt->stmt, MergeStmt)) {
    return absl::UnimplementedError(
        "[ERROR] statement type \"MergeStmt\" is not supported");
  }

  if (progress != nullptr) {
    *progress = interfaces::TranslationProgress::PARSER;
  }

  // Set the default time zone. This time zone will be used to parse TIMESTAMPTZ
  // literals.
  GOOGLESQL_ASSIGN_OR_RETURN(
      auto time_zone_scope,
      TimeZoneScope::Create(
          params.googlesql_analyzer_options().default_time_zone()));

  // Set the EngineSystemCatalog singleton.
  GOOGLESQL_ASSIGN_OR_RETURN(bool initialized_catalog,
                   SpangresSystemCatalog::TryInitializeEngineSystemCatalog(
                       params.TransferEngineBuiltinFunctionCatalog(),
                       params.googlesql_analyzer_options().language()));

  if (initialized_catalog) {
    ABSL_LOG(INFO) << "EngineSystemCatalog initialized";
  }

  // Wrap catalog with EngineUserCatalog wrapper. EngineUserCatalog wrapper
  // provides schema_name mapping and other PostgreSQL
  // features.
  auto engine_user_catalog =
      std::make_unique<SpangresUserCatalog>(params.engine_provided_catalog());
  GOOGLESQL_ASSIGN_OR_RETURN(auto catalog_adapter_holder,
                   CatalogAdapterHolder::Create(
                       std::move(engine_user_catalog),
                       EngineSystemCatalog::GetEngineSystemCatalog(),
                       params.googlesql_analyzer_options(),
                       parser_output->token_locations()));

  std::vector<std::string> input_arguments;
  if (is_function_body) {
    GOOGLESQL_RET_CHECK(IsA(raw_stmt->stmt, CreateFunctionStmt))
        << "Expected CreateFunctionStmt in TranslateParsedFunctionBody";
    CreateFunctionStmt* create_function_stmt =
        internal::PostgresCastNode(CreateFunctionStmt, raw_stmt->stmt);
    GOOGLESQL_RET_CHECK_NE(create_function_stmt->funcname, nullptr)
        << "Function name should not be null";
    GOOGLESQL_RET_CHECK(IsA(create_function_stmt->funcname, List))
        << "Function name should be a List, got tag "
        << nodeTag(create_function_stmt->funcname);
    GOOGLESQL_RET_CHECK_GT(list_length(create_function_stmt->funcname), 0)
        << "Function name list should not be empty";
    for (ListCell* lc = list_head(create_function_stmt->funcname);
         lc != nullptr; lc = lnext(create_function_stmt->funcname, lc)) {
      void* name_elem = lfirst(lc);
      GOOGLESQL_RET_CHECK(name_elem != nullptr && IsA(name_elem, String))
          << "Function name element should be a non-null String";
      GOOGLESQL_RET_CHECK_NE(static_cast<String*>(name_elem)->sval, nullptr)
          << "Function name element should be a non-null String";
    }
    params.function_name = create_function_stmt->funcname;
    GOOGLESQL_RET_CHECK(create_function_stmt->parameters == nullptr ||
              IsA(create_function_stmt->parameters, List))
        << "Expected List for CreateFunctionStmt parameters";
    params.num_input_arguments = list_length(create_function_stmt->parameters);
    params.input_argument_names = nullptr;
    if (params.num_input_arguments > 0) {
      GOOGLESQL_ASSIGN_OR_RETURN(
          void* input_argument_names,
          CheckedPgPalloc0(sizeof(char*) * params.num_input_arguments));
      params.input_argument_names = static_cast<char**>(input_argument_names);
    }
    for (ListCell* lc = list_head(create_function_stmt->parameters);
         lc != nullptr; lc = lnext(create_function_stmt->parameters, lc)) {
      int i = list_cell_number(create_function_stmt->parameters, lc);
      GOOGLESQL_RET_CHECK(lfirst(lc) != nullptr && IsA(lfirst(lc), FunctionParameter))
          << "Expected FunctionParameter in CreateFunctionStmt parameters";
      FunctionParameter* func_param =
          static_cast<FunctionParameter*>(lfirst(lc));
      // Note that the parameter name is 1-based, not 0-based.
      std::string default_param_name = GetUdfParameterName(i + 1);
      if (func_param->name != nullptr) {
        params.input_argument_names[i] = func_param->name;
        input_arguments.push_back(func_param->name);
      } else {
        input_arguments.push_back(default_param_name);
      }
    }
  }

  // Transform the prepared statement parameter types from GoogleSQL types to
  // PostgreSQL type oids.
  CatalogAdapter* catalog_adapter;
  GOOGLESQL_ASSIGN_OR_RETURN(catalog_adapter, GetCatalogAdapter());
  googlesql::QueryParametersMap gsql_param_types =
      params.googlesql_analyzer_options().query_parameters();

  Oid* pg_param_types;
  int num_params = 0;
  GOOGLESQL_ASSIGN_OR_RETURN(pg_param_types,
                   Transformer::BuildPgParameterTypeList(
                       *catalog_adapter, gsql_param_types, &num_params));

  // We need null-termination on the SQL expression, which absl::string_view
  // doesn't guarantee.
  std::string original_sql(params.sql_expression());
  Query* pg_query = nullptr;
  if (is_function_body) {
    GOOGLESQL_ASSIGN_OR_RETURN(pg_query, CheckedPgParseAnalyzeFunctionBody(
                                   raw_stmt, original_sql.c_str(),
                                   &pg_param_types, &num_params));
  } else {
    GOOGLESQL_ASSIGN_OR_RETURN(
        pg_query, CheckedPgParseAnalyzeVarparams(raw_stmt, original_sql.c_str(),
                                                 &pg_param_types, &num_params));
  }
  GOOGLESQL_RET_CHECK_NE(pg_query, nullptr) << "analyzed query not found";

  if (progress != nullptr) {
    *progress = interfaces::TranslationProgress::ANALYZER;
  }
  if (params.pg_query_callback()) {
    GOOGLESQL_RETURN_IF_ERROR(params.pg_query_callback()(pg_query));
  }

  // Perform a rewrite for simple SRF in SELECT cases.
  if (IsSimpleSrfInSelect(pg_query)) {
    if (is_function_body) {
      return absl::UnimplementedError(
          "Set returning expressions in CREATE FUNCTION statements are not "
          "supported.");
    }
    GOOGLESQL_RETURN_IF_ERROR(RewriteSimpleSrfInSelect(pg_query));
  }

  auto transformer = std::make_unique<postgres_translator::ForwardTransformer>(
      catalog_adapter_holder->ReleaseCatalogAdapter(), params.type_factory(),
      input_arguments, is_function_body);
  GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedStatement> stmt,
                   transformer->BuildGsqlResolvedStatement(*pg_query));

  gsql_param_types = transformer->query_parameter_types();

    googlesql::Validator validator(
        params.googlesql_analyzer_options().language());

    if (is_function_body) {
      GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedCreateFunctionStmt>
                           create_function_stmt,
                       WrapInResolvedCreateFunctionStmt(
                           stmt.get(), input_arguments,
                           transformer->create_func_arg_types()));

      GOOGLESQL_RETURN_IF_ERROR(
          validator.ValidateResolvedStatement(create_function_stmt.get()));
    } else {
      GOOGLESQL_RETURN_IF_ERROR(validator.ValidateResolvedStatement(stmt.get()));
    }

  int max_column_id = transformer->catalog_adapter().max_column_id();

  if (progress != nullptr) {
    *progress = interfaces::TranslationProgress::COMPLETE;
  }

  // The forward transformer may modify the query tree so the deparser should be
  // called after forward transformation.
  if (query_deparser_callback) {
    catalog_adapter_holder.reset();
    GOOGLESQL_ASSIGN_OR_RETURN(
        catalog_adapter_holder,
        CatalogAdapterHolder::Create(transformer->ReleaseCatalogAdapter()));
    GOOGLESQL_RETURN_IF_ERROR(query_deparser_callback(pg_query));
  }

  auto analyzer_output = std::make_unique<googlesql::AnalyzerOutput>(
      params.googlesql_analyzer_options().id_string_pool(),
      params.googlesql_analyzer_options().arena(), std::move(stmt),
      googlesql::AnalyzerOutputProperties(),
      /*parser_output=*/nullptr,
      /*deprecation_warnings=*/std::vector<absl::Status>(), gsql_param_types,
      /*undeclared_position_parameters=*/std::vector<const googlesql::Type*>(),
      max_column_id);
  // TODO: Gate this check behind a schema flag.
  if (enable_rewrite) {
    // NOTE: Unnecessary to rewrite the expression for the extracted expression
    // in the create function statement.
    if (!is_function_body) {
      GOOGLESQL_RETURN_IF_ERROR(RewriteTranslatedTree(analyzer_output.get(), params));
    }
  }
  return analyzer_output;
}

absl::Status SpangresTranslator::RewriteTranslatedTree(
    googlesql::AnalyzerOutput* analyzer_output,
    interfaces::TranslateParsedQueryParams& params) {
  auto analyzer_options = params.googlesql_analyzer_options();
  analyzer_options.set_enabled_rewrites({
      googlesql::REWRITE_BUILTIN_FUNCTION_INLINER,
  });
  GOOGLESQL_RET_CHECK_NE(params.type_factory(), nullptr) << "TypeFactory cannot be null";
  return googlesql::RewriteResolvedAst(
      analyzer_options, params.sql_expression(),
      params.engine_provided_catalog(), params.type_factory(),
      *analyzer_output);
}

absl::StatusOr<std::unique_ptr<googlesql::AnalyzerOutput>>
SpangresTranslator::TranslateParsedQuery(
    interfaces::TranslateParsedQueryParams params) {
  return TranslateParsedTree(params, GetParserQueryOutput);
}

absl::StatusOr<interfaces::ExpressionTranslateResult>
SpangresTranslator::TranslateExpression(
    interfaces::TranslateQueryParams params,
    std::optional<absl::string_view> table_name) {
  std::string wrapped_expression;
  // Wrap the expression in SELECT <expression> FROM <table_name>.
  GOOGLESQL_ASSIGN_OR_RETURN(wrapped_expression,
                   WrapExpressionInSelect(params.sql_expression(), table_name));

  // Get the parser to construct a new instance of TranslateQueryParams.
  GOOGLESQL_ASSIGN_OR_RETURN(interfaces::ParserInterface * parser, params.parser());
  interfaces::TranslateQueryParams wrapped_params(
      wrapped_expression, parser, params.engine_provided_catalog(),
      params.TransferEngineBuiltinFunctionCatalog());
  GOOGLESQL_ASSIGN_OR_RETURN(interfaces::ParserSingleOutput parser_single_output,
                   GetQueryParserOutput(wrapped_params));

  // Get the parser output to construct the instance of
  // TranslateParsedQueryParams.
  GOOGLESQL_ASSIGN_OR_RETURN(interfaces::ParserOutput parser_output,
                   std::move(*parser_single_output.mutable_output()));

  return TranslateParsedExpression(
      interfaces::TranslateParsedQueryParamsBuilder(
          std::move(parser_output), {}, params.engine_provided_catalog(),
          wrapped_params.TransferEngineBuiltinFunctionCatalog())
          .SetAnalyzerOptions(params.googlesql_analyzer_options())
          .SetTypeFactory(params.type_factory())
          .Build(),
      table_name);
}

absl::StatusOr<interfaces::ExpressionTranslateResult>
SpangresTranslator::TranslateParsedExpression(
    interfaces::TranslateParsedQueryParams params,
    std::optional<absl::string_view> table_name) {
  static auto expression_deparser = [](std::string* deparsed_expression,
                                       Query* query) -> absl::Status {
    GOOGLESQL_RET_CHECK_NE(query->targetList, nullptr)
        << "Target list should be empty in query";

    // The Pg analyzer may generate two target entries from one expression, for
    // example: `row_number() OVER (ORDER BY a)`. This window function is not
    // supported by the generated column, because it is not for single row.
    //
    // TODO: Ideally, we should use Pg's analyzer to analyze the
    // expression under DDL context, which is controlled by this enum
    // `ParseExprKind`.
    if (list_length(query->targetList) > 1) {
      // TODO: Improve the error messages to include the
      // problematic expression.
      return absl::InvalidArgumentError("Unsupported expression in statement.");
    }
    GOOGLESQL_RET_CHECK(list_length(query->targetList) == 1)
        << "Target list's size should be one";

    void* obj = list_head(query->targetList)->ptr_value;
    Expr* expr = internal::PostgresCastNode(TargetEntry, obj)->expr;
    GOOGLESQL_ASSIGN_OR_RETURN(
        absl::string_view deparsed,
        CheckedPgDeparseExprInQuery(internal::PostgresCastToNode(expr), query));
    // The deparsed expression may have extra parenthesis, this is consistent
    // with how pg_dump printing the schema.
    deparsed_expression->assign(deparsed);
    return absl::OkStatus();
  };

  std::string deparsed_expression;
  std::unique_ptr<googlesql::AnalyzerOutput> analyzer_output;

  // Choose how to get the parsed expression based on the value passed in
  // in the `params`. If serialized_parse_tree() is not null, then use the
  // deserializer to construct parsed tree, otherwise, get the parsed tree
  // from `params` directly.
  std::function<decltype(GetParserQueryOutput)> parser_output_getter;
  if (params.serialized_parse_tree() != nullptr) {
    parser_output_getter =
        std::bind(GetParserExpressionOutput, table_name, std::placeholders::_1,
                  std::placeholders::_2);
  } else {
    parser_output_getter = std::bind(
        GetParserQueryOutput, std::placeholders::_1, std::placeholders::_2);
  }
  GOOGLESQL_ASSIGN_OR_RETURN(
      analyzer_output,
      TranslateParsedTree(params, parser_output_getter,
                          std::bind(expression_deparser, &deparsed_expression,
                                    std::placeholders::_1),
                          // See this function's comment to understand why we
                          // disable the rewriter.
                          /*enable_rewrite=*/false));

  const googlesql::ResolvedStatement* stmt =
      analyzer_output->resolved_statement();
  // Default SQLBuilder will print the ColumnRef by using a random generated
  // column name
  class ColumnRefSQLBuilder: public SQLBuilder {
   public:
    ColumnRefSQLBuilder(SQLBuilder::SQLBuilderOptions options)
        : SQLBuilder(options) {}

    absl::Status VisitResolvedColumnRef(
        const googlesql::ResolvedColumnRef* node) {
      PushQueryFragment(node,
                        // Identifier requires quoteing if necessary.
                        googlesql::ToIdentifierLiteral(node->column().name()));
      return absl::OkStatus();
    }
  };
  ColumnRefSQLBuilder builder{
      SQLBuilder::SQLBuilderOptions(googlesql::PRODUCT_EXTERNAL)};

  const googlesql::ResolvedQueryStmt* query =
      stmt->GetAs<googlesql::ResolvedQueryStmt>();
  // Process and extract the ResolvedExpr from statement.
  const googlesql::ResolvedProjectScan* ps =
      query->query()->GetAs<googlesql::ResolvedProjectScan>();

  // It is possible a parser valid node which supposed to be an expression
  // is actually not a valid expression. Pg relies on analysis phase to catch
  // such invalid input. If the result, after translated by analyzer under
  // SELECT context , not a expression, it must be not a valid expression also
  // in ddl's context like: <CREATE TABLE>.
  // TODO: Fix the error message in google sql analyzer.
  if (ps->expr_list().size() == 1) {
    const googlesql::ResolvedExpr* expr = ps->expr_list(0)->expr();
    GOOGLESQL_RET_CHECK_NE(expr, nullptr) << "Expr in ResolvedExpr should not be null";

    // If the PG analyzer coerced an untyped NULL expression (e.g., DEFAULT
    // NULL) to text/STRING type because it was analyzed in a SELECT statement,
    // we want to simplify it back to an untyped GoogleSQL "NULL".
    // This allows Spanner's DDL compiler to implicitly coerce it to the correct
    // column type. However, we must NOT simplify explicit type-casts (e.g.
    // DEFAULT CAST(NULL AS text)) because they should trigger a type mismatch
    // error in Spanner for PG compatibility. Thus, we deserialize the raw PG
    // AST to verify if it was indeed a raw untyped NULL constant.
    // Note that this has a limition because unwrapping casts would not work
    // for more complex expressions, e.g., `DEFAULT NULL*2`, which is a valid
    // expression in OSS PG but not in Spangres.
    const googlesql::ResolvedExpr* unwrapped = UnwrapCasts(expr);
    if (unwrapped->node_kind() == googlesql::RESOLVED_LITERAL &&
        unwrapped->GetAs<googlesql::ResolvedLiteral>()->value().is_null() &&
        params.serialized_parse_tree() != nullptr) {
      std::unique_ptr<interfaces::PGArena> arena;
      auto arena_status =
          MemoryContextPGArena::Init(GetMemoryReservationManager(params));
      if (arena_status.ok()) {
        arena = std::move(arena_status.value());
        auto raw_expr_or_status =
            DeserializeParseExpression(*params.serialized_parse_tree());
        if (raw_expr_or_status.ok() &&
            IsRawNullConstant(raw_expr_or_status.value())) {
          return interfaces::ExpressionTranslateResult{"NULL", "NULL"};
        }
      }
    }

    GOOGLESQL_RET_CHECK_OK(builder.Process(*expr));

    return interfaces::ExpressionTranslateResult{deparsed_expression,
                                                 builder.sql()};
  }

  if (ps->expr_list_size() == 0 && ps->column_list_size() == 1) {
    // If the expression is just a column reference, there will be no expression
    // list in the resolved query statement.
    return interfaces::ExpressionTranslateResult{
        deparsed_expression,
        googlesql::ToIdentifierLiteral(ps->column_list(0).name())};
  }

  return absl::InvalidArgumentError("Expression in the statement is not valid");
}

absl::StatusOr<interfaces::ParserOutput>
SpangresTranslator::GetParserExpressionOutput(
    std::optional<absl::string_view> table_name,
    interfaces::TranslateParsedQueryParams& params,
    std::unique_ptr<interfaces::PGArena>& arena) {
  GOOGLESQL_RET_CHECK_NE(params.serialized_parse_tree(), nullptr)
      << "Expression can not be null";
  GOOGLESQL_ASSIGN_OR_RETURN(
      arena, MemoryContextPGArena::Init(GetMemoryReservationManager(params)));
  GOOGLESQL_ASSIGN_OR_RETURN(Node * expression,
                   DeserializeParseExpression(*params.serialized_parse_tree()));

  GOOGLESQL_ASSIGN_OR_RETURN(List * parse_tree,
                   WrapExpressionInSelect(expression, table_name));
  return interfaces::ParserOutput(
      parse_tree,
      {.token_locations = {},
       .serialized_parse_tree_size = params.serialized_parse_tree()->size()});
}

absl::StatusOr<std::string> SpangresTranslator::WrapExpressionInSelect(
    absl::string_view expression, std::optional<std::string_view> table_name) {
  // Always quote the table name: $1, otherwise it cause issues, for example:
  // table_name lost the case sensitivity which can cause "table not found".
  static constexpr char select_template_with_table[] = R"(SELECT ($0) from $1)";
  static constexpr char select_template_without_table[] = R"(SELECT ($0))";
  GOOGLESQL_RET_CHECK(!expression.empty()) << "Expression can not be null or empty";
  if (!table_name.has_value()) {
    return absl::Substitute(select_template_without_table, expression);
  }

  std::string quoted_table_name;
  for (absl::string_view name_part : absl::StrSplit(table_name.value(), '.')) {
    if (!quoted_table_name.empty()) {
      quoted_table_name += '.';
    }
    quoted_table_name += absl::Substitute("\"$0\"", name_part);
  }
  return absl::Substitute(select_template_with_table, expression,
                          quoted_table_name);
}

absl::StatusOr<List*> SpangresTranslator::WrapExpressionInSelect(
    Node* expression, std::optional<absl::string_view> table_name) {
  GOOGLESQL_RET_CHECK_NE(expression, nullptr) << "Expression can not be null";

  // List of statements
  GOOGLESQL_ASSIGN_OR_RETURN(RawStmt * raw_stmt, CheckedPgMakeNode(RawStmt));
  GOOGLESQL_ASSIGN_OR_RETURN(List * wrapped_tree,
                   CheckedPgLappend(/*list=*/nullptr, raw_stmt));

  // SELECT
  GOOGLESQL_ASSIGN_OR_RETURN(SelectStmt * select, CheckedPgMakeNode(SelectStmt));
  raw_stmt->stmt = internal::PostgresCastToNode(select);

  // Set expression as SELECT's target
  GOOGLESQL_ASSIGN_OR_RETURN(ResTarget * rt, CheckedPgMakeNode(ResTarget));
  rt->val = expression;
  GOOGLESQL_ASSIGN_OR_RETURN(List * target_list, CheckedPgLappend(/*list=*/nullptr, rt));
  select->targetList = target_list;

  if (table_name.has_value()) {
    // Set table name in SELECT's FROM clause
    GOOGLESQL_ASSIGN_OR_RETURN(RangeVar * relation, CheckedPgMakeNode(RangeVar));
    std::vector<absl::string_view> split_name =
        absl::StrSplit(table_name.value(), '.');
    GOOGLESQL_RET_CHECK(split_name.size() <= 2);
    if (split_name.size() == 1) {
      GOOGLESQL_ASSIGN_OR_RETURN(relation->relname,
                       CheckedPgPstrdup(std::string(split_name[0]).c_str()));
    } else {
      GOOGLESQL_ASSIGN_OR_RETURN(relation->schemaname,
                       CheckedPgPstrdup(std::string(split_name[0]).c_str()));
      GOOGLESQL_ASSIGN_OR_RETURN(relation->relname,
                       CheckedPgPstrdup(std::string(split_name[1]).c_str()));
    }
    GOOGLESQL_ASSIGN_OR_RETURN(List * from_clause, CheckedPgLappend(nullptr, relation));
    RawStmt* raw_stmt =
        internal::PostgresCastNode(RawStmt, linitial(wrapped_tree));
    SelectStmt* select = internal::PostgresCastNode(SelectStmt, raw_stmt->stmt);
    select->fromClause = from_clause;
  }

  return wrapped_tree;
}

absl::StatusOr<bool> SpangresTranslator::IsBuiltinFunction(
    std::unique_ptr<EngineBuiltinFunctionCatalog> builtin_function_catalog,
    absl::string_view function_name) {
  // Check if the function is in the PostgreSQL bootstrap catalog first.
  absl::StatusOr<absl::Span<const FormData_pg_proc* const>> procs =
      PgBootstrapCatalog::Default()->GetProcsByName(function_name);
  if (procs.ok() && !procs.value().empty()) {
    return true;
  }

  // Initialize the engine system catalog if it is not already initialized.
  const googlesql::LanguageOptions language_options;
  GOOGLESQL_ASSIGN_OR_RETURN(bool initialized_catalog,
                   SpangresSystemCatalog::TryInitializeEngineSystemCatalog(
                       std::move(builtin_function_catalog),
                       /*language_options=*/language_options));
  if (initialized_catalog) {
    DLOG(INFO) << "EngineSystemCatalog initialized in IsBuiltinFunction";
  }

  // Check if the function is in the engine system catalog.
  postgres_translator::EngineSystemCatalog* system_catalog =
      SpangresSystemCatalog::GetEngineSystemCatalog();
  GOOGLESQL_RET_CHECK_NE(system_catalog, nullptr)
      << "EngineSystemCatalog is not initialized";
  const googlesql::Function* function = nullptr;
  absl::Status results =
      system_catalog->FindFunction({std::string(function_name)},
                                   /*function=*/&function);
  return results.ok() && function != nullptr;
}

absl::StatusOr<interfaces::ParserSingleOutput>
SpangresTranslator::GetQueryParserOutput(
    interfaces::TranslateQueryParams& params) {
  GOOGLESQL_VLOG(4) << params.sql_expression();
  if (params.sql_expression().size() >
      absl::GetFlag(FLAGS_spangres_sql_length_limit)) {
    return absl::InvalidArgumentError(absl::Substitute(
        "The SQL text is longer than the limit ($0): length = $1",
        absl::GetFlag(FLAGS_spangres_sql_length_limit),
        params.sql_expression().size()));
  }

  interfaces::TranslationProgress* progress =
      params.translation_progress_output();
  if (progress != nullptr) {
    *progress = interfaces::TranslationProgress::NONE;
  }

  GOOGLESQL_RET_CHECK_NE(params.engine_provided_catalog(), nullptr)
      << "GoogleSQL provided catalog cannot be null";

  GOOGLESQL_ASSIGN_OR_RETURN(interfaces::ParserInterface * parser, params.parser());
  GOOGLESQL_RET_CHECK_NE(parser, nullptr);
  interfaces::ParserSingleOutput parser_single_output(ParseQuery(
      parser, params.sql_expression(), GetMemoryReservationManager(params),
      params.parser_statistics_callback()));

  GOOGLESQL_RETURN_IF_ERROR(parser_single_output.output().status());
  if (params.pg_raw_stmt_callback()) {
    List* parse_tree = parser_single_output.output()->parse_tree();
    if (list_length(parse_tree) != 1) {
      return absl::InvalidArgumentError(
          "SQL queries are limited to single statements");
    }
    GOOGLESQL_ASSIGN_OR_RETURN(RawStmt* raw_stmt, CastSingleNodeToRawStmt(parse_tree));
    GOOGLESQL_RETURN_IF_ERROR(params.pg_raw_stmt_callback()(raw_stmt));
  }
  return parser_single_output;
}

absl::StatusOr<interfaces::ExpressionTranslateResult>
SpangresTranslator::TranslateQueryInView(
    interfaces::TranslateQueryParams params) {
  GOOGLESQL_ASSIGN_OR_RETURN(interfaces::ParserSingleOutput parser_single_output,
                   GetQueryParserOutput(params));
  GOOGLESQL_ASSIGN_OR_RETURN(interfaces::ParserOutput parser_output,
                   std::move(*parser_single_output.mutable_output()));
  return TranslateParsedQueryInView(interfaces::TranslateParsedQueryParams(
      std::move(parser_output), params.TransferCommonParams()));
}

absl::StatusOr<interfaces::ExpressionTranslateResult>
SpangresTranslator::TranslateParsedQueryInView(
    interfaces::TranslateParsedQueryParams params) {
  static auto query_deparser = [](std::string* deparsed_query,
                                  Query* query) -> absl::Status {
    GOOGLESQL_RET_CHECK_NE(query, nullptr) << "Query should not be null";
    GOOGLESQL_ASSIGN_OR_RETURN(absl::string_view deparsed, CheckedPgDeparseQuery(query));
    deparsed_query->assign(deparsed);
    return absl::OkStatus();
  };
  std::string deparsed_query;
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::AnalyzerOutput> analyzer_output,
      TranslateParsedTree(
          params, GetParserQueryOutput,
          bind(query_deparser, &deparsed_query, std::placeholders::_1)));

  SQLBuilder builder{
      SQLBuilder::SQLBuilderOptions(googlesql::PRODUCT_EXTERNAL)};
  ViewHintRewriter rewriter;
  GOOGLESQL_RETURN_IF_ERROR(
      analyzer_output.get()->resolved_statement()->Accept(&rewriter));
  GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedStatement> rewritten_stmt,
                   rewriter.ConsumeRootNode<googlesql::ResolvedStatement>());
  GOOGLESQL_RETURN_IF_ERROR(builder.Process(*rewritten_stmt));

  return interfaces::ExpressionTranslateResult{deparsed_query, builder.sql()};
}

absl::StatusOr<interfaces::ExpressionTranslateResult>
SpangresTranslator::TranslateFunctionBody(
    interfaces::TranslateQueryParams params) {
  GOOGLESQL_ASSIGN_OR_RETURN(interfaces::ParserSingleOutput parser_single_output,
                   GetQueryParserOutput(params));
  GOOGLESQL_ASSIGN_OR_RETURN(interfaces::ParserOutput parser_output,
                   std::move(*parser_single_output.mutable_output()));
  return TranslateParsedFunctionBody(interfaces::TranslateParsedQueryParams(
      std::move(parser_output), params.TransferCommonParams()));
}

absl::StatusOr<interfaces::ExpressionTranslateResult>
SpangresTranslator::TranslateParsedFunctionBody(
    interfaces::TranslateParsedQueryParams params) {
  // Deparse the query to standardize the formatting of the string
  auto query_deparser = [&params](std::string* deparsed_query,
                                  Query* query) -> absl::Status {
    GOOGLESQL_RET_CHECK_NE(query, nullptr) << "Query should not be null";
    GOOGLESQL_RET_CHECK_NE(params.function_name, nullptr)
        << "Function name should not be null";
    GOOGLESQL_RET_CHECK(IsA(params.function_name, List))
        << "Function name should be a List, got tag "
        << nodeTag(params.function_name);
    GOOGLESQL_RET_CHECK_GT(list_length(params.function_name), 0)
        << "Function name list should not be empty";
    void* last_name = llast(params.function_name);
    GOOGLESQL_RET_CHECK(last_name != nullptr && IsA(last_name, String))
        << "Function name element should be a non-null String";
    String* last_name_node = static_cast<String*>(last_name);
    GOOGLESQL_RET_CHECK_NE(last_name_node->sval, nullptr)
        << "Function name element should be a non-null String";
    char* func_name = last_name_node->sval;

    GOOGLESQL_ASSIGN_OR_RETURN(
        absl::string_view deparsed,
        CheckedPgDeparseFunctionBody(query, params.input_argument_names,
                                     params.num_input_arguments, func_name));
    // Remove the prefixed "RETURN " from the deparsed query.
    deparsed = absl::StripPrefix(deparsed, "RETURN ");

    deparsed_query->assign(deparsed);
    return absl::OkStatus();
  };

  std::string deparsed_query;
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::AnalyzerOutput> analyzer_output,
      TranslateParsedTree(
          params, GetParserQueryOutput,
          bind(query_deparser, &deparsed_query, std::placeholders::_1),
          /*enable_rewrite=*/true, /*is_function_body=*/true));

  // pull the expression out of the select statement
  const googlesql::ResolvedQueryStmt* query =
      analyzer_output->resolved_statement()
          ->GetAs<googlesql::ResolvedQueryStmt>();
  // Process and extract the ResolvedExpr from statement.
  const googlesql::ResolvedProjectScan* project_scan =
      query->query()->GetAs<googlesql::ResolvedProjectScan>();

  // Note that here for function creation we explicitly execute the statement
  // to take advantage of the input validations found there.
  // TODO: Fix the error message in google sql analyzer.
  GOOGLESQL_RET_CHECK_EQ(project_scan->expr_list().size(), 1)
      << "Expected 1 expression in scan from function body";
  const googlesql::ResolvedExpr* expr = project_scan->expr_list(0)->expr();
  GOOGLESQL_RET_CHECK_NE(expr, nullptr) << "Expr in ResolvedExpr should not be null";

  SQLBuilder builder{
      SQLBuilder::SQLBuilderOptions(googlesql::PRODUCT_EXTERNAL)};
  GOOGLESQL_RETURN_IF_ERROR(builder.Process(*expr));
  GOOGLESQL_ASSIGN_OR_RETURN(std::string sql, builder.GetSql());

  return interfaces::ExpressionTranslateResult{deparsed_query, sql};
}

}  // namespace spangres
}  // namespace postgres_translator
