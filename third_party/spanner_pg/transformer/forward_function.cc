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

#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "googlesql/public/analyzer_options.h"
#include "googlesql/public/function.h"
#include "googlesql/public/function_signature.h"
#include "googlesql/public/id_string.h"
#include "googlesql/public/input_argument_type.h"
#include "googlesql/public/types/type.h"
#include "googlesql/public/value.h"
#include "googlesql/resolved_ast/resolved_ast.h"
#include "absl/container/flat_hash_map.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "absl/strings/str_split.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "third_party/spanner_pg/bootstrap_catalog/bootstrap_catalog.h"
#include "third_party/spanner_pg/catalog/catalog_adapter.h"
#include "third_party/spanner_pg/catalog/engine_system_catalog.h"
#include "third_party/spanner_pg/catalog/function.h"
#include "third_party/spanner_pg/catalog/function_identifier.h"
#include "third_party/spanner_pg/catalog/type.h"
#include "third_party/spanner_pg/interface/bootstrap_catalog_data.pb.h"
#include "third_party/spanner_pg/shims/error_shim.h"
#include "third_party/spanner_pg/transformer/expr_transformer_helper.h"
#include "third_party/spanner_pg/transformer/forward_transformer.h"
#include "third_party/spanner_pg/transformer/transformer_helper.h"
#include "third_party/spanner_pg/util/pg_list_iterators.h"
#include "third_party/spanner_pg/util/postgres.h"
#include "third_party/spanner_pg/src/backend/catalog/pg_type_d.h"
#include "third_party/spanner_pg/src/backend/utils/fmgroids.h"
#include "third_party/spanner_pg/src/include/c.h"
#include "third_party/spanner_pg/src/include/catalog/pg_operator.h"
#include "third_party/spanner_pg/src/include/catalog/pg_proc.h"
#include "third_party/spanner_pg/src/include/nodes/makefuncs.h"
#include "third_party/spanner_pg/src/include/nodes/nodes.h"
#include "third_party/spanner_pg/src/include/nodes/parsenodes.h"
#include "third_party/spanner_pg/src/include/nodes/pg_list.h"
#include "third_party/spanner_pg/src/include/nodes/primnodes.h"
#include "third_party/spanner_pg/src/include/postgres.h"
#include "third_party/spanner_pg/src/include/postgres_ext.h"
#include "googlesql/base/ret_check.h"
#include "googlesql/base/status_macros.h"

namespace postgres_translator {

using ::postgres_translator::internal::PostgresCastNodeTemplate;
using ::postgres_translator::internal::PostgresCastToExpr;
using ::postgres_translator::internal::PostgresConstCastNodeTemplate;
using ::postgres_translator::internal::PostgresConstCastToExpr;

namespace {
absl::StatusOr<std::string> GetInputArgumentTypesString(
    const EngineSystemCatalog* catalog,
    absl::Span<const googlesql::InputArgumentType> input_argument_types) {
  std::vector<std::string> postgres_input_type_names;
  postgres_input_type_names.reserve(input_argument_types.size());
  for (const googlesql::InputArgumentType& input_arg : input_argument_types) {
    const PostgresTypeMapping* pg_type =
        catalog->GetTypeFromReverseMapping(input_arg.type());

    // if we cannot reverse the input type, a null pointer is returned
    // and we skip adding input types in the error message.
    if (pg_type == nullptr) {
      postgres_input_type_names.clear();
      break;
    } else {
      GOOGLESQL_ASSIGN_OR_RETURN(const char* pg_type_name,
                       pg_type->PostgresExternalTypeName());
      postgres_input_type_names.push_back(pg_type_name);
    }
  }

  return absl::StrJoin(postgres_input_type_names.begin(),
                       postgres_input_type_names.end(), ", ");
}
}  // namespace

absl::StatusOr<std::vector<std::unique_ptr<googlesql::ResolvedExpr>>>
ForwardTransformer::BuildGsqlFunctionArgumentList(
    List* args, ExprTransformerInfo* expr_transformer_info) {
  std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list;
  argument_list.reserve(list_length(args));
  for (Expr* arg : StructList<Expr*>(args)) {
    std::unique_ptr<googlesql::ResolvedExpr> arg_expr;
    if (arg->type == T_TargetEntry) {
      // This is an aggregate function argument. Build the argument from
      // the inner expression.
      TargetEntry* target_entry_arg =
          internal::PostgresCastNode(TargetEntry, arg);
      if (target_entry_arg->resjunk) {
        // resjunk is set to true for ORDER BY arguments. ORDER BY in functions
        // is only legal in aggregate functions; this argument is handled by
        // ForwardTransformer::BuildGsqlResolvedAggregateFunctionCall.
        continue;
      }

      GOOGLESQL_ASSIGN_OR_RETURN(arg_expr,
                       BuildGsqlResolvedExpr(*target_entry_arg->expr,
                                             expr_transformer_info));
    } else if (arg->type == T_NamedArgExpr) {
      return absl::InvalidArgumentError(
          "NamedArgExpr is not supported in this context");
    } else {
      GOOGLESQL_ASSIGN_OR_RETURN(arg_expr,
                       BuildGsqlResolvedExpr(*arg, expr_transformer_info));
    }
    argument_list.push_back(std::move(arg_expr));
  }
  return argument_list;
}

absl::StatusOr<std::vector<std::unique_ptr<googlesql::ResolvedExpr>>>
ForwardTransformer::BuildGsqlFunctionArgumentList(
    const PgProcData& proc_data, List* args,
    ExprTransformerInfo* expr_transformer_info) {
  std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list;

  // Named arguments can be out of order but the NamedArgExpr will have the
  // correct position. We need to build a map of the position to the argument
  // so we can build the argument list in the correct order.
  absl::flat_hash_map<size_t, std::unique_ptr<googlesql::ResolvedExpr>>
      arg_index_to_expr;
  size_t positional_index = 0;
  for (Expr* arg : StructList<Expr*>(args)) {
    if (arg->type == T_TargetEntry) {
      return absl::InvalidArgumentError(
          "TargetEntry is not supported in this context");
    } else if (arg->type == T_NamedArgExpr) {
      NamedArgExpr* named_arg_expr =
          internal::PostgresCastNode(NamedArgExpr, arg);
      GOOGLESQL_ASSIGN_OR_RETURN(
          arg_index_to_expr[named_arg_expr->argnumber],
          BuildGsqlResolvedExpr(*named_arg_expr->arg, expr_transformer_info));
    } else {
      GOOGLESQL_ASSIGN_OR_RETURN(arg_index_to_expr[positional_index++],
                       BuildGsqlResolvedExpr(*arg, expr_transformer_info));
    }
  }

  std::vector<std::string> arg_defaults;
  if (proc_data.has_proargdefaults()) {
    arg_defaults = absl::StrSplit(proc_data.proargdefaults(), ", ");
  }

  // Builds the argument list. Default values will be inserted if the number of
  // arguments is less than the number of arguments in the function signature.
  int total_arguments = proc_data.pronargs() > list_length(args) ?
      proc_data.pronargs() : list_length(args);
  argument_list.reserve(total_arguments);
  for (int i = 0; i < total_arguments; ++i) {
    if (!arg_index_to_expr.contains(i)) {
      if (!proc_data.has_proargdefaults()) {
        return absl::InvalidArgumentError(
            absl::StrCat("Function argument ", i, " is missing"));
      }
      const int8_t default_index =
          i - (proc_data.pronargs() - proc_data.pronargdefaults());
      GOOGLESQL_RET_CHECK_GE(default_index, 0);
      GOOGLESQL_RET_CHECK_LT(default_index, arg_defaults.size());
      const std::string& default_value = arg_defaults[default_index];
      const Oid arg_type = proc_data.proargtypes(i);
      GOOGLESQL_ASSIGN_OR_RETURN(arg_index_to_expr[i],
                       BuildGsqlResolvedLiteralForDefaultArgument(
                           arg_type, default_value));
    }
    argument_list.push_back(std::move(arg_index_to_expr[i]));
  }
  return argument_list;
}

absl::StatusOr<std::vector<std::unique_ptr<googlesql::ResolvedExpr>>>
ForwardTransformer::BuildGsqlFunctionArgumentList(
    const FormData_pg_proc* pg_proc,
    const googlesql::FunctionSignature* signature, List* args,
    ExprTransformerInfo* expr_transformer_info) {
  std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list;

  // Named arguments can be out of order but the NamedArgExpr will have the
  // correct position. We need to build a map of the position to the argument
  // so we can build the argument list in the correct order.
  absl::flat_hash_map<size_t, std::unique_ptr<googlesql::ResolvedExpr>>
      arg_index_to_expr;
  size_t positional_index = 0;
  for (Expr* arg : StructList<Expr*>(args)) {
    if (arg->type == T_TargetEntry) {
      return absl::InvalidArgumentError(
          "TargetEntry is not supported in this context");
    } else if (arg->type == T_NamedArgExpr) {
      NamedArgExpr* named_arg_expr =
          internal::PostgresCastNode(NamedArgExpr, arg);
      GOOGLESQL_ASSIGN_OR_RETURN(
          arg_index_to_expr[named_arg_expr->argnumber],
          BuildGsqlResolvedExpr(*named_arg_expr->arg, expr_transformer_info));
    } else {
      GOOGLESQL_ASSIGN_OR_RETURN(arg_index_to_expr[positional_index++],
                       BuildGsqlResolvedExpr(*arg, expr_transformer_info));
    }
  }

  // Builds the argument list. Default values will be inserted if the number of
  // arguments is less than the number of arguments in the function signature.
  int total_arguments = pg_proc->pronargs > list_length(args)
                            ? pg_proc->pronargs
                            : list_length(args);
  argument_list.reserve(total_arguments);
  for (int i = 0; i < total_arguments; ++i) {
    if (!arg_index_to_expr.contains(i)) {
      GOOGLESQL_RET_CHECK_LT(i, signature->arguments().size());
      const auto& arg_type = signature->argument(i);
      if (!arg_type.HasDefault()) {
        return absl::InvalidArgumentError(absl::StrCat(
            "Function argument ", i, " is missing and has no default value"));
      }
      const std::optional<googlesql::Value>& default_value =
          arg_type.GetDefault();
      GOOGLESQL_RET_CHECK(default_value.has_value());
      arg_index_to_expr[i] =
          googlesql::MakeResolvedLiteral(default_value.value());
    }
    argument_list.push_back(std::move(arg_index_to_expr[i]));
  }
  return argument_list;
}

absl::StatusOr<
    std::vector<std::unique_ptr<const googlesql::ResolvedOrderByItem>>>
ForwardTransformer::BuildGsqlAggregateOrderByList(
    List* sortClause,
    const std::vector<std::unique_ptr<googlesql::ResolvedExpr>>& arguments,
    ExprTransformerInfo* expr_transformer_info) {
  std::vector<OrderByItemTransformInfo> order_by_item_transform_info_list;
  order_by_item_transform_info_list.reserve(list_length(sortClause));
  for (SortGroupClause* sort_item : StructList<SortGroupClause*>(sortClause)) {
    GOOGLESQL_ASSIGN_OR_RETURN(OrderByItemTransformInfo order_by_item,
                     BuildGsqlOrderByItem(*sort_item, expr_transformer_info));
    order_by_item_transform_info_list.emplace_back(std::move(order_by_item));
  }
  GOOGLESQL_RETURN_IF_ERROR(FinalizeOrderByTransformState(
      &order_by_item_transform_info_list,
      expr_transformer_info->transformer_info
          ->select_list_columns_to_compute_before_aggregation()));

  // For each ORDER BY item, wrap it in a ColumnRef and build a
  // ResolvedOrderByItem.
  std::vector<std::unique_ptr<const googlesql::ResolvedOrderByItem>>
      order_by_item_list;
  for (const OrderByItemTransformInfo& order_by_item :
       order_by_item_transform_info_list) {
    googlesql::ResolvedColumn order_by_column;
    if (order_by_item.select_list_index == 0) {
      order_by_column = order_by_item.order_column;
    } else {
      GOOGLESQL_RET_CHECK_LT(order_by_item.select_list_index - 1, arguments.size());
      const auto& expr = arguments[order_by_item.select_list_index - 1];
      if (!expr->Is<googlesql::ResolvedColumnRef>()) {
        return absl::InvalidArgumentError(
            "Aggregate function calls with an expression input can not have an "
            "identical expression in the ORDER BY clause");
      }
      order_by_column = expr->GetAs<googlesql::ResolvedColumnRef>()->column();
    }

    GOOGLESQL_ASSIGN_OR_RETURN(
        std::unique_ptr<const googlesql::ResolvedColumnRef> resolved_column_ref,
        BuildGsqlResolvedColumnRef(order_by_column));
    order_by_item_list.push_back(googlesql::MakeResolvedOrderByItem(
        std::move(resolved_column_ref), /*collation_name=*/nullptr,
        order_by_item.is_descending, order_by_item.null_order));
  }

  return order_by_item_list;
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedLiteral>>
ForwardTransformer::BuildGsqlResolvedLiteralForDefaultArgument(
    Oid arg_type, const std::string& default_value) {
  const PostgresTypeMapping* type_mapping =
      catalog_adapter_->GetEngineSystemCatalog()->GetType(arg_type);
  if (type_mapping == nullptr) {
    return absl::InvalidArgumentError(
        absl::StrCat(
            "Function argument type with OID ", arg_type, " is not supported"));
  }

  // The default value is expected to be in the format of "literal::type".
  std::vector<std::string> default_value_parts =
      absl::StrSplit(default_value, "::");
  GOOGLESQL_RET_CHECK_EQ(default_value_parts.size(), 2);
  const std::string& default_literal = default_value_parts.front();
  const std::string& expected_type_name = default_value_parts.back();

  GOOGLESQL_ASSIGN_OR_RETURN(auto type_name,
                   type_mapping->PostgresExternalTypeName());
  if (type_name != expected_type_name) {
    return absl::InvalidArgumentError(
        absl::StrCat(
            "Function argument type ", type_name, " does not match default ",
            "value type of ", expected_type_name));
  }
  GOOGLESQL_ASSIGN_OR_RETURN(googlesql::Value gsql_value,
                   type_mapping->MakeGsqlValueFromStringConst(default_literal));
  return googlesql::MakeResolvedLiteral(gsql_value);
}

std::vector<googlesql::InputArgumentType>
ForwardTransformer::GetInputArgumentTypes(
    const std::vector<std::unique_ptr<googlesql::ResolvedExpr>>& argument_list)
    const {
  std::vector<googlesql::InputArgumentType> input_argument_types;
  input_argument_types.reserve(argument_list.size());
  for (const std::unique_ptr<googlesql::ResolvedExpr>& argument :
       argument_list) {
    input_argument_types.emplace_back(argument->type());
  }
  return input_argument_types;
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
ForwardTransformer::MakeResolvedFunctionCall(
    FunctionAndSignature function_and_signature,
    std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list) {
  googlesql::ResolvedFunctionCallBase::ErrorMode error_mode =
      googlesql::ResolvedFunctionCallBase::DEFAULT_ERROR_MODE;
  return googlesql::MakeResolvedFunctionCall(
      function_and_signature.signature().result_type().type(),
      function_and_signature.function(), function_and_signature.signature(),
      std::move(argument_list), error_mode);
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
ForwardTransformer::BuildGsqlResolvedFunctionCall(
    Oid funcid, List* args, ExprTransformerInfo* expr_transformer_info) {
  // Sanity check: if this is a TVF, it's not supported in this context.
  // Without this check, we will assume it's a builtin, fail to find it, and
  // return an internal error.
  auto tvf = catalog_adapter().GetTVFFromOid(funcid);
  if (tvf.ok()) {
    return absl::InvalidArgumentError(
        absl::StrCat("Function call ", tvf.value()->Name(),
                     " is unsupported in this context"));
  }

  auto udf_catalog_entry = catalog_adapter_->GetUDFFromOid(funcid);
  if (udf_catalog_entry.ok()) {
    const googlesql::Function* udf = udf_catalog_entry.value();
    // Currently don't support overloading UDFs.
    GOOGLESQL_RET_CHECK_EQ(udf->NumSignatures(), 1)
        << "UDF " << udf->Name() << " has multiple signatures";
    const googlesql::FunctionSignature* signature = udf->GetSignature(0);

    GOOGLESQL_ASSIGN_OR_RETURN(auto proc_data,
                     catalog_adapter_->GetUDFProcFromOid(funcid));
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list,
        BuildGsqlFunctionArgumentList(proc_data, signature, args,
                                      expr_transformer_info));
    std::vector<googlesql::InputArgumentType> input_argument_types =
        GetInputArgumentTypes(argument_list);

    // Get a concrete signature for the UDF.
    std::unique_ptr<googlesql::FunctionSignature> result_signature;
    if (!catalog_adapter_->GetEngineSystemCatalog()->SignatureMatches(
            input_argument_types, *signature, &result_signature,
            catalog_adapter_->analyzer_options().language())) {
      return absl::InvalidArgumentError(absl::StrCat(
          "Function call ", udf->Name(),
          " has no signature matching the provided argument types"));
    }
    GOOGLESQL_RET_CHECK(result_signature->IsConcrete());
    FunctionAndSignature function_and_signature =
        FunctionAndSignature(udf, *result_signature);
    return MakeResolvedFunctionCall(function_and_signature,
                                    std::move(argument_list));
  }

  // Check if there is a custom error message for this function.
  GOOGLESQL_RETURN_IF_ERROR(
      catalog_adapter_->GetEngineSystemCatalog()->GetCustomErrorForProc(
          funcid));

  std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list;

  // Lookup if the input funcid is a comparison (=, <=, <, etc). If so, handle
  // by transforming the input argument with GetResolvedExpForComparison.
  std::optional<Oid> mapped_funcid = GetMappedOidForComparisonFuncid(funcid);
  if (mapped_funcid.has_value()) {
    funcid = mapped_funcid.value();
    GOOGLESQL_ASSIGN_OR_RETURN(
        argument_list,
        BuildGsqlFunctionArgumentList(args, expr_transformer_info));
    // When `use_googlesql_double_comparison_` is enabled, `mapped_funcid` only
    // has a value for cross-type float4/float8 comparisons (which are remapped
    // to `F_FLOAT8*`), so any float4 operand must be cast to float8.
    for (std::unique_ptr<googlesql::ResolvedExpr>& arg : argument_list) {
      GOOGLESQL_ASSIGN_OR_RETURN(
          arg, GetResolvedExprForComparison(std::move(arg),
                                            /*cast_float_to_double=*/true));
    }
  } else {
    // Build argument list with named and default argument support.
    GOOGLESQL_ASSIGN_OR_RETURN(auto proc_proto,
                     PgBootstrapCatalog::Default()->GetProcProto(funcid));

      // The following code is a workaround to support LIKE ... ESCAPE '\'.
      // Currently, we do not support the `like_escape` function, see
      // b/455382891 for more context. Basically, we are transforming
      // `textlike(arg1, like_escape(arg2, '\'))` to `textlike(arg1, arg2)`. If
      // the escape character is not '\', we will return an error.
      if ((funcid == F_TEXTLIKE || funcid == F_TEXTICLIKE) &&
          list_length(args) == 2) {
        // The first argument of `textlike` is T_Var and its second
        // argument can be a T_Const or T_FuncExpr.
        Node* second_arg = internal::PostgresCastToNode(lsecond(args));
        if (second_arg->type == T_FuncExpr) {
          FuncExpr* func_expr = PostgresCastNode(FuncExpr, second_arg);

          if (func_expr->funcid == F_LIKE_ESCAPE_TEXT_TEXT &&
              list_length(func_expr->args) == 2) {
            Node* arg_escape =
                internal::PostgresCastToNode(lsecond(func_expr->args));
            if (arg_escape->type != T_Const) {
              return absl::InvalidArgumentError(
                  "Invalid escape character. Currently only backslash "
                  "constant '\\' is supported.");
            }
            const Const* escape_const = PostgresCastNode(Const, arg_escape);
            GOOGLESQL_ASSIGN_OR_RETURN(googlesql::Value escape_value,
                             catalog_adapter_->GetEngineSystemCatalog()
                                 ->GetType(escape_const->consttype)
                                 ->MakeGsqlValue(escape_const));
            if (escape_value.is_null()) {
              return absl::InvalidArgumentError(
                  absl::StrCat("Invalid escape character: NULL. Currently only "
                               "backslash constant '\\' is supported."));
            }
            if (escape_value.type_kind() == googlesql::TYPE_STRING) {
              if (escape_value.string_value() == "\\") {
                // Replace the second argument of `textlike` (`like_escape`
                // function) with the first argument of `like_escape` (the
                // pattern to search).
                args->elements[1] = func_expr->args->elements[0];
              } else {
                return absl::InvalidArgumentError(absl::StrCat(
                    "Invalid escape character: '", escape_value.string_value(),
                    "'. Currently only backslash constant '\\' is supported."));
              }
            }
          }
        }
      }
    GOOGLESQL_ASSIGN_OR_RETURN(argument_list,
                     BuildGsqlFunctionArgumentList(*proc_proto, args,
                                                   expr_transformer_info));
  }

  // Look up the function and signature.
  std::vector<googlesql::InputArgumentType> input_argument_types =
      GetInputArgumentTypes(argument_list);
  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          funcid, input_argument_types,
          catalog_adapter_->analyzer_options().language()));

  return MakeResolvedFunctionCall(function_and_signature,
                                  std::move(argument_list));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
ForwardTransformer::BuildGsqlResolvedFunctionCall(
    const FuncExpr& func, ExprTransformerInfo* expr_transformer_info) {
  if (IsSetReturningFunction(&func.xpr)) {
    return absl::InvalidArgumentError(
        "Set-returning functions are not allowed in scalar expressions");
  }
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::ResolvedFunctionCall> function_call,
      BuildGsqlResolvedFunctionCall(func.funcid, func.args,
                                    expr_transformer_info));
  if (func.functionHints) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::vector<std::unique_ptr<const googlesql::ResolvedOption>> hint_list,
        BuildGsqlResolvedOptionList(*func.functionHints,
                                    &empty_var_index_scope_));
    function_call->set_hint_list(std::move(hint_list));
  }
  return function_call;
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
ForwardTransformer::BuildGsqlResolvedFunctionCall(
    const OpExpr& op, ExprTransformerInfo* expr_transformer_info) {
  return BuildGsqlResolvedFunctionCall(op.opfuncid, op.args,
                                       expr_transformer_info);
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
ForwardTransformer::BuildGsqlSubstrFunctionCall(
    std::unique_ptr<googlesql::ResolvedExpr> value, int length) {
  // Get the PostgreSQL oid for substr.
  constexpr absl::string_view pg_catalog_name = "pg_catalog";
  constexpr absl::string_view function_name = "substr";
  std::vector<Oid> function_input_types = {TEXTOID, INT8OID, INT8OID};
  GOOGLESQL_ASSIGN_OR_RETURN(Oid substring_oid,
                   PgBootstrapCatalog::Default()->GetProcOid(
                       pg_catalog_name, function_name, function_input_types));

  // Build the argument list for the function call substr(value, 0, length);
  Const* position_const;
  GOOGLESQL_ASSIGN_OR_RETURN(position_const,
                   internal::makeScalarConst(INT8OID, Int64GetDatum(0),
                                             /*constisnull=*/false));
  GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedLiteral> position_literal,
                   BuildGsqlResolvedLiteral(*position_const));
  Const* length_const;
  GOOGLESQL_ASSIGN_OR_RETURN(length_const,
                   internal::makeScalarConst(INT8OID, Int64GetDatum(length),
                                             /*constisnull=*/false));
  GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedLiteral> length_literal,
                   BuildGsqlResolvedLiteral(*length_const));
  std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list;
  argument_list.reserve(3);
  argument_list.push_back(std::move(value));
  argument_list.push_back(std::move(position_literal));
  argument_list.push_back(std::move(length_literal));

  // Look up the function and signature.
  std::vector<googlesql::InputArgumentType> input_argument_types =
      GetInputArgumentTypes(argument_list);
  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          substring_oid, input_argument_types,
          catalog_adapter_->analyzer_options().language()));

  return MakeResolvedFunctionCall(function_and_signature,
                                  std::move(argument_list));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
ForwardTransformer::BuildGsqlResolvedAggregateFunctionCall(
    const Aggref& agg_function, ExprTransformerInfo* expr_transformer_info) {
  if (!expr_transformer_info->allows_aggregation) {
    return absl::InvalidArgumentError(
        absl::StrCat("Aggregate functions are not supported in ",
                     expr_transformer_info->clause_name));
  }

  GOOGLESQL_RETURN_IF_ERROR(CheckForUnsupportedFields(
      agg_function.aggfilter, "Aggregate functions", "FILTER clauses"));

  // Construct a local ExprTransformerInfo whose var_index_scope is the
  // aggregate var_index_scope so that the aggregate function arguments will
  // be transformed against the correct scope.
  ExprTransformerInfo local_expr_transformer_info(
      expr_transformer_info, expr_transformer_info->aggregate_var_index_scope,
      expr_transformer_info->clause_name);
  // When resolving arguments of aggregation functions, we resolve
  // against pre-grouped versions of columns only.
  local_expr_transformer_info.use_post_grouping_columns = false;

  Oid funcid = agg_function.aggfnoid;

  // Transform the input arguments.
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list,
      BuildGsqlFunctionArgumentList(agg_function.args,
                                    &local_expr_transformer_info));

  // Look up the function and signature.
  std::vector<googlesql::InputArgumentType> input_argument_types =
      GetInputArgumentTypes(argument_list);
  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          funcid, input_argument_types,
          catalog_adapter_->analyzer_options().language()));

  if (agg_function.aggorder != nullptr &&
      !function_and_signature.function()->SupportsOrderingArguments()) {
    return absl::UnimplementedError(
        absl::StrCat("ORDER BY in aggregate function ",
                     function_and_signature.function()->Name(),
                     " which does not support ordering."));
  }

  // Set aggregation to true.
  local_expr_transformer_info.has_aggregation = true;

  // Construct the aggregate function call.
  googlesql::ResolvedFunctionCallBase::ErrorMode error_mode =
      googlesql::ResolvedFunctionCallBase::DEFAULT_ERROR_MODE;
  googlesql::ResolvedNonScalarFunctionCallBase::NullHandlingModifier
      null_handling_modifier =
          googlesql::ResolvedNonScalarFunctionCallBase::DEFAULT_NULL_HANDLING;

  auto temporary_index_to_targetentry_map =
      TemporaryVectorElement(ressortgroupref_to_target_entry_maps_);
  GOOGLESQL_RETURN_IF_ERROR(BuildSortGroupIndexToTargetEntryMap(agg_function.args));
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::vector<std::unique_ptr<const googlesql::ResolvedOrderByItem>>
          order_by_item_list,
      BuildGsqlAggregateOrderByList(agg_function.aggorder, argument_list,
                                    &local_expr_transformer_info));
  auto resolved_function_call = googlesql::MakeResolvedAggregateFunctionCall(
      function_and_signature.signature().result_type().type(),
      function_and_signature.function(), function_and_signature.signature(),
      std::move(argument_list), error_mode,
      /*distinct=*/agg_function.aggdistinct != nullptr, null_handling_modifier,
      /*having_modifier=*/nullptr, std::move(order_by_item_list),
      /*limit=*/nullptr);
  if (agg_function.functionHints) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::vector<std::unique_ptr<const googlesql::ResolvedOption>> hint_list,
        BuildGsqlResolvedOptionList(*agg_function.functionHints,
                                    &empty_var_index_scope_));
    resolved_function_call->set_hint_list(std::move(hint_list));
  }

  // Track the computed column in TransformerInfo.
  // Modeled after GoogleSQL's FinishResolvingAggregateFunction.
  // If this aggregate function call is the top level function call in
  // expr_transformer_info and it has an alias, then use that alias.
  // Otherwise create an internal alias for this expression.
  googlesql::IdString alias = GetColumnAliasForTopLevelExpression(
      expr_transformer_info, PostgresConstCastToExpr(&agg_function));
  if (alias.empty()) {
    alias = catalog_adapter_->analyzer_options().id_string_pool()->Make(
        absl::StrCat("$agg", expr_transformer_info->transformer_info
                                     ->aggregate_columns_to_compute()
                                     .size() +
                                 1));
  }
  return BuildGsqlAggregateColumnRef(alias, &agg_function,
                                     std::move(resolved_function_call),
                                     expr_transformer_info->transformer_info);
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
ForwardTransformer::BuildGsqlResolvedFunctionCall(
    NodeTag expr_node_tag, List* args,
    ExprTransformerInfo* expr_transformer_info) {
  // Transform the input arguments.
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list,
      BuildGsqlFunctionArgumentList(args, expr_transformer_info));

  // Look up the function and signature.
  std::vector<googlesql::InputArgumentType> input_argument_types =
      GetInputArgumentTypes(argument_list);
  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          PostgresExprIdentifier::Expr(expr_node_tag), input_argument_types,
          catalog_adapter_->analyzer_options().language()));

  return MakeResolvedFunctionCall(function_and_signature,
                                  std::move(argument_list));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
ForwardTransformer::BuildGsqlResolvedCaseFunctionCall(
    const CaseExpr& case_expr, ExprTransformerInfo* expr_transformer_info) {
  if (case_expr.arg != nullptr) {
    return BuildGsqlResolvedCaseWithValueFunctionCall(case_expr,
                                                      expr_transformer_info);
  } else {
    return BuildGsqlResolvedCaseNoValueFunctionCall(case_expr,
                                                    expr_transformer_info);
  }
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
ForwardTransformer::BuildGsqlResolvedCaseNoValueFunctionCall(
    const CaseExpr& case_expr, ExprTransformerInfo* expr_transformer_info) {
  // Check that the CaseExpr arg is null.
  GOOGLESQL_RET_CHECK(case_expr.arg == nullptr);

  // Build the argument list here because each CaseWhen expr expands to two
  // GoogleSQL input arguments.
  std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list;

  // Transform the WHEN expression and then THEN expression.
  for (CaseWhen* case_when : StructList<CaseWhen*>(case_expr.args)) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::unique_ptr<googlesql::ResolvedExpr> when_expr,
        BuildGsqlResolvedExpr(*case_when->expr, expr_transformer_info));
    argument_list.push_back(std::move(when_expr));
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::unique_ptr<googlesql::ResolvedExpr> result_expr,
        BuildGsqlResolvedExpr(*case_when->result, expr_transformer_info));
    argument_list.push_back(std::move(result_expr));
  }
  // Add the ELSE clause as an input argument.
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::ResolvedExpr> expr,
      BuildGsqlResolvedExpr(*case_expr.defresult, expr_transformer_info));
  argument_list.push_back(std::move(expr));

  // Look up the function and signature.
  std::vector<googlesql::InputArgumentType> input_argument_types =
      GetInputArgumentTypes(argument_list);
  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          PostgresExprIdentifier::CaseExpr(/*case_has_testexpr=*/false),
          input_argument_types,
          catalog_adapter_->analyzer_options().language()));

  return MakeResolvedFunctionCall(function_and_signature,
                                  std::move(argument_list));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
ForwardTransformer::BuildGsqlResolvedCaseWithValueFunctionCall(
    const CaseExpr& case_expr, ExprTransformerInfo* expr_transformer_info) {
  // Check that the CaseExpr arg is not null.
  GOOGLESQL_RET_CHECK(case_expr.arg != nullptr);

  // Building an argument list.
  std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list;

  // First item in the argument list is the CASE expression arg.
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::ResolvedExpr> arg_expr,
      BuildGsqlResolvedExpr(*case_expr.arg, expr_transformer_info));
  const googlesql::Type* value_type = arg_expr->type();
  // PostgreSQL already coerces the CASE expression and WHEN clauses to a
  // common type (verified by `expr_arg->type() != value_type` below), so
  // cross-type float4/float8 comparisons cannot occur here.
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::ResolvedExpr> mapped_arg_expr,
      GetResolvedExprForComparison(std::move(arg_expr),
                                   /*cast_float_to_double=*/false));
  argument_list.push_back(std::move(mapped_arg_expr));
  // The following arguments are pairs of (WHEN ... THEN) values
  for (CaseWhen* case_when : StructList<CaseWhen*>(case_expr.args)) {
    GOOGLESQL_RET_CHECK(IsA(case_when->expr, OpExpr));
    OpExpr* case_op_expr = internal::PostgresCastNode(OpExpr, case_when->expr);

    // PostgreSQL represents the WHEN clause as an OpExpr that is the equivalent
    // of `<value> = <when_arg>`. GoogleSQL includes <when_arg> in the function
    // parameter list, but does not repeat <value> and it does not have the '='
    // operator. Extract <when_arg> from the PostgreSQL OpExpr, transform it,
    // and add it to the argument list.
    Expr* when_arg = PostgresCastToExpr(lsecond(case_op_expr->args));

    GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedExpr> expr_arg,
                     BuildGsqlResolvedExpr(*when_arg, expr_transformer_info));
    if (expr_arg->type() != value_type) {
      return absl::InvalidArgumentError(
          "CASE expression and WHEN clauses must have the same type");
    }
    // `expr_arg` and `arg_expr` are guaranteed to have the same type, so
    // cross-type float4/float8 coercion is not needed.
    GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedExpr> mapped_expr_arg,
                     GetResolvedExprForComparison(
                         std::move(expr_arg), /*cast_float_to_double=*/false));
    argument_list.push_back(std::move(mapped_expr_arg));

    // Transform the THEN value and add it to the argument list.
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::unique_ptr<googlesql::ResolvedExpr> result_expr,
        BuildGsqlResolvedExpr(*case_when->result, expr_transformer_info));
    argument_list.push_back(std::move(result_expr));
  }
  // Add the ELSE clause as an input argument.
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::ResolvedExpr> expr,
      BuildGsqlResolvedExpr(*case_expr.defresult, expr_transformer_info));
  argument_list.push_back(std::move(expr));

  // Look up the function and signature.
  std::vector<googlesql::InputArgumentType> input_argument_types =
      GetInputArgumentTypes(argument_list);
  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          PostgresExprIdentifier::CaseExpr(/*case_has_testexpr=*/true),
          input_argument_types,
          catalog_adapter_->analyzer_options().language()));

  return MakeResolvedFunctionCall(function_and_signature,
                                  std::move(argument_list));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
ForwardTransformer::BuildGsqlResolvedBoolFunctionCall(
    const BoolExpr& bool_expr, ExprTransformerInfo* expr_transformer_info) {
  // Transform the input arguments.
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list,
      BuildGsqlFunctionArgumentList(bool_expr.args, expr_transformer_info));

  // Look up the function and signature.
  std::vector<googlesql::InputArgumentType> input_argument_types =
      GetInputArgumentTypes(argument_list);
  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          PostgresExprIdentifier::BoolExpr(bool_expr.boolop),
          input_argument_types,
          catalog_adapter_->analyzer_options().language()));

  return MakeResolvedFunctionCall(function_and_signature,
                                  std::move(argument_list));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
ForwardTransformer::BuildGsqlResolvedNotFunctionCall(
    std::unique_ptr<googlesql::ResolvedExpr> arg) {
  std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list;
  argument_list.push_back(std::move(arg));

  // Look up the function and signature for NOT.
  std::vector<googlesql::InputArgumentType> input_argument_types =
      GetInputArgumentTypes(argument_list);
  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          PostgresExprIdentifier::BoolExpr(NOT_EXPR), input_argument_types,
          catalog_adapter_->analyzer_options().language()));

  return MakeResolvedFunctionCall(function_and_signature,
                                  std::move(argument_list));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
ForwardTransformer::BuildGsqlResolvedGreatestLeastFunctionCall(
    const MinMaxExpr& min_max_expr,
    ExprTransformerInfo* expr_transformer_info) {
  // Transform the input arguments.
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list,
      BuildGsqlFunctionArgumentList(min_max_expr.args, expr_transformer_info));

  // Look up the function and signature.
  std::vector<googlesql::InputArgumentType> input_argument_types =
      GetInputArgumentTypes(argument_list);
  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          PostgresExprIdentifier::MinMaxExpr(min_max_expr.op),
          input_argument_types,
          catalog_adapter_->analyzer_options().language()));

  return MakeResolvedFunctionCall(function_and_signature,
                                  std::move(argument_list));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
ForwardTransformer::BuildGsqlResolvedNullTestFunctionCall(
    const NullTest& null_test, ExprTransformerInfo* expr_transformer_info) {
  if (null_test.argisrow) {
    return absl::UnimplementedError(
        "Field-by-field full row null checks are not supported.");
  }

  // If IS_NOT_NULL(value), rewrite the query to NOT(IS_NULL(value)).
  if (null_test.nulltesttype == IS_NOT_NULL) {
    NullTest* is_null_test;
    GOOGLESQL_ASSIGN_OR_RETURN(is_null_test,
                     internal::makeNullTest(null_test.arg, IS_NULL, false, -1));
    List* input_args;
    GOOGLESQL_ASSIGN_OR_RETURN(input_args,
                     CheckedPgListMake1(PostgresCastToExpr(is_null_test)));
    Expr* bool_expr = makeBoolExpr(NOT_EXPR, input_args,
                                   /*location=*/-1);

    // BuildGsqlResolvedBoolFunction will call out to BuildGsqlResolvedExpr
    // for the 1 arg, which will increment the tree depth for the AST.
    // The downside of directly calling to BuildGsqlResolvedBoolFunctionCall
    // is that if later checks are added into BuildGsqlResolvedExpr that are
    // expected to run on every node, we will miss those checks here.
    return BuildGsqlResolvedBoolFunctionCall(
        *internal::PostgresCastNode(BoolExpr, bool_expr),
        expr_transformer_info);
  }

  // Transform the input argument.
  std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list;
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::ResolvedExpr> expr,
      BuildGsqlResolvedExpr(*null_test.arg, expr_transformer_info));
  argument_list.push_back(std::move(expr));

  // Look up the function and signature.
  std::vector<googlesql::InputArgumentType> input_argument_types =
      GetInputArgumentTypes(argument_list);
  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          PostgresExprIdentifier::NullTest(null_test.nulltesttype),
          input_argument_types,
          catalog_adapter_->analyzer_options().language()));

  return MakeResolvedFunctionCall(function_and_signature,
                                  std::move(argument_list));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
ForwardTransformer::BuildGsqlResolvedBooleanTestExpr(
    const BooleanTest& boolean_test,
    ExprTransformerInfo* expr_transformer_info) {
  switch (boolean_test.booltesttype) {
    case IS_UNKNOWN:
    case IS_NOT_UNKNOWN:
      // Unknown is identical to NULL, so delegate to the null test handler for
      // these cases.
      {
        NullTest* null_test;
        GOOGLESQL_ASSIGN_OR_RETURN(
            null_test,
            internal::makeNullTest(
                boolean_test.arg,
                boolean_test.booltesttype == IS_UNKNOWN ? IS_NULL : IS_NOT_NULL,
                false, boolean_test.location));
        return BuildGsqlResolvedNullTestFunctionCall(*null_test,
                                                     expr_transformer_info);
      }

    case IS_NOT_TRUE:
    case IS_NOT_FALSE:
      // X IS NOT Y is the same as NOT (X IS Y) so rewrite the expression and
      // dispatch to the boolan expression handler. This'll make it back to this
      // function, but that's OK.
      {
        BooleanTest* subtest;
        GOOGLESQL_ASSIGN_OR_RETURN(
            subtest,
            internal::makeBooleanTest(
                boolean_test.arg,
                (boolean_test.booltesttype == IS_NOT_TRUE) ? IS_TRUE : IS_FALSE,
                boolean_test.location));

        // Build up the fake expression node
        List* input_args;
        GOOGLESQL_ASSIGN_OR_RETURN(input_args, CheckedPgListMake1(subtest));
        BoolExpr* bool_expr = internal::PostgresCastNode(
            BoolExpr,
            makeBoolExpr(NOT_EXPR, input_args, boolean_test.location));

        return BuildGsqlResolvedBoolFunctionCall(*bool_expr,
                                                 expr_transformer_info);
        break;
      }
    case IS_TRUE:
    case IS_FALSE: {
      // Evaluate the input argument.
      std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list;
      GOOGLESQL_ASSIGN_OR_RETURN(
          std::unique_ptr<googlesql::ResolvedExpr> expr,
          BuildGsqlResolvedExpr(*boolean_test.arg, expr_transformer_info));
      argument_list.push_back(std::move(expr));
      // Look up the function and signature.
      std::vector<googlesql::InputArgumentType> input_argument_types =
          GetInputArgumentTypes(argument_list);
      GOOGLESQL_ASSIGN_OR_RETURN(
          FunctionAndSignature function_and_signature,
          catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
              PostgresExprIdentifier::BooleanTest(boolean_test.booltesttype),
              input_argument_types,
              catalog_adapter_->analyzer_options().language()));
      return MakeResolvedFunctionCall(function_and_signature,
                                      std::move(argument_list));
    }
  }

  return absl::UnimplementedError(
      absl::StrCat("BooleanTest not implemented for type ",
                   std::to_string(boolean_test.booltesttype)));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
ForwardTransformer::BuildGsqlResolvedScalarArrayFunctionCall(
    const ScalarArrayOpExpr& scalar_array,
    ExprTransformerInfo* expr_transformer_info) {
  // Get the form data for the opno then set the comparator_type variable.
  GOOGLESQL_ASSIGN_OR_RETURN(
      const FormData_pg_operator* opno_data,
      PgBootstrapCatalog::Default()->GetOperator(scalar_array.opno));

  std::string comparator_type = (NameStr(opno_data->oprname));
  bool useOr = scalar_array.useOr;

  if (useOr && comparator_type != "=") {
    return absl::UnimplementedError(
        absl::StrCat("ANY/SOME expression is not supported with ",
                     comparator_type, " operator."));
  }
  if (useOr == false && comparator_type != "<>") {
    return BuildGsqlAllFunctionCall(scalar_array, expr_transformer_info);
  }

  // IN functions always have a useOr value of true, while NOT IN always has a
  // useOr value of false. Check that this is the case.
  if (comparator_type == "=") {
    GOOGLESQL_RET_CHECK(useOr);
    return BuildGsqlInFunctionCall(scalar_array, expr_transformer_info);
  } else {
    // The else case should always be NOT IN
    GOOGLESQL_RET_CHECK(useOr == false);

    // Use the oprleft and oprright to make a new scalar array
    // (not_scalar_array) that has a useOr=true and the correct opno and
    // opfuncids for value types with a "=" comparator_type.
    GOOGLESQL_ASSIGN_OR_RETURN(
        const Oid not_opno,
        PgBootstrapCatalog::Default()->GetOperatorOidByOprLeftRight(
            "=", opno_data->oprleft, opno_data->oprright));

    GOOGLESQL_ASSIGN_OR_RETURN(const FormData_pg_operator* not_opno_data,
                     PgBootstrapCatalog::Default()->GetOperator(not_opno));

    ScalarArrayOpExpr* not_scalar_array;
    GOOGLESQL_ASSIGN_OR_RETURN(not_scalar_array,
                     internal::makeScalarArrayOpExpr(
                         /*args=*/scalar_array.args,
                         /*opno=*/not_opno,
                         /*opfuncid=*/not_opno_data->oprcode));
    // Wrap the not_scalar_array with a BoolExpr (Not Expr).
    List* bool_args;
    GOOGLESQL_ASSIGN_OR_RETURN(bool_args,
                     CheckedPgListMake1(PostgresCastToExpr(not_scalar_array)));
    Expr* bool_expr = makeBoolExpr(NOT_EXPR, bool_args,
                                   /*location=*/-1);

    return BuildGsqlResolvedBoolFunctionCall(
        *internal::PostgresCastNode(BoolExpr, bool_expr),
        expr_transformer_info);
  }
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
ForwardTransformer::BuildGsqlInFunctionCall(
    const ScalarArrayOpExpr& scalar_array,
    ExprTransformerInfo* expr_transformer_info) {
  // ANY/SOME/IN always have a useOr value of true.
  GOOGLESQL_RET_CHECK(scalar_array.useOr == true);
  void* array_argument = lsecond(scalar_array.args);

  if (IsA(array_argument, ArrayCoerceExpr)) {
    // In some cases, PostgreSQL may supply an ArrayCoerceExpr as the array
    // argument to request runtime casting of the array elements to match the
    // first argument. This is not supported, but we special case it for a good
    // error message.
    return absl::InvalidArgumentError(
        "ANY, SOME, and IN expressions requiring array casting are not "
        "supported. Consider rewriting as an explicit JOIN");
  } else if (IsA(array_argument, Const)) {
    return absl::InvalidArgumentError(
        "ANY, SOME, and IN expressions with array literal arguments are not "
        "supported. Try using an array constructor (ARRAY[])");
  } else if (IsA(array_argument, SubLink)) {
    // UnimplementedError to match the equivalent error in
    // BuildGsqlResolvedSubqueryExpr
    return absl::UnimplementedError(
        "ANY, SOME, and IN expressions with a subquery on the right hand "
        "side are not supported");
  } else if (IsA(array_argument, FuncExpr) || IsA(array_argument, OpExpr)) {
    // OpExpr and FuncExpr are semantically equivalent, so we'll handle both of
    // them together.
    return absl::InvalidArgumentError(
        "ANY, SOME, and IN expressions with function or operator arguments are "
        "not supported");
  } else if (IsA(array_argument, CoalesceExpr)) {
    return absl::InvalidArgumentError(
        "ANY/SOME expressions with COALESCE arguments are not supported");
  }

  // Build the argument list for the googlesql function. The argument list is
  // a vector that consists of the scalar expression and each expression from
  // the array.
  std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list;

  // Get the scalar expression and add it to the argument list.
  Expr* scalar_node = PostgresCastToExpr(linitial(scalar_array.args));
  GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedExpr> scalar_arg,
                   BuildGsqlResolvedExpr(*scalar_node, expr_transformer_info));
  // Unlike OpExpr, ScalarArrayOpExpr unconditionally passes its operands
  // through `GetResolvedExprForComparison` for both same-type and cross-type
  // comparisons before resolving `$in` by `PostgresExprIdentifier`. When
  // `use_googlesql_double_comparison_` is enabled,
  // `GetMappedOidForComparisonFuncid` only returns a value for cross-type
  // float4/float8 comparisons, indicating that float4 operands must be cast to
  // float8 to match the `$in` signature.
  bool cast_float_to_double =
      GetMappedOidForComparisonFuncid(scalar_array.opfuncid).has_value();
  GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedExpr> mapped_scalar_arg,
                   GetResolvedExprForComparison(std::move(scalar_arg),
                                                cast_float_to_double));
  argument_list.push_back(std::move(mapped_scalar_arg));

  GOOGLESQL_ASSIGN_OR_RETURN(
      bool array_op_arg_is_array,
      AppendGsqlInFunctionCallArrayArg(array_argument, expr_transformer_info,
                                       cast_float_to_double, argument_list));
  GOOGLESQL_RET_CHECK(argument_list.size() > 1);

  // TODO: b/322384712 - Remove the following two if statements after
  // implementing PG NaN comparison for double precision[] and float4[] columns.
  // Check `IsA(array_argument, Var) || IsA(array_argument, Param)` rather than
  // `array_op_arg_is_array`, because `AppendGsqlInFunctionCallArrayArg` also
  // sets `array_op_arg_is_array = true` for empty `ArrayExpr` constructors
  // (e.g. `ARRAY[]::float8[]` and `ARRAY[]::float4[]`), which contain no NaN
  // elements and are supported via `$in_array`.
  const bool is_column_or_param_array =
      IsA(array_argument, Var) || IsA(array_argument, Param);
  if (is_column_or_param_array &&
      argument_list.at(1)->type()->AsArray()->element_type()->IsFloat()) {
    return absl::InvalidArgumentError(
        "ANY/SOME expressions with float4[] column references are "
        "not supported.");
  }
  if (is_column_or_param_array &&
      argument_list.at(1)->type()->AsArray()->element_type()->IsDouble()) {
    return absl::InvalidArgumentError(
        "ANY/SOME expressions with double precision[] column references are "
        "not supported.");
  }
  std::vector<googlesql::InputArgumentType> input_argument_types =
      GetInputArgumentTypes(argument_list);

  GOOGLESQL_ASSIGN_OR_RETURN(
      const FormData_pg_operator* opno_data,
      PgBootstrapCatalog::Default()->GetOperator(scalar_array.opno));
  std::string comparator_type = (NameStr(opno_data->oprname));
  GOOGLESQL_RET_CHECK(comparator_type == "=");
  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          PostgresExprIdentifier::ScalarArrayOpExpr(
              array_op_arg_is_array, scalar_array.useOr, comparator_type),
          input_argument_types,
          catalog_adapter_->analyzer_options().language()));

  return MakeResolvedFunctionCall(function_and_signature,
                                  std::move(argument_list));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
ForwardTransformer::BuildGsqlAllFunctionCall(
    const ScalarArrayOpExpr& scalar_array,
    ExprTransformerInfo* expr_transformer_info) {
  // ALL always have a useOr value of false.
  GOOGLESQL_RET_CHECK(scalar_array.useOr == false);
  void* array_argument = lsecond(scalar_array.args);

  if (IsA(array_argument, ArrayCoerceExpr)) {
    // In some cases, PostgreSQL may supply an ArrayCoerceExpr as the array
    // argument to request runtime casting of the array elements to match the
    // first argument. This is not supported, but we special case it for a good
    // error message.
    return absl::InvalidArgumentError(
        "ALL expressions requiring array casting are not supported. Consider "
        "rewriting as an explicit JOIN");
  } else if (IsA(array_argument, Const)) {
    return absl::InvalidArgumentError(
        "ALL expressions with array literal arguments are not supported. "
        "Try using an array constructor (ARRAY[])");
  } else if (IsA(array_argument, SubLink)) {
    // UnimplementedError to match the equivalent error in
    // BuildGsqlResolvedSubqueryExpr
    return absl::UnimplementedError(
        "ALL expressions with a subquery on the right hand side are not "
        "supported");
  } else if (IsA(array_argument, FuncExpr) || IsA(array_argument, OpExpr)) {
    // OpExpr and FuncExpr are semantically equivalent, so we'll handle both of
    // them together.
    return absl::InvalidArgumentError(
        "ALL expressions with function or operator arguments are not "
        "supported");
  } else if (IsA(array_argument, CoalesceExpr)) {
    return absl::InvalidArgumentError(
        "ALL expressions with COALESCE arguments are not supported");
  }

  // Build the argument list for the googlesql function. The argument list is
  // a vector that consists of the scalar expression and each expression from
  // the array.
  std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list;

  // Get the scalar expression and add it to the argument list.
  Expr* scalar_node = PostgresCastToExpr(linitial(scalar_array.args));
  GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedExpr> scalar_arg,
                   BuildGsqlResolvedExpr(*scalar_node, expr_transformer_info));
  // Both same-type and cross-type ALL expressions unconditionally call
  // `GetResolvedExprForComparison`. When `use_googlesql_double_comparison_` is
  // enabled, `GetMappedOidForComparisonFuncid` only returns a value for
  // cross-type float4/float8 comparisons, indicating that float4 operands must
  // be cast to float8.
  bool cast_float_to_double =
      GetMappedOidForComparisonFuncid(scalar_array.opfuncid).has_value();
  GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedExpr> mapped_scalar_arg,
                   GetResolvedExprForComparison(std::move(scalar_arg),
                                                cast_float_to_double));
  argument_list.push_back(std::move(mapped_scalar_arg));

  GOOGLESQL_RETURN_IF_ERROR(AppendGsqlAllFunctionCallArrayArg(
      array_argument, expr_transformer_info, argument_list));
  GOOGLESQL_RET_CHECK(argument_list.size() == 2);

  if (argument_list.at(1)->type()->AsArray()->element_type()->IsFloat()) {
    return absl::InvalidArgumentError(
        "ALL expressions with float4[] column references are not supported.");
  }
  if (argument_list.at(1)->type()->AsArray()->element_type()->IsDouble()) {
    return absl::InvalidArgumentError(
        "ALL expressions with double precision[] column references are "
        "not supported.");
  }
  std::vector<googlesql::InputArgumentType> input_argument_types =
      GetInputArgumentTypes(argument_list);

  GOOGLESQL_ASSIGN_OR_RETURN(
      const FormData_pg_operator* opno_data,
      PgBootstrapCatalog::Default()->GetOperator(scalar_array.opno));
  std::string comparator_type = (NameStr(opno_data->oprname));
  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          PostgresExprIdentifier::ScalarArrayOpExpr(
              /*array_op_arg_is_array=*/true, scalar_array.useOr,
              comparator_type),
          input_argument_types,
          catalog_adapter_->analyzer_options().language()));

  return MakeResolvedFunctionCall(function_and_signature,
                                  std::move(argument_list));
}

absl::Status ForwardTransformer::AppendGsqlAllFunctionCallArrayArg(
    void* array_argument, ExprTransformerInfo* expr_transformer_info,
    std::vector<std::unique_ptr<googlesql::ResolvedExpr>>& argument_list) {
  GOOGLESQL_RET_CHECK_EQ(argument_list.size(), 1)
      << "The scalar argument should be added to argument_list before the "
         "array arguments";
  if (IsA(array_argument, Var)) {
    // ALL expressions with column arguments.
    GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedExpr> column_ref,
                     BuildGsqlResolvedColumnRef(
                         *internal::PostgresConstCastNode(Var, array_argument),
                         *expr_transformer_info->var_index_scope));
    GOOGLESQL_RET_CHECK(column_ref->type()->IsArray());
    argument_list.push_back(std::move(column_ref));
  } else if (IsA(array_argument, Param)) {
    // ALL expressions with parameter arguments.
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::unique_ptr<googlesql::ResolvedParameter> param_ref,
        BuildGsqlResolvedParameter(
            *internal::PostgresConstCastNode(Param, array_argument)));
    GOOGLESQL_RET_CHECK(param_ref->type()->IsArray());
    argument_list.push_back(std::move(param_ref));
  } else if (IsA(array_argument, ArrayExpr)) {
    ArrayExpr* array_node =
        internal::PostgresCastNode(ArrayExpr, array_argument);
    if (array_node->multidims) {
      return absl::InvalidArgumentError(
          "Multi-dimensional arrays are not supported.");
    }
    GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedExpr> array_arg,
                     BuildGsqlResolvedExpr(*array_node, expr_transformer_info));
    argument_list.push_back(std::move(array_arg));
  } else {
    // Reject other array-typed expressions (such as CaseExpr, SubscriptingRef,
    // NullIfExpr, or MinMaxExpr) that are not handled by the specific checks in
    // BuildGsqlAllFunctionCall.
    return absl::InvalidArgumentError(
        "ALL expressions are only supported with array constructors (ARRAY[]), "
        "column references, or query parameters");
  }
  return absl::OkStatus();
}

absl::StatusOr<bool> ForwardTransformer::AppendGsqlInFunctionCallArrayArg(
    void* array_argument, ExprTransformerInfo* expr_transformer_info,
    bool cast_float_to_double,
    std::vector<std::unique_ptr<googlesql::ResolvedExpr>>& argument_list) {
  GOOGLESQL_RET_CHECK_EQ(argument_list.size(), 1)
      << "The scalar argument should be added to argument_list before the "
         "array arguments";
  bool appended_arg_is_array =
      IsA(array_argument, Var) || IsA(array_argument, Param);
  if (IsA(array_argument, Var)) {
    // ANY/SOME expressions with column arguments.
    GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedExpr> column_ref,
                     BuildGsqlResolvedColumnRef(
                         *internal::PostgresConstCastNode(Var, array_argument),
                         *expr_transformer_info->var_index_scope));
    GOOGLESQL_RET_CHECK(column_ref->type()->IsArray());
    argument_list.push_back(std::move(column_ref));
  } else if (IsA(array_argument, Param)) {
    // ANY/SOME expressions with parameter arguments.
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::unique_ptr<googlesql::ResolvedParameter> param_ref,
        BuildGsqlResolvedParameter(
            *internal::PostgresConstCastNode(Param, array_argument)));
    GOOGLESQL_RET_CHECK(param_ref->type()->IsArray());
    argument_list.push_back(std::move(param_ref));
  } else if (IsA(array_argument, ArrayExpr)) {
    // Get each expression from the array and add them to the argument list.
    ArrayExpr* array_node =
        internal::PostgresCastNode(ArrayExpr, array_argument);
    if (array_node->multidims) {
      return absl::InvalidArgumentError(
          "Multi-dimensional arrays are not supported.");
    }
    for (Expr* array_element : StructList<Expr*>(array_node->elements)) {
      GOOGLESQL_ASSIGN_OR_RETURN(
          std::unique_ptr<googlesql::ResolvedExpr> expr_arg,
          BuildGsqlResolvedExpr(*array_element, expr_transformer_info));
      GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedExpr> mapped_expr_arg,
                       GetResolvedExprForComparison(std::move(expr_arg),
                                                    cast_float_to_double));
      argument_list.push_back(std::move(mapped_expr_arg));
    }
    // Handle empty array e.g., value =ANY(array[])
    if (list_length(array_node->elements) == 0) {
      GOOGLESQL_ASSIGN_OR_RETURN(
          std::unique_ptr<googlesql::ResolvedExpr> array_arg,
          BuildGsqlResolvedExpr(*array_node, expr_transformer_info));
      const googlesql::Type* element_type =
          array_arg->type()->AsArray()->element_type();
      if (element_type->IsFloat() || element_type->IsDouble()) {
        // When the scalar operand was mapped by `GetResolvedExprForComparison`
        // (either to INT64 via `pg.map_double_to_int`/`pg.map_float_to_int` or
        // from FLOAT to DOUBLE when `cast_float_to_double` is true), construct
        // the empty array literal with the mapped element type so that
        // `$in_array` receives homogeneous operand types.
        GOOGLESQL_ASSIGN_OR_RETURN(
            std::unique_ptr<googlesql::ResolvedExpr> mapped_elem,
            GetResolvedExprForComparison(
                googlesql::MakeResolvedLiteral(
                    element_type, googlesql::Value::Null(element_type)),
                cast_float_to_double));
        if (!mapped_elem->type()->Equals(element_type)) {
          const googlesql::ArrayType* mapped_array_type = nullptr;
          if (mapped_elem->type()->IsInt64()) {
            mapped_array_type = googlesql::types::Int64ArrayType();
          } else if (mapped_elem->type()->IsDouble()) {
            mapped_array_type = googlesql::types::DoubleArrayType();
          }
          GOOGLESQL_RET_CHECK_NE(mapped_array_type, nullptr);
          auto mapped_array_arg = googlesql::MakeResolvedLiteral(
              mapped_array_type,
              googlesql::Value::EmptyArray(mapped_array_type));
          if (array_arg->GetParseLocationRangeOrNULL() != nullptr) {
            mapped_array_arg->SetParseLocationRange(
                *array_arg->GetParseLocationRangeOrNULL());
          }
          array_arg = std::move(mapped_array_arg);
        }
      }
      argument_list.push_back(std::move(array_arg));
      appended_arg_is_array = true;
    }
  } else {
    // Reject other array-typed expressions (such as CaseExpr, SubscriptingRef,
    // NullIfExpr, or MinMaxExpr) that are not handled by the specific checks in
    // BuildGsqlInFunctionCall.
    return absl::InvalidArgumentError(
        "ANY, SOME, and IN expressions are only supported with array "
        "constructors (ARRAY[]), column references, or query parameters");
  }
  return appended_arg_is_array;
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
ForwardTransformer::BuildGsqlResolvedSQLValueFunctionCall(
    const SQLValueFunction& function) {
  // Look up the function. SQL Value Functions do not have any arguments.
  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          PostgresExprIdentifier::SQLValueFunction(function.op),
          /*input_argument_types=*/{},
          catalog_adapter_->analyzer_options().language()));

  return MakeResolvedFunctionCall(function_and_signature,
                                  /*argument_list=*/{});
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
ForwardTransformer::BuildGsqlArrayAccess(
    const SubscriptingRef& subscripting_ref,
    ExprTransformerInfo* expr_transformer_info) {
  // Input validation--no slices, no assignment, 1-dimensional

  if (subscripting_ref.refassgnexpr != nullptr) {
    return absl::InvalidArgumentError(
        "Assignment to array elements is not supported");
  }
  GOOGLESQL_RET_CHECK_NE(subscripting_ref.refupperindexpr, nullptr);
  GOOGLESQL_RET_CHECK_NE(subscripting_ref.refexpr, nullptr);

  if (subscripting_ref.refcontainertype == JSONBOID) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::unique_ptr<googlesql::ResolvedExpr> array_source,
        BuildGsqlResolvedExpr(*subscripting_ref.refexpr,
                              expr_transformer_info));
    if (subscripting_ref.reflowerindexpr != nullptr &&
        list_length(subscripting_ref.reflowerindexpr) > 0) {
      return absl::InvalidArgumentError(
          "jsonb subscript does not support slices");
    }
    std::unique_ptr<googlesql::ResolvedExpr> curr_expr =
        std::move(array_source);
    for (Expr* index_node :
         StructList<Expr*>(subscripting_ref.refupperindexpr)) {
      GOOGLESQL_ASSIGN_OR_RETURN(
          std::unique_ptr<googlesql::ResolvedExpr> index_expr,
          BuildGsqlResolvedExpr(*index_node, expr_transformer_info));
      GOOGLESQL_ASSIGN_OR_RETURN(
          curr_expr,
          BuildGsqlJsonbSubscript(std::move(curr_expr), std::move(index_expr)));
    }
    return curr_expr;
  }

  if (list_length(subscripting_ref.refupperindexpr) != 1) {
    return absl::InvalidArgumentError(
        "Multi-dimensional arrays are not supported");
  }

  if (subscripting_ref.reflowerindexpr != nullptr &&
      list_length(subscripting_ref.reflowerindexpr) > 0) {
    if (list_length(subscripting_ref.reflowerindexpr) != 1) {
      return absl::InvalidArgumentError(
          "Multi-dimensional arrays are not supported");
    }
    return BuildGsqlResolvedArraySliceFunctionCall(subscripting_ref,
                                                   expr_transformer_info);
  }
  return BuildGsqlResolvedSafeArrayAtOrdinalFunctionCall(subscripting_ref,
                                                         expr_transformer_info);
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
ForwardTransformer::BuildGsqlJsonbSubscript(
    std::unique_ptr<googlesql::ResolvedExpr> base_expr,
    std::unique_ptr<googlesql::ResolvedExpr> index_expr) {
  std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list;
  argument_list.push_back(std::move(base_expr));
  argument_list.push_back(std::move(index_expr));

  GOOGLESQL_ASSIGN_OR_RETURN(const googlesql::Function* subscript_fn,
                   catalog_adapter_->GetEngineSystemCatalog()
                       ->builtin_function_catalog()
                       ->GetFunction("$subscript"));
  if (subscript_fn == nullptr) {
    return absl::InternalError(
        "Function $subscript not found in builtin function catalog.");
  }

  std::vector<googlesql::InputArgumentType> input_arguments =
      GetInputArgumentTypes(argument_list);

  std::unique_ptr<googlesql::FunctionSignature> concrete_signature;
  for (const googlesql::FunctionSignature& sig : subscript_fn->signatures()) {
    if (catalog_adapter_->GetEngineSystemCatalog()->SignatureMatches(
            input_arguments, sig, &concrete_signature,
            catalog_adapter_->analyzer_options().language())) {
      break;
    }
  }

  if (concrete_signature == nullptr) {
    return absl::InvalidArgumentError(
        absl::StrCat("subscript type ", argument_list[1]->type()->DebugString(),
                     " is not supported"));
  }

  return MakeResolvedFunctionCall(
      FunctionAndSignature(subscript_fn, *concrete_signature),
      std::move(argument_list));
}

absl::Status ForwardTransformer::UnrollJsonbSubscriptPath(
    const SubscriptingRef& ref, ExprTransformerInfo* info,
    std::vector<std::unique_ptr<googlesql::ResolvedExpr>>* path_elements) {
  // Based on manual testing PG appears to generate a single SubscriptingRef for
  // the entire sequence of subscript operations. Double check that this is the
  // case and that we don't encounter nested SubscriptingRefs.
  GOOGLESQL_RET_CHECK_NE(nodeTag(ref.refexpr), T_SubscriptingRef)
      << "nested SubscriptingRef not implemented";

  if (ref.refupperindexpr) {
    for (Expr* index_expr : StructList<Expr*>(ref.refupperindexpr)) {
      GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedExpr> resolved_index,
                       BuildGsqlResolvedExpr(*index_expr, info));
      path_elements->push_back(std::move(resolved_index));
    }
  }

  return absl::OkStatus();
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
ForwardTransformer::BuildGsqlSpanJsonbSetFunctionCall(
    std::unique_ptr<googlesql::ResolvedExpr> original_jsonb,
    SubscriptUpdates updates, ExprTransformerInfo* expr_transformer_info) {
  std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list;
  argument_list.push_back(std::move(original_jsonb));

  for (auto& update : updates) {
    const SubscriptingRef* ref = update.first;
    std::unique_ptr<googlesql::ResolvedExpr>& value = update.second;

    std::vector<std::unique_ptr<googlesql::ResolvedExpr>> path_elements;
    GOOGLESQL_RETURN_IF_ERROR(
        UnrollJsonbSubscriptPath(*ref, expr_transformer_info, &path_elements));

    // Add length of the path.
    argument_list.push_back(googlesql::MakeResolvedLiteral(
        googlesql::values::Int64(path_elements.size())));
    // Add path elements.
    for (auto& elem : path_elements) {
      argument_list.push_back(std::move(elem));
    }
    // Add value.
    argument_list.push_back(std::move(value));
  }

  GOOGLESQL_ASSIGN_OR_RETURN(const googlesql::Function* jsonb_set_fn,
                   catalog_adapter_->GetEngineSystemCatalog()
                       ->builtin_function_catalog()
                       ->GetFunction("span_jsonb_set"));
  if (jsonb_set_fn == nullptr) {
    return absl::UnimplementedError(
        "UPDATEs with jsonb subfields are not supported.");
  }
  GOOGLESQL_RET_CHECK_EQ(jsonb_set_fn->NumSignatures(), 1);
  std::vector<googlesql::InputArgumentType> input_argument_types =
      GetInputArgumentTypes(argument_list);
  std::unique_ptr<googlesql::FunctionSignature> result_signature;
  GOOGLESQL_RET_CHECK(catalog_adapter_->GetEngineSystemCatalog()->SignatureMatches(
      input_argument_types, *jsonb_set_fn->GetSignature(0), &result_signature,
      catalog_adapter_->analyzer_options().language()));
  GOOGLESQL_RET_CHECK(result_signature->IsConcrete());
  return MakeResolvedFunctionCall(
      FunctionAndSignature(jsonb_set_fn, *result_signature),
      std::move(argument_list));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
ForwardTransformer::BuildGsqlResolvedSafeArrayAtOrdinalFunctionCall(
    const SubscriptingRef& subscripting_ref,
    ExprTransformerInfo* expr_transformer_info) {
  // Should have verified the absence of lowerbound before calling this
  // function. If lowerbound exists, that means array slicing.
  GOOGLESQL_RET_CHECK(subscripting_ref.reflowerindexpr == nullptr ||
            list_length(subscripting_ref.reflowerindexpr) == 0);
  // Should have verified the presence of upperbound before calling this
  // function.
  GOOGLESQL_RET_CHECK_NE(subscripting_ref.refupperindexpr, nullptr);
  // Should have verified it's not a multi-dimensional array before calling this
  // function.
  GOOGLESQL_RET_CHECK_EQ(list_length(subscripting_ref.refupperindexpr), 1);
  // There should be an expression that evaluates to an array.
  GOOGLESQL_RET_CHECK_NE(subscripting_ref.refexpr, nullptr);

  // Transform the input arguments.
  GOOGLESQL_RET_CHECK_NE(subscripting_ref.refexpr, nullptr);
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::ResolvedExpr> array_source,
      BuildGsqlResolvedExpr(*subscripting_ref.refexpr, expr_transformer_info));

  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::ResolvedExpr> index,
      BuildGsqlResolvedExpr(*internal::PostgresConstCastToExpr(
                                linitial(subscripting_ref.refupperindexpr)),
                            expr_transformer_info));

  std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list;
  argument_list.push_back(std::move(array_source));
  argument_list.push_back(std::move(index));

  // Look up the function and signature.
  std::vector<googlesql::InputArgumentType> input_argument_types =
      GetInputArgumentTypes(argument_list);
  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          PostgresExprIdentifier::SubscriptingRef(
              /*is_array_slice=*/false),
          input_argument_types,
          catalog_adapter_->analyzer_options().language()));

  return MakeResolvedFunctionCall(function_and_signature,
                                  std::move(argument_list));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
ForwardTransformer::BuildGsqlResolvedArraySliceFunctionCall(
    const SubscriptingRef& subscripting_ref,
    ExprTransformerInfo* expr_transformer_info) {
  // Should have verified the presence of lower and upperbound (which imply
  // slicing) before calling this function.
  GOOGLESQL_RET_CHECK_NE(subscripting_ref.reflowerindexpr, nullptr);
  GOOGLESQL_RET_CHECK_NE(subscripting_ref.refupperindexpr, nullptr);
  // Should have verified it's not a multi-dimensional array before calling this
  // function.
  GOOGLESQL_RET_CHECK_EQ(list_length(subscripting_ref.reflowerindexpr), 1);
  GOOGLESQL_RET_CHECK_EQ(list_length(subscripting_ref.refupperindexpr), 1);
  // There should be an expression that evaluates to an array.
  GOOGLESQL_RET_CHECK_NE(subscripting_ref.refexpr, nullptr);

  std::unique_ptr<googlesql::ResolvedExpr> lower_index;
  // If this List element is a nullptr it means no lowerbound was specified for
  // slicing. Set the lowerbound as 1 i.e.,the first array index. For example,
  // array_value[:3] would get transformed as array_value[1:3]
  if (linitial(subscripting_ref.reflowerindexpr) == nullptr) {
    lower_index = googlesql::MakeResolvedLiteral(googlesql::types::Int64Type(),
                                                 googlesql::Value::Int64(1));
  } else {
    GOOGLESQL_ASSIGN_OR_RETURN(
        lower_index,
        BuildGsqlResolvedExpr(*internal::PostgresConstCastToExpr(
                                  linitial(subscripting_ref.reflowerindexpr)),
                              expr_transformer_info));
  }

  // If this List element is a nullptr it means no upperbound was specified for
  // slicing. Set the upperbound to INT64_MAX so all elements from the
  // lowerbound to the end of the array are included without evaluating the
  // array expression a second time or returning NULL on an empty array (where
  // array_upper returns NULL).
  std::unique_ptr<googlesql::ResolvedExpr> upper_index;
  if (linitial(subscripting_ref.refupperindexpr) == nullptr) {
    upper_index = googlesql::MakeResolvedLiteral(
        googlesql::types::Int64Type(),
        googlesql::Value::Int64(std::numeric_limits<int64_t>::max()));
  } else {
    GOOGLESQL_ASSIGN_OR_RETURN(
        upper_index,
        BuildGsqlResolvedExpr(*internal::PostgresConstCastToExpr(
                                  linitial(subscripting_ref.refupperindexpr)),
                              expr_transformer_info));
  }

  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<googlesql::ResolvedExpr> array_source,
      BuildGsqlResolvedExpr(*subscripting_ref.refexpr, expr_transformer_info));

  std::vector<std::unique_ptr<googlesql::ResolvedExpr>> slicing_arg_list;
  slicing_arg_list.push_back(std::move(array_source));
  slicing_arg_list.push_back(std::move(lower_index));
  slicing_arg_list.push_back(std::move(upper_index));

  // Look up the function and signature.
  std::vector<googlesql::InputArgumentType> slicing_arg_types =
      GetInputArgumentTypes(slicing_arg_list);
  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          PostgresExprIdentifier::SubscriptingRef(
              /*is_array_slice=*/true),
          slicing_arg_types, catalog_adapter_->analyzer_options().language()));

  return MakeResolvedFunctionCall(function_and_signature,
                                  std::move(slicing_arg_list));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedExpr>>
ForwardTransformer::BuildGsqlResolvedMakeArrayFunctionCall(
    const ArrayExpr& array_expr, ExprTransformerInfo* expr_transformer_info) {
  std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list;
  // Get array element type for error checking.
  GOOGLESQL_ASSIGN_OR_RETURN(const googlesql::Type* element_type,
                   BuildGsqlType(array_expr.element_typeid));
  for (Expr* expr : StructList<Expr*>(array_expr.elements)) {
    GOOGLESQL_ASSIGN_OR_RETURN(std::unique_ptr<googlesql::ResolvedExpr> resolved_expr,
                     BuildGsqlResolvedExpr(*expr, expr_transformer_info));
    // Shouldn't happen, but it's cheap to check and could save us a crash.
    GOOGLESQL_RET_CHECK(resolved_expr->type()->Equals(element_type))
        << "Array constructor has mismatched types. Array has element type: "
        << element_type->DebugString() << " but found an element with type "
        << resolved_expr->type()->DebugString();
    argument_list.push_back(std::move(resolved_expr));
  }

  // Look up the function and signature.
  std::vector<googlesql::InputArgumentType> input_argument_types =
      GetInputArgumentTypes(argument_list);
  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          PostgresExprIdentifier::Expr(T_ArrayExpr), input_argument_types,
          catalog_adapter_->analyzer_options().language()));
  return MakeResolvedFunctionCall(function_and_signature,
                                  std::move(argument_list));
}

absl::StatusOr<std::unique_ptr<googlesql::ResolvedFunctionCall>>
ForwardTransformer::BuildGsqlIsDistinctFromFunctionCall(
    const DistinctExpr& distinct_expr,
    ExprTransformerInfo* expr_transformer_info) {
  std::vector<std::unique_ptr<googlesql::ResolvedExpr>> argument_list;

  GOOGLESQL_ASSIGN_OR_RETURN(auto proc_proto, PgBootstrapCatalog::Default()->GetProcProto(
                                        distinct_expr.opfuncid));
  GOOGLESQL_RET_CHECK_EQ(distinct_expr.args->length, 2);
  GOOGLESQL_ASSIGN_OR_RETURN(argument_list,
                   BuildGsqlFunctionArgumentList(
                       *proc_proto, distinct_expr.args, expr_transformer_info));
  // Both same-type and cross-type IS DISTINCT FROM expressions unconditionally
  // call `GetResolvedExprForComparison` before resolving `$is_distinct_from`
  // by `PostgresExprIdentifier`. When `use_googlesql_double_comparison_` is
  // enabled, `GetMappedOidForComparisonFuncid` only returns a value for
  // cross-type float4/float8 comparisons, indicating that the float4 operand
  // must be cast to float8 so both arguments have the same type.
  const bool cast_float_to_double =
      GetMappedOidForComparisonFuncid(distinct_expr.opfuncid).has_value();
  for (std::unique_ptr<googlesql::ResolvedExpr>& arg : argument_list) {
    GOOGLESQL_ASSIGN_OR_RETURN(arg, GetResolvedExprForComparison(std::move(arg),
                                                       cast_float_to_double));
  }

  std::vector<googlesql::InputArgumentType> input_argument_types =
      GetInputArgumentTypes(argument_list);
  GOOGLESQL_ASSIGN_OR_RETURN(
      FunctionAndSignature function_and_signature,
      catalog_adapter_->GetEngineSystemCatalog()->GetFunctionAndSignature(
          PostgresExprIdentifier::Expr(T_DistinctExpr), input_argument_types,
          catalog_adapter_->analyzer_options().language()));

  auto* function = function_and_signature.function();
  absl::Status status = function->CheckPostResolutionArgumentConstraints(
      function_and_signature.signature(), input_argument_types,
      catalog_adapter_->analyzer_options().language());
  if (!status.ok()) {
    if (status.code() != absl::StatusCode::kInvalidArgument) {
      return status;
    }
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::string arg_types,
        GetInputArgumentTypesString(catalog_adapter_->GetEngineSystemCatalog(),
                                    input_argument_types));
    return absl::UnimplementedError(
        absl::StrCat("Postgres function $is_distinct_from(", arg_types,
                     ") is not supported"));
  }
  return MakeResolvedFunctionCall(function_and_signature,
                                  std::move(argument_list));
}
}  // namespace postgres_translator
