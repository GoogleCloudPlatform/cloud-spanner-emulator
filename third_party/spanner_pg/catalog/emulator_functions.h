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

#ifndef CATALOG_EMULATOR_FUNCTIONS_H_
#define CATALOG_EMULATOR_FUNCTIONS_H_

// Contains constants and functions for adding Spanner PG functions to the
// emulator catalog for use by the PG to GoogleSQL translator.

#include <memory>
#include <string>
#include <vector>

#include "googlesql/public/function.h"
#include "googlesql/public/table_valued_function.h"
#include "googlesql/public/value.h"
#include "absl/status/statusor.h"
#include "absl/types/span.h"
#include "third_party/spanner_pg/catalog/emulator_function_evaluators.h"

namespace postgres_translator {

// GoogleSQL builtin functions.
  inline constexpr char kGoogleSQLAbsFunctionName[] = "abs";
  inline constexpr char kGoogleSQLCeilFunctionName[] = "ceil";
  inline constexpr char kGoogleSQLCeilingFunctionName[] = "ceiling";
  inline constexpr char kGoogleSQLFloorFunctionName[] = "floor";
  inline constexpr char kGoogleSQLModFunctionName[] = "mod";
  inline constexpr char kGoogleSQLTruncFunctionName[] = "trunc";

  inline constexpr char kGoogleSQLSubscriptFunctionName[] = "$subscript";
  inline constexpr char kGoogleSQLJsonTypeFunctionName[] = "json_type";
  inline constexpr char kGoogleSQLJsonQueryArrayFunctionName[] =
      "json_query_array";

  inline constexpr char kGoogleSQLAddFunctionName[] = "$add";
  inline constexpr char kGoogleSQLDivideFunctionName[] = "$divide";
  inline constexpr char kGoogleSQLDivTruncFunctionName[] = "div";
  inline constexpr char kGoogleSQLMultiplyFunctionName[] = "$multiply";
  inline constexpr char kGoogleSQLSubtractFunctionName[] = "$subtract";
  inline constexpr char kGoogleSQLUminusFunctionName[] = "$unary_minus";

  inline constexpr char kGoogleSQLMinFunctionName[] = "min";
  inline constexpr char kGoogleSQLMaxFunctionName[] = "max";

  // PG casting functions that override the GoogleSQL/Spanner casting functions.
  inline constexpr char kPGCastToDateFunctionName[] = "pg.cast_to_date";
  inline constexpr char kPGCastToTimestampFunctionName[] =
      "pg.cast_to_timestamp";

  // Functions to capture NULL/NaN ordering semantics of PG.
  inline constexpr char kPGMapDoubleToIntFunctionName[] =
      "pg.map_double_to_int";
  inline constexpr char kPGMapFloatToIntFunctionName[] = "pg.map_float_to_int";
  inline constexpr char kPGLeastFunctionName[] = "pg.least";
  inline constexpr char kPGGreatestFunctionName[] = "pg.greatest";

  // Aggregate functions.
  inline constexpr char kPGMinFunctionName[] = "pg.min";
  inline constexpr char kPGMaxFunctionName[] = "pg.max";
  inline constexpr char kPGSumFunctionName[] = "pg.sum";
  inline constexpr char kPGAvgFunctionName[] = "pg.avg";

  // PG array functions.
  inline constexpr char kPGArrayLengthFunctionName[] = "pg.array_length";
  inline constexpr char kPGArrayUpperFunctionName[] = "pg.array_upper";
  inline constexpr char kPGGenerateArrayFunctionName[] = "pg.generate_array";

  // PG comparison functions.
  inline constexpr char kPGTextregexneFunctionName[] = "pg.textregexne";
  inline constexpr char kPGILikeFunctionName[] = "pg.ilike";
  inline constexpr char kPGNotILikeFunctionName[] = "pg.not_ilike";

  // PG datetime functions.
  inline constexpr char kPGDateMiFunctionName[] = "pg.date_mi";
  inline constexpr char kPGDateMiiFunctionName[] = "pg.date_mii";
  inline constexpr char kPGDatePliFunctionName[] = "pg.date_pli";
  inline constexpr char kPGTimestamptzAddFunctionName[] = "pg.timestamptz_add";
  inline constexpr char kPGTimestamptzSubtractFunctionName[] =
      "pg.timestamptz_subtract";
  inline constexpr char kPGTimestamptzBinFunctionName[] = "pg.date_bin";
  inline constexpr char kPGTimestamptzTruncFunctionName[] = "pg.date_trunc";
  inline constexpr char kPGExtractFunctionName[] = "pg.extract";

  // PG formatting functions.
  inline constexpr char kPGToDateFunctionName[] = "pg.to_date";
  inline constexpr char kPGToNumberFunctionName[] = "pg.to_number";
  inline constexpr char kPGToTimestampFunctionName[] = "pg.to_timestamp";
  inline constexpr char kPGToCharFunctionName[] = "pg.to_char";

  // PG string functions.
  inline constexpr char kPGQuoteIdentFunctionName[] = "pg.quote_ident";
  inline constexpr char kPGSubstringFunctionName[] = "pg.substring";
  inline constexpr char kPGRegexpMatchFunctionName[] = "pg.regexp_match";
  inline constexpr char kPGRegexpSplitToArrayFunctionName[] =
      "pg.regexp_split_to_array";

  // PG JSONB functions.
  inline constexpr char kPGToJsonbFunctionName[] = "pg.to_jsonb";
  inline constexpr char kPGCastFromJsonbFunctionName[] = "pg.cast_from_jsonb";
  inline constexpr char kPGJsonbSubscriptTextFunctionName[] =
      "pg.jsonb_subscript_text";
  inline constexpr char kPGJsonbArrayElementsFunctionName[] =
      "pg.jsonb_array_elements";
  inline constexpr char kPGJsonbBuildArrayFunctionName[] =
      "pg.jsonb_build_array";
  inline constexpr char kPGJsonbBuildObjectFunctionName[] =
      "pg.jsonb_build_object";
  inline constexpr char kPGJsonbExtractPathFunctionName[] =
      "pg.jsonb_extract_path";
  inline constexpr char kPGJsonbExtractPathTextFunctionName[] =
      "pg.jsonb_extract_path_text";
  inline constexpr char kPGJsonbDeleteFunctionName[] = "pg.jsonb_delete";
  inline constexpr char kPGJsonbDeletePathFunctionName[] =
      "pg.jsonb_delete_path";
  inline constexpr char kPGJsonbConcatFunctionName[] = "pg.jsonb_concat";
  inline constexpr char kPGJsonbInsertFunctionName[] = "pg.jsonb_insert";
  inline constexpr char kPGJsonbStripNullsFunctionName[] =
      "pg.jsonb_strip_nulls";
  inline constexpr char kPGJsonbSetFunctionName[] = "pg.jsonb_set";
  inline constexpr char kPGJsonbSetLaxFunctionName[] = "pg.jsonb_set_lax";
  inline constexpr char kSpanJsonbSetFunctionName[] = "span_jsonb_set";
  inline constexpr char kPGJsonbContainsFunctionName[] = "pg.jsonb_contains";
  inline constexpr char kPGJsonbContainedFunctionName[] = "pg.jsonb_contained";
  inline constexpr char kPGJsonbExistsFunctionName[] = "pg.jsonb_exists";
  inline constexpr char kPGJsonbExistsAnyFunctionName[] = "pg.jsonb_exists_any";
  inline constexpr char kPGJsonbExistsAllFunctionName[] = "pg.jsonb_exists_all";
  inline constexpr char kPGJsonbObjectKeysFunctionName[] =
      "pg.jsonb_object_keys";

  // PG float functions.
  inline constexpr char kPGFloatAddFunctionName[] = "pg.float_add";
  inline constexpr char kPGFloatSubtractFunctionName[] = "pg.float_subtract";
  inline constexpr char kPGFloatMultiplyFunctionName[] = "pg.float_multiply";
  inline constexpr char kPGFloatDivideFunctionName[] = "pg.float_divide";

  // PG NUMERIC functions.
  inline constexpr char kPGCastToNumericFunctionName[] = "pg.cast_to_numeric";
  inline constexpr char kPGCastNumericToDoubleFunctionName[] =
      "pg.cast_to_double";
  inline constexpr char kPGCastNumericToFloatFunctionName[] =
      "pg.cast_to_float";
  inline constexpr char kPGCastToStringFunctionName[] = "pg.cast_to_string";
  inline constexpr char kPGCastNumericToInt64FunctionName[] =
      "pg.cast_to_int64";

  // PG OID functions.
  inline constexpr char kPGCastToOidFunctionName[] = "pg.cast_to_oid";
  inline constexpr char kPGCastFromOidFunctionName[] = "pg.cast_from_oid";

  // PG Interval functions.
  inline constexpr char kPGIntervalUnaryMinusFunctionName[] =
      "pg.interval_unary_minus";
  inline constexpr char kPGIntervalAddFunctionName[] = "pg.interval_add";
  inline constexpr char kPGIntervalSubtractFunctionName[] =
      "pg.interval_subtract";
  inline constexpr char kPGIntervalMultiplyFunctionName[] =
      "pg.interval_multiply";
  inline constexpr char kPGIntervalDivideFunctionName[] = "pg.interval_divide";
  inline constexpr char kPGIntervalJustifyHoursFunctionName[] =
      "pg.justify_hours";
  inline constexpr char kPGIntervalJustifyDaysFunctionName[] =
      "pg.justify_days";
  inline constexpr char kPGIntervalJustifyIntervalFunctionName[] =
      "pg.justify_interval";
  inline constexpr char kPGIntervalMakeIntervalFunctionName[] =
      "pg.make_interval";
  inline constexpr char kPGTimestamptzSubtractTimestamptzFunctionName[] =
      "pg.timestamptz_subtract_timestamptz";
  inline constexpr char kPGCastToIntervalFunctionName[] = "pg.cast_to_interval";
  inline constexpr char kPGIntervalExtractFunctionName[] =
      "pg.extract_interval";

  // PG Vector Distance functions.
  inline constexpr char kPGApproxCosineDistanceFunctionName[] =
      "pg.approx_cosine_distance";
  inline constexpr char kPGApproxDotProductFunctionName[] =
      "pg.approx_dot_product";
  inline constexpr char kPGApproxEuclideanDistanceFunctionName[] =
      "pg.approx_euclidean_distance";

  using SpannerPGFunctions = std::vector<std::unique_ptr<googlesql::Function>>;
  using SpannerPGTVFs =
      std::vector<std::unique_ptr<googlesql::TableValuedFunction>>;

  // Returns Spanner-specific implementations of PG functions.
  SpannerPGFunctions GetSpannerPGFunctions(const std::string& catalog_name);

  // Returns Spanner-specific implementations of PG TVFs.
  SpannerPGTVFs GetSpannerPGTVFs(const std::string& catalog_name);

  // Evaluators exported for supporting type coercion.
  absl::StatusOr<googlesql::Value> EvalCastNumericToInt64(
      absl::Span<const googlesql::Value> args);

  absl::StatusOr<googlesql::Value> EvalCastNumericToDouble(
      absl::Span<const googlesql::Value> args);

  absl::StatusOr<googlesql::Value> EvalCastNumericToFloat(
      absl::Span<const googlesql::Value> args);

  absl::StatusOr<googlesql::Value> EvalCastNumericToString(
      absl::Span<const googlesql::Value> args);

  absl::StatusOr<googlesql::Value> EvalCastToNumeric(
      absl::Span<const googlesql::Value> args);

  absl::StatusOr<googlesql::Value> EvalToJsonb(
      absl::Span<const googlesql::Value> args);

  absl::StatusOr<googlesql::Value> EvalCastToOid(
      absl::Span<const googlesql::Value> args);

  absl::StatusOr<googlesql::Value> EvalCastOidToInt64(
      absl::Span<const googlesql::Value> args);

  absl::StatusOr<googlesql::Value> EvalCastOidToString(
      absl::Span<const googlesql::Value> args);

  absl::StatusOr<googlesql::Value> EvalCastIntervalToString(
      absl::Span<const googlesql::Value> args);

  absl::StatusOr<googlesql::Value> EvalCastStringToInterval(
      absl::Span<const googlesql::Value> args);

  absl::StatusOr<googlesql::Value> EvalToChar(
      absl::Span<const googlesql::Value> args);

  absl::StatusOr<googlesql::Value> EvalExtract(
      absl::Span<const googlesql::Value> args);

  absl::StatusOr<googlesql::Value> EvalTimestamptzTrunc(
      absl::Span<const googlesql::Value> args);

  absl::StatusOr<googlesql::Value> EvalCastToTimestamp(
      absl::Span<const googlesql::Value> args);

  absl::StatusOr<googlesql::Value> EvalCastToString(
      absl::Span<const googlesql::Value> args);
}  // namespace postgres_translator

#endif  // CATALOG_EMULATOR_FUNCTIONS_H_
