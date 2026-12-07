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

#include <memory>

#include "googlesql/public/analyzer_options.h"
#include "googlesql/public/types/type_factory.h"
#include "googlesql/resolved_ast/resolved_ast.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "absl/status/status.h"
#include "third_party/spanner_pg/catalog/catalog_adapter_holder.h"
#include "third_party/spanner_pg/postgres_includes/all.h"
#include "third_party/spanner_pg/test_catalog/test_catalog.h"
#include "third_party/spanner_pg/transformer/forward_transformer.h"
#include "third_party/spanner_pg/util/unittest_utils.h"
#include "third_party/spanner_pg/util/valid_memory_context_fixture.h"

// The unit tests in this file are PostgreSQL queries which are unsupported in
// Spangres and do not have a semantic equivalent in GoogleSQL. The goal of
// each unit test is to verify that Spangres returns a reasonable error message
// when a query is unsupported, instead of crashing in the analyzer/transformer
// or returning an incorrect result.
//
// Unsupported queries which have a semantic equivalent in GoogleSQL should live
// in the filed-based golden tests which run the Spangres analyzer and the
// GoogleSQL analyzer.
//
// The queries in this file cannot be run through the GoogleSQL analyzer and
// cannot live in the file-based golden tests.
namespace postgres_translator::spangres::test {
namespace {

using ::testing::HasSubstr;
using ::googlesql_base::testing::StatusIs;

using UnsupportedQueryTest = ::postgres_translator::test::ValidMemoryContext;

absl::Status RunQuery(const std::string& sql) {
  googlesql::AnalyzerOptions analyzer_options =
      GetSpangresTestAnalyzerOptions();
  std::unique_ptr<CatalogAdapterHolder> catalog_adapter_holder =
      GetSpangresTestCatalogAdapterHolder(analyzer_options);

  List* pg_parse_tree;
  GOOGLESQL_ASSIGN_OR_RETURN(pg_parse_tree, ParseFromPostgres(sql));

  Query* pg_query;
  GOOGLESQL_ASSIGN_OR_RETURN(pg_query, AnalyzeFromPostgresForTest(sql, pg_parse_tree,
                                                        analyzer_options));

  googlesql::TypeFactory type_factory;
  auto transformer = std::make_unique<ForwardTransformer>(
      catalog_adapter_holder->ReleaseCatalogAdapter(), &type_factory);

  std::unique_ptr<googlesql::ResolvedStatement> gsql_statement;
  GOOGLESQL_ASSIGN_OR_RETURN(gsql_statement,
                   transformer->BuildGsqlResolvedStatement(*pg_query));

  return absl::OkStatus();
}

void ExpectQueryError(const std::string& sql, absl::StatusCode error_code,
                      const std::string& error_substring) {
  EXPECT_THAT(RunQuery(sql), StatusIs(error_code, HasSubstr(error_substring)));
}

TEST_F(UnsupportedQueryTest, DeleteCursor) {
  ExpectQueryError("delete from keyvalue where current of cursor",
                   absl::StatusCode::kUnimplemented,
                   "CURRENT OF statements are not supported");
}

TEST_F(UnsupportedQueryTest, DeleteUsing) {
  ExpectQueryError(
      "delete from keyvalue using \"KeyValue2\" kv2 where keyvalue.key = "
      "kv2.key",
      absl::StatusCode::kUnimplemented, "USING statements are not supported");
}

TEST_F(UnsupportedQueryTest, CastToInt4) {
  ExpectQueryError("select cast(key as int4) from keyvalue",
                   absl::StatusCode::kInvalidArgument,
                   "cannot cast type bigint to integer");
}

TEST_F(UnsupportedQueryTest, JoinUnsupportedTableFunction) {
  ExpectQueryError("select * from keyvalue cross join current_date",
                   absl::StatusCode::kInvalidArgument,
                   "Unsupported function call in FROM clause");
  ExpectQueryError(
      "select * from keyvalue cross join unnest(array[1, 2], array[3, 4])",
      absl::StatusCode::kInvalidArgument,
      "UNNEST of multiple arrays and ROWS FROM expressions are not supported");
}

TEST_F(UnsupportedQueryTest, AnySomeAllWithNonArrayLiteralOrColumnExpression) {
  ExpectQueryError(
      "select 1 = any(case when true then array[1, 2] else array[3, 4] end)",
      absl::StatusCode::kInvalidArgument,
      "ANY, SOME, and IN expressions are only supported with array "
      "constructors (ARRAY[]), column references, or query parameters");
  ExpectQueryError(
      "select 1 = some(case when true then array[1, 2] else array[3, 4] end)",
      absl::StatusCode::kInvalidArgument,
      "ANY, SOME, and IN expressions are only supported with array "
      "constructors (ARRAY[]), column references, or query parameters");
  ExpectQueryError(
      "select 1 <> all(case when true then array[1, 2] else array[3, 4] end)",
      absl::StatusCode::kInvalidArgument,
      "ANY, SOME, and IN expressions are only supported with array "
      "constructors (ARRAY[]), column references, or query parameters");
  ExpectQueryError(
      "select 1 = all(case when true then array[1, 2] else array[3, 4] end)",
      absl::StatusCode::kInvalidArgument,
      "ALL expressions are only supported with array constructors (ARRAY[]), "
      "column references, or query parameters");
}

TEST_F(UnsupportedQueryTest,
       InsertSelectIntoGeneratedColumnOnConflictDoUpdate) {
  ExpectQueryError(
      "insert into generated_columns (a, b) select 1, 2 on conflict (a) do "
      "update set a = excluded.a",
      absl::StatusCode::kInvalidArgument,
      "Cannot insert into column \"b\", which is a non-writable column");
}

TEST_F(UnsupportedQueryTest, JsonIsPredicateUnsupported) {
  ExpectQueryError("SELECT '{}' IS JSON", absl::StatusCode::kInvalidArgument,
                   "Unsupported PostgreSQL expression type: JsonIsPredicate");
  ExpectQueryError("SELECT CASE WHEN '{}' IS JSON THEN 1 END",
                   absl::StatusCode::kInvalidArgument,
                   "Unsupported PostgreSQL expression type: JsonIsPredicate");
  ExpectQueryError("SELECT CASE true WHEN '{}' IS JSON THEN 1 END",
                   absl::StatusCode::kInvalidArgument,
                   "Unsupported PostgreSQL expression type: JsonIsPredicate");
  ExpectQueryError("SELECT 1 FROM keyvalue WHERE '{}' IS JSON",
                   absl::StatusCode::kInvalidArgument,
                   "Unsupported PostgreSQL expression type: JsonIsPredicate");
  ExpectQueryError("SELECT 1 FROM keyvalue HAVING '{}' IS JSON",
                   absl::StatusCode::kInvalidArgument,
                   "Unsupported PostgreSQL expression type: JsonIsPredicate");
  ExpectQueryError("SELECT ('{}' IS JSON) IN (true, false)",
                   absl::StatusCode::kInvalidArgument,
                   "Unsupported PostgreSQL expression type: JsonIsPredicate");
  ExpectQueryError("SELECT ('{}' IS JSON)::varchar(10)",
                   absl::StatusCode::kInvalidArgument,
                   "Unsupported PostgreSQL expression type: JsonIsPredicate");
  ExpectQueryError("DELETE FROM keyvalue WHERE '{}' IS JSON",
                   absl::StatusCode::kInvalidArgument,
                   "Unsupported PostgreSQL expression type: JsonIsPredicate");
  ExpectQueryError("UPDATE keyvalue SET value = 'a' WHERE '{}' IS JSON",
                   absl::StatusCode::kInvalidArgument,
                   "Unsupported PostgreSQL expression type: JsonIsPredicate");
}

TEST_F(UnsupportedQueryTest, JsonConstructorExprUnsupported) {
  ExpectQueryError(
      "SELECT json_object('a': 1)", absl::StatusCode::kInvalidArgument,
      "Unsupported PostgreSQL expression type: JsonConstructorExpr");
  ExpectQueryError(
      "SELECT json_array(1, 2)", absl::StatusCode::kInvalidArgument,
      "Unsupported PostgreSQL expression type: JsonConstructorExpr");
  ExpectQueryError(
      "SELECT CASE '{}' WHEN json_object()::text THEN 1 END",
      absl::StatusCode::kInvalidArgument,
      "Unsupported PostgreSQL expression type: JsonConstructorExpr");
  ExpectQueryError(
      "SELECT json_object(RETURNING jsonb) = ANY(ARRAY['{}'::jsonb])",
      absl::StatusCode::kInvalidArgument,
      "Unsupported PostgreSQL expression type: JsonConstructorExpr");
  ExpectQueryError(
      "SELECT count(*) FROM keyvalue GROUP BY key "
      "ORDER BY json_object()::text",
      absl::StatusCode::kInvalidArgument,
      "Unsupported PostgreSQL expression type: JsonConstructorExpr");
  ExpectQueryError(
      "DELETE FROM keyvalue WHERE json_object() IS NOT NULL",
      absl::StatusCode::kInvalidArgument,
      "Unsupported PostgreSQL expression type: JsonConstructorExpr");
}

TEST_F(UnsupportedQueryTest, CastFunctionNonConstantOrNullArgs) {
  // Non-constant typmod (Param, OpExpr, FuncExpr)
  ExpectQueryError("select pg_catalog.\"numeric\"(1.5, $1::int4)",
                   absl::StatusCode::kInvalidArgument,
                   "Cast function typmod argument must be a constant.");
  ExpectQueryError("select pg_catalog.\"numeric\"(1.5, $1::int4 + $2::int4)",
                   absl::StatusCode::kInvalidArgument,
                   "Cast function typmod argument must be a constant.");
  ExpectQueryError("select pg_catalog.\"numeric\"(1.5, '1'::int4 + '2'::int4)",
                   absl::StatusCode::kInvalidArgument,
                   "Cast function typmod argument must be a constant.");
  ExpectQueryError("select pg_catalog.\"numeric\"(1.5, abs($1::int4))",
                   absl::StatusCode::kInvalidArgument,
                   "Cast function typmod argument must be a constant.");
  ExpectQueryError("select \"varchar\"(value, $1::int4, true) from keyvalue",
                   absl::StatusCode::kInvalidArgument,
                   "Cast function typmod argument must be a constant.");
  ExpectQueryError(
      "select \"timestamptz\"(timestamp_value, $1::int4) from "
      "\"AllSpangresTypes\"",
      absl::StatusCode::kInvalidArgument,
      "Cast function typmod argument must be a constant.");

  // Non-constant explicit_cast flag (Var, OpExpr, Param)
  ExpectQueryError(
      "select \"varchar\"(string_value, '10'::int4, bool_value) from "
      "\"AllSpangresTypes\"",
      absl::StatusCode::kInvalidArgument,
      "Cast function explicit cast flag argument must be a constant.");
  ExpectQueryError(
      "select \"varchar\"(value, '10'::int4, key = 1) from keyvalue",
      absl::StatusCode::kInvalidArgument,
      "Cast function explicit cast flag argument must be a constant.");
  ExpectQueryError(
      "select \"varchar\"(value, '10'::int4, $1::bool) from keyvalue",
      absl::StatusCode::kInvalidArgument,
      "Cast function explicit cast flag argument must be a constant.");

  // Null constant typmod or explicit_cast flag (typed and untyped NULL)
  ExpectQueryError("select pg_catalog.\"numeric\"(1.5, NULL::int4)",
                   absl::StatusCode::kInvalidArgument,
                   "Cast function typmod argument cannot be null.");
  ExpectQueryError("select pg_catalog.\"numeric\"(1.5, NULL)",
                   absl::StatusCode::kInvalidArgument,
                   "Cast function typmod argument cannot be null.");
  ExpectQueryError("select \"varchar\"(value, NULL::int4, true) from keyvalue",
                   absl::StatusCode::kInvalidArgument,
                   "Cast function typmod argument cannot be null.");
  ExpectQueryError(
      "select \"varchar\"(value, '10'::int4, NULL::bool) from keyvalue",
      absl::StatusCode::kInvalidArgument,
      "Cast function explicit cast flag argument cannot be null.");
  ExpectQueryError(
      "select \"varchar\"(value, '10'::int4, NULL) from keyvalue",
      absl::StatusCode::kInvalidArgument,
      "Cast function explicit cast flag argument cannot be null.");

  // Valid constant typmod on an unsupported type still returns kUnimplemented.
  ExpectQueryError(
      "select \"timestamptz\"(timestamp_value, '6'::int4) from "
      "\"AllSpangresTypes\"",
      absl::StatusCode::kUnimplemented,
      "Casts with a typmod are generally not supported.");
}

}  // namespace
}  // namespace postgres_translator::spangres::test

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);

  return RUN_ALL_TESTS();
}
