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

#include "third_party/spanner_pg/shims/error_shim.h"

#include <cstddef>
#include <cstdint>
#include <string>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "third_party/spanner_pg/interface/regexp_evaluators.h"
#include "third_party/spanner_pg/postgres_includes/all.h"
#include "third_party/spanner_pg/shims/parser_output_serialization.h"
#include "third_party/spanner_pg/util/pg_list_iterators.h"
#include "third_party/spanner_pg/util/postgres.h"
#include "third_party/spanner_pg/util/valid_memory_context_fixture.h"
#include "third_party/spanner_pg/src/include/nodes/parsenodes.h"
#include "third_party/spanner_pg/src/include/nodes/value.h"
#include "third_party/spanner_pg/src/include/utils/elog.h"
#include "third_party/spanner_pg/src/include/utils/palloc.h"

namespace postgres_translator {

namespace {

using ::postgres_translator::function_evaluators::CleanupRegexCache;
using ::postgres_translator::test::ValidMemoryContext;
using ::testing::HasSubstr;
using ::testing::StrEq;
using ::googlesql_base::testing::IsOkAndHolds;
using ::googlesql_base::testing::StatusIs;

// Arbitrary scalar whose bit pattern (0x41414141) would become a bogus pointer
// if an IntList cell were ever misread as a Node*.
constexpr int kSentinelPointerBits = 0x41414141;

class ErrorShimTest : public ValidMemoryContext {
  void TearDown() override {
    CleanupRegexCache();
    ValidMemoryContext::TearDown();
  }
};

// Simple demonstration of error shim for checked calls that throw and that do
// not throw. Verify returns are expected and that control always returns to the
// test function.
TEST_F(ErrorShimTest, BasicError) {
  const int err_code = ERRCODE_INTERNAL_ERROR;

  EXPECT_TRUE(TEST_CheckedError(/*throw_error=*/false, err_code).ok());
  // Verify flow resumes and error is reported.
  EXPECT_FALSE(TEST_CheckedError(/*throw_error=*/true, err_code).ok());
}

// Test that FATAL and PANIC errors are correctly caught.
TEST_F(ErrorShimTest, FatalPanic) {
  const bool throw_error = true;
  // Test FATAL and PANIC errors. Ensure control flow returns to this function.
  EXPECT_FALSE(TEST_CheckedFatal(throw_error, ERRCODE_INTERNAL_ERROR).ok());
  EXPECT_FALSE(TEST_CheckedPanic(throw_error, ERRCODE_INTERNAL_ERROR).ok());
}

// Helper function that passes a PostgreSQL error code through the error shim
// and gets the resulting absl error code.
absl::StatusCode PgErrorToCode(int postgres_error_code) {
  return TEST_CheckedError(/*throw_error=*/true, postgres_error_code)
      .status()
      .code();
}

// Test that PostgreSQL error codes get correctly translated to g3 error
// codes.
TEST_F(ErrorShimTest, ErrorCodes) {
  EXPECT_EQ(PgErrorToCode(ERRCODE_INTERNAL_ERROR), absl::StatusCode::kInternal);
  EXPECT_EQ(PgErrorToCode(ERRCODE_FEATURE_NOT_SUPPORTED),
            absl::StatusCode::kUnimplemented);
  EXPECT_EQ(PgErrorToCode(ERRCODE_INSUFFICIENT_RESOURCES),
            absl::StatusCode::kResourceExhausted);
  EXPECT_EQ(PgErrorToCode(ERRCODE_STATEMENT_TOO_COMPLEX),
            absl::StatusCode::kOutOfRange);
  EXPECT_EQ(PgErrorToCode(ERRCODE_OUT_OF_MEMORY),
            absl::StatusCode::kResourceExhausted);
  EXPECT_EQ(PgErrorToCode(ERRCODE_SYNTAX_ERROR),
            absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(PgErrorToCode(ERRCODE_INSUFFICIENT_PRIVILEGE),
            absl::StatusCode::kPermissionDenied);
  EXPECT_EQ(PgErrorToCode(ERRCODE_INDEX_CORRUPTED),
            absl::StatusCode::kDataLoss);
  EXPECT_EQ(PgErrorToCode(ERRCODE_DATA_CORRUPTED), absl::StatusCode::kDataLoss);
  EXPECT_EQ(PgErrorToCode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
            absl::StatusCode::kOutOfRange);
  EXPECT_EQ(PgErrorToCode(ERRCODE_UNDEFINED_TABLE),
            absl::StatusCode::kNotFound);
  EXPECT_EQ(PgErrorToCode(ERRCODE_UNDEFINED_OBJECT),
            absl::StatusCode::kNotFound);
  EXPECT_EQ(PgErrorToCode(ERRCODE_DATA_EXCEPTION),
            absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(PgErrorToCode(ERRCODE_INVALID_TEXT_REPRESENTATION),
            absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(
      PgErrorToCode(ERRCODE_QUERY_CANCELED),  // NOLINT(misc-include-cleaner)
      absl::StatusCode::kCancelled);
}

// Test that the parser works correctly both when it errors and when it runs
// successfully.
TEST_F(ErrorShimTest, ParserError) {
  const char* success_query = "select 1;";
  const char* fail_query = "NOT A VALID QUERY";
  auto success_status = CheckedPgRawParser(success_query);
  EXPECT_TRUE(success_status.ok());
  auto failure_status = CheckedPgRawParser(fail_query);
  EXPECT_FALSE(failure_status.ok());
  EXPECT_EQ(failure_status.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(failure_status.status().message(),
            "[ERROR] syntax error at or near \"NOT\"");
}

// Test that legacy elog() errors are correctly handled.
TEST_F(ErrorShimTest, ElogError) {
  EXPECT_TRUE(TEST_CheckedElogError(/*throw_error=*/false).ok());
  // Verify flow resumes and error is reported.
  EXPECT_FALSE(TEST_CheckedElogError(/*throw_error=*/true).ok());
}

TEST_F(ErrorShimTest, AnalyzerError) {
  const char* success_query = "select 1;";
  const char* fail_query = "select sqrt(\"foo\");";

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(List * lst, CheckedPgRawParser(success_query));
  for (RawStmt* stmt : StructList<RawStmt*>(lst)) {
    auto success_status =
        CheckedPgParseAnalyze(stmt, success_query, nullptr, 0, nullptr);
    EXPECT_TRUE(success_status.ok());
  }

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(lst, CheckedPgRawParser(fail_query));

  for (RawStmt* stmt : StructList<RawStmt*>(lst)) {
    auto failure_status =
        CheckedPgParseAnalyze(stmt, fail_query, nullptr, 0, nullptr);
    EXPECT_FALSE(failure_status.ok());
    EXPECT_EQ(failure_status.status().code(),
              absl::StatusCode::kInvalidArgument);
  }
}

TEST_F(ErrorShimTest, StringToNode) {
  // `stringToNode` requires a `char*`, NOT a `const char*`.
  // This means we have to make a copy in mutable memory.
  char* invalid_query = strdup("INVALID SERIALIZED STRING");
  auto status = CheckedPgStringToNode(invalid_query);
  free(invalid_query);

  EXPECT_EQ(status.status().message(),
            "[ERROR] unrecognized token: \"INVALID\"");
}

TEST_F(ErrorShimTest, StringToNodeTruncatedAndMalformedInputs) {
  const char* truncated_inputs[] = {
      "{",
      "{RAWSTMT",
      "{RAWSTMT :stmt <> :stmt_location",
      "{RAWSTMT :stmt <> :stmt_location 0 :stmt_len",
      "{A_CONST",
      "{A_EXPR :kind",
      "{A_EXPR :kind 0",
      "{BOOLEXPR",
      "{BOOLEXPR :boolop",
      "{ALIAS",
      "{ALIAS :aliasname",
      "{INTOCLAUSE :rel <> :colNames <> :accessMethod <> :options <> "
      ":onCommit",
      "{RANGETBLENTRY :alias <> :eref <> :rtekind 0 :relid",
      "{RANGETBLENTRY :alias <> :eref <> :rtekind 0 :relid 1 :relkind",
      "{RANGETBLENTRY :alias <> :eref <> :rtekind 3 :functions <> "
      ":funcordinality",
      "{RANGETBLENTRY :alias <> :eref <> :rtekind 7 :enrname <> :enrtuples",
      "{ROWMARKCLAUSE :rti",
      "{PLANNEDSTMT :commandType 1 :queryId",
      "{PLACEHOLDERVAR :phexpr <>",
      "{APPENDRELINFO :parent_relid 1 :child_relid 2 :parent_reltype 0 "
      ":child_reltype 0 :translated_vars <> :num_child_cols 1",
      "{FETCHSTMT :direction 0 :howMany",
      "{CONST :consttype 23 :consttypmod -1 :constcollid 0 :constlen 4 "
      ":constbyval true :constisnull false :location -1",
      "{CONST :consttype 23 :consttypmod -1 :constcollid 0 :constlen 4 "
      ":constbyval true :constisnull false :location -1 :constvalue",
      "{CONST :consttype 23 :consttypmod -1 :constcollid 0 :constlen 4 "
      ":constbyval true :constisnull true :location -1 :constvalue",
      "{EXTENSIBLENODE",
      "{EXTENSIBLENODE :extnodename",
      "{CUSTOMSCAN :scan.plan.startup_cost 0 :scan.plan.total_cost 0 "
      ":scan.plan.plan_rows 0 :scan.plan.plan_width 0 "
      ":scan.plan.parallel_aware false :scan.plan.parallel_safe false "
      ":scan.plan.async_capable false :scan.plan.plan_node_id 0 "
      ":scan.plan.targetlist <> :scan.plan.qual <> :scan.plan.lefttree <> "
      ":scan.plan.righttree <> :scan.plan.initPlan <> "
      ":scan.plan.extParam (b) :scan.plan.allParam (b) :scan.scanrelid 0 "
      ":flags 0 :custom_plans <> :custom_exprs <> :custom_private <> "
      ":custom_scan_tlist <> :custom_relids (b)",
      "{CUSTOMSCAN :scan.plan.startup_cost 0 :scan.plan.total_cost 0 "
      ":scan.plan.plan_rows 0 :scan.plan.plan_width 0 "
      ":scan.plan.parallel_aware false :scan.plan.parallel_safe false "
      ":scan.plan.async_capable false :scan.plan.plan_node_id 0 "
      ":scan.plan.targetlist <> :scan.plan.qual <> :scan.plan.lefttree <> "
      ":scan.plan.righttree <> :scan.plan.initPlan <> "
      ":scan.plan.extParam (b) :scan.plan.allParam (b) :scan.scanrelid 0 "
      ":flags 0 :custom_plans <> :custom_exprs <> :custom_private <> "
      ":custom_scan_tlist <> :custom_relids (b) :methods",
  };

  for (const char* input : truncated_inputs) {
    EXPECT_THAT(CheckedPgStringToNode(input),
                StatusIs(absl::StatusCode::kUnknown,
                         HasSubstr("unexpected end of node string")))
        << "Input: " << input;
  }

  for (const char* input :
       {"{A_CONST :val", "{A_CONST :val <> :location -1}"}) {
    EXPECT_THAT(CheckedPgStringToNode(input),
                StatusIs(absl::StatusCode::kUnknown,
                         HasSubstr("unexpected null value in A_Const")))
        << "Input: " << input;
  }

  EXPECT_THAT(CheckedPgStringToNode("{EXTENSIBLENODE :extnodename <>}"),
              StatusIs(absl::StatusCode::kUnknown,
                       HasSubstr("extnodename has to be supplied")));

  EXPECT_THAT(
      CheckedPgStringToNode(
          "{CUSTOMSCAN :scan.plan.startup_cost 0 :scan.plan.total_cost 0 "
          ":scan.plan.plan_rows 0 :scan.plan.plan_width 0 "
          ":scan.plan.parallel_aware false :scan.plan.parallel_safe false "
          ":scan.plan.async_capable false :scan.plan.plan_node_id 0 "
          ":scan.plan.targetlist <> :scan.plan.qual <> "
          ":scan.plan.lefttree <> :scan.plan.righttree <> "
          ":scan.plan.initPlan <> :scan.plan.extParam (b) "
          ":scan.plan.allParam (b) :scan.scanrelid 0 :flags 0 "
          ":custom_plans <> :custom_exprs <> :custom_private <> "
          ":custom_scan_tlist <> :custom_relids (b) :methods <>}"),
      StatusIs(absl::StatusCode::kUnknown,
               HasSubstr("custom_name has to be supplied")));
}

TEST_F(ErrorShimTest, StringToNodeTypeConfusionAndInvalidArrayLength) {
  // RTE_TABLEFUNC (rtekind == 4) with a non-TableFunc node in :tablefunc.
  EXPECT_THAT(
      CheckedPgStringToNode(
          "{RANGETBLENTRY :alias <> :eref <> :rtekind 4 :tablefunc {A_STAR} "
          ":lateral false :inh false :inFromCl false :securityQuals <> "
          ":tableHints <>}"),
      StatusIs(absl::StatusCode::kInternal,
               HasSubstr("unexpected node type")));

  // MergeJoin with a non-List node in :mergeclauses used to size
  // :mergeFamilies.
  EXPECT_THAT(
      CheckedPgStringToNode(
          "{MERGEJOIN :join.plan.startup_cost 0 :join.plan.total_cost 0 "
          ":join.plan.plan_rows 0 :join.plan.plan_width 0 "
          ":join.plan.parallel_aware false :join.plan.parallel_safe false "
          ":join.plan.async_capable false :join.plan.plan_node_id 0 "
          ":join.plan.targetlist <> :join.plan.qual <> :join.plan.lefttree <> "
          ":join.plan.righttree <> :join.plan.initPlan <> "
          ":join.plan.extParam (b) :join.plan.allParam (b) :join.jointype 0 "
          ":join.inner_unique false :join.joinqual <> "
          ":skip_mark_restore false :mergeclauses {A_STAR} "
          ":mergeFamilies (1) :mergeCollations <> :mergeStrategies <> "
          ":mergeNullsFirst <>}"),
      StatusIs(absl::StatusCode::kInternal,
               HasSubstr("unexpected node type for List")));

  // Valid MergeJoin cases for checked_list_length() with NIL (<>) and a
  // non-empty List.
  GOOGLESQL_EXPECT_OK(CheckedPgStringToNode(
      "{MERGEJOIN :join.plan.startup_cost 0 :join.plan.total_cost 0 "
      ":join.plan.plan_rows 0 :join.plan.plan_width 0 "
      ":join.plan.parallel_aware false :join.plan.parallel_safe false "
      ":join.plan.async_capable false :join.plan.plan_node_id 0 "
      ":join.plan.targetlist <> :join.plan.qual <> :join.plan.lefttree <> "
      ":join.plan.righttree <> :join.plan.initPlan <> "
      ":join.plan.extParam (b) :join.plan.allParam (b) :join.jointype 0 "
      ":join.inner_unique false :join.joinqual <> "
      ":skip_mark_restore false :mergeclauses <> "
      ":mergeFamilies <> :mergeCollations <> :mergeStrategies <> "
      ":mergeNullsFirst <>}"));
  GOOGLESQL_EXPECT_OK(CheckedPgStringToNode(
      "{MERGEJOIN :join.plan.startup_cost 0 :join.plan.total_cost 0 "
      ":join.plan.plan_rows 0 :join.plan.plan_width 0 "
      ":join.plan.parallel_aware false :join.plan.parallel_safe false "
      ":join.plan.async_capable false :join.plan.plan_node_id 0 "
      ":join.plan.targetlist <> :join.plan.qual <> :join.plan.lefttree <> "
      ":join.plan.righttree <> :join.plan.initPlan <> "
      ":join.plan.extParam (b) :join.plan.allParam (b) :join.jointype 0 "
      ":join.inner_unique false :join.joinqual <> "
      ":skip_mark_restore false :mergeclauses ({A_STAR}) "
      ":mergeFamilies (1) :mergeCollations (1) :mergeStrategies (1) "
      ":mergeNullsFirst (true)}"));

  // Negative scalar array length in READ_SCALAR_ARRAY.
  EXPECT_THAT(
      CheckedPgStringToNode(
          "{AGG :plan.startup_cost 0 :plan.total_cost 0 :plan.plan_rows 0 "
          ":plan.plan_width 0 :plan.parallel_aware false "
          ":plan.parallel_safe false :plan.async_capable false "
          ":plan.plan_node_id 0 :plan.targetlist <> :plan.qual <> "
          ":plan.lefttree <> :plan.righttree <> :plan.initPlan <> "
          ":plan.extParam (b) :plan.allParam (b) :aggstrategy 0 :aggsplit 0 "
          ":numCols -1 :grpColIdx (1) :grpOperators <> :grpCollations <> "
          ":numGroups 1 :transitionSpace 0 :aggParams (b) :groupingSets <> "
          ":chain <>}"),
      StatusIs(absl::StatusCode::kUnknown,
               HasSubstr("invalid scalar array length")));

  // Boundary case numCols == 0 in READ_SCALAR_ARRAY.
  GOOGLESQL_EXPECT_OK(CheckedPgStringToNode(
      "{AGG :plan.startup_cost 0 :plan.total_cost 0 :plan.plan_rows 0 "
      ":plan.plan_width 0 :plan.parallel_aware false "
      ":plan.parallel_safe false :plan.async_capable false "
      ":plan.plan_node_id 0 :plan.targetlist <> :plan.qual <> "
      ":plan.lefttree <> :plan.righttree <> :plan.initPlan <> "
      ":plan.extParam (b) :plan.allParam (b) :aggstrategy 0 :aggsplit 0 "
      ":numCols 0 :grpColIdx () :grpOperators <> :grpCollations <> "
      ":numGroups 1 :transitionSpace 0 :aggParams (b) :groupingSets <> "
      ":chain <>}"));
}

TEST_F(ErrorShimTest, StringToNodeConstRoundtrip) {
  // Valid varlena Const roundtrip.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Datum text_datum,
                       CheckedPgStringToDatum("hello", TEXTOID));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      Const * valid_const,
      CheckedPgMakeConst(TEXTOID, -1, DEFAULT_COLLATION_OID, -1, text_datum,
                         /*constisnull=*/false, /*constbyval=*/false));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(char* serialized_const,
                       CheckedPgNodeToString(valid_const));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(void* deserialized_node,
                       CheckedPgStringToNode(serialized_const));
  Const* roundtrip_const = internal::PostgresCastNode(Const, deserialized_node);
  EXPECT_THAT(CheckedPgTextDatumGetCString(roundtrip_const->constvalue),
              IsOkAndHolds(StrEq("hello")));

  // Valid byval Const roundtrip.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      Const * valid_byval_const,
      CheckedPgMakeConst(INT4OID, -1, InvalidOid, 4, Int32GetDatum(42),
                         /*constisnull=*/false, /*constbyval=*/true));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(char* serialized_byval_const,
                       CheckedPgNodeToString(valid_byval_const));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(void* deserialized_byval_node,
                       CheckedPgStringToNode(serialized_byval_const));
  Const* roundtrip_byval_const =
      internal::PostgresCastNode(Const, deserialized_byval_node);
  EXPECT_EQ(DatumGetInt32(roundtrip_byval_const->constvalue), 42);

  // Valid fixed-length pass-by-reference Const (NAMEOID, typlen = 64).
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Datum name_datum,
                       CheckedPgStringToDatum("my_name", NAMEOID));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      Const * valid_name_const,
      CheckedPgMakeConst(NAMEOID, -1, C_COLLATION_OID, NAMEDATALEN, name_datum,
                         /*constisnull=*/false, /*constbyval=*/false));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(char* serialized_name_const,
                       CheckedPgNodeToString(valid_name_const));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(void* deserialized_name_node,
                       CheckedPgStringToNode(serialized_name_const));
  Const* roundtrip_name_const =
      internal::PostgresCastNode(Const, deserialized_name_node);
  EXPECT_STREQ(NameStr(*DatumGetName(roundtrip_name_const->constvalue)),
               "my_name");

  // Valid cstring pass-by-reference Const (CSTRINGOID, constlen = -2).
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      void* deserialized_cstring_node,
      CheckedPgStringToNode(
          "{CONST :consttype 2275 :consttypmod -1 :constcollid 0 :constlen -2 "
          ":constbyval false :constisnull false :location 0 "
          ":constvalue 4 [ 65 66 67 0 ]}"));
  Const* roundtrip_cstring_const =
      internal::PostgresCastNode(Const, deserialized_cstring_node);
  EXPECT_THAT(
      CheckedPgCStringDatumToCString(roundtrip_cstring_const->constvalue),
      IsOkAndHolds(StrEq("ABC")));

  // Valid null Const (:constisnull true ... :constvalue <>).
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      void* deserialized_null_node,
      CheckedPgStringToNode(
          "{CONST :consttype 25 :consttypmod -1 :constcollid 100 :constlen -1 "
          ":constbyval false :constisnull true :location 0 :constvalue <>}"));
  Const* roundtrip_null_const =
      internal::PostgresCastNode(Const, deserialized_null_node);
  EXPECT_TRUE(roundtrip_null_const->constisnull);
}

TEST_F(ErrorShimTest, StringToNodeConstDatumValidation) {
  // (consttype, constlen, constbyval) mismatches against pg_type catalog.
  for (const char* input : {
           "{CONST :consttype 23 :consttypmod -1 :constcollid 0 :constlen 0 "
           ":constbyval true :constisnull false :location 0 "
           ":constvalue 4 [ 1 0 0 0 0 0 0 0 ]}",
           "{CONST :consttype 25 :consttypmod -1 :constcollid 100 :constlen 4 "
           ":constbyval false :constisnull false :location 0 "
           ":constvalue 4 [ 0 16 0 0 ]}",
           "{CONST :consttype 25 :consttypmod -1 :constcollid 100 :constlen 8 "
           ":constbyval true :constisnull false :location 0 "
           ":constvalue 8 [ 1 0 0 0 0 0 0 0 ]}",
           "{CONST :consttype 20 :consttypmod -1 :constcollid 0 :constlen 1 "
           ":constbyval false :constisnull false :location 0 "
           ":constvalue 1 [ 1 ]}",
       }) {
    EXPECT_THAT(CheckedPgStringToNode(input),
                StatusIs(absl::StatusCode::kUnknown,
                         HasSubstr("Const metadata")))
        << "Input: " << input;
  }

  // Fixed-length Const (byval and pass-by-reference) with mismatched datum
  // length.
  EXPECT_THAT(
      CheckedPgStringToNode(
          "{CONST :consttype 23 :consttypmod -1 :constcollid 0 :constlen 4 "
          ":constbyval true :constisnull false :location 0 "
          ":constvalue 2 [ 1 0 0 0 0 0 0 0 ]}"),
      StatusIs(absl::StatusCode::kUnknown,
               HasSubstr("datum length 2 does not match constlen 4")));
  EXPECT_THAT(
      CheckedPgStringToNode(
          "{CONST :consttype 1186 :consttypmod -1 :constcollid 0 :constlen 16 "
          ":constbyval false :constisnull false :location 0 "
          ":constvalue 4 [ 1 2 3 4 ]}"),
      StatusIs(absl::StatusCode::kUnknown,
               HasSubstr("datum length 4 does not match constlen 16")));

  // Varlena Const with < VARHDRSZ (0 or 2 bytes) or extended header (1-byte
  // short VARATT_IS_1B, external TOAST VARATT_IS_1B_E, or compressed
  // VARATT_IS_COMPRESSED).
  for (const char* input : {
           "{CONST :consttype 25 :consttypmod -1 :constcollid 100 :constlen -1 "
           ":constbyval false :constisnull false :location 0 "
           ":constvalue 0 [ ]}",
           "{CONST :consttype 25 :consttypmod -1 :constcollid 100 :constlen -1 "
           ":constbyval false :constisnull false :location 0 "
           ":constvalue 2 [ 0 0 ]}",
           "{CONST :consttype 25 :consttypmod -1 :constcollid 100 :constlen -1 "
           ":constbyval false :constisnull false :location 0 "
           ":constvalue 1 [ 3 ]}",
           "{CONST :consttype 25 :consttypmod -1 :constcollid 100 :constlen -1 "
           ":constbyval false :constisnull false :location 0 "
           ":constvalue 18 [ 1 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 ]}",
           "{CONST :consttype 25 :consttypmod -1 :constcollid 100 :constlen -1 "
           ":constbyval false :constisnull false :location 0 "
           ":constvalue 8 [ 34 0 0 0 251 255 255 63 ]}",
       }) {
    EXPECT_THAT(CheckedPgStringToNode(input),
                StatusIs(absl::StatusCode::kUnknown,
                         HasSubstr("invalid varlena datum in Const")))
        << "Input: " << input;
  }

  // Forged 4-byte varlena header claiming 1024 bytes inside a 4-byte buffer.
  EXPECT_THAT(
      CheckedPgStringToNode(
          "{CONST :consttype 25 :consttypmod -1 :constcollid 100 :constlen -1 "
          ":constbyval false :constisnull false :location 0 "
          ":constvalue 4 [ 0 16 0 0 ]}"),
      StatusIs(absl::StatusCode::kUnknown,
               HasSubstr("varlena header size 1024 does not match datum "
                         "length 4")));

  // C-string pass-by-reference Const without NUL terminator or embedded NUL.
  for (const char* input : {
           "{CONST :consttype 2275 :consttypmod -1 :constcollid 0 :constlen -2 "
           ":constbyval false :constisnull false :location 0 "
           ":constvalue 3 [ 65 66 67 ]}",
           "{CONST :consttype 2275 :consttypmod -1 :constcollid 0 :constlen -2 "
           ":constbyval false :constisnull false :location 0 "
           ":constvalue 3 [ 65 0 0 ]}",
       }) {
    EXPECT_THAT(CheckedPgStringToNode(input),
                StatusIs(absl::StatusCode::kUnknown,
                         HasSubstr("invalid cstring datum length 3")))
        << "Input: " << input;
  }

  // Excessive allocation size (> MaxAllocSize), truncated 512 MB varlena, and
  // mid-array truncated datums.
  for (const char* input : {
           "{CONST :consttype 25 :consttypmod -1 :constcollid 100 :constlen -1 "
           ":constbyval false :constisnull false :location 0 "
           ":constvalue 1073741824 [ 0 ]}",
           "{CONST :consttype 25 :consttypmod -1 :constcollid 100 :constlen -1 "
           ":constbyval false :constisnull false :location 0 "
           ":constvalue 536870912 [",
           "{CONST :consttype 23 :consttypmod -1 :constcollid 0 :constlen 4 "
           ":constbyval true :constisnull false :location 0 "
           ":constvalue 4 [ 1 2",
           "{CONST :consttype 25 :consttypmod -1 :constcollid 100 :constlen -1 "
           ":constbyval false :constisnull false :location 0 "
           ":constvalue 2 [ 1    ",
       }) {
    EXPECT_THAT(CheckedPgStringToNode(input),
                StatusIs(absl::StatusCode::kUnknown,
                         HasSubstr("unexpected end of node string")))
        << "Input: " << input;
  }
}

// Replaces the balanced `{needle...}` or `({needle...})` substring starting at
// `needle` with `replacement`.
absl::StatusOr<std::string> ReplaceBalancedSubtree(
    absl::string_view serialized, absl::string_view needle,
    absl::string_view replacement) {
  std::string result(serialized);
  size_t start = result.find(needle);
  if (start == std::string::npos) {
    return absl::NotFoundError("needle not found in serialized parse tree");
  }
  char open_delim = result[start];
  char close_delim = (open_delim == '(') ? ')' : '}';
  int depth = 0;
  size_t end = start;
  for (; end < result.size(); ++end) {
    if (result[end] == open_delim) {
      ++depth;
    } else if (result[end] == close_delim && --depth == 0) {
      ++end;
      break;
    }
  }
  if (depth != 0) {
    return absl::InvalidArgumentError("unbalanced delimiters in parse tree");
  }
  result.replace(start, end - start, replacement);
  return result;
}

TEST_F(ErrorShimTest, StringToNodeRejectsMismatchedTypedFieldTag) {
  const char* sql = "SELECT 1::int4";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(List * parse_tree, CheckedPgRawParser(sql));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(char* serialized, CheckedPgNodeToString(parse_tree));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::string spliced,
      ReplaceBalancedSubtree(serialized, "{TYPENAME ",
                             "{PARAMREF :number 0 :location 0}"));

  EXPECT_THAT(
      CheckedPgStringToNode(spliced.c_str()),
      StatusIs(absl::StatusCode::kInternal, HasSubstr("unexpected node type")));
}

TEST_F(ErrorShimTest, StringToNodeRejectsNonListInListField) {
  const char* sql = "WITH x AS (SELECT 1) SELECT 1";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(List * parse_tree, CheckedPgRawParser(sql));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(char* serialized, CheckedPgNodeToString(parse_tree));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::string spliced,
      ReplaceBalancedSubtree(serialized, "({COMMONTABLEEXPR ",
                             "{PARAMREF :number 0 :location 0}"));

  EXPECT_THAT(CheckedPgStringToNode(spliced.c_str()),
              StatusIs(absl::StatusCode::kInternal,
                       HasSubstr("unexpected node type for List")));
}

TEST_F(ErrorShimTest, StringToNodeRejectsScalarListInPointerListField) {
  const char* sql = "WITH x AS (SELECT 1) SELECT 1";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(List * parse_tree, CheckedPgRawParser(sql));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(char* serialized, CheckedPgNodeToString(parse_tree));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::string spliced,
      ReplaceBalancedSubtree(serialized, "({COMMONTABLEEXPR ",
                             absl::StrCat("(i ", kSentinelPointerBits, ")")));

  EXPECT_THAT(CheckedPgStringToNode(spliced.c_str()),
              StatusIs(absl::StatusCode::kInternal,
                       HasSubstr("unexpected node type for List")));
}

TEST_F(ErrorShimTest, StringToNodeRejectsPointerListInScalarListFields) {
  CommonTableExpr* cte = makeNode(CommonTableExpr);
  cte->ctename = pstrdup("x");
  cte->ctecoltypes = list_make1_oid(INT4OID);
  cte->ctecoltypmods = list_make1_int(-1);
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(char* serialized, CheckedPgNodeToString(cte));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::string bad_oid_list,
      ReplaceBalancedSubtree(serialized, "(o ",
                             "({PARAMREF :number 0 :location 0})"));
  EXPECT_THAT(CheckedPgStringToNode(bad_oid_list.c_str()),
              StatusIs(absl::StatusCode::kInternal,
                       HasSubstr("unexpected node type for List")));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::string bad_int_list,
      ReplaceBalancedSubtree(serialized, "(i ",
                             "({PARAMREF :number 0 :location 0})"));
  EXPECT_THAT(CheckedPgStringToNode(bad_int_list.c_str()),
              StatusIs(absl::StatusCode::kInternal,
                       HasSubstr("unexpected node type for List")));
}

TEST_F(ErrorShimTest, StringToNodeRejectsNonListInAExprRexpr) {
  {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(List * parse_tree,
                         CheckedPgRawParser("SELECT 1 IN (2, 3)"));
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(char* serialized, CheckedPgNodeToString(parse_tree));

    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        std::string int_list_rexpr,
        ReplaceBalancedSubtree(serialized, "({A_CONST ",
                               absl::StrCat("(i ", kSentinelPointerBits, ")")));
    EXPECT_THAT(CheckedPgStringToNode(int_list_rexpr.c_str()),
                StatusIs(absl::StatusCode::kInternal,
                         HasSubstr("unexpected node type for List")));

    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        std::string paramref_rexpr,
        ReplaceBalancedSubtree(serialized, "({A_CONST ",
                               "{PARAMREF :number 0 :location 0}"));
    EXPECT_THAT(CheckedPgStringToNode(paramref_rexpr.c_str()),
                StatusIs(absl::StatusCode::kInternal,
                         HasSubstr("unexpected node type for List")));
  }

  {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(List * parse_tree,
                         CheckedPgRawParser("SELECT 1 BETWEEN 2 AND 3"));
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(char* serialized, CheckedPgNodeToString(parse_tree));

    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        std::string int_list_rexpr,
        ReplaceBalancedSubtree(serialized, "({A_CONST ",
                               absl::StrCat("(i ", kSentinelPointerBits, ")")));
    EXPECT_THAT(CheckedPgStringToNode(int_list_rexpr.c_str()),
                StatusIs(absl::StatusCode::kInternal,
                         HasSubstr("unexpected node type for List")));
  }
}

TEST_F(ErrorShimTest, StringToNodeValidatesGroupingSetContentListKind) {
  GroupingSet* rollup = makeNode(GroupingSet);
  rollup->kind = GROUPING_SET_ROLLUP;
  rollup->content = list_make1_int(1);
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(char* rollup_serialized, CheckedPgNodeToString(rollup));
  EXPECT_THAT(CheckedPgStringToNode(rollup_serialized),
              StatusIs(absl::StatusCode::kInternal,
                       HasSubstr("unexpected node type for List")));

  GroupingSet* simple = makeNode(GroupingSet);
  simple->kind = GROUPING_SET_SIMPLE;
  simple->content = list_make1_int(1);
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(char* simple_serialized, CheckedPgNodeToString(simple));
  GOOGLESQL_EXPECT_OK(CheckedPgStringToNode(simple_serialized));
}

TEST_F(ErrorShimTest, DeserializeParseQueryRejectsNonListAndNonRawStmt) {
  EXPECT_THAT(
      spangres::DeserializeParseQuery("{PARAMREF :number 0 :location 0}"),
      StatusIs(absl::StatusCode::kInternal,
               HasSubstr("unexpected node type for parse query list")));
  EXPECT_THAT(
      spangres::DeserializeParseQuery("({PARAMREF :number 0 :location 0})"),
      StatusIs(absl::StatusCode::kInternal,
               HasSubstr("unexpected element node type in parse query list")));
}

TEST_F(ErrorShimTest, InvalidStringToByteaErrors) {
  std::string invalid_bytes = "b\"\x83NN\xcb\\\xb6\x83\x7f+p\"";
  EXPECT_THAT(CheckedPgStringToDatum(invalid_bytes.c_str(), BYTEAOID),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("invalid input syntax for type bytea")));
}

TEST_F(ErrorShimTest, CheckedPgStringToNameSucceeds) {
  std::string test_string = "test string";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Datum datum,
                       CheckedPgStringToDatum(test_string.c_str(), NAMEOID));

  char* new_test_string = DatumGetCString(DirectFunctionCall1(nameout, datum));
  EXPECT_STREQ(new_test_string, test_string.c_str());
}

TEST_F(ErrorShimTest, CheckedPgStringToByteaSucceeds) {
  std::string bytes_string = "\\x01";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Datum datum,
                       CheckedPgStringToDatum(bytes_string.c_str(), BYTEAOID));

  char* new_byte_string = DatumGetCString(DirectFunctionCall1(byteaout, datum));
  EXPECT_STREQ(new_byte_string, bytes_string.c_str());
}

TEST_F(ErrorShimTest, TextDatumToCString) {
  std::string test_string = "test string";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Datum datum,
                       CheckedPgStringToDatum(test_string.c_str(), TEXTOID));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(char* new_test_string,
                       CheckedPgTextDatumGetCString(datum));

  EXPECT_STREQ(new_test_string, test_string.c_str());
}

TEST_F(ErrorShimTest, CheckedOidFunctionCall1) {
  // Non-null result
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Datum input_string,
                       CheckedPgStringToDatum("a", TEXTOID));
  GOOGLESQL_EXPECT_OK(CheckedOidFunctionCall1(F_QUOTE_IDENT, input_string));

  // CheckedOidFunctionCall* does not support NULL results
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(ArrayType * input_array,
                       CheckedPgConstructEmptyArray(TEXTOID));
  Datum input_array_datum = PointerGetDatum(input_array);
  EXPECT_THAT(CheckedOidFunctionCall1(F_ARRAY_DIMS, input_array_datum),
              StatusIs(absl::StatusCode::kUnknown, HasSubstr("returned NULL")));
}

TEST_F(ErrorShimTest, CheckedOidFunctionCall2) {
  // Non-null result
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Datum input_string,
                       CheckedPgStringToDatum("a", TEXTOID));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Datum input_pattern,
                       CheckedPgStringToDatum("(a)", TEXTOID));
  GOOGLESQL_EXPECT_OK(CheckedOidFunctionCall2(F_REGEXP_MATCH_TEXT_TEXT, input_string,
                                    input_pattern));

  // CheckedOidFunctionCall* does not support NULL results
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(input_string, CheckedPgStringToDatum("a", TEXTOID));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(input_pattern, CheckedPgStringToDatum("(b)", TEXTOID));
  EXPECT_THAT(CheckedOidFunctionCall2(F_REGEXP_MATCH_TEXT_TEXT, input_string,
                                      input_pattern),
              StatusIs(absl::StatusCode::kUnknown, HasSubstr("returned NULL")));
}

TEST_F(ErrorShimTest, CheckedOidFunctionCall3) {
  // Non-null result
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Datum input_string,
                       CheckedPgStringToDatum("a", TEXTOID));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Datum input_pattern,
                       CheckedPgStringToDatum("(a)", TEXTOID));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Datum input_flags, CheckedPgStringToDatum("i", TEXTOID));
  GOOGLESQL_EXPECT_OK(CheckedOidFunctionCall3(F_REGEXP_MATCH_TEXT_TEXT, input_string,
                                    input_pattern, input_flags));

  // CheckedOidFunctionCall* does not support NULL results
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(input_string, CheckedPgStringToDatum("a", TEXTOID));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(input_pattern, CheckedPgStringToDatum("(b)", TEXTOID));
  EXPECT_THAT(CheckedOidFunctionCall3(F_REGEXP_MATCH_TEXT_TEXT, input_string,
                                      input_pattern, input_flags),
              StatusIs(absl::StatusCode::kUnknown, HasSubstr("returned NULL")));
}

TEST_F(ErrorShimTest, CheckedNullableOidFunctionCall1) {
  // Non-null result
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Datum input_string,
                       CheckedPgStringToDatum("a", TEXTOID));
  GOOGLESQL_EXPECT_OK(CheckedNullableOidFunctionCall1(F_QUOTE_IDENT, input_string));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(ArrayType * input_array,
                       CheckedPgConstructEmptyArray(TEXTOID));
  Datum input_array_datum = PointerGetDatum(input_array);
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      Datum result_datum,
      CheckedNullableOidFunctionCall1(F_ARRAY_DIMS, input_array_datum));
  EXPECT_EQ(result_datum, NULL_DATUM);
}

TEST_F(ErrorShimTest, CheckedNullableOidFunctionCall2) {
  // Non-null result
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Datum input_string,
                       CheckedPgStringToDatum("a", TEXTOID));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Datum input_pattern,
                       CheckedPgStringToDatum("(a)", TEXTOID));
  GOOGLESQL_EXPECT_OK(CheckedNullableOidFunctionCall2(F_REGEXP_MATCH_TEXT_TEXT,
                                            input_string, input_pattern));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(input_string, CheckedPgStringToDatum("a", TEXTOID));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(input_pattern, CheckedPgStringToDatum("(b)", TEXTOID));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Datum result_datum, CheckedNullableOidFunctionCall2(
                                               F_REGEXP_MATCH_TEXT_TEXT,
                                               input_string, input_pattern));
  EXPECT_EQ(result_datum, NULL_DATUM);
}

TEST_F(ErrorShimTest, CheckedNullableOidFunctionCall3) {
  // Non-null result
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Datum input_string,
                       CheckedPgStringToDatum("a", TEXTOID));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Datum input_pattern,
                       CheckedPgStringToDatum("(a)", TEXTOID));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Datum input_flags, CheckedPgStringToDatum("i", TEXTOID));
  GOOGLESQL_EXPECT_OK(CheckedNullableOidFunctionCall3(
      F_REGEXP_MATCH_TEXT_TEXT, input_string, input_pattern, input_flags));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(input_string, CheckedPgStringToDatum("a", TEXTOID));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(input_pattern, CheckedPgStringToDatum("(b)", TEXTOID));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      Datum result_datum,
      CheckedNullableOidFunctionCall3(F_REGEXP_MATCH_TEXT_TEXT, input_string,
                                      input_pattern, input_flags));
  EXPECT_EQ(result_datum, NULL_DATUM);
}

TEST_F(ErrorShimTest, CheckedPgListDeleteNthCell) {
  List* test_list = list_make3_int(1, 2, 3);
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(test_list, CheckedPgListDeleteNthCell(test_list, 1));
  EXPECT_FALSE(list_member_int(test_list, 2));
  EXPECT_TRUE(list_member_int(test_list, 1));
  EXPECT_TRUE(list_member_int(test_list, 3));
  EXPECT_EQ(test_list->length, 2);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(test_list, CheckedPgListDeleteNthCell(test_list, 0));
  EXPECT_FALSE(list_member_int(test_list, 1));
  EXPECT_TRUE(list_member_int(test_list, 3));
  EXPECT_EQ(test_list->length, 1);
}

TEST_F(ErrorShimTest, CheckedPgLinitialNode) {
  String* arg1 = makeString(pstrdup("column1"));
  String* arg2 = makeString(pstrdup("column2"));
  List* test_list = list_make2(arg1, arg2);
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(String * initial_arg,
                       CheckedPgLinitialNode<String>(test_list));
  EXPECT_EQ(initial_arg, arg1);
}

TEST_F(ErrorShimTest, CheckedPgListHead) {
  List* test_list = list_make3_int(1, 2, 3);
  ListCell* lc;
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(lc, CheckedPgListHead(test_list));
  ASSERT_NE(lc, nullptr);

  int test_int = lfirst_int(lc);
  EXPECT_EQ(test_int, 1);
}

TEST_F(ErrorShimTest, CheckedPgDefGetInt64) {
  char value_str[] = "9223372036854775807";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      DefElem* def_elem,
      CheckedPgMakeDefElem(
          nullptr, internal::PostgresCastToNode(makeFloat(value_str)), 1));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(int64_t value, CheckedPgDefGetInt64(def_elem));
  EXPECT_EQ(value, 9223372036854775807);
}

TEST_F(ErrorShimTest, CheckedPgDefGetNumericNullPtr) {
  EXPECT_DEATH((void)CheckedPgDefGetNumeric(nullptr), "");
}

TEST_F(ErrorShimTest, CheckedPgDefGetNumericFloat) {
  char value_str[] = "20.5";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      DefElem* def_elem,
      CheckedPgMakeDefElem(
          nullptr, internal::PostgresCastToNode(makeFloat(value_str)), 1));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(double value, CheckedPgDefGetNumeric(def_elem));
  EXPECT_DOUBLE_EQ(value, 20.5);
}

TEST_F(ErrorShimTest, CheckedPgDefGetNumericInteger) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      DefElem* def_elem,
      CheckedPgMakeDefElem(nullptr,
                           internal::PostgresCastToNode(makeInteger(20)), 1));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(double value, CheckedPgDefGetNumeric(def_elem));
  EXPECT_DOUBLE_EQ(value, 20.0);
}

TEST_F(ErrorShimTest, CheckedPgDefGetNumericInvalidString) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(DefElem* def_elem_null,
                       CheckedPgMakeDefElem(nullptr, nullptr, 1));
  EXPECT_FALSE(CheckedPgDefGetNumeric(def_elem_null).ok());

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      DefElem* def_elem_string,
      CheckedPgMakeDefElem(
          nullptr, internal::PostgresCastToNode(makeString(pstrdup("invalid"))),
          1));
  EXPECT_FALSE(CheckedPgDefGetNumeric(def_elem_string).ok());
}

TEST_F(ErrorShimTest, CheckedPgDefGetNumericNumericStringAlsoFail) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(DefElem* def_elem_null,
                       CheckedPgMakeDefElem(nullptr, nullptr, 1));
  EXPECT_FALSE(CheckedPgDefGetNumeric(def_elem_null).ok());

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      DefElem* def_elem_string,
      CheckedPgMakeDefElem(
          nullptr, internal::PostgresCastToNode(makeString(pstrdup("20.0"))),
          1));
  EXPECT_FALSE(CheckedPgDefGetNumeric(def_elem_string).ok());
}
}  // namespace
}  // namespace postgres_translator
