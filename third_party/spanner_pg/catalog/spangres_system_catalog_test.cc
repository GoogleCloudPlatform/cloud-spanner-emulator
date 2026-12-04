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

#include "third_party/spanner_pg/catalog/spangres_system_catalog.h"

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "googlesql/public/function.h"
#include "googlesql/public/input_argument_type.h"
#include "googlesql/public/language_options.h"
#include "googlesql/public/options.pb.h"
#include "googlesql/public/types/type.h"
#include "googlesql/public/types/type_factory.h"
#include "googlesql/public/value.h"
#include "googlesql/resolved_ast/resolved_ast.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "absl/container/flat_hash_set.h"
#include "absl/flags/flag.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/strings/match.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "third_party/spanner_pg/bootstrap_catalog/bootstrap_catalog.h"
#include "third_party/spanner_pg/catalog/engine_system_catalog.h"
#include "third_party/spanner_pg/catalog/function.h"
#include "third_party/spanner_pg/catalog/function_identifier.h"
#include "third_party/spanner_pg/catalog/spangres_type.h"
#include "third_party/spanner_pg/catalog/type.h"
#include "third_party/spanner_pg/datatypes/extended/pg_numeric_type.h"
#include "third_party/spanner_pg/datatypes/extended/pg_oid_type.h"
#include "third_party/spanner_pg/test_catalog/test_catalog.h"
#include "third_party/spanner_pg/util/valid_memory_context_fixture.h"

namespace postgres_translator {
namespace spangres {

namespace {

using ::postgres_translator::spangres::test::GetSpangresTestSystemCatalog;
using ::testing::Contains;
using ::testing::HasSubstr;
using ::testing::UnorderedPointwise;
using ::googlesql_base::testing::StatusIs;
using gsql_value = ::googlesql::Value;

using SpangresSystemCatalogTest =
    ::postgres_translator::test::ValidMemoryContext;

const googlesql::Type* gsql_bool = googlesql::types::BoolType();
const googlesql::Type* gsql_bytes = googlesql::types::BytesType();
const googlesql::Type* gsql_int64 = googlesql::types::Int64Type();
const googlesql::Type* gsql_double = googlesql::types::DoubleType();
const googlesql::Type* gsql_float = googlesql::types::FloatType();
const googlesql::Type* gsql_string = googlesql::types::StringType();
const googlesql::Type* gsql_date = googlesql::types::DateType();
const googlesql::Type* gsql_timestamp = googlesql::types::TimestampType();
const googlesql::Type* gsql_interval = googlesql::types::IntervalType();
const googlesql::Type* gsql_tokenlist = googlesql::types::TokenListType();
const googlesql::Type* gsql_uuid = googlesql::types::UuidType();
const googlesql::Type* gsql_int64_array = googlesql::types::Int64ArrayType();
const googlesql::Type* gsql_string_array = googlesql::types::StringArrayType();
const googlesql::Type* gsql_bool_array = googlesql::types::BoolArrayType();
const googlesql::Type* gsql_double_array = googlesql::types::DoubleArrayType();
const googlesql::Type* gsql_float_array = googlesql::types::FloatArrayType();
const googlesql::Type* gsql_bytes_array = googlesql::types::BytesArrayType();
const googlesql::Type* gsql_date_array = googlesql::types::DateArrayType();
const googlesql::Type* gsql_timestamp_array =
    googlesql::types::TimestampArrayType();
const googlesql::Type* gsql_interval_array =
    googlesql::types::IntervalArrayType();
const googlesql::Type* gsql_tokenlist_array =
    googlesql::types::TokenListArrayType();
const googlesql::Type* gsql_uuid_array = googlesql::types::UuidArrayType();

static googlesql::LanguageOptions GetLanguageOptions() {
  googlesql::LanguageOptions options;
  options.set_product_mode(googlesql::PRODUCT_EXTERNAL);
  options.EnableLanguageFeature(googlesql::FEATURE_INTERVAL_TYPE);
  return options;
}

googlesql::TypeFactory* GetTypeFactory() {
  static googlesql::TypeFactory* s_type_factory =
      new googlesql::TypeFactory(googlesql::TypeFactoryOptions{
          .keep_alive_while_referenced_from_value = false});
  return s_type_factory;
}

const googlesql::Type* GetPgNumericArrayType() {
  static const googlesql::Type* s_pg_numeric_arr_type = []() {
    const googlesql::Type* gsql_pg_numeric =
        types::PgNumericMapping()->mapped_type();
    const googlesql::Type* pg_numeric_array_type = nullptr;
    ABSL_CHECK_OK(GetTypeFactory()->MakeArrayType(gsql_pg_numeric,
                                             &pg_numeric_array_type));
    return pg_numeric_array_type;
  }();
  return s_pg_numeric_arr_type;
}

const googlesql::Type* GetPgJsonbArrayType() {
  static const googlesql::Type* s_pg_jsonb_arr_type = []() {
    const googlesql::Type* gsql_pg_jsonb =
        types::PgJsonbMapping()->mapped_type();
    const googlesql::Type* pg_jsonb_array_type = nullptr;
    ABSL_CHECK_OK(
        GetTypeFactory()->MakeArrayType(gsql_pg_jsonb, &pg_jsonb_array_type));
    return pg_jsonb_array_type;
  }();
  return s_pg_jsonb_arr_type;
}

const googlesql::Type* GetPgOidArrayType() {
  static const googlesql::Type* s_pg_oid_arr_type = []() {
    const googlesql::Type* gsql_pg_oid = types::PgOidMapping()->mapped_type();
    const googlesql::Type* pg_oid_array_type = nullptr;
    ABSL_CHECK_OK(GetTypeFactory()->MakeArrayType(gsql_pg_oid, &pg_oid_array_type));
    return pg_oid_array_type;
  }();
  return s_pg_oid_arr_type;
}

MATCHER(TypeEquals, "") {
  return std::get<0>(arg) != nullptr &&
         std::get<0>(arg)->Equals(std::get<1>(arg));
}

struct ExtendedTypesTestCase
{
  const PostgresTypeMapping* pg_type;
  std::string pg_type_name;
  Oid pg_type_oid;
  const googlesql::Type* mapped_type;
};

using ExtendedTypesTest = ::testing::TestWithParam<ExtendedTypesTestCase>;

TEST_P(ExtendedTypesTest, SupportedTypes) {
  ExtendedTypesTestCase test_case = GetParam();
  const EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  const PostgresTypeMapping* catalog_type;

  // Look up the type by PG name.
  catalog_type = catalog->GetType(test_case.pg_type_name);
  EXPECT_EQ(catalog_type, test_case.pg_type);

  // Look up the type by PG oid.
  catalog_type = catalog->GetType(test_case.pg_type_oid);
  EXPECT_EQ(catalog_type, test_case.pg_type);

  // If there is a mapped GoogleSQL type, reverse look up the type.
  // Otherwise, the type is not supported.
  if (test_case.mapped_type != nullptr) {
    catalog_type = catalog->GetTypeFromReverseMapping(test_case.mapped_type);
    EXPECT_EQ(catalog_type, test_case.pg_type);
  }
}

INSTANTIATE_TEST_SUITE_P(
    SpangresSystemCatalogTest, ExtendedTypesTest,
    testing::ValuesIn<ExtendedTypesTestCase>({
        {.pg_type = types::PgNumericMapping(),
         .pg_type_name = "numeric",
         .pg_type_oid = NUMERICOID,
         .mapped_type = types::PgNumericMapping()->mapped_type()},
        {.pg_type = types::PgNumericArrayMapping(),
         .pg_type_name = "_numeric",
         .pg_type_oid = NUMERICARRAYOID,
         .mapped_type = GetPgNumericArrayType()},
        {.pg_type = types::PgJsonbMapping(),
         .pg_type_name = "jsonb",
         .pg_type_oid = JSONBOID,
         .mapped_type = types::PgJsonbMapping()->mapped_type()},
        {.pg_type = types::PgJsonbArrayMapping(),
         .pg_type_name = "_jsonb",
         .pg_type_oid = JSONBARRAYOID,
         .mapped_type = GetPgJsonbArrayType()},
        {.pg_type = types::PgOidMapping(),
         .pg_type_name = "oid",
         .pg_type_oid = OIDOID,
         .mapped_type = types::PgOidMapping()->mapped_type()},
        {.pg_type = types::PgOidArrayMapping(),
         .pg_type_name = "_oid",
         .pg_type_oid = OIDARRAYOID,
         .mapped_type = GetPgOidArrayType()},
    }));

TEST_F(SpangresSystemCatalogTest, GetTypes) {
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  absl::flat_hash_set<const googlesql::Type*> types;
  GOOGLESQL_ASSERT_OK(catalog->GetTypes(&types));
  std::vector<const googlesql::Type*> expected_types{
      gsql_bool,
      gsql_int64,
      gsql_float,
      gsql_double,
      gsql_string,
      gsql_bytes,
      gsql_date,
      gsql_timestamp,
      gsql_interval,
      gsql_tokenlist,
      gsql_uuid,
      types::PgNumericMapping()->mapped_type(),
      types::PgJsonbMapping()->mapped_type(),
      types::PgOidMapping()->mapped_type(),
      gsql_bool_array,
      gsql_int64_array,
      gsql_float_array,
      gsql_double_array,
      gsql_string_array,
      gsql_bytes_array,
      gsql_date_array,
      gsql_timestamp_array,
      gsql_interval_array,
      gsql_tokenlist_array,
      gsql_uuid_array,
      GetPgNumericArrayType(),
      GetPgJsonbArrayType(),
      GetPgOidArrayType()};

  EXPECT_THAT(types, UnorderedPointwise(TypeEquals(), expected_types));
}

  // Disabling in the emulator as cancel_query is not yet supported.
  TEST_F(SpangresSystemCatalogTest, DISABLED_GetProcedures) {
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  absl::flat_hash_map<Oid, const googlesql::Procedure*> procedures;
  GOOGLESQL_ASSERT_OK(catalog->GetProcedures(&procedures));
  std::vector<std::string> procedure_names;
  for (const auto& [oid, procedure] : procedures) {
    procedure_names.push_back(procedure->Name());
  }
  EXPECT_GE(procedures.size(), 1);
  EXPECT_THAT(procedure_names, Contains("cancel_query"));
  EXPECT_THAT(procedure_names, Contains("force_retry_queue"));
}

  // Disabling in the emulator as cancel_query is not yet supported.
  TEST_F(SpangresSystemCatalogTest, DISABLED_GetProcedureAndSignature) {
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Oid procedure_oid,
                       PgBootstrapCatalog::Default()->GetProcOid(
                           "spanner", "cancel_query", {TEXTOID}));
  std::vector<googlesql::InputArgumentType> input_types;
  input_types.push_back(googlesql::InputArgumentType(gsql_string));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(ProcedureAndSignature procedure,
                       catalog->GetProcedureAndSignature(
                           procedure_oid, input_types, GetLanguageOptions()));
  EXPECT_EQ(procedure.procedure()->FullName(), "cancel_query");

  // The error message for an incorrect function call should include the full
  // proc name.
  EXPECT_THAT(catalog->GetProcedureAndSignature(
                  procedure_oid, /*input_types=*/{}, GetLanguageOptions()),
              StatusIs(absl::StatusCode::kUnimplemented,
                       HasSubstr("spanner.cancel_query")));
}

  // Disabling in the emulator as force_retry_queue is not yet supported.
  TEST_F(SpangresSystemCatalogTest,
         DISABLED_GetForceRetryQueueProcedureAndSignature) {
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Oid procedure_oid,
                       PgBootstrapCatalog::Default()->GetProcOid(
                           "spanner", "force_retry_queue", {TEXTOID}));
  std::vector<googlesql::InputArgumentType> input_types;
  input_types.push_back(googlesql::InputArgumentType(gsql_string));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(ProcedureAndSignature procedure,
                       catalog->GetProcedureAndSignature(
                           procedure_oid, input_types, GetLanguageOptions()));
  EXPECT_EQ(procedure.procedure()->FullName(), "force_retry_queue");

  EXPECT_THAT(catalog->GetProcedureAndSignature(
                  procedure_oid, /*input_types=*/{}, GetLanguageOptions()),
              StatusIs(absl::StatusCode::kUnimplemented,
                       HasSubstr("spanner.force_retry_queue")));
}

TEST_F(SpangresSystemCatalogTest, GetPgNumericCastFunction) {
  struct CastTestCase {
    const googlesql::Type* source_type;
    const googlesql::Type* target_type;
    bool valid_cast;
  };
  const googlesql::Type* gsql_pg_numeric =
      types::PgNumericMapping()->mapped_type();
  googlesql::LanguageOptions language_options = GetLanguageOptions();
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();

  std::vector<CastTestCase> tests{
      // Fixed precision cast
      {gsql_pg_numeric, gsql_pg_numeric, /*valid_cast=*/true},
      // Valid casts to pg.numeric
      {gsql_int64, gsql_pg_numeric, /*valid_cast=*/true},
      {gsql_double, gsql_pg_numeric, /*valid_cast=*/true},
      {gsql_string, gsql_pg_numeric, /*valid_cast=*/true},
      // Valid casts from pg.numeric
      {gsql_pg_numeric, gsql_int64, /*valid_cast=*/true},
      {gsql_pg_numeric, gsql_double, /*valid_cast=*/true},
      {gsql_pg_numeric, gsql_string, /*valid_cast=*/true},
      // Invalid casts
      {gsql_pg_numeric, gsql_bool, /*valid_cast=*/false},
      {gsql_bytes, gsql_pg_numeric, /*valid_cast=*/false},
      {gsql_bytes, gsql_string, /*valid_cast=*/false},
  };

  for (const CastTestCase& test_case : tests) {
    if (test_case.valid_cast) {
      GOOGLESQL_ASSERT_OK_AND_ASSIGN(
          FunctionAndSignature func_and_sig,
          catalog->GetPgNumericCastFunction(
              test_case.source_type, test_case.target_type, language_options));
      EXPECT_NE(func_and_sig.function(), nullptr);
    } else {
      EXPECT_THAT(
          catalog->GetPgNumericCastFunction(
              test_case.source_type, test_case.target_type, language_options),
          StatusIs(absl::StatusCode::kNotFound));
    }
  }
}

  // Disabling in the emulator as it doesn't block access to these functions,
  // unlike prod.
  TEST_F(SpangresSystemCatalogTest, DISABLED_UnsupportedBuiltinFunctions) {
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  absl::flat_hash_set<const googlesql::Function*> functions;
  GOOGLESQL_ASSERT_OK(catalog->GetFunctions(&functions));
  EXPECT_NE(functions.size(), 0);

  // Collect all the function names.
  absl::flat_hash_set<absl::string_view> function_names;
  for (const googlesql::Function* function : functions) {
    function_names.insert(function->Name());
  }

  // These functions are supported in GoogleSQL but not in Spanner.
  EXPECT_FALSE(function_names.contains("ascii"));
  EXPECT_FALSE(function_names.contains("left"));
  EXPECT_FALSE(function_names.contains("right"));

  // A few functions are supported even though they don't appear in the
  // FunctionKindByName map.
  EXPECT_TRUE(function_names.contains("$not_equal"));
}

TEST_F(SpangresSystemCatalogTest, SpecialBuiltinFunctions) {
  googlesql::LanguageOptions language_options = GetLanguageOptions();
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();

  std::vector<googlesql::InputArgumentType> input_types;
  input_types.push_back(googlesql::InputArgumentType(gsql_int64));
  input_types.push_back(googlesql::InputArgumentType(gsql_int64));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Oid int8_ne_oid,
                       catalog->GetPgProcOidFromReverseMapping(
                           "$not_equal", input_types, language_options));
  EXPECT_EQ(int8_ne_oid, 468);
}

TEST_F(SpangresSystemCatalogTest, SpannerPendingCommitTimestampFunction) {
  googlesql::LanguageOptions language_options = GetLanguageOptions();
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  std::vector<googlesql::InputArgumentType> input_types;
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      Oid pending_commit_timestamp_oid,
      catalog->GetPgProcOidFromReverseMapping("pending_commit_timestamp",
                                              input_types, language_options));
  ASSERT_NE(pending_commit_timestamp_oid, InvalidOid);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      FunctionAndSignature function_and_signature,
      catalog->GetFunctionAndSignature(pending_commit_timestamp_oid,
                                       input_types, language_options));
  ASSERT_NE(function_and_signature.function(), nullptr);
  EXPECT_EQ(function_and_signature.function()->Name(),
            "pending_commit_timestamp");
}

TEST_F(SpangresSystemCatalogTest, SpannerDateFunction) {
  googlesql::LanguageOptions language_options = GetLanguageOptions();
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();

  std::vector<googlesql::InputArgumentType> input_types;
  input_types.push_back(googlesql::InputArgumentType(gsql_timestamp));
  input_types.push_back(googlesql::InputArgumentType(gsql_string));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Oid function_oid,
                       catalog->GetPgProcOidFromReverseMapping(
                           "date", input_types, language_options));
  ASSERT_NE(function_oid, InvalidOid);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(FunctionAndSignature function_and_signature,
                       catalog->GetFunctionAndSignature(
                           function_oid, input_types, language_options));
  ASSERT_NE(function_and_signature.function(), nullptr);
  EXPECT_EQ(function_and_signature.function()->Name(), "date");
}

TEST_F(SpangresSystemCatalogTest, SpannerGenerateUuidFunction) {
  googlesql::LanguageOptions language_options = GetLanguageOptions();
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  std::vector<googlesql::InputArgumentType> input_types;
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Oid function_oid,
                       catalog->GetPgProcOidFromReverseMapping(
                           "generate_uuid", input_types, language_options));
  ASSERT_NE(function_oid, InvalidOid);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(FunctionAndSignature function_and_signature,
                       catalog->GetFunctionAndSignature(
                           function_oid, input_types, language_options));
  ASSERT_NE(function_and_signature.function(), nullptr);
  EXPECT_EQ(function_and_signature.function()->Name(), "generate_uuid");
}

TEST_F(SpangresSystemCatalogTest, SpannerTimestampFromUnixMicrosFunction) {
  googlesql::LanguageOptions language_options = GetLanguageOptions();
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  for (const googlesql::Type* input_type : {gsql_int64, gsql_timestamp}) {
    std::vector<googlesql::InputArgumentType> input_types;
    input_types.push_back(googlesql::InputArgumentType(input_type));
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        Oid function_oid,
        catalog->GetPgProcOidFromReverseMapping("timestamp_from_unix_micros",
                                                input_types, language_options));
    ASSERT_NE(function_oid, InvalidOid);

    GOOGLESQL_ASSERT_OK_AND_ASSIGN(FunctionAndSignature function_and_signature,
                         catalog->GetFunctionAndSignature(
                             function_oid, input_types, language_options));
    ASSERT_NE(function_and_signature.function(), nullptr);
    EXPECT_EQ(function_and_signature.function()->Name(),
              "timestamp_from_unix_micros");
  }
}

TEST_F(SpangresSystemCatalogTest, SpannerTimestampFromUnixMillisFunction) {
  googlesql::LanguageOptions language_options = GetLanguageOptions();
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  for (const googlesql::Type* input_type : {gsql_int64, gsql_timestamp}) {
    std::vector<googlesql::InputArgumentType> input_types;
    input_types.push_back(googlesql::InputArgumentType(input_type));
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        Oid function_oid,
        catalog->GetPgProcOidFromReverseMapping("timestamp_from_unix_millis",
                                                input_types, language_options));
    ASSERT_NE(function_oid, InvalidOid);

    GOOGLESQL_ASSERT_OK_AND_ASSIGN(FunctionAndSignature function_and_signature,
                         catalog->GetFunctionAndSignature(
                             function_oid, input_types, language_options));
    ASSERT_NE(function_and_signature.function(), nullptr);
    EXPECT_EQ(function_and_signature.function()->Name(),
              "timestamp_from_unix_millis");
  }
}

TEST_F(SpangresSystemCatalogTest, ArrayAtFunction) {
  googlesql::LanguageOptions language_options = GetLanguageOptions();
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  // Inputs are 1: any array (Var, Const, etc.), 2: int8_t Const array index.
  std::vector<googlesql::InputArgumentType> input_types{
      googlesql::InputArgumentType(googlesql::types::TimestampArrayType()),
      googlesql::InputArgumentType(gsql_int64)};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      FunctionAndSignature function_and_signature,
      catalog->GetFunctionAndSignature(PostgresExprIdentifier::SubscriptingRef(
                                           /*is_array_slice=*/false),
                                       input_types, language_options));

  ASSERT_NE(function_and_signature.function(), nullptr);
  EXPECT_EQ(function_and_signature.function()->Name(),
            "$safe_array_at_ordinal");
}

TEST_F(SpangresSystemCatalogTest, ArraySliceFunction) {
  googlesql::LanguageOptions language_options = GetLanguageOptions();
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  std::vector<googlesql::InputArgumentType> input_types{
      googlesql::InputArgumentType(googlesql::types::TimestampArrayType()),
      googlesql::InputArgumentType(gsql_int64),
      googlesql::InputArgumentType(gsql_int64)};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      FunctionAndSignature function_and_signature,
      catalog->GetFunctionAndSignature(PostgresExprIdentifier::SubscriptingRef(
                                           /*is_array_slice=*/true),
                                       input_types, language_options));

  ASSERT_NE(function_and_signature.function(), nullptr);
  EXPECT_EQ(
      function_and_signature.function()->FullName(/*include_group=*/false),
      "pg.array_slice");
}

TEST_F(SpangresSystemCatalogTest, MakeArrayFunction) {
  googlesql::LanguageOptions language_options = GetLanguageOptions();
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  // Inputs are a list of of elements with the same type, but can be a mix of
  // Var, Const, other Expr.
  std::vector<googlesql::InputArgumentType> input_types{
      googlesql::InputArgumentType(gsql_int64),
      googlesql::InputArgumentType(googlesql::values::Int64(42)),
      googlesql::InputArgumentType(gsql_int64,
                                   /*is_query_parameter=*/true)};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(FunctionAndSignature function_and_signature,
                       catalog->GetFunctionAndSignature(
                           PostgresExprIdentifier::Expr(T_ArrayExpr),
                           input_types, language_options));

  ASSERT_NE(function_and_signature.function(), nullptr);
  EXPECT_EQ(function_and_signature.function()->Name(), "$make_array");
}

TEST_F(SpangresSystemCatalogTest, ArrayCatFunctions) {
  googlesql::LanguageOptions language_options = GetLanguageOptions();
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  // For each array type, check that we have a supported array_cat function.
  std::vector<const googlesql::Type*> array_types{
      googlesql::types::Int64ArrayType(),
      googlesql::types::BoolArrayType(),
      googlesql::types::DoubleArrayType(),
      googlesql::types::StringArrayType(),
      googlesql::types::BytesArrayType(),
      googlesql::types::TimestampArrayType(),
      types::PgNumericArrayMapping()->mapped_type(),
      googlesql::types::DateArrayType(),
      googlesql::types::IntervalArrayType(),
      googlesql::types::UuidArrayType()};

  for (const googlesql::Type* array_type : array_types) {
    std::vector<googlesql::InputArgumentType> input_types{
        googlesql::InputArgumentType(array_type),
        googlesql::InputArgumentType(array_type)};

    GOOGLESQL_ASSERT_OK_AND_ASSIGN(Oid array_cat_oid,
                         catalog->GetPgProcOidFromReverseMapping(
                             "array_concat", input_types, language_options));

    GOOGLESQL_ASSERT_OK_AND_ASSIGN(const FormData_pg_proc* proc,
                         PgBootstrapCatalog::Default()->GetProc(array_cat_oid));

    EXPECT_STREQ(NameStr(proc->proname), "array_cat");
  }
}

TEST_F(SpangresSystemCatalogTest,
       IsTransformationRequiredForComparisonDoubleTest) {
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  std::unique_ptr<googlesql::ResolvedExpr> literal =
      googlesql::MakeResolvedLiteral(gsql_double,
                                     gsql_value::Double(3.141592653589793));
  EXPECT_TRUE(catalog->IsTransformationRequiredForComparison(*literal));
}

TEST_F(SpangresSystemCatalogTest,
       IsTransformationRequiredForComparisonNonDoubleTest) {
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  std::unique_ptr<googlesql::ResolvedExpr> literal =
      googlesql::MakeResolvedLiteral(gsql_string,
                                     gsql_value::String("test value"));
  EXPECT_FALSE(catalog->IsTransformationRequiredForComparison(*literal));
}

TEST_F(SpangresSystemCatalogTest, GetResolvedExprForComparisonDoubleTest) {
  googlesql::LanguageOptions language_options = GetLanguageOptions();
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  std::unique_ptr<googlesql::ResolvedExpr> literal =
      googlesql::MakeResolvedLiteral(gsql_double,
                                     gsql_value::Double(3.141592653589793));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::unique_ptr<googlesql::ResolvedExpr> mapped,
                       catalog->GetResolvedExprForComparison(std::move(literal),
                                                             language_options));
  EXPECT_TRUE(mapped->Is<googlesql::ResolvedFunctionCall>());
  EXPECT_EQ(gsql_int64, mapped->type());
  EXPECT_TRUE(catalog->IsResolvedExprForComparison(*mapped));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(const googlesql::ResolvedExpr* unmapped,
                       catalog->GetOriginalExprFromComparisonExpr(*mapped));
  EXPECT_NE(unmapped, nullptr);
  EXPECT_TRUE(unmapped->Is<googlesql::ResolvedLiteral>());
  EXPECT_TRUE(unmapped->type()->IsDouble());
}

TEST_F(SpangresSystemCatalogTest, GetResolvedExprForComparisonNonDoubleTest) {
  googlesql::LanguageOptions language_options = GetLanguageOptions();
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  std::unique_ptr<googlesql::ResolvedExpr> literal =
      googlesql::MakeResolvedLiteral(gsql_string,
                                     gsql_value::String("test value"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::unique_ptr<googlesql::ResolvedExpr> mapped,
                       catalog->GetResolvedExprForComparison(std::move(literal),
                                                             language_options));

  // Returned ResolvedExpr should be unmodified for non-double type.
  EXPECT_TRUE(mapped->Is<googlesql::ResolvedLiteral>());
  EXPECT_EQ(gsql_string, mapped->type());
  EXPECT_FALSE(catalog->IsResolvedExprForComparison(*mapped));
}

TEST_F(SpangresSystemCatalogTest, StringToDateCastOverride) {
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  EXPECT_TRUE(catalog->HasCastOverrideFunction(gsql_string, gsql_date));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(FunctionAndSignature function_and_signature,
                       catalog->GetCastOverrideFunctionAndSignature(
                           gsql_string, gsql_date, GetLanguageOptions()));
  ASSERT_NE(function_and_signature.function(), nullptr);
  EXPECT_EQ(
      function_and_signature.function()->FullName(/*include_group=*/false),
      "pg.cast_to_date");
  ASSERT_EQ(function_and_signature.signature().arguments().size(), 1);
  EXPECT_EQ(function_and_signature.signature().argument(0).type(), gsql_string);
  EXPECT_EQ(function_and_signature.signature().result_type().type(), gsql_date);
}

TEST_F(SpangresSystemCatalogTest, MinAggregateRemapTest) {
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  const PostgresExtendedFunction* min_function =
      catalog->GetFunction("pg_catalog", "min");
  ASSERT_NE(min_function, nullptr);

  static const googlesql::Type* gsql_pg_numeric =
      types::PgNumericMapping()->mapped_type();
  static const googlesql::Type* gsql_pg_oid =
      types::PgOidMapping()->mapped_type();

  bool has_signature_for_float = false;
  bool has_signature_for_double = false;
  bool has_signature_for_numeric = false;
  bool has_signature_for_oid = false;
  for (const std::unique_ptr<PostgresExtendedFunctionSignature>& signature :
       min_function->GetPostgresSignatures()) {
    ASSERT_EQ(signature->arguments().size(), 1);
    const googlesql::Type* argument_type = signature->argument(0).type();
    if (argument_type->IsDouble()) {
      has_signature_for_double = true;
      EXPECT_EQ(signature->mapped_function()->FullName(/*include_group=*/false),
                "pg.min");
    } else if (argument_type->IsFloat()) {
      has_signature_for_float = true;
      EXPECT_EQ(signature->mapped_function()->FullName(/*include_group=*/false),
                "pg.min");
    } else {
      EXPECT_EQ(signature->mapped_function()->FullName(/*include_group=*/false),
                "min");
      if (argument_type->Equals(gsql_pg_numeric)) {
        has_signature_for_numeric = true;
      } else if (argument_type->Equals(gsql_pg_oid)) {
        has_signature_for_oid = true;
      }
    }
  }

  ASSERT_TRUE(has_signature_for_float);
  ASSERT_TRUE(has_signature_for_double);
  ASSERT_TRUE(has_signature_for_numeric);
  ASSERT_TRUE(has_signature_for_oid);
}

TEST_F(SpangresSystemCatalogTest, NanOrderingFunctionsEnabled) {
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();

  std::vector<googlesql::InputArgumentType> input_argument_types;
  input_argument_types.emplace_back(googlesql::types::DoubleType());
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Oid min_oid, PgBootstrapCatalog::Default()->GetProcOid(
                                        "pg_catalog", "min", {FLOAT8OID}));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      FunctionAndSignature function_and_signature,
      catalog->GetFunctionAndSignature(min_oid, input_argument_types,
                                       GetLanguageOptions()));

  EXPECT_EQ(
      function_and_signature.function()->FullName(/*include_group=*/false),
      "pg.min");

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(FunctionAndSignature least_function,
                       catalog->GetFunctionAndSignature(
                           PostgresExprIdentifier::MinMaxExpr(IS_LEAST),
                           input_argument_types, GetLanguageOptions()));

  EXPECT_EQ(least_function.function()->FullName(/*include_group=*/false),
            "pg.least");

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(FunctionAndSignature greatest_function,
                       catalog->GetFunctionAndSignature(
                           PostgresExprIdentifier::MinMaxExpr(IS_GREATEST),
                           input_argument_types, GetLanguageOptions()));

  EXPECT_EQ(greatest_function.function()->FullName(/*include_group=*/false),
            "pg.greatest");
}

static void AssertPGFunctionIsRegistered(
    absl::string_view nspace, absl::string_view pg_function_name,
    absl::string_view mapped_function_name,
    absl::Span<const Oid> oid_argument_types,
    std::vector<googlesql::InputArgumentType> gsql_argument_types) {
  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Oid function_oid,
                       PgBootstrapCatalog::Default()->GetProcOid(
                           nspace, pg_function_name, oid_argument_types));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      FunctionAndSignature mapped_function_and_signature,
      catalog->GetFunctionAndSignature(function_oid, gsql_argument_types,
                                       GetLanguageOptions()));
  EXPECT_EQ(mapped_function_and_signature.function()->FullName(
                /*include_group=*/false),
            mapped_function_name);
}

static void AssertPGFunctionIsRegistered(
    absl::string_view pg_function_name, absl::string_view mapped_function_name,
    absl::Span<const Oid> oid_argument_types,
    std::vector<googlesql::InputArgumentType> gsql_argument_types) {
  AssertPGFunctionIsRegistered("pg_catalog", pg_function_name,
                               mapped_function_name, oid_argument_types,
                               gsql_argument_types);
}

TEST_F(SpangresSystemCatalogTest, ApproxDistanceFunctionsEnabled) {
  const googlesql::Type* gsql_pg_jsonb = types::PgJsonbMapping()->mapped_type();
  AssertPGFunctionIsRegistered("spanner", "approx_cosine_distance",
                               "pg.approx_cosine_distance",
                               {FLOAT4ARRAYOID, FLOAT4ARRAYOID, JSONBOID},
                               {googlesql::InputArgumentType(gsql_float_array),
                                googlesql::InputArgumentType(gsql_float_array),
                                googlesql::InputArgumentType(gsql_pg_jsonb)});
  AssertPGFunctionIsRegistered("spanner", "approx_cosine_distance",
                               "pg.approx_cosine_distance",
                               {FLOAT8ARRAYOID, FLOAT8ARRAYOID, JSONBOID},
                               {googlesql::InputArgumentType(gsql_double_array),
                                googlesql::InputArgumentType(gsql_double_array),
                                googlesql::InputArgumentType(gsql_pg_jsonb)});

  AssertPGFunctionIsRegistered("spanner", "approx_euclidean_distance",
                               "pg.approx_euclidean_distance",
                               {FLOAT4ARRAYOID, FLOAT4ARRAYOID, JSONBOID},
                               {googlesql::InputArgumentType(gsql_float_array),
                                googlesql::InputArgumentType(gsql_float_array),
                                googlesql::InputArgumentType(gsql_pg_jsonb)});
  AssertPGFunctionIsRegistered("spanner", "approx_euclidean_distance",
                               "pg.approx_euclidean_distance",
                               {FLOAT8ARRAYOID, FLOAT8ARRAYOID, JSONBOID},
                               {googlesql::InputArgumentType(gsql_double_array),
                                googlesql::InputArgumentType(gsql_double_array),
                                googlesql::InputArgumentType(gsql_pg_jsonb)});

  AssertPGFunctionIsRegistered("spanner", "approx_dot_product",
                               "pg.approx_dot_product",
                               {FLOAT4ARRAYOID, FLOAT4ARRAYOID, JSONBOID},
                               {googlesql::InputArgumentType(gsql_float_array),
                                googlesql::InputArgumentType(gsql_float_array),
                                googlesql::InputArgumentType(gsql_pg_jsonb)});
  AssertPGFunctionIsRegistered("spanner", "approx_dot_product",
                               "pg.approx_dot_product",
                               {FLOAT8ARRAYOID, FLOAT8ARRAYOID, JSONBOID},
                               {googlesql::InputArgumentType(gsql_double_array),
                                googlesql::InputArgumentType(gsql_double_array),
                                googlesql::InputArgumentType(gsql_pg_jsonb)});
}


TEST_F(SpangresSystemCatalogTest, ScalarFunctionsEnabled) {
  const googlesql::Type* gsql_pg_numeric =
      types::PgNumericMapping()->mapped_type();
  const googlesql::Type* gsql_pg_numeric_array = GetPgNumericArrayType();
  const googlesql::Type* gsql_pg_jsonb_array = GetPgJsonbArrayType();

  // Array functions
  AssertPGFunctionIsRegistered("array_length", "pg.array_length",
                               {ANYARRAYOID, INT8OID},
                               {googlesql::InputArgumentType(gsql_int64_array),
                                googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered("array_length", "pg.array_length",
                               {ANYARRAYOID, INT8OID},
                               {googlesql::InputArgumentType(gsql_string_array),
                                googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered("array_length", "pg.array_length",
                               {ANYARRAYOID, INT8OID},
                               {googlesql::InputArgumentType(gsql_bool_array),
                                googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered("array_length", "pg.array_length",
                               {ANYARRAYOID, INT8OID},
                               {googlesql::InputArgumentType(gsql_double_array),
                                googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered("array_length", "pg.array_length",
                               {ANYARRAYOID, INT8OID},
                               {googlesql::InputArgumentType(gsql_bytes_array),
                                googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered("array_length", "pg.array_length",
                               {ANYARRAYOID, INT8OID},
                               {googlesql::InputArgumentType(gsql_date_array),
                                googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered(
      "array_length", "pg.array_length", {ANYARRAYOID, INT8OID},
      {googlesql::InputArgumentType(gsql_timestamp_array),
       googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered(
      "array_length", "pg.array_length", {ANYARRAYOID, INT8OID},
      {googlesql::InputArgumentType(gsql_pg_numeric_array),
       googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered(
      "array_length", "pg.array_length", {ANYARRAYOID, INT8OID},
      {googlesql::InputArgumentType(gsql_pg_jsonb_array),
       googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered("array_length", "pg.array_length",
                               {ANYARRAYOID, INT8OID},
                               {googlesql::InputArgumentType(gsql_uuid_array),
                                googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered("array_upper", "pg.array_upper",
                               {ANYARRAYOID, INT8OID},
                               {googlesql::InputArgumentType(gsql_int64_array),
                                googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered("array_upper", "pg.array_upper",
                               {ANYARRAYOID, INT8OID},
                               {googlesql::InputArgumentType(gsql_string_array),
                                googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered("array_upper", "pg.array_upper",
                               {ANYARRAYOID, INT8OID},
                               {googlesql::InputArgumentType(gsql_bool_array),
                                googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered("array_upper", "pg.array_upper",
                               {ANYARRAYOID, INT8OID},
                               {googlesql::InputArgumentType(gsql_double_array),
                                googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered("array_upper", "pg.array_upper",
                               {ANYARRAYOID, INT8OID},
                               {googlesql::InputArgumentType(gsql_bytes_array),
                                googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered("array_upper", "pg.array_upper",
                               {ANYARRAYOID, INT8OID},
                               {googlesql::InputArgumentType(gsql_date_array),
                                googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered(
      "array_upper", "pg.array_upper", {ANYARRAYOID, INT8OID},
      {googlesql::InputArgumentType(gsql_timestamp_array),
       googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered(
      "array_upper", "pg.array_upper", {ANYARRAYOID, INT8OID},
      {googlesql::InputArgumentType(gsql_pg_numeric_array),
       googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered(
      "array_upper", "pg.array_upper", {ANYARRAYOID, INT8OID},
      {googlesql::InputArgumentType(gsql_pg_jsonb_array),
       googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered("array_upper", "pg.array_upper",
                               {ANYARRAYOID, INT8OID},
                               {googlesql::InputArgumentType(gsql_uuid_array),
                                googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered(
      "arraycontained", "pg.array_contained", {ANYARRAYOID, ANYARRAYOID},
      {googlesql::InputArgumentType(gsql_int64_array),
       googlesql::InputArgumentType(gsql_int64_array)});
  AssertPGFunctionIsRegistered(
      "arraycontained", "pg.array_contained", {ANYARRAYOID, ANYARRAYOID},
      {googlesql::InputArgumentType(gsql_string_array),
       googlesql::InputArgumentType(gsql_string_array)});
  AssertPGFunctionIsRegistered(
      "arraycontained", "pg.array_contained", {ANYARRAYOID, ANYARRAYOID},
      {googlesql::InputArgumentType(gsql_bytes_array),
       googlesql::InputArgumentType(gsql_bytes_array)});
  AssertPGFunctionIsRegistered("arraycontained", "pg.array_contained",
                               {ANYARRAYOID, ANYARRAYOID},
                               {googlesql::InputArgumentType(gsql_bool_array),
                                googlesql::InputArgumentType(gsql_bool_array)});
  AssertPGFunctionIsRegistered("arraycontained", "pg.array_contained",
                               {ANYARRAYOID, ANYARRAYOID},
                               {googlesql::InputArgumentType(gsql_date_array),
                                googlesql::InputArgumentType(gsql_date_array)});
  AssertPGFunctionIsRegistered(
      "arraycontained", "pg.array_contained", {ANYARRAYOID, ANYARRAYOID},
      {googlesql::InputArgumentType(gsql_timestamp_array),
       googlesql::InputArgumentType(gsql_timestamp_array)});
  AssertPGFunctionIsRegistered(
      "arraycontained", "pg.array_contained", {ANYARRAYOID, ANYARRAYOID},
      {googlesql::InputArgumentType(gsql_pg_numeric_array),
       googlesql::InputArgumentType(gsql_pg_numeric_array)});
  AssertPGFunctionIsRegistered(
      "arraycontained", "pg.array_contained", {ANYARRAYOID, ANYARRAYOID},
      {googlesql::InputArgumentType(gsql_pg_jsonb_array),
       googlesql::InputArgumentType(gsql_pg_jsonb_array)});
  AssertPGFunctionIsRegistered("arraycontained", "pg.array_contained",
                               {ANYARRAYOID, ANYARRAYOID},
                               {googlesql::InputArgumentType(gsql_uuid_array),
                                googlesql::InputArgumentType(gsql_uuid_array)});
  AssertPGFunctionIsRegistered(
      "arraycontains", "pg.array_contains", {ANYARRAYOID, ANYARRAYOID},
      {googlesql::InputArgumentType(gsql_int64_array),
       googlesql::InputArgumentType(gsql_int64_array)});
  AssertPGFunctionIsRegistered(
      "arraycontains", "pg.array_contains", {ANYARRAYOID, ANYARRAYOID},
      {googlesql::InputArgumentType(gsql_string_array),
       googlesql::InputArgumentType(gsql_string_array)});
  AssertPGFunctionIsRegistered(
      "arraycontains", "pg.array_contains", {ANYARRAYOID, ANYARRAYOID},
      {googlesql::InputArgumentType(gsql_bytes_array),
       googlesql::InputArgumentType(gsql_bytes_array)});
  AssertPGFunctionIsRegistered("arraycontains", "pg.array_contains",
                               {ANYARRAYOID, ANYARRAYOID},
                               {googlesql::InputArgumentType(gsql_bool_array),
                                googlesql::InputArgumentType(gsql_bool_array)});
  AssertPGFunctionIsRegistered("arraycontains", "pg.array_contains",
                               {ANYARRAYOID, ANYARRAYOID},
                               {googlesql::InputArgumentType(gsql_date_array),
                                googlesql::InputArgumentType(gsql_date_array)});
  AssertPGFunctionIsRegistered(
      "arraycontains", "pg.array_contains", {ANYARRAYOID, ANYARRAYOID},
      {googlesql::InputArgumentType(gsql_timestamp_array),
       googlesql::InputArgumentType(gsql_timestamp_array)});
  AssertPGFunctionIsRegistered(
      "arraycontains", "pg.array_contains", {ANYARRAYOID, ANYARRAYOID},
      {googlesql::InputArgumentType(gsql_pg_numeric_array),
       googlesql::InputArgumentType(gsql_pg_numeric_array)});
  AssertPGFunctionIsRegistered(
      "arraycontains", "pg.array_contains", {ANYARRAYOID, ANYARRAYOID},
      {googlesql::InputArgumentType(gsql_pg_jsonb_array),
       googlesql::InputArgumentType(gsql_pg_jsonb_array)});
  AssertPGFunctionIsRegistered("arraycontains", "pg.array_contains",
                               {ANYARRAYOID, ANYARRAYOID},
                               {googlesql::InputArgumentType(gsql_uuid_array),
                                googlesql::InputArgumentType(gsql_uuid_array)});
  AssertPGFunctionIsRegistered(
      "arrayoverlap", "pg.array_overlap", {ANYARRAYOID, ANYARRAYOID},
      {googlesql::InputArgumentType(gsql_int64_array),
       googlesql::InputArgumentType(gsql_int64_array)});
  AssertPGFunctionIsRegistered(
      "arrayoverlap", "pg.array_overlap", {ANYARRAYOID, ANYARRAYOID},
      {googlesql::InputArgumentType(gsql_string_array),
       googlesql::InputArgumentType(gsql_string_array)});
  AssertPGFunctionIsRegistered(
      "arrayoverlap", "pg.array_overlap", {ANYARRAYOID, ANYARRAYOID},
      {googlesql::InputArgumentType(gsql_bytes_array),
       googlesql::InputArgumentType(gsql_bytes_array)});
  AssertPGFunctionIsRegistered("arrayoverlap", "pg.array_overlap",
                               {ANYARRAYOID, ANYARRAYOID},
                               {googlesql::InputArgumentType(gsql_bool_array),
                                googlesql::InputArgumentType(gsql_bool_array)});
  AssertPGFunctionIsRegistered("arrayoverlap", "pg.array_overlap",
                               {ANYARRAYOID, ANYARRAYOID},
                               {googlesql::InputArgumentType(gsql_date_array),
                                googlesql::InputArgumentType(gsql_date_array)});
  AssertPGFunctionIsRegistered(
      "arrayoverlap", "pg.array_overlap", {ANYARRAYOID, ANYARRAYOID},
      {googlesql::InputArgumentType(gsql_timestamp_array),
       googlesql::InputArgumentType(gsql_timestamp_array)});
  AssertPGFunctionIsRegistered(
      "arrayoverlap", "pg.array_overlap", {ANYARRAYOID, ANYARRAYOID},
      {googlesql::InputArgumentType(gsql_pg_numeric_array),
       googlesql::InputArgumentType(gsql_pg_numeric_array)});
  AssertPGFunctionIsRegistered(
      "arrayoverlap", "pg.array_overlap", {ANYARRAYOID, ANYARRAYOID},
      {googlesql::InputArgumentType(gsql_pg_jsonb_array),
       googlesql::InputArgumentType(gsql_pg_jsonb_array)});
  AssertPGFunctionIsRegistered("arrayoverlap", "pg.array_overlap",
                               {ANYARRAYOID, ANYARRAYOID},
                               {googlesql::InputArgumentType(gsql_uuid_array),
                                googlesql::InputArgumentType(gsql_uuid_array)});
  // Comparison functions
  AssertPGFunctionIsRegistered("textregexne", "pg.textregexne",
                               {TEXTOID, TEXTOID},
                               {googlesql::InputArgumentType(gsql_string),
                                googlesql::InputArgumentType(gsql_string)});
  // Datetime functions
  AssertPGFunctionIsRegistered("date_mi", "pg.date_mi", {DATEOID, DATEOID},
                               {googlesql::InputArgumentType(gsql_date),
                                googlesql::InputArgumentType(gsql_date)});
  AssertPGFunctionIsRegistered("date_mii", "pg.date_mii", {DATEOID, INT8OID},
                               {googlesql::InputArgumentType(gsql_date),
                                googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered("date_pli", "pg.date_pli", {DATEOID, INT8OID},
                               {googlesql::InputArgumentType(gsql_date),
                                googlesql::InputArgumentType(gsql_int64)});
  AssertPGFunctionIsRegistered("spanner", "date", "date",
                               {TIMESTAMPTZOID, TEXTOID},
                               {googlesql::InputArgumentType(gsql_timestamp),
                                googlesql::InputArgumentType(gsql_string)});
  // Formatting functions
  AssertPGFunctionIsRegistered("to_date", "pg.to_date", {TEXTOID, TEXTOID},
                               {googlesql::InputArgumentType(gsql_string),
                                googlesql::InputArgumentType(gsql_string)});
  AssertPGFunctionIsRegistered("to_number", "pg.to_number", {TEXTOID, TEXTOID},
                               {googlesql::InputArgumentType(gsql_string),
                                googlesql::InputArgumentType(gsql_string)});
  AssertPGFunctionIsRegistered("to_timestamp", "pg.to_timestamp",
                               {TEXTOID, TEXTOID},
                               {googlesql::InputArgumentType(gsql_string),
                                googlesql::InputArgumentType(gsql_string)});
  AssertPGFunctionIsRegistered("to_char", "pg.to_char", {INT8OID, TEXTOID},
                               {googlesql::InputArgumentType(gsql_int64),
                                googlesql::InputArgumentType(gsql_string)});
  AssertPGFunctionIsRegistered("to_char", "pg.to_char",
                               {TIMESTAMPTZOID, TEXTOID},
                               {googlesql::InputArgumentType(gsql_timestamp),
                                googlesql::InputArgumentType(gsql_string)});
  AssertPGFunctionIsRegistered("to_char", "pg.to_char", {FLOAT8OID, TEXTOID},
                               {googlesql::InputArgumentType(gsql_double),
                                googlesql::InputArgumentType(gsql_string)});
  AssertPGFunctionIsRegistered("to_char", "pg.to_char", {NUMERICOID, TEXTOID},
                               {googlesql::InputArgumentType(gsql_pg_numeric),
                                googlesql::InputArgumentType(gsql_string)});
  // String functions
  AssertPGFunctionIsRegistered("quote_ident", "pg.quote_ident", {TEXTOID},
                               {googlesql::InputArgumentType(gsql_string)});
  AssertPGFunctionIsRegistered("substring", "pg.substring", {TEXTOID, TEXTOID},
                               {googlesql::InputArgumentType(gsql_string),
                                googlesql::InputArgumentType(gsql_string)});
  AssertPGFunctionIsRegistered("regexp_match", "pg.regexp_match",
                               {TEXTOID, TEXTOID},
                               {googlesql::InputArgumentType(gsql_string),
                                googlesql::InputArgumentType(gsql_string)});
  AssertPGFunctionIsRegistered("regexp_match", "pg.regexp_match",
                               {TEXTOID, TEXTOID, TEXTOID},
                               {googlesql::InputArgumentType(gsql_string),
                                googlesql::InputArgumentType(gsql_string),
                                googlesql::InputArgumentType(gsql_string)});
  AssertPGFunctionIsRegistered("regexp_split_to_array",
                               "pg.regexp_split_to_array", {TEXTOID, TEXTOID},
                               {googlesql::InputArgumentType(gsql_string),
                                googlesql::InputArgumentType(gsql_string)});
  AssertPGFunctionIsRegistered("regexp_split_to_array",
                               "pg.regexp_split_to_array",
                               {TEXTOID, TEXTOID, TEXTOID},
                               {googlesql::InputArgumentType(gsql_string),
                                googlesql::InputArgumentType(gsql_string),
                                googlesql::InputArgumentType(gsql_string)});

  // Verify mapping between functions that have different names.
  AssertPGFunctionIsRegistered("int8pl", "$add", {INT8OID, INT8OID},
                               {googlesql::InputArgumentType(gsql_int64),
                                googlesql::InputArgumentType(gsql_int64)});

  // Set returning functions
  const googlesql::Type* jsonb_type = types::PgJsonbMapping()->mapped_type();
  AssertPGFunctionIsRegistered("jsonb_object_keys", "pg.jsonb_object_keys",
                               {JSONBOID},
                               {googlesql::InputArgumentType(jsonb_type)});
}

TEST_F(SpangresSystemCatalogTest, IntervalFunctions) {
  const googlesql::Type* gsql_interval = googlesql::types::IntervalType();
  AssertPGFunctionIsRegistered("interval_eq", "$equal",
                               {INTERVALOID, INTERVALOID},
                               {googlesql::InputArgumentType(gsql_interval),
                                googlesql::InputArgumentType(gsql_interval)});
  AssertPGFunctionIsRegistered("interval_ne", "$not_equal",
                               {INTERVALOID, INTERVALOID},
                               {googlesql::InputArgumentType(gsql_interval),
                                googlesql::InputArgumentType(gsql_interval)});
  AssertPGFunctionIsRegistered("interval_lt", "$less",
                               {INTERVALOID, INTERVALOID},
                               {googlesql::InputArgumentType(gsql_interval),
                                googlesql::InputArgumentType(gsql_interval)});
  AssertPGFunctionIsRegistered("interval_le", "$less_or_equal",
                               {INTERVALOID, INTERVALOID},
                               {googlesql::InputArgumentType(gsql_interval),
                                googlesql::InputArgumentType(gsql_interval)});
  AssertPGFunctionIsRegistered("interval_gt", "$greater",
                               {INTERVALOID, INTERVALOID},
                               {googlesql::InputArgumentType(gsql_interval),
                                googlesql::InputArgumentType(gsql_interval)});
  AssertPGFunctionIsRegistered("interval_ge", "$greater_or_equal",
                               {INTERVALOID, INTERVALOID},
                               {googlesql::InputArgumentType(gsql_interval),
                                googlesql::InputArgumentType(gsql_interval)});
  AssertPGFunctionIsRegistered("interval_pl", "pg.interval_add",
                               {INTERVALOID, INTERVALOID},
                               {googlesql::InputArgumentType(gsql_interval),
                                googlesql::InputArgumentType(gsql_interval)});
  AssertPGFunctionIsRegistered("interval_mi", "pg.interval_subtract",
                               {INTERVALOID, INTERVALOID},
                               {googlesql::InputArgumentType(gsql_interval),
                                googlesql::InputArgumentType(gsql_interval)});
  AssertPGFunctionIsRegistered("interval_mul", "pg.interval_multiply",
                               {INTERVALOID, FLOAT8OID},
                               {googlesql::InputArgumentType(gsql_interval),
                                googlesql::InputArgumentType(gsql_double)});
  AssertPGFunctionIsRegistered("interval_div", "pg.interval_divide",
                               {INTERVALOID, FLOAT8OID},
                               {googlesql::InputArgumentType(gsql_interval),
                                googlesql::InputArgumentType(gsql_double)});
  AssertPGFunctionIsRegistered("justify_interval", "pg.justify_interval",
                               {INTERVALOID},
                               {googlesql::InputArgumentType(gsql_interval)});
  AssertPGFunctionIsRegistered("justify_hours", "pg.justify_hours",
                               {INTERVALOID},
                               {googlesql::InputArgumentType(gsql_interval)});
  AssertPGFunctionIsRegistered("justify_days", "pg.justify_days", {INTERVALOID},
                               {googlesql::InputArgumentType(gsql_interval)});
  AssertPGFunctionIsRegistered("timestamptz_pl_interval", "pg.timestamptz_add",
                               {TIMESTAMPTZOID, INTERVALOID},
                               {googlesql::InputArgumentType(gsql_timestamp),
                                googlesql::InputArgumentType(gsql_interval)});
  AssertPGFunctionIsRegistered("timestamptz_mi_interval",
                               "pg.timestamptz_subtract",
                               {TIMESTAMPTZOID, INTERVALOID},
                               {googlesql::InputArgumentType(gsql_timestamp),
                                googlesql::InputArgumentType(gsql_interval)});
  AssertPGFunctionIsRegistered("extract", "pg.extract_interval",
                               {TEXTOID, INTERVALOID},
                               {googlesql::InputArgumentType(gsql_string),
                                googlesql::InputArgumentType(gsql_interval)});
  AssertPGFunctionIsRegistered("to_char", "pg.to_char", {INTERVALOID, TEXTOID},
                               {googlesql::InputArgumentType(gsql_interval),
                                googlesql::InputArgumentType(gsql_string)});
  AssertPGFunctionIsRegistered("avg", "avg", {INTERVALOID},
                               {googlesql::InputArgumentType(gsql_interval)});
  AssertPGFunctionIsRegistered("sum", "sum", {INTERVALOID},
                               {googlesql::InputArgumentType(gsql_interval)});
  AssertPGFunctionIsRegistered("count", "count", {ANYOID},
                               {googlesql::InputArgumentType(gsql_interval)});
  AssertPGFunctionIsRegistered("timestamptz_mi",
                               "pg.timestamptz_subtract_timestamptz",
                               {TIMESTAMPTZOID, TIMESTAMPTZOID},
                               {googlesql::InputArgumentType(gsql_timestamp),
                                googlesql::InputArgumentType(gsql_timestamp)});
}

TEST_F(SpangresSystemCatalogTest, UuidFunctions) {
  AssertPGFunctionIsRegistered("uuid_eq", "$equal", {UUIDOID, UUIDOID},
                               {googlesql::InputArgumentType(gsql_uuid),
                                googlesql::InputArgumentType(gsql_uuid)});
  AssertPGFunctionIsRegistered("uuid_ne", "$not_equal", {UUIDOID, UUIDOID},
                               {googlesql::InputArgumentType(gsql_uuid),
                                googlesql::InputArgumentType(gsql_uuid)});
  AssertPGFunctionIsRegistered("uuid_lt", "$less", {UUIDOID, UUIDOID},
                               {googlesql::InputArgumentType(gsql_uuid),
                                googlesql::InputArgumentType(gsql_uuid)});
  AssertPGFunctionIsRegistered("uuid_le", "$less_or_equal", {UUIDOID, UUIDOID},
                               {googlesql::InputArgumentType(gsql_uuid),
                                googlesql::InputArgumentType(gsql_uuid)});
  AssertPGFunctionIsRegistered("uuid_gt", "$greater", {UUIDOID, UUIDOID},
                               {googlesql::InputArgumentType(gsql_uuid),
                                googlesql::InputArgumentType(gsql_uuid)});
  AssertPGFunctionIsRegistered("uuid_ge", "$greater_or_equal",
                               {UUIDOID, UUIDOID},
                               {googlesql::InputArgumentType(gsql_uuid),
                                googlesql::InputArgumentType(gsql_uuid)});
  AssertPGFunctionIsRegistered("gen_random_uuid", "new_uuid", {}, {});
}

TEST_F(SpangresSystemCatalogTest, JsonbComparisonFunctions) {
  const googlesql::Type* gsql_pg_jsonb = types::PgJsonbMapping()->mapped_type();
  AssertPGFunctionIsRegistered("jsonb_eq", "$equal", {JSONBOID, JSONBOID},
                               {googlesql::InputArgumentType(gsql_pg_jsonb),
                                googlesql::InputArgumentType(gsql_pg_jsonb)});
  AssertPGFunctionIsRegistered("jsonb_ne", "$not_equal", {JSONBOID, JSONBOID},
                               {googlesql::InputArgumentType(gsql_pg_jsonb),
                                googlesql::InputArgumentType(gsql_pg_jsonb)});
  AssertPGFunctionIsRegistered("jsonb_lt", "$less", {JSONBOID, JSONBOID},
                               {googlesql::InputArgumentType(gsql_pg_jsonb),
                                googlesql::InputArgumentType(gsql_pg_jsonb)});
  AssertPGFunctionIsRegistered("jsonb_le", "$less_or_equal",
                               {JSONBOID, JSONBOID},
                               {googlesql::InputArgumentType(gsql_pg_jsonb),
                                googlesql::InputArgumentType(gsql_pg_jsonb)});
  AssertPGFunctionIsRegistered("jsonb_gt", "$greater", {JSONBOID, JSONBOID},
                               {googlesql::InputArgumentType(gsql_pg_jsonb),
                                googlesql::InputArgumentType(gsql_pg_jsonb)});
  AssertPGFunctionIsRegistered("jsonb_ge", "$greater_or_equal",
                               {JSONBOID, JSONBOID},
                               {googlesql::InputArgumentType(gsql_pg_jsonb),
                                googlesql::InputArgumentType(gsql_pg_jsonb)});

  EngineSystemCatalog* catalog = GetSpangresTestSystemCatalog();
  std::vector<googlesql::InputArgumentType> input_argument_types{
      googlesql::InputArgumentType(gsql_pg_jsonb),
      googlesql::InputArgumentType(gsql_pg_jsonb)};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(FunctionAndSignature least_function,
                       catalog->GetFunctionAndSignature(
                           PostgresExprIdentifier::MinMaxExpr(IS_LEAST),
                           input_argument_types, GetLanguageOptions()));
  EXPECT_EQ(least_function.function()->FullName(/*include_group=*/false),
            "pg.least");

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(FunctionAndSignature greatest_function,
                       catalog->GetFunctionAndSignature(
                           PostgresExprIdentifier::MinMaxExpr(IS_GREATEST),
                           input_argument_types, GetLanguageOptions()));
  EXPECT_EQ(greatest_function.function()->FullName(/*include_group=*/false),
            "pg.greatest");
}

}  // namespace

}  // namespace spangres
}  // namespace postgres_translator

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);

  return RUN_ALL_TESTS();
}
