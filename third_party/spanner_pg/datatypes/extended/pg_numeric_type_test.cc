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

#include "third_party/spanner_pg/datatypes/extended/pg_numeric_type.h"

#include <cstdint>
#include <string>
#include <vector>

#include "google/spanner/v1/type.pb.h"
#include "googlesql/public/language_options.h"
#include "googlesql/public/options.pb.h"
#include "googlesql/public/types/array_type.h"
#include "googlesql/public/types/collation.h"
#include "googlesql/public/types/simple_value.h"
#include "googlesql/public/types/type_modifiers.h"
#include "googlesql/public/types/type_parameters.h"
#include "googlesql/public/value.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "absl/status/status.h"
#include "absl/strings/cord.h"
#include "absl/strings/string_view.h"
#include <optional>
#include "third_party/spanner_pg/errors/errors.h"
#include "third_party/spanner_pg/datatypes/extended/spanner_extended_type.h"
#include "third_party/spanner_pg/errors/errors.pb.h"
#include "third_party/spanner_pg/util/valid_memory_context_fixture.h"

namespace {

using ::google::spanner::v1::TypeAnnotationCode;
using ::googlesql::Collation;
using ::googlesql::ExtendedTypeParameters;
using ::googlesql::SimpleValue;
using ::googlesql::TypeModifiers;
using ::googlesql::TypeParameters;
using ::googlesql::TypeParameterValue;
using ::postgres_translator::spangres::datatypes::CreatePgNumericValue;
using ::postgres_translator::spangres::datatypes::GetPgNumericArrayType;
using ::postgres_translator::spangres::datatypes::GetPgNumericType;
using ::postgres_translator::spangres::datatypes::SpannerExtendedType;
using ::googlesql_base::testing::StatusIs;

using PgNumericTypeTest = postgres_translator::test::ValidMemoryContext;

TEST_F(PgNumericTypeTest, ValidateTypeProperties) {
  const SpannerExtendedType* pg_type = GetPgNumericType();
  EXPECT_TRUE(pg_type->code() == TypeAnnotationCode::PG_NUMERIC);
  EXPECT_EQ(pg_type->ShortTypeName(googlesql::PRODUCT_EXTERNAL), "PG.NUMERIC");
  EXPECT_TRUE(pg_type->Equals(GetPgNumericType()));
  EXPECT_TRUE(pg_type->Equivalent(GetPgNumericType()));

  EXPECT_TRUE(pg_type->SupportsEquality());
  EXPECT_TRUE(pg_type->SupportsEquality(googlesql::LanguageOptions{}));
  EXPECT_TRUE(pg_type->SupportsGrouping(googlesql::LanguageOptions{}));
  EXPECT_TRUE(pg_type->SupportsPartitioning(googlesql::LanguageOptions{}));
  EXPECT_TRUE(pg_type->SupportsOrdering());
  EXPECT_TRUE(pg_type->SupportsOrdering(googlesql::LanguageOptions{},
                                        /*type_description=*/nullptr));
}

TypeParameters MakeValidTypeParameters(int64_t precision, int64_t scale) {
  return TypeParameters::MakeExtendedTypeParameters(ExtendedTypeParameters(
      {SimpleValue::Int64(precision), SimpleValue::Int64(scale)}));
}

TEST_F(PgNumericTypeTest, ValidateTypeParameters) {
  const SpannerExtendedType* pg_type = GetPgNumericType();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::string type_name_with_no_parameters,
                       pg_type->TypeNameWithModifiers(
                           TypeModifiers(), googlesql::PRODUCT_EXTERNAL));
  EXPECT_EQ(type_name_with_no_parameters, "PG.NUMERIC");
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::string type_name_with_parameters,
                       pg_type->TypeNameWithModifiers(
                           TypeModifiers::MakeTypeModifiers(
                               MakeValidTypeParameters(5, 3), Collation()),
                           googlesql::PRODUCT_EXTERNAL));
  EXPECT_EQ(type_name_with_parameters, "PG.NUMERIC(5,3)");

  GOOGLESQL_EXPECT_OK(pg_type->ValidateAndResolveTypeParameters(
      {TypeParameterValue(SimpleValue::Int64(4)),
       TypeParameterValue(SimpleValue::Int64(2))},
      googlesql::PRODUCT_EXTERNAL));
  EXPECT_THAT(pg_type->ValidateAndResolveTypeParameters(
                  {}, googlesql::PRODUCT_EXTERNAL),
              StatusIs(absl::StatusCode::kInvalidArgument));

  GOOGLESQL_EXPECT_OK(pg_type->ValidateResolvedTypeParameters(
      MakeValidTypeParameters(4, 2), googlesql::PRODUCT_EXTERNAL));
  EXPECT_THAT(pg_type->ValidateResolvedTypeParameters(
                  TypeParameters(), googlesql::PRODUCT_EXTERNAL),
              StatusIs(absl::StatusCode::kInternal));
}

TEST_F(PgNumericTypeTest, ValueProperties) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value pg_numeric,
                       CreatePgNumericValue("123456789.01234567890123456789"));
  EXPECT_TRUE(pg_numeric.type()->Equals(GetPgNumericType()));
  EXPECT_EQ(pg_numeric.DebugString(), "123456789.01234567890123456789");
  EXPECT_EQ(pg_numeric.Format(), "PG.NUMERIC(123456789.01234567890123456789)");

  EXPECT_EQ(pg_numeric.GetSQL(),
            "pg.cast_to_numeric('123456789.01234567890123456789')");
  EXPECT_EQ(pg_numeric.GetSQLLiteral(),
            "pg.cast_to_numeric('123456789.01234567890123456789')");
  EXPECT_FALSE(pg_numeric.is_null());

  googlesql::Value copy_pg_numeric = pg_numeric;
  EXPECT_TRUE(pg_numeric.Equals(copy_pg_numeric));
  EXPECT_EQ(pg_numeric, copy_pg_numeric);
  EXPECT_FALSE(pg_numeric.LessThan(copy_pg_numeric));
  EXPECT_FALSE(copy_pg_numeric.LessThan(pg_numeric));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value nan_numeric,
                       CreatePgNumericValue("NaN"));
  EXPECT_FALSE(pg_numeric.Equals(nan_numeric));
  EXPECT_TRUE(pg_numeric.LessThan(nan_numeric));
}

TEST_F(PgNumericTypeTest, SpecialCaseValidation) {
  GOOGLESQL_EXPECT_OK(CreatePgNumericValue("nan"));
  GOOGLESQL_EXPECT_OK(CreatePgNumericValue("naN"));
  GOOGLESQL_EXPECT_OK(CreatePgNumericValue("nAn"));
  GOOGLESQL_EXPECT_OK(CreatePgNumericValue("nAN"));
  GOOGLESQL_EXPECT_OK(CreatePgNumericValue("Nan"));
  GOOGLESQL_EXPECT_OK(CreatePgNumericValue("NaN"));
  GOOGLESQL_EXPECT_OK(CreatePgNumericValue("NAn"));
  GOOGLESQL_EXPECT_OK(CreatePgNumericValue("NAN"));
  EXPECT_THAT(CreatePgNumericValue("-NaN"),
              StatusIs(absl::StatusCode::kInvalidArgument));
  EXPECT_THAT(CreatePgNumericValue("+NaN"),
              StatusIs(absl::StatusCode::kInvalidArgument));
  EXPECT_THAT(CreatePgNumericValue("-+00123456789.00012345600000"),
              StatusIs(absl::StatusCode::kInvalidArgument));
  EXPECT_THAT(CreatePgNumericValue("+-00123456789.00012345600000"),
              StatusIs(absl::StatusCode::kInvalidArgument));
  EXPECT_THAT(CreatePgNumericValue("00123456789.00012345600000-"),
              StatusIs(absl::StatusCode::kInvalidArgument));
  EXPECT_THAT(CreatePgNumericValue("00123456789.00012345600000+"),
              StatusIs(absl::StatusCode::kInvalidArgument));
  EXPECT_THAT(CreatePgNumericValue("00-123456789"),
              StatusIs(absl::StatusCode::kInvalidArgument));
  EXPECT_THAT(CreatePgNumericValue("00123456789.000.12345600000"),
              StatusIs(absl::StatusCode::kInvalidArgument));
  EXPECT_THAT(CreatePgNumericValue("00123456789..12345600000"),
              StatusIs(absl::StatusCode::kInvalidArgument));
  GOOGLESQL_EXPECT_OK(CreatePgNumericValue("00123456789."));
  GOOGLESQL_EXPECT_OK(CreatePgNumericValue(".00123456789"));
}

MATCHER_P(IsInvalidNumericSyntax, expected_message, "") {
  if (!testing::ExplainMatchResult(
          StatusIs(absl::StatusCode::kInvalidArgument, expected_message), arg,
          result_listener)) {
    return false;
  }
  std::optional<absl::Cord> payload =
      arg.status().GetPayload(spangres::error::kPgErrorInfoTypeUrl);
  if (!payload.has_value()) {
    *result_listener << "missing PgErrorInfo payload";
    return false;
  }
  spangres::error::PgErrorInfo pg_error_info;
  if (!pg_error_info.ParseFromCord(*payload)) {
    *result_listener << "failed to parse PgErrorInfo payload";
    return false;
  }
  return testing::ExplainMatchResult(testing::Eq("22P02"),
                                     pg_error_info.unpacked_sql_state(),
                                     result_listener);
}

TEST_F(PgNumericTypeTest, RejectsEmbeddedNulAndEmptyStringView) {
  EXPECT_THAT(
      CreatePgNumericValue(absl::string_view("123\0abc", 7)),
      IsInvalidNumericSyntax(
          "[ERROR] invalid input syntax for type numeric: \"123\\000abc\""));
  EXPECT_THAT(
      CreatePgNumericValue(absl::string_view("123\0", 4)),
      IsInvalidNumericSyntax(
          "[ERROR] invalid input syntax for type numeric: \"123\\000\""));
  EXPECT_THAT(
      CreatePgNumericValue(absl::string_view("\0" "123", 4)),
      IsInvalidNumericSyntax(
          "[ERROR] invalid input syntax for type numeric: \"\\000123\""));
  EXPECT_THAT(
      CreatePgNumericValue(absl::string_view("\0", 1)),
      IsInvalidNumericSyntax(
          "[ERROR] invalid input syntax for type numeric: \"\\000\""));
  EXPECT_THAT(
      CreatePgNumericValue(absl::string_view()),
      IsInvalidNumericSyntax(
          "[ERROR] invalid input syntax for type numeric: \"\""));
  EXPECT_THAT(
      CreatePgNumericValue(absl::string_view("123", 0)),
      IsInvalidNumericSyntax(
          "[ERROR] invalid input syntax for type numeric: \"\""));

  EXPECT_THAT(
      postgres_translator::spangres::datatypes::
          CreatePgNumericValueWithPrecisionAndScale(
              absl::string_view("12.3\0abc", 8), 4, 2),
      IsInvalidNumericSyntax(
          "[ERROR] invalid input syntax for type numeric: \"12.3\\000abc\""));
  EXPECT_THAT(
      postgres_translator::spangres::datatypes::
          CreatePgNumericValueWithPrecisionAndScale(
              absl::string_view("\0", 1), 4, 2),
      IsInvalidNumericSyntax(
          "[ERROR] invalid input syntax for type numeric: \"\\000\""));
  EXPECT_THAT(
      postgres_translator::spangres::datatypes::
          CreatePgNumericValueWithPrecisionAndScale(absl::string_view(), 4, 2),
      IsInvalidNumericSyntax(
          "[ERROR] invalid input syntax for type numeric: \"\""));
  EXPECT_THAT(
      postgres_translator::spangres::datatypes::
          CreatePgNumericValueWithPrecisionAndScale(
              absl::string_view("123", 0), 4, 2),
      IsInvalidNumericSyntax(
          "[ERROR] invalid input syntax for type numeric: \"\""));
}

TEST_F(PgNumericTypeTest, NormalizesLengthBoundedStringViewSlices) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value slice_numeric,
                       CreatePgNumericValue(absl::string_view("123456", 3)));
  EXPECT_EQ(slice_numeric.DebugString(), "123");

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value invalid_suffix_numeric,
                       CreatePgNumericValue(absl::string_view("123abc", 3)));
  EXPECT_EQ(invalid_suffix_numeric.DebugString(), "123");

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      googlesql::Value nul_suffix_numeric,
      CreatePgNumericValue(absl::string_view("123\0abc", 3)));
  EXPECT_EQ(nul_suffix_numeric.DebugString(), "123");

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value fixed_slice_numeric,
                       postgres_translator::spangres::datatypes::
                           CreatePgNumericValueWithPrecisionAndScale(
                               absl::string_view("12.3456", 5), 4, 2));
  EXPECT_EQ(fixed_slice_numeric.DebugString(), "12.34");

  std::vector<char> unterminated = {'1', '2', '3'};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      googlesql::Value unterminated_numeric,
      CreatePgNumericValue(
          absl::string_view(unterminated.data(), unterminated.size())));
  EXPECT_EQ(unterminated_numeric.DebugString(), "123");
}

TEST_F(PgNumericTypeTest, InfinityValidation) {
  EXPECT_THAT(CreatePgNumericValue("-Infinity"),
              StatusIs(absl::StatusCode::kInvalidArgument));
  EXPECT_THAT(CreatePgNumericValue("+Infinity"),
              StatusIs(absl::StatusCode::kInvalidArgument));
  EXPECT_THAT(CreatePgNumericValue("Infinity"),
              StatusIs(absl::StatusCode::kInvalidArgument));
}

TEST_F(PgNumericTypeTest, NaNComparison) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value nan, CreatePgNumericValue("NaN"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value other_nan, CreatePgNumericValue("NaN"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value whole_number,
                       CreatePgNumericValue("00001234567890"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value numeric,
                       CreatePgNumericValue("00123456789.00012345600000"));

  EXPECT_TRUE(nan.Equals(other_nan));
  EXPECT_FALSE(nan.LessThan(other_nan));

  EXPECT_FALSE(nan.Equals(whole_number));
  EXPECT_FALSE(nan.LessThan(whole_number));
  EXPECT_TRUE(whole_number.LessThan(nan));
}

TEST_F(PgNumericTypeTest, ValueComparison) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value numeric,
                       CreatePgNumericValue("00001234567890.00"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value smaller_numeric,
                       CreatePgNumericValue("+00123456789.00012345600000"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value smallest_numeric,
                       CreatePgNumericValue("-00123456789.00012345600000"));

  EXPECT_TRUE(numeric.Equals(numeric));
  EXPECT_TRUE(smaller_numeric.Equals(smaller_numeric));

  EXPECT_TRUE(smaller_numeric.LessThan(numeric));
  EXPECT_FALSE(numeric.LessThan(smaller_numeric));
  EXPECT_FALSE(smaller_numeric.Equals(numeric));

  EXPECT_TRUE(smallest_numeric.LessThan(numeric));
  EXPECT_FALSE(numeric.LessThan(smallest_numeric));
  EXPECT_FALSE(smallest_numeric.Equals(numeric));
}

TEST_F(PgNumericTypeTest, FixedPrecisionNumericErrorCases) {
  // store values between -0.099 and 0.099
  EXPECT_THAT(postgres_translator::spangres::datatypes::
                  CreatePgNumericValueWithPrecisionAndScale("0.3", 2, 3),
              StatusIs(absl::StatusCode::kOutOfRange,
                       testing::HasSubstr("numeric field overflow")));
  EXPECT_THAT(postgres_translator::spangres::datatypes::
                  CreatePgNumericValueWithPrecisionAndScale("0.3", 1001, 0),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       testing::HasSubstr("NUMERIC precision")));
  EXPECT_THAT(postgres_translator::spangres::datatypes::
                  CreatePgNumericValueWithPrecisionAndScale("0.3", -1, -2),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       testing::HasSubstr("NUMERIC precision")));
  EXPECT_THAT(postgres_translator::spangres::datatypes::
                  CreatePgNumericValueWithPrecisionAndScale("0.3", -1, 0),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       testing::HasSubstr("NUMERIC precision")));
  EXPECT_THAT(postgres_translator::spangres::datatypes::
                  CreatePgNumericValueWithPrecisionAndScale("10", 1),
              StatusIs(absl::StatusCode::kOutOfRange,
                       testing::HasSubstr(
                           "must round to an absolute value less than")));
  EXPECT_THAT(postgres_translator::spangres::datatypes::
                  CreatePgNumericValueWithPrecisionAndScale("999", 2, 1),
              StatusIs(absl::StatusCode::kOutOfRange,
                       testing::HasSubstr(
                           "must round to an absolute value less than")));
  EXPECT_THAT(postgres_translator::spangres::datatypes::
                  CreatePgNumericValueWithPrecisionAndScale("-10", 1),
              StatusIs(absl::StatusCode::kOutOfRange,
                       testing::HasSubstr(
                           "must round to an absolute value less than")));
  EXPECT_THAT(postgres_translator::spangres::datatypes::
                  CreatePgNumericValueWithPrecisionAndScale("-999", 2, 1),
              StatusIs(absl::StatusCode::kOutOfRange,
                       testing::HasSubstr(
                           "must round to an absolute value less than")));
}

struct TestCase {
  std::string arbitrary_numeric;
  int64_t precision;
  int64_t scale;
  std::string expected_fixed_precision;
};

using FixedPgNumericTypeTest =
    postgres_translator::test::ValidMemoryContextParameterized<TestCase>;

INSTANTIATE_TEST_SUITE_P(
    FixedPgNumericTypeTestValues, FixedPgNumericTypeTest,
    testing::Values(
        TestCase{
            .arbitrary_numeric = "12.345",
            .precision = 4,
            .scale = 2,
            .expected_fixed_precision = "12.35",
        },
        TestCase{
            .arbitrary_numeric = "12.345",
            .precision = 4,
            .scale = 1,
            .expected_fixed_precision = "12.3",
        },
        TestCase{
            .arbitrary_numeric = "12.345",
            .precision = 4,
            .scale = 0,
            .expected_fixed_precision = "12",
        },
        TestCase{
            .arbitrary_numeric = "123.45",
            .precision = 10,
            .scale = 0,
            .expected_fixed_precision = "123",
        },
        TestCase{
            .arbitrary_numeric = "0.3",
            .precision = 2,
            .scale = -1,
            .expected_fixed_precision = "0",
        },
        TestCase{
            .arbitrary_numeric = "1234",
            .precision = 4,
            .scale = -2,
            .expected_fixed_precision = "1200",
        },
        // store values between -0.00999 and 0.00999
        TestCase{
            .arbitrary_numeric = "0.0088999",
            .precision = 3,
            .scale = 5,
            .expected_fixed_precision = "0.00890",
        },
        TestCase{
            .arbitrary_numeric = "123.0000000001",
            .precision = 13,
            .scale = 10,
            .expected_fixed_precision = "123.0000000001",
        },
        TestCase{
            .arbitrary_numeric = "123.0000000001",
            .precision = 13,
            .scale = 9,
            .expected_fixed_precision = "123.000000000",
        },
        TestCase{
            .arbitrary_numeric = "123.0000000001",
            .precision = 15,
            .scale = 12,
            .expected_fixed_precision = "123.000000000100",
        },
        TestCase{
            .arbitrary_numeric = "123.0000000009",
            .precision = 13,
            .scale = 9,
            .expected_fixed_precision = "123.000000001",
        },
        TestCase{
            .arbitrary_numeric = "1",
            .precision = 1000,
            .scale = 999,
            .expected_fixed_precision = absl::StrCat("1.",
                                                     std::string(999, '0')),
        },
        TestCase{
            .arbitrary_numeric = absl::StrCat("1", std::string(999, '0')),
            .precision = 1000,
            .scale = 0,
            .expected_fixed_precision = absl::StrCat("1",
                                                     std::string(999, '0')),
        },
        TestCase{
            .arbitrary_numeric = "1.5",
            .precision = 10,
            .scale = 0,
            .expected_fixed_precision = "2",
        },
        TestCase{
            .arbitrary_numeric = "1.499999999",
            .precision = 10,
            .scale = 0,
            .expected_fixed_precision = "1",
        },
        TestCase{
            .arbitrary_numeric = "-1.5",
            .precision = 1,
            .scale = 0,
            .expected_fixed_precision = "-2",
        },
        TestCase{
            .arbitrary_numeric = "-1.499999999",
            .precision = 1,
            .scale = 0,
            .expected_fixed_precision = "-1",
        },
        TestCase{
            .arbitrary_numeric = "1.5",
            .precision = 10,
            .scale = 0,
            .expected_fixed_precision = "2",
        },
        TestCase{
            .arbitrary_numeric = "-0.0000000009",
            .precision = 10,
            .scale = 10,
            .expected_fixed_precision = "-0.0000000009",
        },
        TestCase{
            .arbitrary_numeric = "-0.0000000009",
            .precision = 10,
            .scale = 9,
            .expected_fixed_precision = "-0.000000001",
        },
        TestCase{
            .arbitrary_numeric = "0.000",
            .precision = 10,
            .scale = 0,
            .expected_fixed_precision = "0",
        },
        TestCase{
            .arbitrary_numeric = "0",
            .precision = 10,
            .scale = 10,
            .expected_fixed_precision = "0.0000000000",
        },
        TestCase{
            .arbitrary_numeric = "9.99",
            .precision = 3,
            .scale = 1,
            .expected_fixed_precision = "10.0",
        },
        TestCase{
            .arbitrary_numeric = "0.99",
            .precision = 1,
            .scale = 0,
            .expected_fixed_precision = "1",
        },
        TestCase{
            .arbitrary_numeric = "0.3",
            .precision = 3,
            .scale = 3,
            .expected_fixed_precision = "0.300",
        },
        TestCase{
            .arbitrary_numeric = "NaN",
            .precision = 5,
            .scale = 3,
            .expected_fixed_precision = "NaN",
        }
        ));

TEST_P(FixedPgNumericTypeTest, ReturnsOk) {
  TestCase test_case = GetParam();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value fixed_precision_numeric,
                       postgres_translator::spangres::datatypes::
                           CreatePgNumericValueWithPrecisionAndScale(
                               test_case.arbitrary_numeric, test_case.precision,
                               test_case.scale));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      absl::Cord normalized,
      postgres_translator::spangres::datatypes::GetPgNumericNormalizedValue(
          fixed_precision_numeric));
  EXPECT_EQ(std::string(normalized), test_case.expected_fixed_precision);
}

TEST(PgNumericArrayTypeTest, ValidateTypeProperties) {
  const googlesql::ArrayType* type = GetPgNumericArrayType();
  ASSERT_NE(type, nullptr);
  EXPECT_TRUE(type->element_type()->Equals(GetPgNumericType()));
  EXPECT_EQ(type->ShortTypeName(googlesql::PRODUCT_EXTERNAL),
            "ARRAY<PG.NUMERIC>");
}

}  // namespace

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
