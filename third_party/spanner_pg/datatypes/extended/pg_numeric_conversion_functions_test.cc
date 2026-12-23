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

#include <cstdint>
#include <limits>
#include <optional>
#include <string>

#include "googlesql/public/catalog.h"
#include "googlesql/public/types/type.h"
#include "googlesql/public/types/type_factory.h"
#include "googlesql/public/value.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "third_party/spanner_pg/datatypes/extended/conversion_finder.h"
#include "third_party/spanner_pg/datatypes/extended/pg_numeric_type.h"
#include "third_party/spanner_pg/interface/pg_arena_factory.h"

namespace postgres_translator::spangres::datatypes {
namespace {
// Performs equality with the memory arena initialized. This is necessary for pg
// types that call internal functions in order to convert values into a
// comparable representation (e.g. pg numeric, which uses `numeric_in`).
MATCHER_P(EqPG, result,
          absl::StrCat("EqualPostgreSQLValue(", result.value().DebugString(),
                       ")")) {
  auto pg_arena = postgres_translator::interfaces::CreatePGArena(nullptr);
  if (!pg_arena.ok()) {
    *result_listener << "pg memory arena could not be initialized "
                     << pg_arena.status();
    return false;
  }
  return arg == result;
}
}  // namespace

using FindConversionOptions = ::googlesql::Catalog::FindConversionOptions;
using ConversionSourceExpressionKind =
    ::googlesql::Catalog::ConversionSourceExpressionKind;

static void TestConversion(
    const googlesql::Type* from, const googlesql::Type* to,
    const googlesql::Value& input,
    const std::optional<googlesql::Value>& expected_output,
    bool is_error = false, std::optional<absl::string_view> error_msg = "") {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      googlesql::Conversion conversion,
      FindExtendedTypeConversion(
          from, to,
          FindConversionOptions(
              /*is_explicit=*/true, ConversionSourceExpressionKind::kOther)));

  if (!is_error) {
    EXPECT_THAT(conversion.evaluator().Eval(input),
                googlesql_base::testing::IsOkAndHolds(EqPG(expected_output)));
  } else {
    absl::StatusOr<googlesql::Value> converted_value =
        conversion.evaluator().Eval(input);
    EXPECT_FALSE(converted_value.ok());
    EXPECT_EQ(converted_value.status().code(),
              absl::StatusCode::kInvalidArgument);
    EXPECT_EQ(converted_value.status().message(), error_msg);
  }
}

class PgNumericInt64ConversionTest : public testing::TestWithParam<int64_t> {};

TEST_P(PgNumericInt64ConversionTest, ConvertInt64ToPgNumericSuccess) {
  TestConversion(
      googlesql::types::Int64Type(), GetPgNumericType(),
      googlesql::Value::Int64(GetParam()),
      CreatePgNumericValueWithMemoryContext(std::to_string(GetParam()))
          .value());
}

TEST_P(PgNumericInt64ConversionTest, ConvertPgNumericToInt64Success) {
  TestConversion(
      GetPgNumericType(), googlesql::types::Int64Type(),
      CreatePgNumericValueWithMemoryContext(std::to_string(GetParam())).value(),
      googlesql::Value::Int64(GetParam()));
}

INSTANTIATE_TEST_SUITE_P(NumericInt64, PgNumericInt64ConversionTest,
                         testing::Values(std::numeric_limits<int64_t>::min(),
                                         std::numeric_limits<int64_t>::max()));

class PgNumericDoubleConversionTest : public testing::TestWithParam<double> {};

TEST_P(PgNumericDoubleConversionTest, ConvertDoubleToPgNumericSuccess) {
  TestConversion(
      googlesql::types::DoubleType(), GetPgNumericType(),
      googlesql::Value::Double(GetParam()),
      CreatePgNumericValueWithMemoryContext(std::to_string(GetParam()))
          .value());
}

TEST_P(PgNumericDoubleConversionTest, ConvertPgNumericToDoubleSuccess) {
  TestConversion(
      GetPgNumericType(), googlesql::types::DoubleType(),
      CreatePgNumericValueWithMemoryContext(std::to_string(GetParam())).value(),
      googlesql::Value::Double(GetParam()));
}

INSTANTIATE_TEST_SUITE_P(NumericDouble, PgNumericDoubleConversionTest,
                         testing::Values(123.52353500, -123.52353500));

class PgNumericStringConversionTest
    : public testing::TestWithParam<std::string> {};

TEST_P(PgNumericStringConversionTest, ConvertStringToPgNumericSuccess) {
  TestConversion(googlesql::types::StringType(), GetPgNumericType(),
                 googlesql::Value::String(GetParam()),
                 CreatePgNumericValueWithMemoryContext(GetParam()).value());
}

TEST_P(PgNumericStringConversionTest, ConvertPgNumericToStringSuccess) {
  TestConversion(GetPgNumericType(), googlesql::types::StringType(),
                 CreatePgNumericValueWithMemoryContext(GetParam()).value(),
                 googlesql::Value::String(GetParam()));
}

INSTANTIATE_TEST_SUITE_P(NumericString, PgNumericStringConversionTest,
                         testing::Values("NaN", "123456"));

TEST(PgNumericStringConversionErrorTest,
     RejectsStringWithEmbeddedNulToPgNumeric) {
  TestConversion(
      googlesql::types::StringType(), GetPgNumericType(),
      googlesql::Value::String(std::string("123\0abc", 7)), std::nullopt,
      /*is_error=*/true,
      "[ERROR] invalid input syntax for type numeric: \"123\\000abc\"");
}

}  // namespace postgres_translator::spangres::datatypes

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
