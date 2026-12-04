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

#include "third_party/spanner_pg/datatypes/extended/pg_jsonb_type.h"

#include <string>

#include "google/spanner/v1/type.pb.h"
#include "googlesql/public/language_options.h"
#include "googlesql/public/strings.h"
#include "googlesql/public/types/array_type.h"
#include "googlesql/public/value.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "absl/log/check.h"
#include "absl/status/statusor.h"
#include "absl/strings/cord.h"
#include "absl/strings/string_view.h"
#include "third_party/spanner_pg/datatypes/extended/spanner_extended_type.h"
#include "third_party/spanner_pg/util/valid_memory_context_fixture.h"

namespace {

using google::spanner::v1::TypeAnnotationCode;
using ::postgres_translator::spangres::datatypes::CreatePgJsonbValue;
using ::postgres_translator::spangres::datatypes::GetPgJsonbArrayType;
using ::postgres_translator::spangres::datatypes::GetPgJsonbNormalizedValue;
using ::postgres_translator::spangres::datatypes::GetPgJsonbType;
using ::postgres_translator::spangres::datatypes::SpannerExtendedType;

using PgJsonbTypeTest = postgres_translator::test::ValidMemoryContext;

TEST_F(PgJsonbTypeTest, GetExtendedType) {
  const SpannerExtendedType* pg_type = GetPgJsonbType();
  EXPECT_TRUE(pg_type->code() == TypeAnnotationCode::PG_JSONB);
  EXPECT_EQ(pg_type->ShortTypeName(googlesql::PRODUCT_EXTERNAL), "PG.JSONB");
  EXPECT_TRUE(pg_type->Equals(GetPgJsonbType()));
  EXPECT_TRUE(pg_type->Equivalent(GetPgJsonbType()));

  EXPECT_TRUE(pg_type->SupportsEquality());
  EXPECT_TRUE(pg_type->SupportsEquality(googlesql::LanguageOptions{}));
  EXPECT_TRUE(pg_type->SupportsGrouping(googlesql::LanguageOptions{}));
  EXPECT_TRUE(pg_type->SupportsPartitioning(googlesql::LanguageOptions{}));
  EXPECT_TRUE(pg_type->SupportsOrdering());
  EXPECT_TRUE(pg_type->SupportsOrdering(googlesql::LanguageOptions{},
                                        /*type_description=*/nullptr));
}

void ExpectLessThan(absl::string_view json1, absl::string_view json2) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value v1, CreatePgJsonbValue(json1));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value v2, CreatePgJsonbValue(json2));
  EXPECT_TRUE(v1.LessThan(v2));
  EXPECT_FALSE(v2.LessThan(v1));
}

void ExpectEquals(absl::string_view json1, absl::string_view json2) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value v1, CreatePgJsonbValue(json1));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value v2, CreatePgJsonbValue(json2));
  EXPECT_TRUE(v1.Equals(v2));
  EXPECT_EQ(v1.HashCode(), v2.HashCode());
}

void ExpectNotEquals(absl::string_view json1, absl::string_view json2) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value v1, CreatePgJsonbValue(json1));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value v2, CreatePgJsonbValue(json2));
  EXPECT_FALSE(v1.Equals(v2));
}

TEST_F(PgJsonbTypeTest, Ordering) {
  ExpectLessThan(R"(1)", R"(2.0)");

  // Within same type.
  ExpectLessThan(R"("a")", R"("b")");
  ExpectLessThan(R"(false)", R"(true)");
  ExpectLessThan(R"([1, 2])", R"([1, 3])");
  ExpectLessThan(R"([1])", R"([1, 3])");
  ExpectLessThan(R"({"a": 1})", R"({"a": 2})");
  ExpectLessThan(R"({"a": 1})", R"({"b": 1})");
  ExpectLessThan(R"({"a": 1})", R"({"a": 1, "b": 1})");

  // Different types: Object > Array > Boolean > Number > String > Null > []
  ExpectLessThan(R"([])", R"(null)");
  ExpectLessThan(R"(null)", R"("a")");
  ExpectLessThan(R"("a")", R"(1)");
  ExpectLessThan(R"(1)", R"(false)");
  ExpectLessThan(R"(true)", R"([1])");
  ExpectLessThan(R"([1])", R"({"a": 1})");
}

TEST_F(PgJsonbTypeTest, EqualityAndHash) {
  ExpectEquals(R"(1)", R"(1.0)");
  ExpectEquals(R"({"a":1, "b":2})", R"({"b":2, "a":1})");
  ExpectEquals(R"([1, 2.0])", R"([1.00, 2])");
  ExpectEquals(R"(null)", R"(null)");
  ExpectEquals(R"({})", R"({})");
  ExpectEquals(R"([])", R"([])");
  ExpectEquals(R"(true)", R"(true)");

  ExpectNotEquals(R"("1")", R"("1.0")");
  ExpectNotEquals(R"([1, 2])", R"([2, 1])");
  ExpectNotEquals(R"({"a":1})", R"({"a":2})");
  ExpectNotEquals(R"(false)", R"(true)");
}

TEST_F(PgJsonbTypeTest, GetExtendedValue) {
  auto validate_extended_value = [](absl::string_view readable_jsonb) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value pg_jsonb,
                         CreatePgJsonbValue(readable_jsonb));
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(absl::Cord normalized_jsonb,
                         GetPgJsonbNormalizedValue(pg_jsonb));
    EXPECT_EQ(normalized_jsonb.Flatten(), readable_jsonb);
  };
  validate_extended_value(
      "{\"a\": \"123456789.0123456789012345678\", \"b\": 12.01}");
  validate_extended_value("[2, 5, 29]");
  validate_extended_value("{}");
  validate_extended_value("[]");
  validate_extended_value("null");
}

TEST(PgJsonbArrayTypeTest, ValidateTypeProperties) {
  const googlesql::ArrayType* type = GetPgJsonbArrayType();
  ASSERT_NE(type, nullptr);
  EXPECT_TRUE(type->element_type()->Equals(GetPgJsonbType()));
  EXPECT_EQ(type->ShortTypeName(googlesql::PRODUCT_EXTERNAL),
            "ARRAY<PG.JSONB>");
}

using ValuePropertiesTest =
    postgres_translator::test::ValidMemoryContextParameterized<std::string>;
using ValueErrorsTest =
    postgres_translator::test::ValidMemoryContextParameterized<std::string>;

TEST_P(ValuePropertiesTest, ValueProperties) {
  std::string input_jsonb = GetParam();

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value pg_jsonb,
                       CreatePgJsonbValue(input_jsonb));
  EXPECT_TRUE(pg_jsonb.type()->Equals(GetPgJsonbType()));
  EXPECT_EQ(pg_jsonb.DebugString(), input_jsonb);
  EXPECT_EQ(pg_jsonb.Format(), "PG.JSONB(" + input_jsonb + ")");
  EXPECT_EQ(pg_jsonb.GetSQL(),
            "CAST(" + googlesql::ToSingleQuotedStringLiteral(input_jsonb) +
                " AS PG.JSONB)");
  EXPECT_EQ(pg_jsonb.GetSQLLiteral(),
            "CAST(" + googlesql::ToSingleQuotedStringLiteral(input_jsonb) +
                " AS PG.JSONB)");
  EXPECT_FALSE(pg_jsonb.is_null());
}

TEST_P(ValueErrorsTest, InvalidJsonInput) {
  std::string input_jsonb = GetParam();
  EXPECT_FALSE(CreatePgJsonbValue(input_jsonb).ok());
}

INSTANTIATE_TEST_SUITE_P(
    PgJsonbTypeTest, ValuePropertiesTest,
    testing::Values("{\"a\": \"123456789.0123456789012345678\", \"b\": 12.01}",
                    "{\"c\": \"string with \\\"quotes\\\"(', \\\") "
                    "and non ascii characters(ß, Д).\"}",
                    "[\"string with ' single quote\"]"));
INSTANTIATE_TEST_SUITE_P(PgJsonbTypeTest, ValueErrorsTest,
                         testing::Values("[1,2,[1,2, [1,2], 1,2]",
                                         "\"\\320\\224, \\xD0\\x94\""));

}  // namespace

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
