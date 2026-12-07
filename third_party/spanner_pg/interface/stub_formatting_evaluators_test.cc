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

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "third_party/spanner_pg/interface/formatting_evaluators.h"

namespace postgres_translator::function_evaluators {
namespace {

using ::testing::HasSubstr;
using ::googlesql_base::testing::StatusIs;

TEST(StubEvaluatorTest, Int8ToChar) {
  EXPECT_THAT(Int8ToChar(1, "a"), StatusIs(absl::StatusCode::kUnimplemented,
                                           HasSubstr("Int8ToChar")));
}

TEST(StubEvaluatorTest, Float8ToChar) {
  EXPECT_THAT(Float8ToChar(1.0, "a"), StatusIs(absl::StatusCode::kUnimplemented,
                                               HasSubstr("Float8ToChar")));
}

TEST(StubEvaluatorTest, NumericToChar) {
  EXPECT_THAT(
      NumericToChar("1.2", "a"),
      StatusIs(absl::StatusCode::kUnimplemented, HasSubstr("NumericToChar")));
}

TEST(StubEvaluatorTest, NumericToNumber) {
  EXPECT_THAT(
      NumericToNumber("1.2", "9.9"),
      StatusIs(absl::StatusCode::kUnimplemented, HasSubstr("NumericToNumber")));
}

TEST(StubEvaluatorTest, QuoteIdent) {
  EXPECT_THAT(QuoteIdent("foo"), StatusIs(absl::StatusCode::kUnimplemented,
                                          HasSubstr("QuoteIdent")));
}

}  // namespace
}  // namespace postgres_translator::function_evaluators

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);

  return RUN_ALL_TESTS();
}
