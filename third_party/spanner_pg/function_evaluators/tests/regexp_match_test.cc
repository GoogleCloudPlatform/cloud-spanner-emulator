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
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "third_party/spanner_pg/function_evaluators/tests/test_base.h"
#include "third_party/spanner_pg/interface/regexp_evaluators.h"
#include "third_party/spanner_pg/shims/memory_context_pg_arena.h"
#include "third_party/spanner_pg/shims/stub_memory_reservation_manager.h"

namespace postgres_translator::function_evaluators {
namespace {

using ::testing::ElementsAre;
using ::testing::Eq;
using ::testing::HasSubstr;
using ::testing::IsNull;
using ::testing::Optional;
using ::testing::Pointee;
using ::testing::StrEq;
using ::googlesql_base::testing::IsOkAndHolds;
using ::googlesql_base::testing::StatusIs;

class RegexpMatchTest : public PgEvaluatorTest {
 protected:
  void TearDown() override {
    PgEvaluatorTest::TearDown();
    CleanupRegexCache();
  }
};

TEST_F(RegexpMatchTest, ReturnsMatchesSuccessfully) {
  EXPECT_THAT(RegexpMatch("test@email.com",
                          "^([A-Za-z0-9._%-]+)@([A-Za-z0-9.-]+[.][A-Za-z]+)$"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("test")),
                                               Optional(StrEq("email.com"))))));
  EXPECT_THAT(RegexpMatch("abc123XYZ", "([a-z]+)([0-9]+)([A-Z]+)"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("abc")),
                                               Optional(StrEq("123")),
                                               Optional(StrEq("XYZ"))))));
  // Non-capturing groups are not returned
  EXPECT_THAT(RegexpMatch("abc123XYZ", "([a-z]+)(?:[0-9]+)([A-Z]+)"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("abc")),
                                               Optional(StrEq("XYZ"))))));
}

// ReDOS -
// https://owasp.org/www-community/attacks/Regular_expression_Denial_of_Service_-_ReDoS
TEST_F(RegexpMatchTest, HandlesReDOSGracefully) {
  GOOGLESQL_EXPECT_OK(RegexpMatch(std::string(10000, 'a'), "(a+)+"));
  GOOGLESQL_EXPECT_OK(RegexpMatch(std::string(10000, 'a'), "([a-zA-Z]+)*"));
  GOOGLESQL_EXPECT_OK(RegexpMatch(std::string(10000, 'a'), "(a|aa)+"));
  GOOGLESQL_EXPECT_OK(RegexpMatch(std::string(10000, 'a'), "(a|a?)+"));
  GOOGLESQL_EXPECT_OK(RegexpMatch(std::string(10000, 'a'), "(.*a){x} for x \\> 10"));
}

TEST_F(RegexpMatchTest, RegressionTestSimpleCases) {
  EXPECT_THAT(RegexpMatch("foobarbequebaz", "(bar)(beque)"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("bar")),
                                               Optional(StrEq("beque"))))));
  EXPECT_THAT(RegexpMatch("foObARbEqUEbAz", "(bar)(beque)", "i"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("bAR")),
                                               Optional(StrEq("bEqUE"))))));
  EXPECT_THAT(RegexpMatch("foobarbequebazilbarfbonk", "(b[^b]+)(b[^b]+)", "g"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("does not support the \"global\" option")));
  EXPECT_THAT(RegexpMatch("foo\nbar\nbequq\nbaz", "^", "m"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq(""))))));
  EXPECT_THAT(RegexpMatch("foo\nbar\nbequq\nbaz", "$", "m"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq(""))))));
  EXPECT_THAT(RegexpMatch("1\n2\n3\n4\n", "^.?", "m"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("1"))))));
  EXPECT_THAT(RegexpMatch("\n1\n2\n3\n4\n", ".?$", "m"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq(""))))));
  EXPECT_THAT(RegexpMatch("\n1\n2\n3\n4", ".?$", "m"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq(""))))));
  EXPECT_THAT(RegexpMatch("foobarbequebaz", "(bar)(.*)(beque)"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("bar")),
                                               Optional(StrEq("")),
                                               Optional(StrEq("beque"))))));
  EXPECT_THAT(RegexpMatch("foobarbequebaz", "(bar)(.+)(beque)"),
              IsOkAndHolds(IsNull()));
  EXPECT_THAT(
      RegexpMatch("foobarbequebaz", "(bar)(.+)?(beque)"),
      IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("bar")), Eq(std::nullopt),
                                       Optional(StrEq("beque"))))));
  EXPECT_THAT(RegexpMatch("foobarbequebaz", "barbeque"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("barbeque"))))));
  EXPECT_THAT(RegexpMatch("foobarbequebaz", "barbeque"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("barbeque"))))));
  EXPECT_THAT(RegexpMatch("foobarbequebaz", "(barbeque)", "gz"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("invalid regular expression option: \"z\"")));
  EXPECT_THAT(RegexpMatch("foobarbequebaz", "(barbeque"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("invalid regular expression")));
  EXPECT_THAT(RegexpMatch("foobarbequebaz", "(bar)(beque){2,1}"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("invalid regular expression")));

  EXPECT_THAT(RegexpMatch("abc", ""),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq(""))))));
  EXPECT_THAT(RegexpMatch("abc", "bc"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("bc"))))));
  EXPECT_THAT(RegexpMatch("abc", "d"), IsOkAndHolds(IsNull()));
  EXPECT_THAT(RegexpMatch("abc", "(B)(c)", "i"),
              IsOkAndHolds(Pointee(
                  ElementsAre(Optional(StrEq("b")), Optional(StrEq("c"))))));
  EXPECT_THAT(RegexpMatch("abc", "Bd", "ig"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("does not support the \"global\" option")));
}

TEST_F(RegexpMatchTest, RegressionTestLookaheadConstraints) {
  EXPECT_THAT(RegexpMatch("ab", "a(?=b)b*"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("ab"))))));
  EXPECT_THAT(RegexpMatch("a", "a(?=b)b*"), IsOkAndHolds(IsNull()));
  EXPECT_THAT(RegexpMatch("abc", "a(?=b)b*(?=c)c*"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("abc"))))));
  EXPECT_THAT(RegexpMatch("ab", "a(?=b)b*(?=c)c*"), IsOkAndHolds(IsNull()));
  EXPECT_THAT(RegexpMatch("ab", "a(?!b)b*"), IsOkAndHolds(IsNull()));
  EXPECT_THAT(RegexpMatch("a", "a(?!b)b*"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("a"))))));
  EXPECT_THAT(RegexpMatch("b", "(?=b)b"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("b"))))));
  EXPECT_THAT(RegexpMatch("a", "(?=b)b"), IsOkAndHolds(IsNull()));
}

TEST_F(RegexpMatchTest, RegressionTestLookbehindConstraints) {
  EXPECT_THAT(RegexpMatch("abb", "(?<=a)b*"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("bb"))))));
  EXPECT_THAT(RegexpMatch("a", "a(?<=a)b*"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("a"))))));
  EXPECT_THAT(RegexpMatch("abc", "a(?<=a)b*(?<=b)c*"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("abc"))))));
  EXPECT_THAT(RegexpMatch("ab", "a(?<=a)b*(?<=b)c*"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("ab"))))));
  EXPECT_THAT(RegexpMatch("ab", "a*(?<!a)b*"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq(""))))));
  EXPECT_THAT(RegexpMatch("ab", "a*(?<!a)b+"), IsOkAndHolds(IsNull()));
  EXPECT_THAT(RegexpMatch("b", "a*(?<!a)b+"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("b"))))));
  EXPECT_THAT(RegexpMatch("a", "a(?<!a)b*"), IsOkAndHolds(IsNull()));
  EXPECT_THAT(RegexpMatch("b", "(?<=b)b"), IsOkAndHolds(IsNull()));
  EXPECT_THAT(RegexpMatch("foobar", "(?<=f)b+"), IsOkAndHolds(IsNull()));
  EXPECT_THAT(RegexpMatch("foobar", "(?<=foo)b+"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("b"))))));
  EXPECT_THAT(RegexpMatch("foobar", "(?<=oo)b+"),
              IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("b"))))));
}

TEST_F(RegexpMatchTest, FuzzTestErrors) {
  EXPECT_THAT(RegexpMatch("", "(?!([^\\w\\W]){0}"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("parentheses () not balanced")));
}

TEST(RegexpMatchMemoryLimitTest,
     RejectsTwoArgThreeArgAndNullCapturesWhenOutputVectorExceedsBudget) {
  auto measure_total_reserved = [](auto invoke) -> absl::StatusOr<size_t> {
    auto mgr = std::make_unique<FakeBoundedMemoryReservationManager>(10 << 20);
    FakeBoundedMemoryReservationManager* mgr_ptr = mgr.get();
    absl::StatusOr<std::unique_ptr<spangres::MemoryContextPGArena>> pg_arena =
        spangres::MemoryContextPGArena::Init(std::move(mgr));
    if (!pg_arena.ok()) {
      return pg_arena.status();
    }
    auto result = invoke();
    CleanupRegexCache();
    if (!result.ok()) {
      return result.status();
    }
    return mgr_ptr->reserved_bytes();
  };

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(const size_t two_arg_total, measure_total_reserved([] {
                         return RegexpMatch("hello", "(hello)");
                       }));
  {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<spangres::MemoryContextPGArena> pg_arena,
        spangres::MemoryContextPGArena::Init(
            std::make_unique<FakeBoundedMemoryReservationManager>(
                two_arg_total)));
    EXPECT_THAT(RegexpMatch("hello", "(hello)"),
                IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("hello"))))));
    CleanupRegexCache();
  }
  {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<spangres::MemoryContextPGArena> pg_arena,
        spangres::MemoryContextPGArena::Init(
            std::make_unique<FakeBoundedMemoryReservationManager>(
                two_arg_total - 1)));
    EXPECT_THAT(
        RegexpMatch("hello", "(hello)"),
        StatusIs(absl::StatusCode::kResourceExhausted,
                 HasSubstr("Memory limit exceeded during regexp_match")));
    CleanupRegexCache();
  }

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(const size_t three_arg_total, measure_total_reserved([] {
                         return RegexpMatch("HELLO", "(hello)", "i");
                       }));
  {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<spangres::MemoryContextPGArena> pg_arena,
        spangres::MemoryContextPGArena::Init(
            std::make_unique<FakeBoundedMemoryReservationManager>(
                three_arg_total - 1)));
    EXPECT_THAT(
        RegexpMatch("HELLO", "(hello)", "i"),
        StatusIs(absl::StatusCode::kResourceExhausted,
                 HasSubstr("Memory limit exceeded during regexp_match")));
    CleanupRegexCache();
  }

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      const size_t null_capture_total,
      measure_total_reserved([] { return RegexpMatch("a", "a(b)?"); }));
  {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<spangres::MemoryContextPGArena> pg_arena,
        spangres::MemoryContextPGArena::Init(
            std::make_unique<FakeBoundedMemoryReservationManager>(
                null_capture_total - 1)));
    EXPECT_THAT(
        RegexpMatch("a", "a(b)?"),
        StatusIs(absl::StatusCode::kResourceExhausted,
                 HasSubstr("Memory limit exceeded during regexp_match")));
    CleanupRegexCache();
  }
}

TEST(RegexpMatchMemoryLimitTest,
     ReturnsNullOnNoMatchUnderBoundedReservationManager) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<spangres::MemoryContextPGArena> pg_arena,
      spangres::MemoryContextPGArena::Init(
          std::make_unique<FakeBoundedMemoryReservationManager>(1 << 20)));
  EXPECT_THAT(RegexpMatch("abc", "z"), IsOkAndHolds(IsNull()));
  CleanupRegexCache();
}

class CancellableMemoryReservationManager
    : public StubMemoryReservationManager {
 public:
  explicit CancellableMemoryReservationManager(int cancel_after_checks)
      : cancel_after_checks_(cancel_after_checks) {}

  bool IsCancelled() const override {
    return ++check_count_ >= cancel_after_checks_;
  }

  int check_count() const { return check_count_; }

 private:
  const int cancel_after_checks_;
  mutable int check_count_ = 0;
};

TEST(RegexpMatchCancellationTest, CancelsMidDissectionAndRecovers) {
  {
    auto manager = std::make_unique<CancellableMemoryReservationManager>(
        /*cancel_after_checks=*/2);
    const CancellableMemoryReservationManager* manager_ptr = manager.get();
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<spangres::MemoryContextPGArena> pg_arena,
        spangres::MemoryContextPGArena::Init(std::move(manager)));
    // Odd-length all-'a' input forces repeated backref dissection retries.
    EXPECT_THAT(RegexpMatch(std::string(10001, 'a'), "^(a*)\\1$"),
                StatusIs(absl::StatusCode::kCancelled,
                         HasSubstr("canceling statement due to user request")));
    EXPECT_EQ(manager_ptr->check_count(), 2);
    CleanupRegexCache();
  }

  // Cancellation unwind must not poison subsequent regex executions.
  {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<spangres::MemoryContextPGArena> pg_arena,
        spangres::MemoryContextPGArena::Init(
            std::make_unique<StubMemoryReservationManager>()));
    EXPECT_THAT(RegexpMatch("hello hello", "(\\w+) \\1"),
                IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("hello"))))));
    CleanupRegexCache();
  }
}

TEST(RegexpMatchCancellationTest, CancelsDuringCompileAndRecovers) {
  {
    auto manager = std::make_unique<CancellableMemoryReservationManager>(
        /*cancel_after_checks=*/1);
    const CancellableMemoryReservationManager* manager_ptr = manager.get();
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<spangres::MemoryContextPGArena> pg_arena,
        spangres::MemoryContextPGArena::Init(std::move(manager)));
    // Bounded quantifiers force hundreds of NFA compilation steps inside
    // pg_regcomp() while matching against "" would be O(1), ensuring
    // cancellation triggers during RE_compile_and_cache() and unwinds past
    // MemoryContextSwitchTo(oldcontext) cleanly.
    EXPECT_THAT(RegexpMatch("", "a{1,200}b{1,200}"),
                StatusIs(absl::StatusCode::kCancelled,
                         HasSubstr("canceling statement due to user request")));
    EXPECT_EQ(manager_ptr->check_count(), 1);
    CleanupRegexCache();
  }

  // Subsequent compilation and matching on the same thread must succeed.
  {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<spangres::MemoryContextPGArena> pg_arena,
        spangres::MemoryContextPGArena::Init(
            std::make_unique<StubMemoryReservationManager>()));
    EXPECT_THAT(RegexpMatch("hello hello", "(\\w+) \\1"),
                IsOkAndHolds(Pointee(ElementsAre(Optional(StrEq("hello"))))));
    CleanupRegexCache();
  }
}
}  // namespace
}  // namespace postgres_translator::function_evaluators

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);

  return RUN_ALL_TESTS();
}
