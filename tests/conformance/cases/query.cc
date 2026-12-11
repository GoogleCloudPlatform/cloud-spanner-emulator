//
// Copyright 2020 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//

#include <cstdint>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "tests/common/proto_matchers.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/substitute.h"
#include "absl/time/civil_time.h"
#include "absl/time/time.h"
#include "google/cloud/spanner/bytes.h"
#include "google/cloud/spanner/json.h"
#include "google/cloud/spanner/numeric.h"
#include "common/feature_flags.h"
#include "tests/common/scoped_feature_flags_setter.h"
#include "tests/conformance/common/database_test_base.h"
#include "third_party/spanner_pg/datatypes/common/numeric_core.h"

namespace google {
namespace spanner {
namespace emulator {
namespace test {

namespace {

using cloud::spanner::Bytes;
using cloud::spanner::JsonB;
using cloud::spanner::MakePgNumeric;
using cloud::spanner::PgNumeric;
using postgres_translator::spangres::datatypes::common::MaxNumericString;
using googlesql_base::testing::StatusIs;

struct DistinctTestCase {
  std::string expr1;
  std::string expr2;
  bool is_distinct;
};

class QueryTest
    : public DatabaseTest,
      public testing::WithParamInterface<database_api::DatabaseDialect> {
 public:
  QueryTest()
      : feature_flags_(
            {.enable_postgresql_interface = true,
             .enable_bit_reversed_positive_sequences = true,
             .enable_bit_reversed_positive_sequences_postgresql = true}) {}

  void SetUp() override {
    dialect_ = GetParam();
    DatabaseTest::SetUp();
  }

  absl::Status SetUpDatabase() override {
    EmulatorFeatureFlags::Flags flags;
    emulator::test::ScopedEmulatorFeatureFlagsSetter setter(flags);
    return SetSchemaFromFile("query.test");
  }

 protected:
  void PopulateScalarTypesTable() {
    if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
      GOOGLESQL_EXPECT_OK(MultiInsert(
          "scalar_types_table",
          {"int_val", "bool_val", "bytes_val", "date_val", "float_val",
           "string_val", "numeric_val", "timestamp_val", "json_val"},
          {{0, Null<bool>(), Null<Bytes>(), Null<Date>(), Null<double>(),
            Null<std::string>(), Null<PgNumeric>(), Null<Timestamp>(),
            Null<JsonB>()},
           {1, true, Bytes("bytes"), Date(2020, 12, 1), 345.123, "stringValue",
            *MakePgNumeric("1.23"), Timestamp(), JsonB(R"({"key": 123})")}}));
    } else {
      GOOGLESQL_EXPECT_OK(MultiInsert(
          "scalar_types_table",
          {"int_val", "bool_val", "bytes_val", "date_val", "float_val",
           "string_val", "numeric_val", "timestamp_val", "json_val"},
          {{0, Null<bool>(), Null<Bytes>(), Null<Date>(), Null<double>(),
            Null<std::string>(), Null<Numeric>(), Null<Timestamp>(),
            Null<Json>()},
           {1, true, Bytes("bytes"), Date(2020, 12, 1), 345.123, "stringValue",
            cloud::spanner::MakeNumeric("123.456789").value(), Timestamp(),
            Json("{\"key\":123}")}}));
    }
  }

  void PopulateDatabase() {
    GOOGLESQL_EXPECT_OK(MultiInsert("users", {"user_id", "name", "age"},
                          {{1, "Douglas Adams", 49},
                           {2, "Suzanne Collins", 61},
                           {3, "J.R.R. Tolkien", 81}}));

    GOOGLESQL_EXPECT_OK(MultiInsert("threads", {"user_id", "thread_id", "starred"},
                          {{1, 1, true},
                           {1, 2, true},
                           {1, 3, true},
                           {1, 4, false},
                           {2, 1, false},
                           {2, 2, true},
                           {3, 1, false}}));

    GOOGLESQL_EXPECT_OK(MultiInsert("messages",
                          {"user_id", "thread_id", "message_id", "subject"},
                          {{1, 1, 1, "a code review"},
                           {1, 1, 2, "Re: a code review"},
                           {1, 2, 1, "Congratulations Douglas"},
                           {1, 3, 1, "Reminder to write feedback"},
                           {1, 4, 1, "Meeting this week"},
                           {2, 1, 1, "Lunch today?"},
                           {2, 2, 1, "Suzanne Collins will be absent"},
                           {3, 1, 1, "Interview Notification"}}));

    PopulateScalarTypesTable();

    if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
      GOOGLESQL_EXPECT_OK(MultiInsert("numeric_table", {"key", "val"},
                            {{-2, Null<PgNumeric>()},
                             {-1, *MakePgNumeric("-12.3")},
                             {0, *MakePgNumeric("0")},
                             {1, *MakePgNumeric("12.3")}}));
    } else {
      GOOGLESQL_EXPECT_OK(
          MultiInsert("numeric_table", {"key", "val"},
                      {{Null<Numeric>(), Null<std::int64_t>()},
                       {cloud::spanner::MakeNumeric("-12.3").value(), -1},
                       {cloud::spanner::MakeNumeric("0").value(), 0},
                       {cloud::spanner::MakeNumeric("12.3").value(), 1}}));
      GOOGLESQL_ASSERT_OK(MultiInsert("array_table", {"key", "string_array"},
                            {{1, Array<std::string>{"test1"}},
                             {2, Array<std::string>{"not_applicable"}},
                             {3, Array<std::string>{"test2"}}}));
    }
  }

  void RunDistinctTests(const std::vector<DistinctTestCase>& test_cases) {
    for (const auto& tc : test_cases) {
      const std::string_view expr1 = tc.expr1;
      const std::string_view expr2 = tc.expr2;
      const bool is_distinct = tc.is_distinct;

      // Test expr1 IS DISTINCT FROM expr2 and commutativity expr2 IS DISTINCT
      // FROM expr1.
      EXPECT_THAT(
          Query(absl::StrFormat("SELECT %s IS DISTINCT FROM %s", expr1, expr2)),
          IsOkAndHoldsRow(is_distinct))
          << "Failed for: " << expr1 << " IS DISTINCT FROM " << expr2;
      EXPECT_THAT(
          Query(absl::StrFormat("SELECT %s IS DISTINCT FROM %s", expr2, expr1)),
          IsOkAndHoldsRow(is_distinct))
          << "Failed for: " << expr2 << " IS DISTINCT FROM " << expr1;

      // Test IS NOT DISTINCT FROM (inverted logic).
      EXPECT_THAT(Query(absl::StrFormat("SELECT %s IS NOT DISTINCT FROM %s",
                                        expr1, expr2)),
                  IsOkAndHoldsRow(!is_distinct))
          << "Failed for: " << expr1 << " IS NOT DISTINCT FROM " << expr2;
      EXPECT_THAT(Query(absl::StrFormat("SELECT %s IS NOT DISTINCT FROM %s",
                                        expr2, expr1)),
                  IsOkAndHoldsRow(!is_distinct))
          << "Failed for: " << expr2 << " IS NOT DISTINCT FROM " << expr1;
    }
  }

 private:
  test::ScopedEmulatorFeatureFlagsSetter feature_flags_;
};

INSTANTIATE_TEST_SUITE_P(
    PerDialectQueryTests, QueryTest,
    testing::Values(database_api::DatabaseDialect::GOOGLE_STANDARD_SQL,
                    database_api::DatabaseDialect::POSTGRESQL),
    [](const testing::TestParamInfo<QueryTest::ParamType>& info) {
      return database_api::DatabaseDialect_Name(info.param);
    });

TEST_P(QueryTest, CanReadScalarTypes) {
  PopulateDatabase();
  auto query = Query("SELECT * FROM scalar_types_table ORDER BY int_val ASC");
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(
        query,
        IsOkAndHoldsRows({{0, Null<bool>(), Null<Bytes>(), Null<Date>(),
                           Null<double>(), Null<std::string>(),
                           Null<PgNumeric>(), Null<Timestamp>(), Null<JsonB>()},
                          {1, true, Bytes("bytes"), Date(2020, 12, 1), 345.123,
                           "stringValue", *MakePgNumeric("1.23"), Timestamp(),
                           JsonB(R"({"key": 123})")}}));
  } else {
    EXPECT_THAT(query, IsOkAndHoldsRows(
                           {{0, Null<bool>(), Null<Bytes>(), Null<Date>(),
                             Null<double>(), Null<std::string>(),
                             Null<Numeric>(), Null<Timestamp>(), Null<Json>()},
                            {1, true, Bytes("bytes"), Date(2020, 12, 1),
                             345.123, "stringValue",
                             cloud::spanner::MakeNumeric("123.456789").value(),
                             Timestamp(), Json("{\"key\":123}")}}));
  }
}

TEST_P(QueryTest, CanCastScalarTypes) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(Query(R"(
      SELECT true                     bool_field,
             CAST('abc'  AS varchar)  string_field,
             CAST(-1     AS bigint)   bigint_field,
             CAST(1.1      AS float8)   double_field)"),
                IsOkAndHoldsRows({{true, "abc", -1, 1.1}}));
  } else {
    EXPECT_THAT(Query(R"(
      SELECT true                     bool_field,
             CAST('abc'  AS STRING)   string_field,
             CAST(-1     AS INT64)    int64_field,
             CAST(1.1    AS FLOAT64)  float64_field)"),
                IsOkAndHoldsRows({{true, "abc", -1, 1.1}}));
  }
}

TEST_P(QueryTest, CanExecuteBasicSelectStatement) {
  PopulateDatabase();

  EXPECT_THAT(Query("SELECT t.thread_id, t.starred "
                    "FROM users, threads t "
                    "WHERE users.user_id = t.user_id "
                    "AND users.user_id=1 AND t.thread_id=4"),
              IsOkAndHoldsRows({{4, false}}));
}

TEST_P(QueryTest, CanExecuteNestedSelectStatement) {
  // Spanner PG dialect doesn't support STRUCT and array subquery expressions.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }

  PopulateDatabase();

  using StructType = std::tuple<std::pair<std::string, std::string>>;
  std::vector<StructType> struct_arr{
      StructType{{"subject", "Re: a code review"}},
      StructType{{"subject", "a code review"}}};

  EXPECT_THAT(
      Query("SELECT threads.thread_id, threads.starred,"
            "       ARRAY(SELECT AS STRUCT messages.subject "
            "             FROM messages"
            "             WHERE messages.user_id = threads.user_id AND"
            "                   messages.thread_id = threads.thread_id "
            "             ORDER BY messages.subject ASC) messages "
            "FROM users JOIN threads ON users.user_id = threads.user_id "
            "WHERE users.user_id=1 AND threads.thread_id=1 "
            "ORDER BY threads.thread_id, threads.starred"),
      IsOkAndHoldsRows({{1, true, Value(struct_arr)}}));
}

TEST_P(QueryTest, CanExecuteEmptySelectStatement) {
  PopulateDatabase();

  EXPECT_THAT(Query("SELECT t.thread_id, t.starred "
                    "FROM users, threads t "
                    "WHERE users.user_id = t.user_id "
                    "AND users.user_id=10 AND t.thread_id=40"),
              IsOkAndHoldsRows({}));
}

TEST_P(QueryTest, CannotExecuteInvalidSelectStatement) {
  PopulateDatabase();

  EXPECT_THAT(Query("SELECT invalid-identifier "
                    "FROM users, threads t "
                    "WHERE users.user_id = t.user_id "
                    "AND users.user_id=10 AND t.thread_id=40"),
              StatusIs(absl::StatusCode::kInvalidArgument));
}

TEST_P(QueryTest, InvalidSelectStructColumns) {
  // Spanner PG dialect doesn't support STRUCT and array subquery expressions.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }

  PopulateDatabase();

  EXPECT_THAT(
      Query("SELECT STRUCT< int64_f INT64 > (100) AS expr0 "
            "FROM users "
            "WHERE users.user_id = 10 "),
      StatusIs(absl::StatusCode::kUnimplemented,
               testing::HasSubstr(
                   "A struct value cannot be returned as a column value.")));
}

TEST_P(QueryTest, HashFunctions) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    const char hash[] = {'\xa5', '\x91', '\xa6', '\xd4', '\x0b', '\xf4', ' ',
                         '@',    'J',    '\x01', '\x17', '3',    '\xcf', '\xb7',
                         '\xb1', '\x90', '\xd6', ',',    'e',    '\xbf', '\x0b',
                         '\xcd', '\xa3', '+',    'W',    '\xb2', 'w',    '\xd9',
                         '\xad', '\x9f', '\x14', 'n'};
    EXPECT_THAT(Query("SELECT sha256('Hello World'::bytea) as sha256_hash"),
                IsOkAndHoldsRow({Value(Bytes(hash))}));
  } else {
    const char hash[] = {'\xb1', '\n', '\x8d', '\xb1', 'd',    '\xe0',
                         'u',    'A',  '\x05', '\xb7', '\xa9', '\x9b',
                         '\xe7', '.',  '?',    '\xe5'};
    EXPECT_THAT(Query("SELECT MD5(\"Hello World\") as md5"),
                IsOkAndHoldsRow({Value(Bytes(hash))}));
  }
}

TEST_P(QueryTest, JSONFunctions) {
  // NOTE that more comprehensive testing for JSON functions is done in
  // pg_functions_test.cc. The tests here are trying to match the equivalent
  // JSON functions for GSQL below as much as possible.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(
        Query(R"(SELECT jsonb_object_field_text('{"a":"str", "b":2}', 'a'))"),
        IsOkAndHoldsRow({"str"}));
    EXPECT_THAT(Query(R"(SELECT jsonb_object_field_text('{"a":null}', 'a'))"),
                IsOkAndHoldsRow({Null<std::string>()}));
    EXPECT_THAT(Query(R"(SELECT jsonb_object_field_text('{"a":null}', 'b'))"),
                IsOkAndHoldsRow({Null<std::string>()}));

    EXPECT_THAT(
        Query(R"(SELECT to_jsonb('{"a":[1,2],"b":"str"}'::jsonb))"),
        IsOkAndHoldsRow({Value(JsonB(R"({"a": [1, 2], "b": "str"})"))}));
    EXPECT_THAT(Query(absl::Substitute(R"(SELECT to_jsonb('{"id":$0}'::jsonb))",
                                       absl::StrCat(MaxNumericString(), "1"))),
                StatusIs(absl::StatusCode::kInvalidArgument));

    EXPECT_THAT(Query(R"(SELECT to_jsonb(123))"),
                IsOkAndHoldsRow({Value(JsonB("123"))}));
    EXPECT_THAT(Query(R"(SELECT to_jsonb(12345678901234567))"),
                IsOkAndHoldsRow({Value(JsonB("12345678901234567"))}));
    EXPECT_THAT(Query(absl::Substitute(R"(SELECT to_jsonb($0))",
                                       absl::StrCat(MaxNumericString(), "1"))),
                StatusIs(absl::StatusCode::kInvalidArgument));

    EXPECT_THAT(Query(R"(SELECT CAST('{"a":"str", "b":2}'::jsonb AS text))"),
                IsOkAndHoldsRow({R"({"a": "str", "b": 2})"}));
    EXPECT_THAT(Query(R"(SELECT CAST('123'::jsonb AS text))"),
                IsOkAndHoldsRow({"123"}));

    EXPECT_THAT(Query(R"(SELECT '{"a":"str", "b":[1,2,3]}'::jsonb -> 'b')"),
                IsOkAndHoldsRow({Value(JsonB(R"([1, 2, 3])"))}));
    EXPECT_THAT(Query(
                    R"(SELECT jsonb_array_element_text(
               '{"a":"str", "b":[1,2,3]}'::jsonb -> 'b', 1))"),
                IsOkAndHoldsRow({"2"}));

    // Returns output as jsonb.
    EXPECT_THAT(Query(R"(SELECT '{"a":"str", "b":2}'::jsonb -> 'a')"),
                IsOkAndHoldsRow({Value(JsonB(R"("str")"))}));
    EXPECT_THAT(Query(R"(SELECT '{"a":null}'::jsonb -> 'a')"),
                IsOkAndHoldsRow({Value(JsonB("null"))}));
    EXPECT_THAT(Query(R"(SELECT '{"a":null}'::jsonb -> 'b')"),
                IsOkAndHoldsRow({Null<JsonB>()}));

    // Returns output as text.
    EXPECT_THAT(Query(R"(SELECT '{"a":"str", "b":2}'::jsonb ->> 'a')"),
                IsOkAndHoldsRow({"str"}));
    EXPECT_THAT(Query(R"(SELECT '{"a":null}'::jsonb ->> 'a')"),
                IsOkAndHoldsRow({Null<std::string>()}));
    EXPECT_THAT(Query(R"(SELECT '{"a":null}'::jsonb ->> 'b')"),
                IsOkAndHoldsRow({Null<std::string>()}));

  } else {
    EXPECT_THAT(Query(R"(SELECT JSON_QUERY(JSON '{"a":"str", "b":2}', '$.a'))"),
                IsOkAndHoldsRow({Value(Json(R"("str")"))}));
    EXPECT_THAT(Query(R"(SELECT JSON_QUERY('{"a":"str", "b":2}', '$.a'))"),
                IsOkAndHoldsRow({Value(R"("str")")}));
    EXPECT_THAT(Query(R"(SELECT JSON_QUERY(JSON '{"a":null}', "$.a"))"),
                IsOkAndHoldsRow({Value(Json("null"))}));
    EXPECT_THAT(Query(R"(SELECT JSON_QUERY(JSON '{"a":null}', "$.b"))"),
                IsOkAndHoldsRow({Null<Json>()}));

    EXPECT_THAT(Query(R"(SELECT JSON_VALUE(JSON '{"a":"str", "b":2}', '$.a'))"),
                IsOkAndHoldsRow({Value("str")}));
    EXPECT_THAT(Query(R"(SELECT JSON_VALUE(JSON '{"a":null}', "$.a"))"),
                IsOkAndHoldsRow({Null<std::string>()}));
    EXPECT_THAT(Query(R"(SELECT JSON_VALUE(JSON '{"a":null}', "$"))"),
                IsOkAndHoldsRow({Null<std::string>()}));

    EXPECT_THAT(Query(R"(SELECT PARSE_JSON('{"a":[1,2],"b":"str"}'))"),
                IsOkAndHoldsRow({Value(Json(R"({"a":[1,2],"b":"str"})"))}));
    EXPECT_THAT(Query(R"(SELECT PARSE_JSON('{"id":123456789012345678901}'))"),
                StatusIs(absl::StatusCode::kOutOfRange));
    EXPECT_THAT(Query(R"(
      SELECT PARSE_JSON('{"id":123456789012345678901}', wide_number_mode=>'exact')
    )"),
                StatusIs(absl::StatusCode::kOutOfRange));
    EXPECT_THAT(
        Query(R"(
      SELECT PARSE_JSON('{"id":123456789012345678901}', wide_number_mode=>'round')
    )"),
        IsOkAndHoldsRow({Value(Json(R"({"id":1.2345678901234568e+20})"))}));

    EXPECT_THAT(Query(R"(SELECT TO_JSON(123))"),
                IsOkAndHoldsRow({Value(Json("123"))}));
    EXPECT_THAT(Query(R"(
      SELECT TO_JSON(12345678901234567, stringify_wide_numbers=>FALSE)
    )"),
                IsOkAndHoldsRow({Value(Json("12345678901234567"))}));
    EXPECT_THAT(Query(R"(
      SELECT TO_JSON(12345678901234567, stringify_wide_numbers=>TRUE)
    )"),
                IsOkAndHoldsRow({Value(Json("\"12345678901234567\""))}));
    EXPECT_THAT(Query(R"(
      SELECT TO_JSON(NUMERIC "123456789.123456789", stringify_wide_numbers=>FALSE)
    )"),
                StatusIs(absl::StatusCode::kOutOfRange));

    PopulateDatabase();

    EXPECT_THAT(Query(R"(
      GRAPH test_graph MATCH (n) WHERE n.user_id = 1 RETURN JSON_VALUE(SAFE_TO_JSON(n), '$.properties.name') AS name
    )"),
                IsOkAndHoldsRow({"Douglas Adams"}));

    EXPECT_THAT(Query(R"(SELECT TO_JSON_STRING(JSON '{"a":"str", "b":2}'))"),
                IsOkAndHoldsRow({R"({"a":"str","b":2})"}));
    EXPECT_THAT(
        Query(R"(SELECT TO_JSON_STRING('{"a":"str", "b":2}'))"),
        StatusIs(
            absl::StatusCode::kUnimplemented,
            testing::HasSubstr(
                "TO_JSON_STRING is not supported on values of type STRING")));
    EXPECT_THAT(Query(R"(SELECT TO_JSON_STRING(JSON '123'))"),
                IsOkAndHoldsRow({R"(123)"}));
    EXPECT_THAT(
        Query(R"(SELECT TO_JSON_STRING(123))"),
        StatusIs(
            absl::StatusCode::kUnimplemented,
            testing::HasSubstr(
                "TO_JSON_STRING is not supported on values of type INT64")));

    EXPECT_THAT(Query(R"(SELECT FORMAT("%'p", JSON '{"a":"str", "b":2}'))"),
                IsOkAndHoldsRow({R"({"a":"str","b":2})"}));
    EXPECT_THAT(Query(R"(SELECT FORMAT("%'P", JSON '{"a":"str", "b":2}'))"),
                IsOkAndHoldsRow({"{\n"
                                 "  \"a\": \"str\",\n"
                                 "  \"b\": 2\n"
                                 "}"}));
    EXPECT_THAT(Query(R"(SELECT FORMAT("%'t", JSON '{"a":"str", "b":2}'))"),
                IsOkAndHoldsRow({R"({"a":"str","b":2})"}));
    EXPECT_THAT(Query(R"(SELECT FORMAT("%'T", JSON '{"a":"str", "b":2}'))"),
                IsOkAndHoldsRow({R"(JSON '{"a":"str","b":2}')"}));

    EXPECT_THAT(Query(R"(SELECT JSON '{"a":"str", "b":[1,2,3]}'["a"])"),
                IsOkAndHoldsRow({Value(Json(R"("str")"))}));
    EXPECT_THAT(Query(R"(SELECT JSON '{"a":"str", "b":[1,2,3]}'["b"])"),
                IsOkAndHoldsRow({Value(Json(R"([1,2,3])"))}));
    EXPECT_THAT(Query(R"(SELECT JSON '{"a":"str", "b":[1,2,3]}'["b"][1])"),
                IsOkAndHoldsRow({Value(Json("2"))}));

    EXPECT_THAT(Query(R"(SELECT JSON '{"a":"str", "b":[1,2,3]}'.a)"),
                IsOkAndHoldsRow({Value(Json(R"("str")"))}));
    EXPECT_THAT(Query(R"(SELECT JSON '{"a":"str", "b":[1,2,3]}'.b)"),
                IsOkAndHoldsRow({Value(Json("[1,2,3]"))}));
    EXPECT_THAT(Query(R"(SELECT JSON '{"a":"str", "b":[1,2,3]}'.c)"),
                IsOkAndHoldsRow({Value(Null<Json>())}));
  }
}

TEST_P(QueryTest, FormatFunction) {
  // Spanner PG dialect doesn't support the PG format function.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  EXPECT_THAT(Query(R"(SELECT FORMAT('%s %s', 'hello', 'world'))"),
              IsOkAndHoldsRow({Value("hello world")}));

  EXPECT_THAT(Query(R"(SELECT SAFE.FORMAT('%s %s', 'hello', 'world'))"),
              IsOkAndHoldsRow({Value("hello world")}));
}

TEST_P(QueryTest, DateTimestampArithmeticFunctions) {
  // Spanner PG dialect doesn't support these date/time interval related
  // functions.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }

  EXPECT_THAT(Query(R"(SELECT DATE_ADD(DATE '2020-12-25', INTERVAL 5 DAY))"),
              IsOkAndHoldsRow({Value(absl::CivilDay(2020, 12, 30))}));

  EXPECT_THAT(Query(R"(SELECT DATE_SUB(DATE '2020-12-25', INTERVAL 5 DAY))"),
              IsOkAndHoldsRow({Value(absl::CivilDay(2020, 12, 20))}));

  EXPECT_THAT(
      Query(R"(SELECT DATE_DIFF(DATE '2020-12-25', DATE '2020-12-20', DAY))"),
      IsOkAndHoldsRow({Value(5)}));

  EXPECT_THAT(Query(R"(SELECT DATE_TRUNC(DATE '2020-12-25', MONTH))"),
              IsOkAndHoldsRow({Value(absl::CivilDay(2020, 12, 1))}));

  EXPECT_THAT(Query(R"(SELECT EXTRACT(WEEK FROM DATE '2020-12-25'))"),
              IsOkAndHoldsRow({Value(51)}));

  absl::TimeZone time_zone;
  ASSERT_TRUE(absl::LoadTimeZone("UTC", &time_zone));
  auto time_value =
      absl::FromCivil(absl::CivilMinute(2020, 12, 1, 15, 30), time_zone);

  EXPECT_THAT(Query(R"(SELECT TIMESTAMP_ADD(
     TIMESTAMP "2020-12-01 15:30:00+00",
     INTERVAL 10 MINUTE
  ))"),
              IsOkAndHoldsRow({MakeTimestamp(
                  absl::ToChronoTime(time_value + absl::Minutes(10)))}));

  EXPECT_THAT(Query(R"(SELECT TIMESTAMP_SUB(
      TIMESTAMP "2020-12-01 15:30:00+00",
      INTERVAL 10 MINUTE
  ))"),
              IsOkAndHoldsRow({MakeTimestamp(
                  absl::ToChronoTime(time_value - absl::Minutes(10)))}));

  EXPECT_THAT(Query(R"(SELECT TIMESTAMP_DIFF(
    TIMESTAMP "2020-12-01 15:30:00+00",
    TIMESTAMP "2020-12-01 14:30:00+00",
    HOUR
  ))"),
              IsOkAndHoldsRow({Value(1)}));

  EXPECT_THAT(Query(R"(SELECT TIMESTAMP_TRUNC(
    TIMESTAMP "2020-12-25 15:30:00+00", DAY, "UTC"
  ))"),
              IsOkAndHoldsRow({MakeTimestamp(absl::ToChronoTime(
                  absl::FromCivil(absl::CivilDay(2020, 12, 25), time_zone)))}));

  EXPECT_THAT(Query(R"(SELECT EXTRACT(
     HOUR FROM TIMESTAMP "2020-12-25 15:30:00+00"
     AT TIME ZONE "UTC"
  ))"),
              IsOkAndHoldsRow({Value(15)}));
}

TEST_P(QueryTest, NETFunctions) {
  // Spanner PG dialect doesn't support the NET functions.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  EXPECT_THAT(Query(R"(SELECT NET.IPV4_TO_INT64(b"\x00\x00\x00\x00"))"),
              IsOkAndHoldsRow({0}));
  EXPECT_THAT(Query(R"(SELECT NET.IP_FROM_STRING("0.0.0.0"),
                              NET.SAFE_IP_FROM_STRING("0.0.0.0"),
                              NET.IP_TO_STRING(b"0000"),
                              NET.IP_NET_MASK(4, 0),
                              NET.IP_TRUNC(b"0000", 4),
                              NET.IPV4_FROM_INT64(0),
                              NET.IPV4_TO_INT64(b"0000"),
                              NET.HOST("A"),
                              NET.PUBLIC_SUFFIX("B"),
                              NET.REG_DOMAIN("C"))"),
              googlesql_base::testing::IsOk());
}

TEST_P(QueryTest, CanReturnArrayOfStructTypedColumns) {
  // Spanner PG dialect doesn't support STRUCT and array subquery expressions.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  using EmptyStruct = std::tuple<>;
  EXPECT_THAT(
      Query("SELECT ARRAY(SELECT STRUCT<>())"),
      IsOkAndHoldsRow({Value(std::vector<EmptyStruct>{EmptyStruct{}})}));

  using SimpleStruct = std::tuple<int64_t>;
  EXPECT_THAT(
      Query("SELECT ARRAY(SELECT STRUCT<INT64>(1))"),
      IsOkAndHoldsRow({Value(std::vector<SimpleStruct>{SimpleStruct{1}})}));
}

TEST_P(QueryTest, CanQueryArrayOfEmptyStruct) {
  if (in_prod_env()) {
    // TODO: Remove this once the bug is fixed.
    GTEST_SKIP();
  }
  if (GetParam() != database_api::DatabaseDialect::POSTGRESQL) {
    using SimpleStruct = std::tuple<int64_t>;
    EXPECT_THAT(Query("SELECT ARRAY<STRUCT<INT64>>[]"),
                IsOkAndHoldsRow({Value(std::vector<SimpleStruct>{})}));
  }

  std::string query = "SELECT ARRAY<INT64>[]";
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    query = "SELECT '{}'::bigint[]";
  }
  EXPECT_THAT(Query(query), IsOkAndHoldsRow({Value(std::vector<int64_t>{})}));
}

TEST_P(QueryTest, CannotQueryNullValuedArrayOfStruct) {
  if (in_prod_env()) {
    // TODO: Remove this once the bug is fixed.
    GTEST_SKIP();
  }
  // Spanner PG dialect doesn't support STRUCT and array subquery expressions.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }

  EXPECT_THAT(
      Query("SELECT IF(false, ARRAY<STRUCT<INT64>>[], null)"),
      StatusIs(absl::StatusCode::kUnimplemented,
               "Unsupported query shape: Spanner does not support array "
               "constructor "
               "syntax for a null-valued array of struct."));
}

TEST_P(QueryTest, QueryColumnCannotBeStruct) {
  // Spanner PG dialect doesn't support STRUCT.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  EXPECT_THAT(Query("SELECT STRUCT<INT64>(1)"),
              StatusIs(absl::StatusCode::kUnimplemented));
}

TEST_P(QueryTest, CharLengthFunctionAliasesAreAvailable) {
  auto query = Query("SELECT CHARACTER_LENGTH('abc')");
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    query = Query("SELECT length('abc')");
  }
  EXPECT_THAT(query, IsOkAndHoldsRow({3}));

  if (GetParam() != database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(Query("SELECT CHAR_LENGTH('abc')"), IsOkAndHoldsRow({3}));
  }
}

TEST_P(QueryTest, PowerFunctionAliasesAreAvailable) {
  auto query = Query("SELECT POWER(2,2)");
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    query = Query("SELECT power('2.0'::float8, '2.0'::float8)");
  }
  EXPECT_THAT(query, IsOkAndHoldsRow({4.0}));

  query = Query("SELECT POWER(2,2)");
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    query = Query("SELECT pow('2.0'::float8, '2.0'::float8)");
  }
  EXPECT_THAT(query, IsOkAndHoldsRow({4.0}));
}

TEST_P(QueryTest, CeilingFunctionAliasesAreAvailable) {
  if (GetParam() != database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(Query("SELECT CEILING(1.6)"), IsOkAndHoldsRow({2.0}));
  }

  auto query = Query("SELECT CEIL(1.6)");
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    query = Query("SELECT ceil('1.6'::float8)");
  }
  EXPECT_THAT(query, IsOkAndHoldsRow({2.0}));
}

TEST_P(QueryTest, DefaultTimeZoneIsPacificTime) {
  // Spanner PG doesn't support timestamp without explicitly specifying the time
  // zone.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }

  absl::TimeZone time_zone;
  ASSERT_TRUE(absl::LoadTimeZone("America/Los_Angeles", &time_zone));
  EXPECT_THAT(Query("SELECT TIMESTAMP '2020-12-01'"),
              IsOkAndHoldsRow({Value(MakeTimestamp(absl::ToChronoTime(
                  absl::FromCivil(absl::CivilDay(2020, 12, 1), time_zone))))}));
}

TEST_P(QueryTest, CheckQuerySizeLimitsAreEnforced) {
  // Check that the query size limits enforcement is in place.
  auto many_joins_query = [](int num_joins) {
    std::string join_query = "SELECT t0.user_id FROM users AS t0";
    for (int i = 1; i <= num_joins; ++i) {
      join_query =
          join_query + "\n" +
          absl::StrFormat("JOIN users AS t%d ON t%d.user_id = t%d.age ", i,
                          i - 1, i);
    }
    return join_query;
  };
  EXPECT_THAT(Query(many_joins_query(/*num_joins=*/21)),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       testing::HasSubstr("joins exceeds")));
}

TEST_P(QueryTest, QueryStringSizeLimit) {
  auto query = absl::Substitute("SELECT '$0'", std::string(1024 * 1024, 'a'));
  EXPECT_THAT(Query(query),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       testing::HasSubstr("Query string length")));
}

TEST_P(QueryTest, NumericKey) {
  // TODO: b/294026608 - Unskip after PG.NUMERIC indexing is supported.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }

  PopulateDatabase();

  EXPECT_THAT(Query("SELECT t.val FROM numeric_table t WHERE t.key < 0"),
              IsOkAndHoldsRows({{-1}}));

  EXPECT_THAT(Query("SELECT t.val FROM numeric_table t WHERE t.key = 0"),
              IsOkAndHoldsRows({{0}}));

  EXPECT_THAT(Query("SELECT t.val FROM numeric_table t WHERE t.key > 0"),
              IsOkAndHoldsRows({{1}}));

  EXPECT_THAT(Query("SELECT t.val FROM numeric_table t WHERE t.key IS NOT NULL "
                    "ORDER BY t.key ASC"),
              IsOkAndHoldsRows({{-1}, {0}, {1}}));

  EXPECT_THAT(Query("SELECT t.val FROM numeric_table t WHERE t.key IS NULL"),
              IsOkAndHoldsRows({{Null<std::int64_t>()}}));

  EXPECT_THAT(Query("SELECT t.val FROM numeric_table t WHERE t.key < -12.1 OR "
                    "t.key > 12.2 ORDER BY t.key ASC"),
              IsOkAndHoldsRows({{-1}, {1}}));
}

TEST_P(QueryTest, PgNumericType) {
  // TODO: b/294026608 - Remove test after PG.NUMERIC indexing is supported and
  // this test can be combined with the NumericKey test above.
  if (GetParam() == database_api::DatabaseDialect::GOOGLE_STANDARD_SQL) {
    GTEST_SKIP();
  }

  PopulateDatabase();

  EXPECT_THAT(
      Query("SELECT t.val FROM numeric_table t WHERE t.key < 0"),
      IsOkAndHoldsRows({{Null<PgNumeric>()}, {*MakePgNumeric("-12.3")}}));

  EXPECT_THAT(Query("SELECT t.val FROM numeric_table t WHERE t.key = 0"),
              IsOkAndHoldsRows({{*MakePgNumeric("0")}}));

  EXPECT_THAT(Query("SELECT t.val FROM numeric_table t WHERE t.key > 0"),
              IsOkAndHoldsRows({{*MakePgNumeric("12.3")}}));

  EXPECT_THAT(Query("SELECT t.val FROM numeric_table t WHERE t.val IS NOT NULL "
                    "ORDER BY t.key ASC"),
              IsOkAndHoldsRows({{*MakePgNumeric("-12.3")},
                                {*MakePgNumeric("0")},
                                {*MakePgNumeric("12.3")}}));

  EXPECT_THAT(Query("SELECT t.key FROM numeric_table t WHERE t.val IS NULL"),
              IsOkAndHoldsRows({{-2}}));

  EXPECT_THAT(Query("SELECT t.key FROM numeric_table t WHERE t.val < -12.1 OR "
                    "t.val > 12.2 ORDER BY t.key ASC"),
              IsOkAndHoldsRows({{-1}, {1}}));
}

TEST_P(QueryTest, SelectStarExcept) {
  // PostgreSQL doesn't support select all columns except some.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }

  PopulateDatabase();
  EXPECT_THAT(Query("SELECT * EXCEPT (bool_val, bytes_val, date_val, "
                    "float_val, string_val, "
                    "                 numeric_val, timestamp_val, json_val)"
                    "FROM scalar_types_table ORDER BY int_val"),
              IsOkAndHoldsRows({{0}, {1}}));
}

TEST_P(QueryTest, StddevAndVariance) {
  // Spanner PG doesn't support standard deviation and variance functions.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }

  PopulateDatabase();
  EXPECT_THAT(Query(R"(SELECT stddev(int_val) > .6 FROM scalar_types_table)"),
              IsOkAndHoldsRows({{true}}));
  EXPECT_THAT(
      Query(R"(SELECT stddev_samp(int_val) > .6 FROM scalar_types_table)"),
      IsOkAndHoldsRows({{true}}));

  EXPECT_THAT(
      Query(R"(SELECT var_samp(int_val) > 0.4 FROM scalar_types_table)"),
      IsOkAndHoldsRows({{true}}));
  EXPECT_THAT(
      Query(R"(SELECT variance(int_val) > 0.4 FROM scalar_types_table)"),
      IsOkAndHoldsRows({{true}}));
}

TEST_P(QueryTest, RegexString) {
  // Spanner PG doesn't support something equivalent from PG like regexp_like.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }

  EXPECT_THAT(Query(R"_(SELECT SAFE.REGEXP_CONTAINS("s", ")"))_"),
              IsOkAndHoldsRows({{Null<bool>()}}));
}

TEST_P(QueryTest, NamedArguments) {
  // Spanner PG doesn't yet support function named parameters.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }

  EXPECT_THAT(
      Query(
          R"_(SELECT PARSE_JSON('{"id":123}', wide_number_mode => 'exact'))_"),
      IsOkAndHoldsRows({{Json("{\"id\":123}")}}));
}

TEST_P(QueryTest, GetInternalSequenceStateFunction) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  EXPECT_THAT(Query("SELECT GET_INTERNAL_SEQUENCE_STATE(SEQUENCE MySeq)"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       testing::HasSubstr("Sequence not found: MySeq")));
}

TEST_P(QueryTest, GetNextSequenceValueFunction) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  EXPECT_THAT(Query("SELECT GET_NEXT_SEQUENCE_VALUE(SEQUENCE MySeq)"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       testing::HasSubstr("Sequence not found: MySeq")));
}

TEST_P(QueryTest, BitReverseFunction) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(Query("SELECT SPANNER.BIT_REVERSE(1, null)"),
                IsOkAndHoldsRows({{Null<int64_t>()}}));

    EXPECT_THAT(Query("SELECT SPANNER.BIT_REVERSE(null, true)"),
                IsOkAndHoldsRows({{Null<int64_t>()}}));

    EXPECT_THAT(Query("SELECT SPANNER.BIT_REVERSE(4611686018427387904, true)"),
                IsOkAndHoldsRows({{1}}));
  } else {
    EXPECT_THAT(Query("SELECT BIT_REVERSE(1, cast(null as bool))"),
                IsOkAndHoldsRows({{Null<int64_t>()}}));

    EXPECT_THAT(Query("SELECT BIT_REVERSE(4611686018427387904, true)"),
                IsOkAndHoldsRows({{1}}));
  }
}

TEST_P(QueryTest, MlPredictFunction) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(
        Query(R"(
     SELECT spanner.ml_predict_row(
      'projects/tp/locations/tl/endpoints/te'::text,
      '{"instances": [
         {"Age": "49", "Name": "Douglas Adams"},
         {"Age": "61", "Name": "Suzanne Collins"},
         {"Age": "81", "Name": "J.R.R. Tolkien"}
       ]}'::jsonb))"),
        IsOkAndHoldsRows({{JsonB(
            R"({"predictions": [{"Outcome": true}, {"Outcome": false}, {"Outcome": false}]})")}}));
  } else {
    PopulateDatabase();
    EXPECT_THAT(Query(R"(
     SELECT user_id, name, age, outcome
     FROM ML.PREDICT(MODEL users_model, TABLE users))"),
                IsOkAndHoldsRows({{1, "Douglas Adams", 49, true},
                                  {2, "Suzanne Collins", 61, false},
                                  {3, "J.R.R. Tolkien", 81, false}}));
  }
}

TEST_P(QueryTest, UnnestWithOrdinalityOrOffset) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(
        Query(
            "select * from unnest(array[10,20]) with ordinality "
            "result_table(unnest_col, ordinality_col) order by ordinality_col"),
        IsOkAndHoldsRows({{10, 1}, {20, 2}}));
  } else {
    EXPECT_THAT(Query("select * from unnest(array[10,20]) as unnest_col with "
                      "offset as offset_col order by offset_col"),
                IsOkAndHoldsRows({{10, 0}, {20, 1}}));
  }
}

TEST_P(QueryTest, UnnestArrayColumnWithOrdinality) {
  if (GetParam() != database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  PopulateDatabase();

  GOOGLESQL_EXPECT_OK(MultiInsert("EntityWithArrays", {"id", "the_array"},
                        {{2, Array<std::string>{"abc", "def", "ghi"}}}));

  EXPECT_THAT(
      Query("SELECT ewa1_0.id, a1_0.ordinality, a1_0.a1_0 "
            "FROM EntityWithArrays ewa1_0 "
            "JOIN UNNEST(ewa1_0.the_array) WITH ORDINALITY a1_0 ON true "
            "ORDER BY ewa1_0.id, a1_0.ordinality"),
      IsOkAndHoldsRows({{2, 1, "abc"}, {2, 2, "def"}, {2, 3, "ghi"}}));
}

TEST_P(QueryTest, UnnestArrayColumnWithOrdinality_Filter) {
  if (GetParam() != database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  PopulateDatabase();

  GOOGLESQL_EXPECT_OK(MultiInsert("EntityWithArrays", {"id", "the_array"},
                        {{2, Array<std::string>{"abc", "def", "ghi"}}}));

  EXPECT_THAT(
      Query("SELECT ewa1_0.id, a1_0.ordinality, a1_0.a1_0 "
            "FROM EntityWithArrays ewa1_0 "
            "JOIN UNNEST(ewa1_0.the_array) WITH ORDINALITY a1_0 ON true "
            "WHERE a1_0.ordinality > 1 "
            "ORDER BY ewa1_0.id, a1_0.ordinality"),
      IsOkAndHoldsRows({{2, 2, "def"}, {2, 3, "ghi"}}));
}

TEST_P(QueryTest, UnnestArrayColumnWithOrdinality_EmptyAndNull) {
  if (GetParam() != database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  PopulateDatabase();

  GOOGLESQL_EXPECT_OK(MultiInsert("EntityWithArrays", {"id", "the_array"},
                        {{1, Array<std::string>{}},           // Empty array
                         {2, Null<Array<std::string>>()}}));  // NULL array

  // UNNEST of empty or NULL array should return 0 rows
  EXPECT_THAT(
      Query("SELECT ewa1_0.id, a1_0.ordinality, a1_0.a1_0 "
            "FROM EntityWithArrays ewa1_0 "
            "JOIN UNNEST(ewa1_0.the_array) WITH ORDINALITY a1_0 ON true "
            "ORDER BY ewa1_0.id, a1_0.ordinality"),
      IsOkAndHoldsRows({}));
}

TEST_P(QueryTest, UnnestArrayColumnWithOrdinality_Join) {
  if (GetParam() != database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  PopulateDatabase();

  GOOGLESQL_EXPECT_OK(MultiInsert(
      "EntityWithArrays", {"id", "the_array"},
      {{2, Array<std::string>{"Douglas Adams", "Suzanne Collins"}}}));

  // Join unnested array values with users table on name
  EXPECT_THAT(
      Query("SELECT ewa1_0.id, a1_0.ordinality, u.user_id "
            "FROM EntityWithArrays ewa1_0 "
            "JOIN UNNEST(ewa1_0.the_array) WITH ORDINALITY a1_0 ON true "
            "JOIN users u ON a1_0.a1_0 = u.name "
            "ORDER BY ewa1_0.id, a1_0.ordinality"),
      IsOkAndHoldsRows({{2, 1, 1}, {2, 2, 2}}));
}

TEST_P(QueryTest, UnnestArrayColumnWithOrdinality_CommaJoin) {
  if (GetParam() != database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  PopulateDatabase();

  GOOGLESQL_EXPECT_OK(MultiInsert("EntityWithArrays", {"id", "the_array"},
                        {{2, Array<std::string>{"abc", "def"}}}));

  // Comma join (Cross Join)
  EXPECT_THAT(Query("SELECT ewa1_0.id, a1_0.ordinality, a1_0.a1_0 "
                    "FROM EntityWithArrays ewa1_0, "
                    "UNNEST(ewa1_0.the_array) WITH ORDINALITY a1_0 "
                    "ORDER BY ewa1_0.id, a1_0.ordinality"),
              IsOkAndHoldsRows({{2, 1, "abc"}, {2, 2, "def"}}));
}

TEST_P(QueryTest, UnnestArrayColumnWithOrdinality_LeftJoin) {
  if (GetParam() != database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  PopulateDatabase();

  GOOGLESQL_EXPECT_OK(MultiInsert("EntityWithArrays", {"id", "the_array"},
                        {{1, Array<std::string>{}},        // Empty array
                         {2, Null<Array<std::string>>()},  // NULL array
                         {3, Array<std::string>{"xyz"}}}));

  // LEFT JOIN should preserve rows with empty/NULL arrays, returning NULLs for
  // unnested columns
  EXPECT_THAT(
      Query("SELECT ewa1_0.id, a1_0.ordinality, a1_0.a1_0 "
            "FROM EntityWithArrays ewa1_0 "
            "LEFT JOIN UNNEST(ewa1_0.the_array) WITH ORDINALITY a1_0 ON true "
            "ORDER BY ewa1_0.id, a1_0.ordinality"),
      IsOkAndHoldsRows({{1, Null<int64_t>(), Null<std::string>()},
                        {2, Null<int64_t>(), Null<std::string>()},
                        {3, 1, "xyz"}}));
}

TEST_P(QueryTest, UnnestWithOrdinality) {
  if (GetParam() == database_api::DatabaseDialect::GOOGLE_STANDARD_SQL) {
    GTEST_SKIP();
  }
  // Simple unnest with ordinality
  EXPECT_THAT(Query("select unnest, ordinality from unnest(array[10, 20]) with "
                    "ordinality order by ordinality"),
              IsOkAndHoldsRows({{10, 1}, {20, 2}}));

  // Unnest with ordinality in a subquery.
  EXPECT_THAT(Query(R"(select unnest_col, ordinality_col from (
          select * from unnest(array[10, 20]) with ordinality as
          my_table(unnest_col, ordinality_col)
        ) as sub_query order by ordinality_col)"),
              IsOkAndHoldsRows({{10, 1}, {20, 2}}));

  // Unnest with ordinality and alias
  EXPECT_THAT(
      Query("select result_table.unnest_col, result_table.ordinality_col from "
            "unnest(array[10,20]) with ordinality as "
            "result_table(unnest_col, ordinality_col) order by ordinality_col"),
      IsOkAndHoldsRows({{10, 1}, {20, 2}}));

  // Select ordinality column without unnest column
  EXPECT_THAT(
      Query(
          R"(select ordinality_col from unnest(array[10, 20]) with ordinality as
           "$array"(unnest_col, ordinality_col) order by ordinality_col)"),
      IsOkAndHoldsRows({{1}, {2}}));

  // Select ordinality and unnest columns in reverse order
  EXPECT_THAT(
      Query(
          R"(select ordinality_col, unnest_col from unnest(array[10, 20])
           with ordinality as "$array"(unnest_col, ordinality_col)
          order by ordinality_col)"),
      IsOkAndHoldsRows({{1, 10}, {2, 20}}));

  // Unnest with ordinality and full join on the ordinality column
  EXPECT_THAT(Query(
                  R"(select index1, index2, element1, element2 from
           unnest(array[2, 4, 6]) with ordinality  as "$array"(element1, index1)
           full join unnest(array[20, 40, 60]) with ordinality as
           "$array2"(element2, index2)
           on index1 = index2
           order by index1, index2, element1, element2)"),
              IsOkAndHoldsRows({{1, 1, 2, 20}, {2, 2, 4, 40}, {3, 3, 6, 60}}));

  // Unnest with ordinality and comma join
  EXPECT_THAT(Query(
                  R"(select index1, index2, element1, element2 from
           unnest(array[2, 4]) with ordinality  as "$array"(element1, index1),
           unnest(array[20, 40]) with ordinality as "$array2"(element2, index2)
           order by index1, index2, element1, element2)"),
              IsOkAndHoldsRows({
                  {1, 1, 2, 20},
                  {1, 2, 2, 40},
                  {2, 1, 4, 20},
                  {2, 2, 4, 40},
              }));

  // Select ordinality column without selecting the unnest column from unnest
  // with ordinality and join.
  EXPECT_THAT(Query(
                  R"(select index1, index2 from unnest(array[10, 20, 30])
           with ordinality  as "$array"(element1, index1)
           join unnest(array[20, 40, 60])
           with ordinality as "$array2"(element2, index2)
           on index1 = index2 order by index1, index2)"),
              IsOkAndHoldsRows({{1, 1}, {2, 2}, {3, 3}}));
}

TEST_P(QueryTest, ArrayIncluesInGeneratedColumn) {
  // Spanner PG doesn't support array_includes.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  PopulateDatabase();

  EXPECT_THAT(
      Query("SELECT key, has_not_applicable FROM array_table ORDER BY key"),
      IsOkAndHoldsRows({{1, false}, {2, true}, {3, false}}));
}

TEST_P(QueryTest, OrderByInAggregate) {
  PopulateDatabase();
  EXPECT_THAT(Query("SELECT ARRAY(SELECT user_id FROM users ORDER BY user_id)"),
              IsOkAndHoldsRow(std::vector<int64_t>{1, 2, 3}));
  EXPECT_THAT(Query("SELECT ARRAY_AGG(user_id ORDER BY user_id) FROM users"),
              IsOkAndHoldsRow(std::vector<int64_t>{1, 2, 3}));
  EXPECT_THAT(
      Query("SELECT ARRAY_AGG(user_id ORDER BY user_id DESC) FROM users"),
      IsOkAndHoldsRow(std::vector<int64_t>{3, 2, 1}));
  if (GetParam() != database_api::DatabaseDialect::POSTGRESQL) {
    // PG doesn't support STRING_AGG without a delimiter.
    EXPECT_THAT(
        Query("SELECT STRING_AGG(name ORDER BY name) FROM users"),
        IsOkAndHoldsRow("Douglas Adams,J.R.R. Tolkien,Suzanne Collins"));
  }
  EXPECT_THAT(
      Query("SELECT STRING_AGG(name, ', ' ORDER BY name) FROM users"),
      IsOkAndHoldsRow("Douglas Adams, J.R.R. Tolkien, Suzanne Collins"));
}

TEST_P(QueryTest, LimitInAggregate) {
  // PG doesn't support LIMIT in aggregate.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }

  PopulateDatabase();
  EXPECT_THAT(
      Query("SELECT ARRAY_AGG(user_id ORDER BY user_id LIMIT 1) FROM users"),
      IsOkAndHoldsRow(std::vector<int64_t>{1}));
  EXPECT_THAT(
      Query(
          "SELECT ARRAY_AGG(user_id ORDER BY user_id DESC LIMIT 2) FROM users"),
      IsOkAndHoldsRow(std::vector<int64_t>{3, 2}));
  EXPECT_THAT(Query("SELECT STRING_AGG(name ORDER BY name LIMIT 2) FROM users"),
              IsOkAndHoldsRow("Douglas Adams,J.R.R. Tolkien"));
  EXPECT_THAT(
      Query("SELECT STRING_AGG(name, ', ' ORDER BY name LIMIT 2) FROM users"),
      IsOkAndHoldsRow("Douglas Adams, J.R.R. Tolkien"));
}

TEST_P(QueryTest, LockScannedRangesHintInQuery) {
  PopulateDatabase();

  auto txn = Transaction(Transaction::ReadWriteOptions());
  std::string lock_hint =
      GetParam() == database_api::DatabaseDialect::POSTGRESQL
          ? "/*@lock_scanned_ranges=exclusive*/"
          : "@{lock_scanned_ranges=EXCLUSIVE}";
  EXPECT_THAT(
      QueryTransaction(
          txn, absl::Substitute("$0SELECT age FROM users WHERE user_id = 2",
                                lock_hint)),
      IsOkAndHoldsRows({{61}}));
}

std::vector<DistinctTestCase> GetGSqlIsDistinctFromNullTestCases() {
  return {
      {"NULL", "NULL", false},
      {"true", "NULL", true},
      {"false", "NULL", true},
      {"1", "NULL", true},
      {"CAST(1.5 AS FLOAT32)", "NULL", true},
      {"CAST('inf' AS FLOAT32)", "NULL", true},
      {"1.5", "NULL", true},
      {"NUMERIC '123.456'", "NULL", true},
      {"DATE '2023-01-01'", "NULL", true},
      {"TIMESTAMP '2023-01-01 00:00:00 UTC'", "NULL", true},
      {"INTERVAL '1' YEAR", "NULL", true},
      {"'hello'", "NULL", true},
      {"b'hello'", "NULL", true},
  };
}

std::vector<DistinctTestCase> GetPGIsDistinctFromNullTestCases() {
  return {
      {"NULL::int", "NULL", false},
      {"true", "NULL", true},
      {"false", "NULL", true},
      {"1::bigint", "NULL", true},
      {"'1.5'::float4", "NULL", true},
      {"'1.5'::float8", "NULL", true},
      {"'123.456'::numeric", "NULL", true},
      {"'2023-01-01'::date", "NULL", true},
      {"'2023-01-01 00:00:00+00'::timestamptz", "NULL", true},
      {"'1 year'::interval", "NULL", true},
      {"'hello'::varchar", "NULL", true},
      {"E'\\\\x68656c6c6f'::bytea", "NULL", true},
      {"123::oid", "NULL", true},
  };
}

TEST_P(QueryTest, IsDistinctFromNull) {
  RunDistinctTests(GetParam() == database_api::DatabaseDialect::POSTGRESQL
                       ? GetPGIsDistinctFromNullTestCases()
                       : GetGSqlIsDistinctFromNullTestCases());
}

std::vector<DistinctTestCase> GetGSqlIsDistinctFromValuesTestCases() {
  return {
      {"true", "false", true},
      {"1", "2", true},
      {"CAST(1.5 AS FLOAT32)", "CAST(2.5 AS FLOAT32)", true},
      {"1.5", "2.5", true},
      {"NUMERIC '123.456'", "NUMERIC '654.321'", true},
      {"DATE '2023-01-01'", "DATE '2023-01-02'", true},
      {"TIMESTAMP '2023-01-01 00:00:00 UTC'",
       "TIMESTAMP '2023-01-02 00:00:00 UTC'", true},
      {"INTERVAL '1' YEAR", "INTERVAL '2' YEAR", true},
      {"'hello'", "'world'", true},
      {"b'hello'", "b'world'", true},
  };
}

std::vector<DistinctTestCase> GetPGIsDistinctFromValuesTestCases() {
  return {
      {"true", "false", true},
      {"1::bigint", "2::bigint", true},
      {"'1.5'::float4", "'2.5'::float4", true},
      {"'1.5'::float8", "'2.5'::float8", true},
      {"'123.456'::numeric", "'654.321'::numeric", true},
      {"'2023-01-01'::date", "'2023-01-02'::date", true},
      {"'2023-01-01 00:00:00+00'::timestamptz",
       "'2023-01-02 00:00:00+00'::timestamptz", true},
      {"'1 year'::interval", "'2 years'::interval", true},
      {"'hello'::varchar", "'world'::varchar", true},
      {"E'\\\\x68656c6c6f'::bytea", "E'\\\\x776f726c64'::bytea", true},
      {"123::oid", "456::oid", true},
  };
}

TEST_P(QueryTest, IsDistinctFromValues) {
  RunDistinctTests(GetParam() == database_api::DatabaseDialect::POSTGRESQL
                       ? GetPGIsDistinctFromValuesTestCases()
                       : GetGSqlIsDistinctFromValuesTestCases());
}

std::vector<DistinctTestCase> GetGSqlIsDistinctFromSimilarValuesTestCases() {
  return {
      {"true", "true", false},
      {"1", "1", false},
      {"CAST('nan' AS FLOAT32)", "CAST('nan' AS FLOAT32)", false},
      {"CAST('nan' AS FLOAT64)", "CAST('nan' AS FLOAT64)", false},
      {"CAST('nan' AS FLOAT64)", "1.0", true},
      {"CAST(0.0 AS FLOAT64)", "CAST(-0.0 AS FLOAT64)", false},
      {"NUMERIC '123.456000'", "NUMERIC '123.456'", false},
      {"INTERVAL '1' YEAR", "INTERVAL '12' MONTH", false},
      {"TIMESTAMP '2023-01-01 00:00:00.000000000 UTC'",
       "TIMESTAMP '2023-01-01 00:00:00 UTC'", false},
      {"'hello'", "'hello'", false},
      {"'hello'", "'HELLO'", true},
      {"b'hello'", "b'hello'", false},
  };
}

std::vector<DistinctTestCase> GetPGIsDistinctFromSimilarValuesTestCases() {
  return {
      {"true", "true", false},
      {"1::bigint", "1::bigint", false},
      {"'nan'::float4", "'nan'::float4", false},
      {"'nan'::float8", "'nan'::float8", false},
      {"'nan'::float8", "1.0::float8", true},
      {"'0.0'::float8", "'-0.0'::float8", false},
      {"'123.456000'::numeric", "'123.456'::numeric", false},
      {"'1 year'::interval", "'12 months'::interval", false},
      {"'2023-01-01 00:00:00.000000+00'::timestamptz",
       "'2023-01-01 00:00:00+00'::timestamptz", false},
      {"'hello'::varchar", "'hello'::varchar", false},
      {"'hello'::varchar", "'HELLO'::varchar", true},
      {"E'\\\\x68656c6c6f'::bytea", "E'\\\\x68656c6c6f'::bytea", false},
  };
}

TEST_P(QueryTest, IsDistinctFromSimilarValues) {
  RunDistinctTests(GetParam() == database_api::DatabaseDialect::POSTGRESQL
                       ? GetPGIsDistinctFromSimilarValuesTestCases()
                       : GetGSqlIsDistinctFromSimilarValuesTestCases());
}

TEST_P(QueryTest, IsDistinctFromParameters) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(QueryWithParams("SELECT $1::bigint IS DISTINCT FROM $2::bigint",
                                {{"p1", Value(1)}, {"p2", Null<int64_t>()}}),
                IsOkAndHoldsRow(true));
    EXPECT_THAT(
        QueryWithParams("SELECT $1::bigint IS NOT DISTINCT FROM $2::bigint",
                        {{"p1", Null<int64_t>()}, {"p2", Null<int64_t>()}}),
        IsOkAndHoldsRow(true));
    EXPECT_THAT(QueryWithParams("SELECT $1::bigint IS DISTINCT FROM $2::bigint",
                                {{"p1", Value(1)}, {"p2", Value(2)}}),
                IsOkAndHoldsRow(true));
    EXPECT_THAT(QueryWithParams("SELECT $1::bigint IS DISTINCT FROM $2::bigint",
                                {{"p1", Value(1)}, {"p2", Value(1)}}),
                IsOkAndHoldsRow(false));
  } else {
    EXPECT_THAT(QueryWithParams("SELECT @p1 IS DISTINCT FROM @p2",
                                {{"p1", Value(1)}, {"p2", Null<int64_t>()}}),
                IsOkAndHoldsRow(true));
    EXPECT_THAT(
        QueryWithParams("SELECT @p1 IS NOT DISTINCT FROM @p2",
                        {{"p1", Null<int64_t>()}, {"p2", Null<int64_t>()}}),
        IsOkAndHoldsRow(true));
    EXPECT_THAT(QueryWithParams("SELECT @p1 IS DISTINCT FROM @p2",
                                {{"p1", Value(1)}, {"p2", Value(2)}}),
                IsOkAndHoldsRow(true));
    EXPECT_THAT(QueryWithParams("SELECT @p1 IS DISTINCT FROM @p2",
                                {{"p1", Value(1)}, {"p2", Value(1)}}),
                IsOkAndHoldsRow(false));
  }
}

TEST_P(QueryTest, IsDistinctFromDisallowedTypes) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(Query("SELECT ARRAY[1,2,3] IS DISTINCT FROM ARRAY[1,2,3]"),
                StatusIs(absl::StatusCode::kUnimplemented));
    EXPECT_THAT(Query("SELECT ARRAY[1,2,3] IS NOT DISTINCT FROM ARRAY[1,2,3]"),
                StatusIs(absl::StatusCode::kUnimplemented));
  } else {
    EXPECT_THAT(Query("SELECT ARRAY[1,2,3] IS DISTINCT FROM ARRAY[1,2,3]"),
                StatusIs(absl::StatusCode::kInvalidArgument));
    EXPECT_THAT(Query("SELECT ARRAY[1,2,3] IS NOT DISTINCT FROM ARRAY[1,2,3]"),
                StatusIs(absl::StatusCode::kInvalidArgument));
    EXPECT_THAT(
        Query("SELECT STRUCT(1, 2, 3) IS DISTINCT FROM STRUCT(1, 2, 3)"),
        StatusIs(absl::StatusCode::kInvalidArgument));
    EXPECT_THAT(
        Query("SELECT STRUCT(1, 2, 3) IS NOT DISTINCT FROM STRUCT(1, 2, 3)"),
        StatusIs(absl::StatusCode::kInvalidArgument));
  }
}

TEST_P(QueryTest, IsDistinctFromTableQueries) {
  PopulateDatabase();

  EXPECT_THAT(
      Query("SELECT user_id FROM users WHERE age IS DISTINCT FROM 49 ORDER BY "
            "user_id"),
      IsOkAndHoldsRows({{2}, {3}}));
  EXPECT_THAT(Query("SELECT user_id FROM users WHERE age IS NOT DISTINCT FROM "
                    "49 ORDER BY user_id"),
              IsOkAndHoldsRows({{1}}));

  EXPECT_THAT(Query("SELECT int_val FROM scalar_types_table WHERE bool_val IS "
                    "DISTINCT FROM NULL ORDER BY int_val"),
              IsOkAndHoldsRows({{1}}));
  EXPECT_THAT(Query("SELECT int_val FROM scalar_types_table WHERE bool_val IS "
                    "NOT DISTINCT FROM NULL ORDER BY int_val"),
              IsOkAndHoldsRows({{0}}));
}

TEST_P(QueryTest, PrimaryKeyFilters) {
  PopulateDatabase();

  // Equality on the whole key.
  EXPECT_THAT(Query("SELECT name FROM users WHERE user_id = 2"),
              IsOkAndHoldsRows({{"Suzanne Collins"}}));
  EXPECT_THAT(Query("SELECT name FROM users WHERE user_id = 4"),
              IsOkAndHoldsRows({}));
  EXPECT_THAT(Query("SELECT starred FROM threads "
                    "WHERE user_id = 2 AND thread_id = 2"),
              IsOkAndHoldsRows({{true}}));

  // Equality on a prefix of the key.
  EXPECT_THAT(Query("SELECT thread_id FROM threads WHERE user_id = 1 "
                    "ORDER BY thread_id"),
              IsOkAndHoldsRows({{1}, {2}, {3}, {4}}));

  // A list on each key column.
  EXPECT_THAT(Query("SELECT user_id, thread_id FROM threads "
                    "WHERE user_id IN (1, 3) AND thread_id IN (1, 4) "
                    "ORDER BY user_id, thread_id"),
              IsOkAndHoldsRows({{1, 1}, {1, 4}, {3, 1}}));

  // A key column other than the leading one.
  EXPECT_THAT(Query("SELECT user_id FROM threads WHERE thread_id = 2 "
                    "ORDER BY user_id"),
              IsOkAndHoldsRows({{1}, {2}}));

  // A key column together with a column outside of the key.
  EXPECT_THAT(Query("SELECT thread_id FROM threads "
                    "WHERE user_id = 1 AND starred = false"),
              IsOkAndHoldsRows({{4}}));
}

TEST_P(QueryTest, PrimaryKeyFiltersFromArrays) {
  // IN UNNEST is GoogleSQL syntax.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  PopulateDatabase();

  const std::string query =
      "SELECT user_id, thread_id FROM threads "
      "WHERE user_id IN UNNEST(@users) AND thread_id IN UNNEST(@threads) "
      "ORDER BY user_id, thread_id";
  EXPECT_THAT(QueryWithParams(
                  query, {{"users", Value(std::vector<std::int64_t>{1, 3})},
                          {"threads", Value(std::vector<std::int64_t>{1, 4})}}),
              IsOkAndHoldsRows({{1, 1}, {1, 4}, {3, 1}}));
  EXPECT_THAT(QueryWithParams(
                  query, {{"users", Value(std::vector<std::int64_t>{})},
                          {"threads", Value(std::vector<std::int64_t>{1, 4})}}),
              IsOkAndHoldsRows({}));
  EXPECT_THAT(
      QueryWithParams(query, {{"users", Value(std::vector<std::int64_t>{1, 3})},
                              {"threads", Value(std::vector<std::int64_t>{})}}),
      IsOkAndHoldsRows({}));
  EXPECT_THAT(Query("SELECT name FROM users WHERE user_id IN UNNEST([])"),
              IsOkAndHoldsRows({}));
}

TEST_P(QueryTest, PrimaryKeyFiltersOnDescendingKeyColumns) {
  // The table is created with GoogleSQL DDL.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  GOOGLESQL_ASSERT_OK(UpdateSchema({R"(
      CREATE TABLE tenant_rows (
        tenant STRING(MAX) NOT NULL,
        id     INT64 NOT NULL,
        note   STRING(MAX),
      ) PRIMARY KEY (tenant DESC, id DESC))"}));
  GOOGLESQL_ASSERT_OK(MultiInsert("tenant_rows", {"tenant", "id", "note"},
                        {{"acme", 1, "a1"},
                         {"acme", 2, "a2"},
                         {"acme", 3, "a3"},
                         {"zenith", 1, "z1"},
                         {"zenith", 2, "z2"}}));

  EXPECT_THAT(Query("SELECT note FROM tenant_rows "
                    "WHERE tenant = 'acme' AND id = 2"),
              IsOkAndHoldsRows({{"a2"}}));
  EXPECT_THAT(Query("SELECT note FROM tenant_rows WHERE tenant = 'acme' "
                    "ORDER BY note"),
              IsOkAndHoldsRows({{"a1"}, {"a2"}, {"a3"}}));
  EXPECT_THAT(Query("SELECT note FROM tenant_rows "
                    "WHERE tenant IN ('acme', 'zenith') "
                    "AND id IN UNNEST([1, 3]) ORDER BY note"),
              IsOkAndHoldsRows({{"a1"}, {"a3"}, {"z1"}}));
}

TEST_P(QueryTest, PrimaryKeyFiltersSeeWritesOfTheirTransaction) {
  PopulateDatabase();

  auto txn = Transaction(Transaction::ReadWriteOptions());
  GOOGLESQL_ASSERT_OK(ExecuteDmlTransaction(
      txn, SqlStatement("INSERT INTO threads(user_id, thread_id, starred) "
                        "VALUES (3, 2, true)")));
  GOOGLESQL_ASSERT_OK(ExecuteDmlTransaction(
      txn, SqlStatement("DELETE FROM threads "
                        "WHERE user_id = 1 AND thread_id = 1")));
  GOOGLESQL_ASSERT_OK(ExecuteDmlTransaction(
      txn, SqlStatement("UPDATE threads SET starred = true "
                        "WHERE user_id = 2 AND thread_id = 1")));

  EXPECT_THAT(
      QueryTransaction(txn,
                       "SELECT user_id, thread_id, starred FROM threads "
                       "WHERE user_id IN (1, 2, 3) AND thread_id IN (1, 2) "
                       "ORDER BY user_id, thread_id"),
      IsOkAndHoldsRows({{1, 2, true},
                        {2, 1, true},
                        {2, 2, true},
                        {3, 1, false},
                        {3, 2, true}}));
  GOOGLESQL_EXPECT_OK(Rollback(txn));
}
}  // namespace

}  // namespace test
}  // namespace emulator
}  // namespace spanner
}  // namespace google
