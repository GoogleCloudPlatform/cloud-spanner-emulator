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

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "google/spanner/admin/database/v1/common.pb.h"
#include "google/protobuf/descriptor.pb.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "tests/common/proto_matchers.h"
#include "absl/container/flat_hash_set.h"
#include "absl/log/log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/ascii.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "absl/strings/string_view.h"
#include "absl/strings/substitute.h"
#include "google/cloud/spanner/value.h"
#include "backend/schema/catalog/property_graph.pb.h"
#include "common/feature_flags.h"
#include "tests/common/scoped_feature_flags_setter.h"
#include "tests/common/test.pb.h"
#include "tests/conformance/common/database_test_base.h"
#include "grpcpp/client_context.h"
#include "google/protobuf/util/json_util.h"
#include "re2/re2.h"

namespace google {
namespace spanner {
namespace emulator {
namespace test {

namespace {

using database_api::DatabaseDialect::POSTGRESQL;

class InformationSchemaTest
    : public DatabaseTest,
      public testing::WithParamInterface<database_api::DatabaseDialect> {
 public:
  void SetUp() override {
    dialect_ = GetParam();
    DatabaseTest::SetUp();
  }

  absl::Status SetUpDatabase() override {
    return SetSchemaFromFile("information_schema.test");
  }

  // Information schema tables not yet supported.
  const std::pair<std::string, Value> kUnsupportedTables{
      "unsupported_tables",
      std::vector<std::string>(
          {GetNameForDialect("AAC_APPROVAL_CONFIGS"),
           GetNameForDialect("CHANGE_STREAM_PRIVILEGES"),
           GetNameForDialect("MODEL_PRIVILEGES"), GetNameForDialect("VIEWS"),
           GetNameForDialect("ROLES"), GetNameForDialect("ROLE_GRANTEES"),
           GetNameForDialect("TABLE_PRIVILEGES"),
           GetNameForDialect("COLUMN_PRIVILEGES"),
           GetNameForDialect("PARAMETERS"), GetNameForDialect("ROUTINES"),
           GetNameForDialect("ROUTINE_OPTIONS"),
           GetNameForDialect("ROUTINE_PRIVILEGES"),
           GetNameForDialect("ROLE_TABLE_GRANTS"),
           GetNameForDialect("ROLE_COLUMN_GRANTS"),
           GetNameForDialect("ROLE_CHANGE_STREAM_GRANTS"),
           GetNameForDialect("ROLE_MODEL_GRANTS"),
           GetNameForDialect("ROLE_ROUTINE_GRANTS"),
           GetNameForDialect("TABLE_SYNONYMS"),
           GetNameForDialect("INDEX_OPTIONS"),
           GetNameForDialect("COLUMN_PARAMETERS"),
           // Unsupported PG-specific tables.
           "applicable_roles", "enabled_roles",
           "information_schema_catalog_name"})};

  // Information schema columns not yet supported.
  const std::pair<std::string, Value> kUnsupportedColumns{
      "unsupported_columns", std::vector<std::string>({
                                 "IS_STORED_VOLATILE",
                             })};

  // Information schema constraints not yet supported.
  const std::pair<std::string, Value> kUnsupportedConstraints{
      "unsupported_constraints", std::vector<std::string>({
                                     "CK_IS_NOT_NULL_TABLES_TABLE_TYPE",
                                     "CK_IS_NOT_NULL_VIEWS_SECURITY_TYPE",
                                     "CK_IS_NOT_NULL_COLUMNS_IS_HIDDEN",
                                 })};

  // Returns the given rows, replacing matching string patterns with their
  // actual values from the given results.
  static std::vector<ValueRow> ExpectedRows(
      const absl::StatusOr<std::vector<ValueRow>>& results,
      const std::vector<ValueRow> rows) {
    if (!results.ok()) {
      return rows;
    }
    std::vector<ValueRow> expected;
    for (const ValueRow& row : rows) {
      ValueRow next;
      for (int i = 0; i < row.values().size(); ++i) {
        Value value = row.values()[i];
        if (value.get<std::string>().ok()) {
          std::string pattern = value.get<std::string>().value();
          value = Value(FindString(results, i, pattern));
        }
        next.add(value);
      }
      expected.push_back(next);
    }
    return expected;
  }

  // Returns the first result string that matches a pattern. Returns the pattern
  // if none match. One use case is to match generated names that have
  // different signatures between production and emulator.
  static std::string FindString(
      const absl::StatusOr<std::vector<ValueRow>>& results, int field_index,
      const std::string& pattern) {
    for (const auto& row : results.value()) {
      auto value = row.values()[field_index].get<std::string>().value();
      if (RE2::FullMatch(value, pattern)) {
        return value;
      }
    }
    return pattern;
  }

  // Helper function to make error results readable.
  // This function divides the results into groups based on the value of the
  // column at col_index and checks that each group has the same rows as the
  // expected results.
  // The col_index is the index of the column to group by, and it can be
  // overridden to use the distinguishing column from the testing query.
  inline void CheckResultsAgainstExpected(
      absl::StatusOr<std::vector<ValueRow>>& results_or,
      std::vector<ValueRow>& expected, size_t col_index = 2) {
    absl::flat_hash_set<std::string> expected_col_values;
    for (const auto& row : expected) {
      expected_col_values.insert(
          row.values()[col_index].get<std::string>().value());
    }
    GOOGLESQL_EXPECT_OK(results_or);
    std::vector<ValueRow> results = std::move(results_or.value());
    for (const auto& col_value : expected_col_values) {
      std::vector<ValueRow> col_results;
      for (const auto& row : results) {
        if (row.values()[col_index].get<std::string>().value() == col_value) {
          col_results.push_back(row);
        }
      }
      std::vector<ValueRow> col_expected;
      for (const auto& row : expected) {
        if (row.values()[col_index].get<std::string>().value() == col_value) {
          col_expected.push_back(row);
        }
      }
      EXPECT_THAT(col_results, testing::ElementsAreArray(col_expected))
          << "Found mismatched results for column value = " << col_value;
    }
    std::vector<ValueRow> unexpected_results;
    for (const auto& row : results) {
      if (!expected_col_values.contains(
              row.values()[col_index].get<std::string>().value())) {
        unexpected_results.push_back(row);
      }
    }
    EXPECT_THAT(unexpected_results, testing::IsEmpty());
  }

  static void LogResults(const absl::StatusOr<std::vector<ValueRow>>& results) {
    if (!results.ok()) {
      return;
    }
    const std::vector<ValueRow>& rows = results.value();
    for (const ValueRow& row : rows) {
      std::string text = absl::StrCat(
          "    {",
          absl::StrJoin(
              row.values(), ", ",
              [](std::string* out, const Value& value) {
                if (value.get<std::string>().ok()) {
                  absl::StrAppend(out, "\"", value.get<std::string>().value(),
                                  "\"");
                } else if (value.get<std::vector<std::string>>().ok()) {
                  absl::StrAppend(
                      out, "[",
                      absl::StrJoin(
                          value.get<std::vector<std::string>>().value(), ", ",
                          [](std::string* out, const std::string& e) {
                            absl::StrAppend(out, "\"", e, "\"");
                          }),
                      "]");
                } else if (value.get<std::optional<std::string>>().ok()) {
                  absl::StrAppend(out, "Ns()");
                } else if (value.get<std::int64_t>().ok()) {
                  absl::StrAppend(out, value.get<std::int64_t>().value());
                } else if (value.get<std::optional<std::int64_t>>().ok()) {
                  absl::StrAppend(out, "Ni()");
                } else if (value.get<bool>().ok()) {
                  absl::StrAppend(out,
                                  value.get<bool>().value() ? "true" : "false");
                } else if (value.get<std::optional<Bytes>>().ok()) {
                  absl::StrAppend(out, "Nb()");
                } else if (value.get<Json>().ok()) {
                  absl::StrAppend(out, std::string(value.get<Json>().value()));
                } else {
                  absl::StrAppend(out, "?");
                }
              }),
          "},  // NOLINT");
      ABSL_LOG(INFO) << "row: " << text;
    }
  }

  inline std::string GetNameForDialect(absl::string_view name) {
    // The system tables and associated columns are all defined in lowercase for
    // the PG dialect. The constants defined for the InformationSchema are for
    // the GoogleSQL dialect which are all uppercase. So we lowercase them here
    // for PG.
    if (GetParam() == POSTGRESQL) {
      return absl::AsciiStrToLower(name);
    }
    return std::string(name);
  }

  std::string TableCatalogForDialect() {
    if (GetParam() == POSTGRESQL) {
      return database()->database_id();
    }
    return "";
  }

  std::string GetUnsupportedTablesAsString() {
    struct formatter {
      void operator()(std::string* out, std::string s) const {
        out->append(absl::StrCat("'", s, "'"));
      }
    };
    return absl::StrCat(
        "array[",
        absl::StrJoin(
            *(kUnsupportedTables.second).get<std::vector<std::string>>(), ", ",
            formatter()),
        "]");
  }

  // Aliases so test expectations read more clearly.
  cloud::spanner::Value Nb() { return Null<Bytes>(); }
  cloud::spanner::Value Ns() { return Null<std::string>(); }
  cloud::spanner::Value Ni() { return Null<std::int64_t>(); }
  cloud::spanner::Value Nvs() { return Null<std::vector<std::string>>(); }
};

INSTANTIATE_TEST_SUITE_P(
    PerDialectInformationSchemaTests, InformationSchemaTest,
    testing::Values(database_api::DatabaseDialect::GOOGLE_STANDARD_SQL,
                    POSTGRESQL),
    [](const testing::TestParamInfo<InformationSchemaTest::ParamType>& info) {
      return database_api::DatabaseDialect_Name(info.param);
    });

TEST_P(InformationSchemaTest, Schemata) {
  auto results = Query(R"(
      select
        s.catalog_name,
        s.schema_name
      from
        information_schema.schemata AS s
      where s.schema_name NOT LIKE 'named_schema%'
      order by
        s.catalog_name,
        s.schema_name
      limit 3
    )");
  LogResults(results);

  if (GetParam() == POSTGRESQL) {
    // Remove the catalog_name column from the expected results since we don't
    // currently set that to its correct value for PG.
    auto expected =
        std::vector<ValueRow>({{TableCatalogForDialect(), "information_schema"},
                               {TableCatalogForDialect(), "pg_catalog"},
                               {TableCatalogForDialect(), "public"}});
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    auto expected = std::vector<ValueRow>(
        {{"", ""}, {"", "INFORMATION_SCHEMA"}, {"", "SPANNER_SYS"}});
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  }
}

TEST_P(InformationSchemaTest, MetaTables) {
  // The documented set of tables that should be returned is at:
  // GoogleSQL: https://cloud.google.com/spanner/docs/information-schema
  // PostgreSQL: https://cloud.google.com/spanner/docs/information-schema-pg
  //
  // The tables filtered out by the WHERE clause are not currently available in
  // the emulator. This test should not need to filter on table_name.

  std::string table_schema = GetNameForDialect("INFORMATION_SCHEMA");
  // In PostgreSQL the table catalog is populated with the database id
  std::string filter;
  std::string collation;
  if (GetParam() == POSTGRESQL) {
    // The PG dialect doesn't support UNNEST or ANY on parameters so we have to
    // provide a static array of unsupported tables. The array is substituted in
    // below when running the query.
    filter = "NOT (t.table_name = ANY ($0))";
  } else {
    filter = "t.table_name not in unnest(@unsupported_tables)";
    // PG sorts strings differently to GSQL (underscores come before
    // alpha-numeric characters). In GSQL: "COLUMNS" "COLUMN_OPTIONS" In PG:
    // "COLUMN_OPTIONS"
    // "COLUMNS"
    // Since the Spanner PG dialect doesn't yet support specifying the
    // collation, we update the GSQL collation to return results in the same
    // order as PG.
    collation = "COLLATE \"en_US:cs\"";
  }

  std::string query = absl::Substitute(R"(
      select
        t.table_catalog,
        t.table_schema,
        t.table_type,
        t.table_name,
        t.parent_table_name,
        t.on_delete_action,
        t.spanner_state,
        t.row_deletion_policy_expression
      from
        information_schema.tables AS t
      where
        t.table_schema = '$0'
        and $1
      order by
        t.table_name
      $2
    )",
                                       table_schema, filter, collation);

  // clang-format off
  auto expected = std::vector<ValueRow>();
  if (GetParam() == POSTGRESQL) {
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("CHANGE_STREAM_COLUMNS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("CHANGE_STREAM_OPTIONS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("CHANGE_STREAM_TABLES"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("CHANGE_STREAMS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("CHECK_CONSTRAINTS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("COLUMN_COLUMN_USAGE"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("COLUMN_OPTIONS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("COLUMNS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("CONSTRAINT_COLUMN_USAGE"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("CONSTRAINT_TABLE_USAGE"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("DATABASE_OPTIONS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("INDEX_COLUMNS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("INDEXES"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("KEY_COLUMN_USAGE"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("LOCALITY_GROUP_OPTIONS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("PLACEMENT_OPTIONS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("PLACEMENTS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("REFERENTIAL_CONSTRAINTS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("SCHEMATA"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("SEQUENCES"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("SPANNER_STATISTICS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("TABLE_CONSTRAINTS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({TableCatalogForDialect(), table_schema, "VIEW", GetNameForDialect("TABLES"), Ns(), Ns(), Ns(), Ns()});  // NOLINT

    // Substituting in the static array of unsupported tables.
    absl::StatusOr<std::vector<ValueRow>> results =
        Query(absl::Substitute(query, GetUnsupportedTablesAsString()));
    LogResults(results);
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("CHANGE_STREAM_COLUMNS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("CHANGE_STREAM_OPTIONS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("CHANGE_STREAM_TABLES"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("CHANGE_STREAMS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("CHECK_CONSTRAINTS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("COLUMN_COLUMN_USAGE"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("COLUMN_OPTIONS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("COLUMNS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("CONSTRAINT_COLUMN_USAGE"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("CONSTRAINT_TABLE_USAGE"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("DATABASE_OPTIONS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("INDEX_COLUMNS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("INDEXES"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("KEY_COLUMN_USAGE"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("LOCALITY_GROUP_OPTIONS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("MODEL_COLUMN_OPTIONS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("MODEL_COLUMNS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("MODEL_OPTIONS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("MODELS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("PLACEMENTS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("PLACEMENT_OPTIONS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("PROPERTY_GRAPHS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("REFERENTIAL_CONSTRAINTS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("SCHEMATA"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("SEQUENCE_OPTIONS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("SEQUENCES"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("SPANNER_STATISTICS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("TABLE_CONSTRAINTS"), Ns(), Ns(), Ns(), Ns()});  // NOLINT
    expected.push_back({"", table_schema, "VIEW", GetNameForDialect("TABLES"), Ns(), Ns(), Ns(), Ns()});  // NOLINT

    absl::StatusOr<std::vector<ValueRow>> results =
        QueryWithParams(query, {kUnsupportedTables});
    LogResults(results);
    CheckResultsAgainstExpected(results, expected, 3);
  }
  // clang-format on
}

TEST_P(InformationSchemaTest, GSQLMetaColumns) {
  // Since the query and output for the PG dialect is significantly different,
  // we test this logic in a separate function just for the PG dialect.
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }

  // The tables and columns filtered out by the WHERE clause are not currently
  // available in the emulator. This test should not need to filter on
  // table_name.
  //
  // This test currently ignores the ORDINAL_POSITION column as the emulator
  // reports a different value because production has additional columns that
  // the emulator does not yet support.
  auto results = QueryWithParams(R"(
      select
        t.table_catalog,
        t.table_schema,
        t.table_name,
        t.column_name,
        t.column_default,
        t.data_type,
        t.is_nullable,
        t.spanner_type,
        t.is_generated,
        t.generation_expression,
        t.is_stored,
        t.spanner_state,
        t.is_hidden,
        t.on_update_expression
      from
        information_schema.columns as t
      where
        t.table_schema = 'INFORMATION_SCHEMA'
        and t.table_name not in unnest(@unsupported_tables)
        and not (t.table_name = 'COLUMNS' and t.column_name in unnest(@unsupported_columns))
        and not (t.table_name = 'INDEXES' and t.column_name in unnest(@unsupported_columns))
        and not (t.table_name = 'INDEX_COLUMNS' and t.column_name in unnest(@unsupported_columns))
        and not (t.table_name = 'COLUMN_OPTIONS' and t.column_name in unnest(@unsupported_columns))
        and not (t.table_name = 'LOCALITY_GROUP_OPTIONS' and t.column_name in unnest(@unsupported_columns))
        and not (t.table_name = 'TABLES' and t.column_name = 'INTERLEAVE_TYPE')
        and not (t.table_name = 'TABLES' and t.column_name = 'ROW_DELETION_POLICY_EXPRESSION')
        and not (t.table_name = 'TABLES' and t.column_name = 'TABLE_TYPE')
        and not (t.table_name = 'SCHEMATA' and t.column_name = 'EFFECTIVE_TIMESTAMP')
        and not (t.table_name = 'SCHEMATA' and t.column_name = 'SCHEMA_OWNER')
      order by
        t.table_name,
        t.column_name
    )",
                                 {kUnsupportedTables, kUnsupportedColumns});
  LogResults(results);
  // Note that the following list must be sorted in order by table and column
  // names.
  // clang-format off
  auto expected = std::vector<ValueRow>({
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "ALL", Ns(), Ns(), "NO", "BOOL", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "CHANGE_STREAM_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "CHANGE_STREAM_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "CHANGE_STREAM_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHANGE_STREAM_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHANGE_STREAM_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHANGE_STREAM_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "COLUMN_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "TABLE_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "TABLE_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "TABLE_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "CHANGE_STREAM_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "CHANGE_STREAM_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "CHANGE_STREAM_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "OPTION_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "OPTION_TYPE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "OPTION_VALUE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "ALL_COLUMNS", Ns(), Ns(), "NO", "BOOL", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHANGE_STREAM_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHANGE_STREAM_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHANGE_STREAM_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "TABLE_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "TABLE_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "TABLE_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CHECK_CLAUSE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CONSTRAINT_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CONSTRAINT_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CONSTRAINT_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "SPANNER_STATE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "COLUMN_DEFAULT", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "COLUMN_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "DATA_TYPE", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "GENERATION_EXPRESSION", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "IDENTITY_GENERATION", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "IDENTITY_KIND", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "IDENTITY_SKIP_RANGE_MAX", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "IDENTITY_SKIP_RANGE_MIN", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "IDENTITY_START_WITH_COUNTER", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "IS_GENERATED", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "IS_HIDDEN", Ns(), Ns(), "NO", "BOOL", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "IS_IDENTITY", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "IS_NULLABLE", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "IS_STORED", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "ON_UPDATE_EXPRESSION", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "ORDINAL_POSITION", Ns(), Ns(), "NO", "INT64", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "SPANNER_STATE", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "SPANNER_TYPE", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "TABLE_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "TABLE_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMNS", "TABLE_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "COLUMN_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "DEPENDENT_COLUMN", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "TABLE_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "TABLE_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "TABLE_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "COLUMN_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "OPTION_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "OPTION_TYPE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "OPTION_VALUE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "TABLE_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "TABLE_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "TABLE_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "COLUMN_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CONSTRAINT_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CONSTRAINT_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CONSTRAINT_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "TABLE_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "TABLE_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "TABLE_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "CONSTRAINT_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "CONSTRAINT_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "CONSTRAINT_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "TABLE_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "TABLE_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "TABLE_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "CATALOG_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "OPTION_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "OPTION_TYPE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "OPTION_VALUE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "SCHEMA_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEXES", "FILTER", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEXES", "INDEX_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEXES", "INDEX_STATE", Ns(), Ns(), "NO", "STRING(100)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEXES", "INDEX_TYPE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEXES", "IS_NULL_FILTERED", Ns(), Ns(), "NO", "BOOL", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEXES", "IS_UNIQUE", Ns(), Ns(), "NO", "BOOL", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEXES", "PARENT_TABLE_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEXES", "SEARCH_ORDER_BY", Ns(), Ns(), "YES", "ARRAY<STRING(MAX)>", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEXES", "SEARCH_PARTITION_BY", Ns(), Ns(), "YES", "ARRAY<STRING(MAX)>", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEXES", "SPANNER_IS_MANAGED", Ns(), Ns(), "NO", "BOOL", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEXES", "TABLE_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEXES", "TABLE_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEXES", "TABLE_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "COLUMN_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "COLUMN_ORDERING", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "INDEX_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "INDEX_TYPE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "IS_NULLABLE", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "ORDINAL_POSITION", Ns(), Ns(), "YES", "INT64", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "SPANNER_TYPE", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "TABLE_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "TABLE_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "TABLE_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "COLUMN_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CONSTRAINT_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CONSTRAINT_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CONSTRAINT_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "ORDINAL_POSITION", Ns(), Ns(), "NO", "INT64", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "POSITION_IN_UNIQUE_CONSTRAINT", Ns(), Ns(), "YES", "INT64", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "TABLE_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "TABLE_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "TABLE_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "LOCALITY_GROUP_OPTIONS", "LOCALITY_GROUP_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "LOCALITY_GROUP_OPTIONS", "OPTION_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "LOCALITY_GROUP_OPTIONS", "OPTION_VALUE", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODELS", "IS_REMOTE", Ns(), Ns(), "NO", "BOOL", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODELS", "MODEL_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODELS", "MODEL_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODELS", "MODEL_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "COLUMN_KIND", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "COLUMN_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "DATA_TYPE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "IS_EXPLICIT", Ns(), Ns(), "NO", "BOOL", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "MODEL_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "MODEL_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "MODEL_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "ORDINAL_POSITION", Ns(), Ns(), "NO", "INT64", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "COLUMN_KIND", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "COLUMN_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "MODEL_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "MODEL_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "MODEL_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "OPTION_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "OPTION_TYPE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "OPTION_VALUE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "MODEL_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "MODEL_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "MODEL_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "OPTION_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "OPTION_TYPE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "OPTION_VALUE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "PLACEMENTS", "IS_DEFAULT", Ns(), Ns(), "NO", "BOOL", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "PLACEMENTS", "PLACEMENT_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "OPTION_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "OPTION_TYPE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "OPTION_VALUE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "PLACEMENT_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "PROPERTY_GRAPH_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "PROPERTY_GRAPH_METADATA_JSON", Ns(), Ns(), "YES", "JSON", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "PROPERTY_GRAPH_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "PROPERTY_GRAPH_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CONSTRAINT_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CONSTRAINT_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CONSTRAINT_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "DELETE_RULE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "MATCH_OPTION", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "SPANNER_STATE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "UNIQUE_CONSTRAINT_CATALOG", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "UNIQUE_CONSTRAINT_NAME", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "UNIQUE_CONSTRAINT_SCHEMA", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "UPDATE_RULE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "SCHEMATA", "CATALOG_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "SCHEMATA", "PROTO_BUNDLE", Ns(), Ns(), "YES", "PROTO<proto2.FileDescriptorSet>", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "SCHEMATA", "SCHEMA_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "SEQUENCES", "CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "SEQUENCES", "DATA_TYPE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "SEQUENCES", "NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "SEQUENCES", "SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "OPTION_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "OPTION_TYPE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "OPTION_VALUE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "ALLOW_GC", Ns(), Ns(), "NO", "BOOL", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "CATALOG_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "PACKAGE_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "SCHEMA_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "TABLES", "ON_DELETE_ACTION", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "TABLES", "PARENT_TABLE_NAME", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "TABLES", "SPANNER_STATE", Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "TABLES", "TABLE_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "TABLES", "TABLE_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "TABLES", "TABLE_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CONSTRAINT_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CONSTRAINT_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CONSTRAINT_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CONSTRAINT_TYPE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "ENFORCED", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "INITIALLY_DEFERRED", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "IS_DEFERRABLE", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "TABLE_CATALOG", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "TABLE_NAME", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
    {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "TABLE_SCHEMA", Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), Ns(), false, Ns()},  // NOLINT
  });
  // clang-format on
  // The following rows are filtered out in prod because the column
  // PROTO_BUNDLE does not exist in SCHEMATA in prod yet. Running it against
  // prod in this CL will fail the test.
  if (in_prod_env()) {
    std::vector<ValueRow> filtered_expected;
    for (const auto& row : expected) {
      if (row.values()[2].get<std::string>().value() == "SCHEMATA" &&
          row.values()[3].get<std::string>().value() == "PROTO_BUNDLE") {
        continue;
      }
      filtered_expected.push_back(row);
    }
    expected = std::move(filtered_expected);
  }

  CheckResultsAgainstExpected(results, expected);
}

TEST_P(InformationSchemaTest, PGMetaColumns) {
  // Since the query and output for the PG dialect is significantly different,
  // we test this logic in a separate function for the GSQL dialect.
  if (GetParam() == database_api::DatabaseDialect::GOOGLE_STANDARD_SQL) {
    GTEST_SKIP();
  }

  // This test currently ignores the ORDINAL_POSITION column as the emulator
  // reports a different value because production has additional columns that
  // the emulator does not yet support.
  //
  auto results = Query(R"(
      select
        t.table_schema,
        t.table_name,
        t.column_name,
        t.column_default,
        t.data_type,
        t.is_nullable,
        t.spanner_type,
        t.is_generated,
        t.is_hidden,
        t.generation_expression,
        t.is_stored,
        t.spanner_state,
        t.character_maximum_length,
        t.numeric_precision,
        t.numeric_precision_radix,
        t.numeric_scale,
        t.on_update_expression
      from
        information_schema.columns as t
      where
        t.table_schema = 'information_schema'
        and t.table_name = any (array['columns', 'tables'])
        and t.column_name = any (array['table_catalog', 'ordinal_position', 'on_update_expression'])
      order by
        t.table_name,
        t.column_name
    )");
  LogResults(results);
  // We keep this test simple and don't test for all possible tables and columns
  // that could be in this table. The PG version of the information schema
  // doesn't have a lot of variety in terms of types. So we test for the two
  // types that we know exist in the schema. The remaining column values will be
  // the same for all columns.
  // clang-format off
  auto expected = std::vector<ValueRow>({
    {"information_schema", "columns", "on_update_expression", Ns(), "character varying", "YES", "character varying", "NEVER", "NO", Ns(), Ns(), Ns(), Ni(), Ni(), Ni(), Ni(), Ns()},  // NOLINT
    {"information_schema", "columns", "ordinal_position", Ns(), "bigint", "YES", "bigint", "NEVER", "NO", Ns(),Ns(), Ns(), Ni(), 64, 2, 0, Ns()},  // NOLINT
    {"information_schema", "columns", "table_catalog", Ns(), "character varying", "YES", "character varying", "NEVER", "NO", Ns(), Ns(), Ns(), Ni(), Ni(), Ni(), Ni(), Ns()},  // NOLINT
    {"information_schema", "tables", "table_catalog", Ns(), "character varying", "YES", "character varying", "NEVER", "NO", Ns(), Ns(), Ns(), Ni(), Ni(), Ni(), Ni(), Ns()},  // NOLINT
  });
  // clang-format on
  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

TEST_P(InformationSchemaTest, MetaIndexes) {
  std::string table_schema = GetNameForDialect("INFORMATION_SCHEMA");
  std::string filter;
  if (GetParam() == POSTGRESQL) {
    // The PG dialect doesn't support UNNEST or ANY on parameters so we have to
    // provide a static array of unsupported tables. The array is substituted in
    // below when running the query.
    filter = "NOT (t.table_name = ANY ($0))";
  } else {
    filter = "t.table_name not in unnest(@unsupported_tables)";
  }

  std::string query = absl::Substitute(R"(
      select
        t.table_catalog,
        t.table_schema,
        t.table_name,
        t.index_name,
        t.index_type,
        t.parent_table_name,
        t.is_unique,
        t.is_null_filtered,
        t.index_state
      from
        information_schema.indexes as t
      where
        t.table_schema = '$0'
        and $1
      order by
        t.table_name,
        t.index_name
    )",
                                       table_schema, filter);

  absl::StatusOr<std::vector<ValueRow>> results;
  if (GetParam() == POSTGRESQL) {
    // PG dialect doesn't store information schema indexes in this table.
    auto expected = std::vector<ValueRow>({});
    // Substituting in the static array of unsupported tables.
    results = Query(absl::Substitute(query, GetUnsupportedTablesAsString()));
    LogResults(results);
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    // clang-format off
    auto expected = std::vector<ValueRow>({
        {"", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "INDEXES", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "LOCALITY_GROUP_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "MODELS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "PLACEMENTS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "SCHEMATA", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "SEQUENCES", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "TABLES", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
        {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns()},  // NOLINT
    });
    // clang-format on
    results = QueryWithParams(query, {kUnsupportedTables});
    CheckResultsAgainstExpected(results, expected);
  }
}

TEST_P(InformationSchemaTest, MetaIndexColumns) {
  std::string table_schema = GetNameForDialect("INFORMATION_SCHEMA");
  std::string filter;
  if (GetParam() == POSTGRESQL) {
    // The PG dialect doesn't support UNNEST or ANY on parameters so we have to
    // provide a static array of unsupported tables. The array is substituted in
    // below when running the query.
    filter = "NOT (t.table_name = ANY ($0))";
  } else {
    filter = "t.table_name not in unnest(@unsupported_tables)";
  }

  std::string query = absl::Substitute(R"(
      select
        t.table_schema,
        t.table_name,
        t.index_name,
        t.index_type,
        t.column_name,
        t.ordinal_position,
        t.column_ordering,
        t.is_nullable,
        t.spanner_type
      from
        information_schema.index_columns as t
      where
        t.table_schema = '$0'
        and $1
      order by
        t.table_name,
        t.index_name,
        t.ordinal_position
    )",
                                       table_schema, filter);

  absl::StatusOr<std::vector<ValueRow>> results;
  if (GetParam() == POSTGRESQL) {
    // PG dialect doesn't store information schema columns in this table.
    auto expected = std::vector<ValueRow>({});
    // Substituting in the static array of unsupported tables.
    results = Query(absl::Substitute(query, GetUnsupportedTablesAsString()));
    LogResults(results);
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    // clang-format off
    auto expected = std::vector<ValueRow>({
      {"INFORMATION_SCHEMA", "CHANGE_STREAMS", "PRIMARY_KEY", "PRIMARY_KEY", "CHANGE_STREAM_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAMS", "PRIMARY_KEY", "PRIMARY_KEY", "CHANGE_STREAM_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAMS", "PRIMARY_KEY", "PRIMARY_KEY", "CHANGE_STREAM_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "CHANGE_STREAM_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "CHANGE_STREAM_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "CHANGE_STREAM_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_CATALOG", 4, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_SCHEMA", 5, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_NAME", 6, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "COLUMN_NAME", 7, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "CHANGE_STREAM_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "CHANGE_STREAM_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "CHANGE_STREAM_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "OPTION_NAME", 4, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "PRIMARY_KEY", "PRIMARY_KEY", "CHANGE_STREAM_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "PRIMARY_KEY", "PRIMARY_KEY", "CHANGE_STREAM_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "PRIMARY_KEY", "PRIMARY_KEY", "CHANGE_STREAM_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_CATALOG", 4, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_SCHEMA", 5, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_NAME", 6, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "PRIMARY_KEY", "PRIMARY_KEY", "CONSTRAINT_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "PRIMARY_KEY", "PRIMARY_KEY", "CONSTRAINT_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "PRIMARY_KEY", "PRIMARY_KEY", "CONSTRAINT_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "COLUMN_NAME", 4, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "COLUMN_NAME", 4, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "DEPENDENT_COLUMN", 5, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "COLUMN_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "COLUMN_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "COLUMN_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "COLUMN_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "COLUMN_NAME", 4, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "COLUMN_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "OPTION_NAME", 5, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "CONSTRAINT_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "CONSTRAINT_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "CONSTRAINT_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "COLUMN_NAME", 4, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "CONSTRAINT_CATALOG", 4, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "CONSTRAINT_SCHEMA", 5, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "CONSTRAINT_NAME", 6, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "DATABASE_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "CATALOG_NAME", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "DATABASE_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "SCHEMA_NAME", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "DATABASE_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "OPTION_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "INDEXES", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "INDEXES", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "INDEXES", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "INDEXES", "PRIMARY_KEY", "PRIMARY_KEY", "INDEX_NAME", 4, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "INDEXES", "PRIMARY_KEY", "PRIMARY_KEY", "INDEX_TYPE", 5, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "INDEX_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "INDEX_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "INDEX_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "INDEX_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "INDEX_NAME", 4, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "INDEX_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "INDEX_TYPE", 5, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "INDEX_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "COLUMN_NAME", 6, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "CONSTRAINT_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "CONSTRAINT_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "CONSTRAINT_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "PRIMARY_KEY", "PRIMARY_KEY", "COLUMN_NAME", 4, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "LOCALITY_GROUP_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "LOCALITY_GROUP_NAME", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "LOCALITY_GROUP_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "OPTION_NAME", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "MODELS", "PRIMARY_KEY", "PRIMARY_KEY", "MODEL_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "MODELS", "PRIMARY_KEY", "PRIMARY_KEY", "MODEL_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "MODELS", "PRIMARY_KEY", "PRIMARY_KEY", "MODEL_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "MODEL_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "MODEL_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "MODEL_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "MODEL_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "MODEL_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "MODEL_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "MODEL_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "COLUMN_KIND", 4, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "MODEL_COLUMNS", "PRIMARY_KEY", "PRIMARY_KEY", "COLUMN_NAME", 5, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "MODEL_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "MODEL_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "MODEL_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "COLUMN_KIND", 4, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "COLUMN_NAME", 5, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "OPTION_NAME", 6, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "MODEL_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "MODEL_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "MODEL_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "MODEL_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "MODEL_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "MODEL_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "MODEL_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "OPTION_NAME", 4, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "PLACEMENTS", "PRIMARY_KEY", "PRIMARY_KEY", "PLACEMENT_NAME", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "PLACEMENT_NAME", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "PRIMARY_KEY", "PRIMARY_KEY", "PROPERTY_GRAPH_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "PRIMARY_KEY", "PRIMARY_KEY", "PROPERTY_GRAPH_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "PRIMARY_KEY", "PRIMARY_KEY", "PROPERTY_GRAPH_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "PRIMARY_KEY", "PRIMARY_KEY", "CONSTRAINT_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "PRIMARY_KEY", "PRIMARY_KEY", "CONSTRAINT_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "PRIMARY_KEY", "PRIMARY_KEY", "CONSTRAINT_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "SCHEMATA", "PRIMARY_KEY", "PRIMARY_KEY", "CATALOG_NAME", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "SCHEMATA", "PRIMARY_KEY", "PRIMARY_KEY", "SCHEMA_NAME", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "SEQUENCES", "PRIMARY_KEY", "PRIMARY_KEY", "CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "SEQUENCES", "PRIMARY_KEY", "PRIMARY_KEY", "SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "SEQUENCES", "PRIMARY_KEY", "PRIMARY_KEY", "NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "PRIMARY_KEY", "PRIMARY_KEY", "OPTION_NAME", 4, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "SPANNER_STATISTICS", "PRIMARY_KEY", "PRIMARY_KEY", "CATALOG_NAME", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "SPANNER_STATISTICS", "PRIMARY_KEY", "PRIMARY_KEY", "SCHEMA_NAME", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "SPANNER_STATISTICS", "PRIMARY_KEY", "PRIMARY_KEY", "PACKAGE_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "TABLES", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "TABLES", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "TABLES", "PRIMARY_KEY", "PRIMARY_KEY", "TABLE_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "PRIMARY_KEY", "PRIMARY_KEY", "CONSTRAINT_CATALOG", 1, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "PRIMARY_KEY", "PRIMARY_KEY", "CONSTRAINT_SCHEMA", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
      {"INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "PRIMARY_KEY", "PRIMARY_KEY", "CONSTRAINT_NAME", 3, "ASC", "NO", "STRING(MAX)"},  // NOLINT
    });
    // clang-format on
    results = QueryWithParams(query, {kUnsupportedTables});
    LogResults(results);
    CheckResultsAgainstExpected(results, expected, 1);
  }
}

TEST_P(InformationSchemaTest, MetaTableConstraints) {
  std::string filter;
  if (GetParam() == POSTGRESQL) {
    filter = "t.constraint_schema = 'information_schema'";
  } else {
    filter = R"(
        t.constraint_catalog = ''
        and t.constraint_schema = 'INFORMATION_SCHEMA'
        and t.table_name not in unnest(@unsupported_tables)
        and t.constraint_name not in unnest(@unsupported_constraints))";
  }

  std::string query = absl::Substitute(R"(
      select
        t.constraint_catalog,
        t.constraint_schema,
        t.constraint_name,
        t.table_catalog,
        t.table_schema,
        t.table_name,
        t.constraint_type,
        t.is_deferrable,
        t.initially_deferred,
        t.enforced
      from
        information_schema.table_constraints as t
      where
        $0
      order by
        t.constraint_name
  )",
                                       filter);
  if (GetParam() == POSTGRESQL) {
    auto results = Query(query);
    LogResults(results);
    // Production doesn't add check constraints for the information schema
    // so we expect no results to be returned.
    auto expected = std::vector<ValueRow>({});
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    auto results =
        QueryWithParams(query, {kUnsupportedTables, kUnsupportedConstraints});
    LogResults(results);
    // clang-format off
    auto expected = std::vector<ValueRow>({
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAMS_ALL", "", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAMS_CHANGE_STREAM_CATALOG", "", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAMS_CHANGE_STREAM_NAME", "", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAMS_CHANGE_STREAM_SCHEMA", "", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_CHANGE_STREAM_CATALOG", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_CHANGE_STREAM_NAME", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_CHANGE_STREAM_SCHEMA", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_COLUMN_NAME", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_TABLE_CATALOG", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_TABLE_NAME", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_OPTIONS_CHANGE_STREAM_CATALOG", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_OPTIONS_CHANGE_STREAM_NAME", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_OPTIONS_CHANGE_STREAM_SCHEMA", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_OPTIONS_OPTION_NAME", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_OPTIONS_OPTION_TYPE", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_OPTIONS_OPTION_VALUE", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_ALL_COLUMNS", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_CHANGE_STREAM_CATALOG", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_CHANGE_STREAM_NAME", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_CHANGE_STREAM_SCHEMA", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_TABLE_CATALOG", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_TABLE_NAME", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_CHECK_CLAUSE", "", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_CONSTRAINT_CATALOG", "", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_CONSTRAINT_NAME", "", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_CONSTRAINT_SCHEMA", "", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_SPANNER_STATE", "", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_COLUMN_NAME", "", "INFORMATION_SCHEMA", "COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_IS_GENERATED", "", "INFORMATION_SCHEMA", "COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_ORDINAL_POSITION", "", "INFORMATION_SCHEMA", "COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_TABLE_CATALOG", "", "INFORMATION_SCHEMA", "COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_TABLE_NAME", "", "INFORMATION_SCHEMA", "COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_COLUMN_NAME", "", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_DEPENDENT_COLUMN", "", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_TABLE_CATALOG", "", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_TABLE_NAME", "", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_COLUMN_NAME", "", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_OPTION_NAME", "", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_OPTION_TYPE", "", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_OPTION_VALUE", "", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_TABLE_CATALOG", "", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_TABLE_NAME", "", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_COLUMN_NAME", "", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_CONSTRAINT_CATALOG", "", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_CONSTRAINT_NAME", "", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_CONSTRAINT_SCHEMA", "", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_TABLE_CATALOG", "", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_TABLE_NAME", "", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_CONSTRAINT_CATALOG", "", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_CONSTRAINT_NAME", "", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_CONSTRAINT_SCHEMA", "", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_TABLE_CATALOG", "", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_TABLE_NAME", "", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_DATABASE_OPTIONS_CATALOG_NAME", "", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_DATABASE_OPTIONS_OPTION_NAME", "", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_DATABASE_OPTIONS_OPTION_TYPE", "", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_DATABASE_OPTIONS_OPTION_VALUE", "", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_DATABASE_OPTIONS_SCHEMA_NAME", "", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_INDEX_NAME", "", "INFORMATION_SCHEMA", "INDEXES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_INDEX_STATE", "", "INFORMATION_SCHEMA", "INDEXES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_INDEX_TYPE", "", "INFORMATION_SCHEMA", "INDEXES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_IS_NULL_FILTERED", "", "INFORMATION_SCHEMA", "INDEXES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_IS_UNIQUE", "", "INFORMATION_SCHEMA", "INDEXES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_PARENT_TABLE_NAME", "", "INFORMATION_SCHEMA", "INDEXES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_SPANNER_IS_MANAGED", "", "INFORMATION_SCHEMA", "INDEXES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_TABLE_CATALOG", "", "INFORMATION_SCHEMA", "INDEXES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_TABLE_NAME", "", "INFORMATION_SCHEMA", "INDEXES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "INDEXES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_COLUMN_NAME", "", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_INDEX_NAME", "", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_INDEX_TYPE", "", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_TABLE_CATALOG", "", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_TABLE_NAME", "", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_COLUMN_NAME", "", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_CONSTRAINT_CATALOG", "", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_CONSTRAINT_NAME", "", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_CONSTRAINT_SCHEMA", "", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_ORDINAL_POSITION", "", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_TABLE_CATALOG", "", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_TABLE_NAME", "", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_LOCALITY_GROUP_OPTIONS_LOCALITY_GROUP_NAME", "", "INFORMATION_SCHEMA", "LOCALITY_GROUP_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_LOCALITY_GROUP_OPTIONS_OPTION_NAME", "", "INFORMATION_SCHEMA", "LOCALITY_GROUP_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODELS_IS_REMOTE", "", "INFORMATION_SCHEMA", "MODELS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODELS_MODEL_CATALOG", "", "INFORMATION_SCHEMA", "MODELS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODELS_MODEL_NAME", "", "INFORMATION_SCHEMA", "MODELS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODELS_MODEL_SCHEMA", "", "INFORMATION_SCHEMA", "MODELS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_COLUMN_KIND", "", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_COLUMN_NAME", "", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_DATA_TYPE", "", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_IS_EXPLICIT", "", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_MODEL_CATALOG", "", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_MODEL_NAME", "", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_MODEL_SCHEMA", "", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_ORDINAL_POSITION", "", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_COLUMN_KIND", "", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_COLUMN_NAME", "", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_MODEL_CATALOG", "", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_MODEL_NAME", "", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_MODEL_SCHEMA", "", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_OPTION_NAME", "", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_OPTION_TYPE", "", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_OPTION_VALUE", "", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_OPTIONS_MODEL_CATALOG", "", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_OPTIONS_MODEL_NAME", "", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_OPTIONS_MODEL_SCHEMA", "", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_OPTIONS_OPTION_NAME", "", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_OPTIONS_OPTION_TYPE", "", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_OPTIONS_OPTION_VALUE", "", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENTS_IS_DEFAULT", "", "INFORMATION_SCHEMA", "PLACEMENTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENTS_PLACEMENT_NAME", "", "INFORMATION_SCHEMA", "PLACEMENTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENT_OPTIONS_OPTION_NAME", "", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENT_OPTIONS_OPTION_TYPE", "", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENT_OPTIONS_OPTION_VALUE", "", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENT_OPTIONS_PLACEMENT_NAME", "", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PROPERTY_GRAPHS_PROPERTY_GRAPH_CATALOG", "", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PROPERTY_GRAPHS_PROPERTY_GRAPH_NAME", "", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PROPERTY_GRAPHS_PROPERTY_GRAPH_SCHEMA", "", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_CONSTRAINT_CATALOG", "", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_CONSTRAINT_NAME", "", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_CONSTRAINT_SCHEMA", "", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_DELETE_RULE", "", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_MATCH_OPTION", "", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_SPANNER_STATE", "", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_UPDATE_RULE", "", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SCHEMATA_CATALOG_NAME", "", "INFORMATION_SCHEMA", "SCHEMATA", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SCHEMATA_SCHEMA_NAME", "", "INFORMATION_SCHEMA", "SCHEMATA", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCES_CATALOG", "", "INFORMATION_SCHEMA", "SEQUENCES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCES_DATA_TYPE", "", "INFORMATION_SCHEMA", "SEQUENCES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCES_NAME", "", "INFORMATION_SCHEMA", "SEQUENCES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCES_SCHEMA", "", "INFORMATION_SCHEMA", "SEQUENCES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_CATALOG", "", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_NAME", "", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_OPTION_NAME", "", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_OPTION_TYPE", "", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_OPTION_VALUE", "", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_SCHEMA", "", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SPANNER_STATISTICS_ALLOW_GC", "", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SPANNER_STATISTICS_CATALOG_NAME", "", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SPANNER_STATISTICS_PACKAGE_NAME", "", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SPANNER_STATISTICS_SCHEMA_NAME", "", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLES_TABLE_CATALOG", "", "INFORMATION_SCHEMA", "TABLES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLES_TABLE_NAME", "", "INFORMATION_SCHEMA", "TABLES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLES_TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "TABLES", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_CONSTRAINT_CATALOG", "", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_CONSTRAINT_NAME", "", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_CONSTRAINT_SCHEMA", "", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_CONSTRAINT_TYPE", "", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_ENFORCED", "", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_INITIALLY_DEFERRED", "", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_IS_DEFERRABLE", "", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_TABLE_CATALOG", "", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_TABLE_NAME", "", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAMS", "", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_COLUMNS", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_OPTIONS", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_TABLES", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHECK_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_COLUMNS", "", "INFORMATION_SCHEMA", "COLUMNS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_COLUMN_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CONSTRAINT_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CONSTRAINT_TABLE_USAGE", "", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_DATABASE_OPTIONS", "", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_INDEXES", "", "INFORMATION_SCHEMA", "INDEXES", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_INDEX_COLUMNS", "", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_KEY_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_LOCALITY_GROUP_OPTIONS", "", "INFORMATION_SCHEMA", "LOCALITY_GROUP_OPTIONS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODELS", "", "INFORMATION_SCHEMA", "MODELS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODEL_COLUMNS", "", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODEL_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODEL_OPTIONS", "", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_PLACEMENTS", "", "INFORMATION_SCHEMA", "PLACEMENTS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_PLACEMENT_OPTIONS", "", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_PROPERTY_GRAPHS", "", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_REFERENTIAL_CONSTRAINTS", "", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_SCHEMATA", "", "INFORMATION_SCHEMA", "SCHEMATA", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_SEQUENCES", "", "INFORMATION_SCHEMA", "SEQUENCES", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_SEQUENCE_OPTIONS", "", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_SPANNER_STATISTICS", "", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_TABLES", "", "INFORMATION_SCHEMA", "TABLES", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_TABLE_CONSTRAINTS", "", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
    });

    // clang-format on
    CheckResultsAgainstExpected(results, expected);
  }
}

TEST_P(InformationSchemaTest, MetaCheckConstraints) {
  std::string filter;
  if (GetParam() == POSTGRESQL) {
    filter = "t.constraint_schema = 'information_schema'";
  } else {
    filter =
        "t.constraint_schema = 'INFORMATION_SCHEMA' "
        "and t.constraint_catalog = '' "
        "and t.constraint_name not in unnest(@unsupported_constraints) "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_CHANGE_STREAM%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_DATABASE_OPTIONS%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_VIEWS_TABLE%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_COLUMN_PRIVILEGES%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_TABLE_PRIVILEGES%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_ROLES%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_ROLE_GRANTEES%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_ROLE_TABLE_GRANTS%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_ROLE_COLUMN_GRANTS%' "
        "and t.constraint_name NOT LIKE "
        "'CK_IS_NOT_NULL_ROLE_CHANGE_STREAM_GRANTS%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_ROLE_MODEL_GRANTS%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_ROLE_ROUTINE_GRANTS%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_MODELS%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_MODEL_OPTIONS%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_MODEL_COLUMNS%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_MODEL_PRIVILEGES%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_PARAMETERS%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_ROUTINES%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_ROUTINE_OPTIONS%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_ROUTINE_PRIVILEGES%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_TABLE_SYNONYMS%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_INDEX_OPTIONS%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_AAC_APPROVAL_CONFIGS%' "
        "and t.constraint_name NOT LIKE 'CK_IS_NOT_NULL_COLUMN_PARAMETERS%'";
  }

  std::string query = absl::Substitute(R"(
      select
        t.constraint_catalog,
        t.constraint_schema,
        t.constraint_name,
        t.check_clause,
        t.spanner_state
      from
        information_schema.check_constraints as t
      where
        $0
      order by
        t.constraint_name
  )",
                                       filter);

  if (GetParam() == POSTGRESQL) {
    auto results = Query(query);
    LogResults(results);
    // Production doesn't add check constraints for the information schema
    // so we expect no results to be returned.
    auto expected = std::vector<ValueRow>({});
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    auto results = QueryWithParams(query, {kUnsupportedConstraints});
    LogResults(results);
    // clang-format off
    auto expected = std::vector<ValueRow>({
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_CHECK_CLAUSE", "CHECK_CLAUSE IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_CONSTRAINT_CATALOG", "CONSTRAINT_CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_CONSTRAINT_NAME", "CONSTRAINT_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_CONSTRAINT_SCHEMA", "CONSTRAINT_SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_SPANNER_STATE", "SPANNER_STATE IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_COLUMN_NAME", "COLUMN_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_IS_GENERATED", "IS_GENERATED IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_ORDINAL_POSITION", "ORDINAL_POSITION IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_TABLE_CATALOG", "TABLE_CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_TABLE_NAME", "TABLE_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_TABLE_SCHEMA", "TABLE_SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_COLUMN_NAME", "COLUMN_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_DEPENDENT_COLUMN", "DEPENDENT_COLUMN IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_TABLE_CATALOG", "TABLE_CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_TABLE_NAME", "TABLE_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_TABLE_SCHEMA", "TABLE_SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_COLUMN_NAME", "COLUMN_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_OPTION_NAME", "OPTION_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_OPTION_TYPE", "OPTION_TYPE IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_OPTION_VALUE", "OPTION_VALUE IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_TABLE_CATALOG", "TABLE_CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_TABLE_NAME", "TABLE_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_TABLE_SCHEMA", "TABLE_SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_COLUMN_NAME", "COLUMN_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_CONSTRAINT_CATALOG", "CONSTRAINT_CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_CONSTRAINT_NAME", "CONSTRAINT_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_CONSTRAINT_SCHEMA", "CONSTRAINT_SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_TABLE_CATALOG", "TABLE_CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_TABLE_NAME", "TABLE_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_TABLE_SCHEMA", "TABLE_SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_CONSTRAINT_CATALOG", "CONSTRAINT_CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_CONSTRAINT_NAME", "CONSTRAINT_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_CONSTRAINT_SCHEMA", "CONSTRAINT_SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_TABLE_CATALOG", "TABLE_CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_TABLE_NAME", "TABLE_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_TABLE_SCHEMA", "TABLE_SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_INDEX_NAME", "INDEX_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_INDEX_STATE", "INDEX_STATE IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_INDEX_TYPE", "INDEX_TYPE IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_IS_NULL_FILTERED", "IS_NULL_FILTERED IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_IS_UNIQUE", "IS_UNIQUE IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_PARENT_TABLE_NAME", "PARENT_TABLE_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_SPANNER_IS_MANAGED", "SPANNER_IS_MANAGED IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_TABLE_CATALOG", "TABLE_CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_TABLE_NAME", "TABLE_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_TABLE_SCHEMA", "TABLE_SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_COLUMN_NAME", "COLUMN_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_INDEX_NAME", "INDEX_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_INDEX_TYPE", "INDEX_TYPE IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_TABLE_CATALOG", "TABLE_CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_TABLE_NAME", "TABLE_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_TABLE_SCHEMA", "TABLE_SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_COLUMN_NAME", "COLUMN_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_CONSTRAINT_CATALOG", "CONSTRAINT_CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_CONSTRAINT_NAME", "CONSTRAINT_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_CONSTRAINT_SCHEMA", "CONSTRAINT_SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_ORDINAL_POSITION", "ORDINAL_POSITION IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_TABLE_CATALOG", "TABLE_CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_TABLE_NAME", "TABLE_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_TABLE_SCHEMA", "TABLE_SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_LOCALITY_GROUP_OPTIONS_LOCALITY_GROUP_NAME", "LOCALITY_GROUP_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_LOCALITY_GROUP_OPTIONS_OPTION_NAME", "OPTION_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENTS_IS_DEFAULT", "IS_DEFAULT IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENTS_PLACEMENT_NAME", "PLACEMENT_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENT_OPTIONS_OPTION_NAME", "OPTION_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENT_OPTIONS_OPTION_TYPE", "OPTION_TYPE IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENT_OPTIONS_OPTION_VALUE", "OPTION_VALUE IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENT_OPTIONS_PLACEMENT_NAME", "PLACEMENT_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PROPERTY_GRAPHS_PROPERTY_GRAPH_CATALOG", "PROPERTY_GRAPH_CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PROPERTY_GRAPHS_PROPERTY_GRAPH_NAME", "PROPERTY_GRAPH_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PROPERTY_GRAPHS_PROPERTY_GRAPH_SCHEMA", "PROPERTY_GRAPH_SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_CONSTRAINT_CATALOG", "CONSTRAINT_CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_CONSTRAINT_NAME", "CONSTRAINT_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_CONSTRAINT_SCHEMA", "CONSTRAINT_SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_DELETE_RULE", "DELETE_RULE IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_MATCH_OPTION", "MATCH_OPTION IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_SPANNER_STATE", "SPANNER_STATE IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_UPDATE_RULE", "UPDATE_RULE IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SCHEMATA_CATALOG_NAME", "CATALOG_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SCHEMATA_SCHEMA_NAME", "SCHEMA_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCES_CATALOG", "CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCES_DATA_TYPE", "DATA_TYPE IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCES_NAME", "NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCES_SCHEMA", "SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_CATALOG", "CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_NAME", "NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_OPTION_NAME", "OPTION_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_OPTION_TYPE", "OPTION_TYPE IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_OPTION_VALUE", "OPTION_VALUE IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_SCHEMA", "SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SPANNER_STATISTICS_ALLOW_GC", "ALLOW_GC IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SPANNER_STATISTICS_CATALOG_NAME", "CATALOG_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SPANNER_STATISTICS_PACKAGE_NAME", "PACKAGE_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SPANNER_STATISTICS_SCHEMA_NAME", "SCHEMA_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLES_TABLE_CATALOG", "TABLE_CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLES_TABLE_NAME", "TABLE_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLES_TABLE_SCHEMA", "TABLE_SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_CONSTRAINT_CATALOG", "CONSTRAINT_CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_CONSTRAINT_NAME", "CONSTRAINT_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_CONSTRAINT_SCHEMA", "CONSTRAINT_SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_CONSTRAINT_TYPE", "CONSTRAINT_TYPE IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_ENFORCED", "ENFORCED IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_INITIALLY_DEFERRED", "INITIALLY_DEFERRED IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_IS_DEFERRABLE", "IS_DEFERRABLE IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_TABLE_CATALOG", "TABLE_CATALOG IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_TABLE_NAME", "TABLE_NAME IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_TABLE_SCHEMA", "TABLE_SCHEMA IS NOT NULL", "COMMITTED"},  // NOLINT
    });
    // clang-format on
    CheckResultsAgainstExpected(results, expected);
  }
}

TEST_P(InformationSchemaTest, MetaConstraintTableUsage) {
  std::string filter;
  if (GetParam() == POSTGRESQL) {
    filter = R"(
        t.table_schema = 'information_schema'
    )";
  } else {
    filter = R"(
        t.table_catalog = ''
        and t.table_schema = 'INFORMATION_SCHEMA'
        and t.table_name not in unnest(@unsupported_tables)
        and t.constraint_name not in unnest(@unsupported_constraints)
    )";
  }

  std::string query = absl::Substitute(R"(
      select
        t.table_catalog,
        t.table_schema,
        t.table_name,
        t.constraint_catalog,
        t.constraint_schema,
        t.constraint_name
      from
        information_schema.constraint_table_usage as t
      where
        $0
      order by
        t.table_name,
        t.constraint_name
    )",
                                       filter);

  if (GetParam() == POSTGRESQL) {
    auto results = Query(query);
    LogResults(results);
    // Production doesn't add constraint table usage for the information schema
    // so we expect no results to be returned.
    auto expected = std::vector<ValueRow>({});
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    auto results =
        QueryWithParams(query, {kUnsupportedTables, kUnsupportedConstraints});
    LogResults(results);
    // clang-format off
    auto expected = std::vector<ValueRow>({
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAMS_ALL"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAMS_CHANGE_STREAM_CATALOG"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAMS_CHANGE_STREAM_NAME"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAMS_CHANGE_STREAM_SCHEMA"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "" , "INFORMATION_SCHEMA", "PK_CHANGE_STREAMS"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_CHANGE_STREAM_CATALOG"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_CHANGE_STREAM_NAME"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_CHANGE_STREAM_SCHEMA"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_COLUMN_NAME"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_TABLE_CATALOG"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_TABLE_NAME"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_TABLE_SCHEMA"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "" , "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_COLUMNS"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_OPTIONS_CHANGE_STREAM_CATALOG"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_OPTIONS_CHANGE_STREAM_NAME"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_OPTIONS_CHANGE_STREAM_SCHEMA"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_OPTIONS_OPTION_NAME"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_OPTIONS_OPTION_TYPE"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_OPTIONS_OPTION_VALUE"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "" , "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_OPTIONS"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_ALL_COLUMNS"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_CHANGE_STREAM_CATALOG"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_CHANGE_STREAM_NAME"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_CHANGE_STREAM_SCHEMA"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_TABLE_CATALOG"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_TABLE_NAME"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "" , "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_TABLE_SCHEMA"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "" , "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_TABLES"}, //NOLINT
      {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_CHECK_CLAUSE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_CONSTRAINT_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_CONSTRAINT_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_CONSTRAINT_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_SPANNER_STATE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "", "INFORMATION_SCHEMA", "PK_CHECK_CONSTRAINTS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_COLUMN_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_IS_GENERATED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_ORDINAL_POSITION"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMNS", "", "INFORMATION_SCHEMA", "PK_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_COLUMN_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_DEPENDENT_COLUMN"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "PK_COLUMN_COLUMN_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_COLUMN_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_OPTION_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_OPTION_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_OPTION_VALUE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "PK_COLUMN_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_COLUMN_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_CONSTRAINT_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_CONSTRAINT_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_CONSTRAINT_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "PK_CONSTRAINT_COLUMN_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_CONSTRAINT_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_CONSTRAINT_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_CONSTRAINT_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "", "INFORMATION_SCHEMA", "PK_CONSTRAINT_TABLE_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_DATABASE_OPTIONS_CATALOG_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_DATABASE_OPTIONS_OPTION_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_DATABASE_OPTIONS_OPTION_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_DATABASE_OPTIONS_OPTION_VALUE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_DATABASE_OPTIONS_SCHEMA_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "", "INFORMATION_SCHEMA", "PK_DATABASE_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_INDEX_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_INDEX_STATE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_INDEX_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_IS_NULL_FILTERED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_IS_UNIQUE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_PARENT_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_SPANNER_IS_MANAGED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "", "INFORMATION_SCHEMA", "PK_INDEXES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_COLUMN_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_INDEX_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_INDEX_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "", "INFORMATION_SCHEMA", "PK_INDEX_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_COLUMN_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_CONSTRAINT_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_CONSTRAINT_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_CONSTRAINT_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_ORDINAL_POSITION"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "PK_KEY_COLUMN_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "LOCALITY_GROUP_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_LOCALITY_GROUP_OPTIONS_LOCALITY_GROUP_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "LOCALITY_GROUP_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_LOCALITY_GROUP_OPTIONS_OPTION_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "LOCALITY_GROUP_OPTIONS", "", "INFORMATION_SCHEMA", "PK_LOCALITY_GROUP_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODELS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODELS_IS_REMOTE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODELS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODELS_MODEL_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODELS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODELS_MODEL_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODELS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODELS_MODEL_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODELS", "", "INFORMATION_SCHEMA", "PK_MODELS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_COLUMN_KIND"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_COLUMN_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_DATA_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_IS_EXPLICIT"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_MODEL_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_MODEL_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_MODEL_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_ORDINAL_POSITION"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "", "INFORMATION_SCHEMA", "PK_MODEL_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_COLUMN_KIND"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_COLUMN_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_MODEL_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_MODEL_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_MODEL_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_OPTION_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_OPTION_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_OPTION_VALUE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "PK_MODEL_COLUMN_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_OPTIONS_MODEL_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_OPTIONS_MODEL_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_OPTIONS_MODEL_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_OPTIONS_OPTION_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_OPTIONS_OPTION_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_OPTIONS_OPTION_VALUE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "", "INFORMATION_SCHEMA", "PK_MODEL_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PLACEMENTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENTS_IS_DEFAULT"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PLACEMENTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENTS_PLACEMENT_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PLACEMENTS", "", "INFORMATION_SCHEMA", "PK_PLACEMENTS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENT_OPTIONS_OPTION_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENT_OPTIONS_OPTION_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENT_OPTIONS_OPTION_VALUE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENT_OPTIONS_PLACEMENT_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "", "INFORMATION_SCHEMA", "PK_PLACEMENT_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PROPERTY_GRAPHS_PROPERTY_GRAPH_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PROPERTY_GRAPHS_PROPERTY_GRAPH_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PROPERTY_GRAPHS_PROPERTY_GRAPH_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "", "INFORMATION_SCHEMA", "PK_PROPERTY_GRAPHS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_CONSTRAINT_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_CONSTRAINT_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_CONSTRAINT_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_DELETE_RULE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_MATCH_OPTION"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_SPANNER_STATE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_UPDATE_RULE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "", "INFORMATION_SCHEMA", "PK_REFERENTIAL_CONSTRAINTS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SCHEMATA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SCHEMATA_CATALOG_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SCHEMATA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SCHEMATA_SCHEMA_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SCHEMATA", "", "INFORMATION_SCHEMA", "PK_SCHEMATA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCES", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCES_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCES", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCES_DATA_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCES", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCES_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCES", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCES_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCES", "", "INFORMATION_SCHEMA", "PK_SEQUENCES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_OPTION_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_OPTION_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_OPTION_VALUE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "", "INFORMATION_SCHEMA", "PK_SEQUENCE_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SPANNER_STATISTICS_ALLOW_GC"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SPANNER_STATISTICS_CATALOG_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SPANNER_STATISTICS_PACKAGE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SPANNER_STATISTICS_SCHEMA_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "", "INFORMATION_SCHEMA", "PK_SPANNER_STATISTICS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLES", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLES_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLES", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLES_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLES", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLES_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLES", "", "INFORMATION_SCHEMA", "PK_TABLES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_CONSTRAINT_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_CONSTRAINT_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_CONSTRAINT_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_CONSTRAINT_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_ENFORCED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_INITIALLY_DEFERRED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_IS_DEFERRABLE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "", "INFORMATION_SCHEMA", "PK_TABLE_CONSTRAINTS"},  // NOLINT
    });
    // clang-format on
    CheckResultsAgainstExpected(results, expected);
  }
}

TEST_P(InformationSchemaTest, MetaReferentialConstraints) {
  auto results =
      Query(absl::Substitute(R"(
      select
        t.constraint_catalog,
        t.constraint_schema,
        t.constraint_name,
        t.unique_constraint_catalog,
        t.unique_constraint_schema,
        t.unique_constraint_name,
        t.match_option,
        t.update_rule,
        t.delete_rule,
        t.spanner_state
      from
        information_schema.referential_constraints as t
      where
        t.constraint_schema = '$0'
    )",
                             GetNameForDialect("INFORMATION_SCHEMA")));
  EXPECT_THAT(results, IsOkAndHoldsRows({}));
}

TEST_P(InformationSchemaTest, MetaKeyColumnUsage) {
  std::string filter;
  if (GetParam() == POSTGRESQL) {
    filter = R"(
        t.constraint_schema = 'information_schema'
    )";
  } else {
    filter = R"(
        t.constraint_catalog = ''
        and t.constraint_schema = 'INFORMATION_SCHEMA'
        and t.table_name not in unnest(@unsupported_tables)
    )";
  }

  std::string query = absl::Substitute(R"(
      select
        t.constraint_catalog,
        t.constraint_schema,
        t.constraint_name,
        t.table_catalog,
        t.table_schema,
        t.table_name,
        t.column_name,
        t.ordinal_position,
        t.position_in_unique_constraint
      from
        information_schema.key_column_usage as t
      where
        $0
      order by
        t.constraint_name,
        t.table_name,
        t.ordinal_position
    )",
                                       filter);

  if (GetParam() == POSTGRESQL) {
    // PG dialect doesn't store information schema key column usage in
    // this table.
    auto expected = std::vector<ValueRow>({});
    auto results = Query(query);
    LogResults(results);
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    auto results = QueryWithParams(query, {kUnsupportedTables});
    LogResults(results);
    // clang-format off
    auto expected = std::vector<ValueRow>({
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAMS", "", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "CHANGE_STREAM_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAMS", "", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "CHANGE_STREAM_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAMS", "", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "CHANGE_STREAM_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_COLUMNS", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHANGE_STREAM_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_COLUMNS", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHANGE_STREAM_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_COLUMNS", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHANGE_STREAM_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_COLUMNS", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "TABLE_CATALOG", 4, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_COLUMNS", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "TABLE_SCHEMA", 5, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_COLUMNS", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "TABLE_NAME", 6, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_COLUMNS", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "COLUMN_NAME", 7, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_OPTIONS", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "CHANGE_STREAM_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_OPTIONS", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "CHANGE_STREAM_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_OPTIONS", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "CHANGE_STREAM_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_OPTIONS", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "OPTION_NAME", 4, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_TABLES", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHANGE_STREAM_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_TABLES", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHANGE_STREAM_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_TABLES", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHANGE_STREAM_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_TABLES", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "TABLE_CATALOG", 4, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_TABLES", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "TABLE_SCHEMA", 5, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_TABLES", "", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "TABLE_NAME", 6, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHECK_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CONSTRAINT_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHECK_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CONSTRAINT_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CHECK_CONSTRAINTS", "", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CONSTRAINT_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_COLUMNS", "", "INFORMATION_SCHEMA", "COLUMNS", "TABLE_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_COLUMNS", "", "INFORMATION_SCHEMA", "COLUMNS", "TABLE_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_COLUMNS", "", "INFORMATION_SCHEMA", "COLUMNS", "TABLE_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_COLUMNS", "", "INFORMATION_SCHEMA", "COLUMNS", "COLUMN_NAME", 4, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_COLUMN_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "TABLE_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_COLUMN_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "TABLE_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_COLUMN_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "TABLE_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_COLUMN_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "COLUMN_NAME", 4, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_COLUMN_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "DEPENDENT_COLUMN", 5, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "TABLE_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "TABLE_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "TABLE_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "COLUMN_NAME", 4, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "OPTION_NAME", 5, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CONSTRAINT_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CONSTRAINT_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CONSTRAINT_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CONSTRAINT_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CONSTRAINT_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CONSTRAINT_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CONSTRAINT_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "COLUMN_NAME", 4, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CONSTRAINT_TABLE_USAGE", "", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "TABLE_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CONSTRAINT_TABLE_USAGE", "", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "TABLE_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CONSTRAINT_TABLE_USAGE", "", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "TABLE_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CONSTRAINT_TABLE_USAGE", "", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "CONSTRAINT_CATALOG", 4, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CONSTRAINT_TABLE_USAGE", "", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "CONSTRAINT_SCHEMA", 5, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_CONSTRAINT_TABLE_USAGE", "", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "CONSTRAINT_NAME", 6, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_DATABASE_OPTIONS", "", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "CATALOG_NAME", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_DATABASE_OPTIONS", "", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "SCHEMA_NAME", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_DATABASE_OPTIONS", "", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "OPTION_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_INDEXES", "", "INFORMATION_SCHEMA", "INDEXES", "TABLE_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_INDEXES", "", "INFORMATION_SCHEMA", "INDEXES", "TABLE_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_INDEXES", "", "INFORMATION_SCHEMA", "INDEXES", "TABLE_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_INDEXES", "", "INFORMATION_SCHEMA", "INDEXES", "INDEX_NAME", 4, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_INDEXES", "", "INFORMATION_SCHEMA", "INDEXES", "INDEX_TYPE", 5, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_INDEX_COLUMNS", "", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "TABLE_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_INDEX_COLUMNS", "", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "TABLE_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_INDEX_COLUMNS", "", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "TABLE_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_INDEX_COLUMNS", "", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "INDEX_NAME", 4, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_INDEX_COLUMNS", "", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "INDEX_TYPE", 5, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_INDEX_COLUMNS", "", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "COLUMN_NAME", 6, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_KEY_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CONSTRAINT_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_KEY_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CONSTRAINT_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_KEY_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CONSTRAINT_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_KEY_COLUMN_USAGE", "", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "COLUMN_NAME", 4, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_LOCALITY_GROUP_OPTIONS", "", "INFORMATION_SCHEMA", "LOCALITY_GROUP_OPTIONS", "LOCALITY_GROUP_NAME", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_LOCALITY_GROUP_OPTIONS", "", "INFORMATION_SCHEMA", "LOCALITY_GROUP_OPTIONS", "OPTION_NAME", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODELS", "", "INFORMATION_SCHEMA", "MODELS", "MODEL_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODELS", "", "INFORMATION_SCHEMA", "MODELS", "MODEL_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODELS", "", "INFORMATION_SCHEMA", "MODELS", "MODEL_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODEL_COLUMNS", "", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "MODEL_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODEL_COLUMNS", "", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "MODEL_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODEL_COLUMNS", "", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "MODEL_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODEL_COLUMNS", "", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "COLUMN_KIND", 4, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODEL_COLUMNS", "", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "COLUMN_NAME", 5, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODEL_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "MODEL_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODEL_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "MODEL_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODEL_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "MODEL_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODEL_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "COLUMN_KIND", 4, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODEL_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "COLUMN_NAME", 5, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODEL_COLUMN_OPTIONS", "", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "OPTION_NAME", 6, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODEL_OPTIONS", "", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "MODEL_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODEL_OPTIONS", "", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "MODEL_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODEL_OPTIONS", "", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "MODEL_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_MODEL_OPTIONS", "", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "OPTION_NAME", 4, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_PLACEMENTS", "", "INFORMATION_SCHEMA", "PLACEMENTS", "PLACEMENT_NAME", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_PLACEMENT_OPTIONS", "", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "PLACEMENT_NAME", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_PROPERTY_GRAPHS", "", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "PROPERTY_GRAPH_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_PROPERTY_GRAPHS", "", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "PROPERTY_GRAPH_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_PROPERTY_GRAPHS", "", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "PROPERTY_GRAPH_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_REFERENTIAL_CONSTRAINTS", "", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CONSTRAINT_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_REFERENTIAL_CONSTRAINTS", "", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CONSTRAINT_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_REFERENTIAL_CONSTRAINTS", "", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CONSTRAINT_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_SCHEMATA", "", "INFORMATION_SCHEMA", "SCHEMATA", "CATALOG_NAME", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_SCHEMATA", "", "INFORMATION_SCHEMA", "SCHEMATA", "SCHEMA_NAME", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_SEQUENCES", "", "INFORMATION_SCHEMA", "SEQUENCES", "CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_SEQUENCES", "", "INFORMATION_SCHEMA", "SEQUENCES", "SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_SEQUENCES", "", "INFORMATION_SCHEMA", "SEQUENCES", "NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_SEQUENCE_OPTIONS", "", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_SEQUENCE_OPTIONS", "", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_SEQUENCE_OPTIONS", "", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_SEQUENCE_OPTIONS", "", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "OPTION_NAME", 4, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_SPANNER_STATISTICS", "", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "CATALOG_NAME", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_SPANNER_STATISTICS", "", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "SCHEMA_NAME", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_SPANNER_STATISTICS", "", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "PACKAGE_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_TABLES", "", "INFORMATION_SCHEMA", "TABLES", "TABLE_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_TABLES", "", "INFORMATION_SCHEMA", "TABLES", "TABLE_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_TABLES", "", "INFORMATION_SCHEMA", "TABLES", "TABLE_NAME", 3, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_TABLE_CONSTRAINTS", "", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CONSTRAINT_CATALOG", 1, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_TABLE_CONSTRAINTS", "", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CONSTRAINT_SCHEMA", 2, Ni()},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PK_TABLE_CONSTRAINTS", "", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CONSTRAINT_NAME", 3, Ni()},  // NOLINT
    });
    // clang-format on
    CheckResultsAgainstExpected(results, expected);
  }
}

TEST_P(InformationSchemaTest, MetaConstraintColumnUsage) {
  std::string filter;
  if (GetParam() == POSTGRESQL) {
    filter = R"(
        t.table_schema = 'information_schema'
    )";
  } else {
    filter = R"(
        t.table_catalog = ''
        and t.table_schema = 'INFORMATION_SCHEMA'
        and t.table_name not in unnest(@unsupported_tables)
        and t.constraint_name not in unnest(@unsupported_constraints)
    )";
  }

  std::string query = absl::Substitute(R"(
      select
        t.table_catalog,
        t.table_schema,
        t.table_name,
        t.column_name,
        t.constraint_catalog,
        t.constraint_schema,
        t.constraint_name
      from
        information_schema.constraint_column_usage as t
      where
        $0
      order by
        t.table_name,
        t.column_name,
        t.constraint_name
    )",
                                       filter);

  if (GetParam() == POSTGRESQL) {
    // PG dialect doesn't store information schema constraint column usage in
    // this table.
    auto expected = std::vector<ValueRow>({});
    auto results = Query(query);
    LogResults(results);
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    auto results =
        QueryWithParams(query, {kUnsupportedTables, kUnsupportedConstraints});
    LogResults(results);
    // clang-format off
    auto expected = std::vector<ValueRow>({
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "ALL", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAMS_ALL"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "CHANGE_STREAM_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAMS_CHANGE_STREAM_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "CHANGE_STREAM_CATALOG", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAMS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "CHANGE_STREAM_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAMS_CHANGE_STREAM_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "CHANGE_STREAM_NAME", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAMS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "CHANGE_STREAM_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAMS_CHANGE_STREAM_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAMS", "CHANGE_STREAM_SCHEMA", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAMS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHANGE_STREAM_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_CHANGE_STREAM_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHANGE_STREAM_CATALOG", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHANGE_STREAM_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_CHANGE_STREAM_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHANGE_STREAM_NAME", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHANGE_STREAM_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_CHANGE_STREAM_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "CHANGE_STREAM_SCHEMA", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "COLUMN_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_COLUMN_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "COLUMN_NAME", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "TABLE_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "TABLE_NAME", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_COLUMNS_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_COLUMNS", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "CHANGE_STREAM_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_OPTIONS_CHANGE_STREAM_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "CHANGE_STREAM_CATALOG", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "CHANGE_STREAM_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_OPTIONS_CHANGE_STREAM_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "CHANGE_STREAM_NAME", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "CHANGE_STREAM_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_OPTIONS_CHANGE_STREAM_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "CHANGE_STREAM_SCHEMA", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "OPTION_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_OPTIONS_OPTION_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "OPTION_NAME", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "OPTION_TYPE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_OPTIONS_OPTION_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_OPTIONS", "OPTION_VALUE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_OPTIONS_OPTION_VALUE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "ALL_COLUMNS", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_ALL_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHANGE_STREAM_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_CHANGE_STREAM_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHANGE_STREAM_CATALOG", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_TABLES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHANGE_STREAM_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_CHANGE_STREAM_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHANGE_STREAM_NAME", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_TABLES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHANGE_STREAM_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_CHANGE_STREAM_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "CHANGE_STREAM_SCHEMA", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_TABLES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_TABLES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "TABLE_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "TABLE_NAME", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_TABLES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHANGE_STREAM_TABLES_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHANGE_STREAM_TABLES", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "PK_CHANGE_STREAM_TABLES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CHECK_CLAUSE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_CHECK_CLAUSE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CONSTRAINT_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_CONSTRAINT_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CONSTRAINT_CATALOG", "", "INFORMATION_SCHEMA", "PK_CHECK_CONSTRAINTS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CONSTRAINT_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_CONSTRAINT_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CONSTRAINT_NAME", "", "INFORMATION_SCHEMA", "PK_CHECK_CONSTRAINTS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CONSTRAINT_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_CONSTRAINT_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "CONSTRAINT_SCHEMA", "", "INFORMATION_SCHEMA", "PK_CHECK_CONSTRAINTS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CHECK_CONSTRAINTS", "SPANNER_STATE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CHECK_CONSTRAINTS_SPANNER_STATE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMNS", "COLUMN_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_COLUMN_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMNS", "COLUMN_NAME", "", "INFORMATION_SCHEMA", "PK_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMNS", "IS_GENERATED", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_IS_GENERATED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMNS", "ORDINAL_POSITION", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_ORDINAL_POSITION"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMNS", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMNS", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "PK_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMNS", "TABLE_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMNS", "TABLE_NAME", "", "INFORMATION_SCHEMA", "PK_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMNS", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMNS_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMNS", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "PK_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "COLUMN_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_COLUMN_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "COLUMN_NAME", "", "INFORMATION_SCHEMA", "PK_COLUMN_COLUMN_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "DEPENDENT_COLUMN", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_DEPENDENT_COLUMN"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "DEPENDENT_COLUMN", "", "INFORMATION_SCHEMA", "PK_COLUMN_COLUMN_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "PK_COLUMN_COLUMN_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "TABLE_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "TABLE_NAME", "", "INFORMATION_SCHEMA", "PK_COLUMN_COLUMN_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_COLUMN_USAGE_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_COLUMN_USAGE", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "PK_COLUMN_COLUMN_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "COLUMN_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_COLUMN_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "COLUMN_NAME", "", "INFORMATION_SCHEMA", "PK_COLUMN_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "OPTION_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_OPTION_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "OPTION_NAME", "", "INFORMATION_SCHEMA", "PK_COLUMN_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "OPTION_TYPE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_OPTION_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "OPTION_VALUE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_OPTION_VALUE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "PK_COLUMN_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "TABLE_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "TABLE_NAME", "", "INFORMATION_SCHEMA", "PK_COLUMN_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_COLUMN_OPTIONS_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "COLUMN_OPTIONS", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "PK_COLUMN_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "COLUMN_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_COLUMN_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "COLUMN_NAME", "", "INFORMATION_SCHEMA", "PK_CONSTRAINT_COLUMN_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CONSTRAINT_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_CONSTRAINT_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CONSTRAINT_CATALOG", "", "INFORMATION_SCHEMA", "PK_CONSTRAINT_COLUMN_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CONSTRAINT_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_CONSTRAINT_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CONSTRAINT_NAME", "", "INFORMATION_SCHEMA", "PK_CONSTRAINT_COLUMN_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CONSTRAINT_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_CONSTRAINT_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "CONSTRAINT_SCHEMA", "", "INFORMATION_SCHEMA", "PK_CONSTRAINT_COLUMN_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "TABLE_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_COLUMN_USAGE", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_COLUMN_USAGE_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "CONSTRAINT_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_CONSTRAINT_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "CONSTRAINT_CATALOG", "", "INFORMATION_SCHEMA", "PK_CONSTRAINT_TABLE_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "CONSTRAINT_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_CONSTRAINT_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "CONSTRAINT_NAME", "", "INFORMATION_SCHEMA", "PK_CONSTRAINT_TABLE_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "CONSTRAINT_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_CONSTRAINT_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "CONSTRAINT_SCHEMA", "", "INFORMATION_SCHEMA", "PK_CONSTRAINT_TABLE_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "PK_CONSTRAINT_TABLE_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "TABLE_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "TABLE_NAME", "", "INFORMATION_SCHEMA", "PK_CONSTRAINT_TABLE_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_CONSTRAINT_TABLE_USAGE_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "CONSTRAINT_TABLE_USAGE", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "PK_CONSTRAINT_TABLE_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "CATALOG_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_DATABASE_OPTIONS_CATALOG_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "CATALOG_NAME", "", "INFORMATION_SCHEMA", "PK_DATABASE_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "OPTION_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_DATABASE_OPTIONS_OPTION_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "OPTION_NAME", "", "INFORMATION_SCHEMA", "PK_DATABASE_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "OPTION_TYPE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_DATABASE_OPTIONS_OPTION_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "OPTION_VALUE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_DATABASE_OPTIONS_OPTION_VALUE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "SCHEMA_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_DATABASE_OPTIONS_SCHEMA_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "DATABASE_OPTIONS", "SCHEMA_NAME", "", "INFORMATION_SCHEMA", "PK_DATABASE_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "INDEX_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_INDEX_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "INDEX_NAME", "", "INFORMATION_SCHEMA", "PK_INDEXES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "INDEX_STATE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_INDEX_STATE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "INDEX_TYPE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_INDEX_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "INDEX_TYPE", "", "INFORMATION_SCHEMA", "PK_INDEXES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "IS_NULL_FILTERED", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_IS_NULL_FILTERED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "IS_UNIQUE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_IS_UNIQUE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "PARENT_TABLE_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_PARENT_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "SPANNER_IS_MANAGED", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_SPANNER_IS_MANAGED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "PK_INDEXES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "TABLE_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "TABLE_NAME", "", "INFORMATION_SCHEMA", "PK_INDEXES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEXES_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEXES", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "PK_INDEXES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "COLUMN_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_COLUMN_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "COLUMN_NAME", "", "INFORMATION_SCHEMA", "PK_INDEX_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "INDEX_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_INDEX_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "INDEX_NAME", "", "INFORMATION_SCHEMA", "PK_INDEX_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "INDEX_TYPE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_INDEX_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "INDEX_TYPE", "", "INFORMATION_SCHEMA", "PK_INDEX_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "PK_INDEX_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "TABLE_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "TABLE_NAME", "", "INFORMATION_SCHEMA", "PK_INDEX_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_INDEX_COLUMNS_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "INDEX_COLUMNS", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "PK_INDEX_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "COLUMN_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_COLUMN_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "COLUMN_NAME", "", "INFORMATION_SCHEMA", "PK_KEY_COLUMN_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CONSTRAINT_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_CONSTRAINT_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CONSTRAINT_CATALOG", "", "INFORMATION_SCHEMA", "PK_KEY_COLUMN_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CONSTRAINT_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_CONSTRAINT_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CONSTRAINT_NAME", "", "INFORMATION_SCHEMA", "PK_KEY_COLUMN_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CONSTRAINT_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_CONSTRAINT_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "CONSTRAINT_SCHEMA", "", "INFORMATION_SCHEMA", "PK_KEY_COLUMN_USAGE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "ORDINAL_POSITION", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_ORDINAL_POSITION"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "TABLE_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "KEY_COLUMN_USAGE", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_KEY_COLUMN_USAGE_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "LOCALITY_GROUP_OPTIONS", "LOCALITY_GROUP_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_LOCALITY_GROUP_OPTIONS_LOCALITY_GROUP_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "LOCALITY_GROUP_OPTIONS", "LOCALITY_GROUP_NAME", "", "INFORMATION_SCHEMA", "PK_LOCALITY_GROUP_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "LOCALITY_GROUP_OPTIONS", "OPTION_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_LOCALITY_GROUP_OPTIONS_OPTION_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "LOCALITY_GROUP_OPTIONS", "OPTION_NAME", "", "INFORMATION_SCHEMA", "PK_LOCALITY_GROUP_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODELS", "IS_REMOTE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODELS_IS_REMOTE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODELS", "MODEL_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODELS_MODEL_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODELS", "MODEL_CATALOG", "", "INFORMATION_SCHEMA", "PK_MODELS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODELS", "MODEL_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODELS_MODEL_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODELS", "MODEL_NAME", "", "INFORMATION_SCHEMA", "PK_MODELS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODELS", "MODEL_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODELS_MODEL_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODELS", "MODEL_SCHEMA", "", "INFORMATION_SCHEMA", "PK_MODELS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "COLUMN_KIND", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_COLUMN_KIND"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "COLUMN_KIND", "", "INFORMATION_SCHEMA", "PK_MODEL_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "COLUMN_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_COLUMN_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "COLUMN_NAME", "", "INFORMATION_SCHEMA", "PK_MODEL_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "DATA_TYPE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_DATA_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "IS_EXPLICIT", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_IS_EXPLICIT"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "MODEL_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_MODEL_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "MODEL_CATALOG", "", "INFORMATION_SCHEMA", "PK_MODEL_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "MODEL_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_MODEL_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "MODEL_NAME", "", "INFORMATION_SCHEMA", "PK_MODEL_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "MODEL_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_MODEL_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "MODEL_SCHEMA", "", "INFORMATION_SCHEMA", "PK_MODEL_COLUMNS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMNS", "ORDINAL_POSITION", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMNS_ORDINAL_POSITION"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "COLUMN_KIND", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_COLUMN_KIND"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "COLUMN_KIND", "", "INFORMATION_SCHEMA", "PK_MODEL_COLUMN_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "COLUMN_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_COLUMN_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "COLUMN_NAME", "", "INFORMATION_SCHEMA", "PK_MODEL_COLUMN_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "MODEL_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_MODEL_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "MODEL_CATALOG", "", "INFORMATION_SCHEMA", "PK_MODEL_COLUMN_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "MODEL_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_MODEL_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "MODEL_NAME", "", "INFORMATION_SCHEMA", "PK_MODEL_COLUMN_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "MODEL_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_MODEL_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "MODEL_SCHEMA", "", "INFORMATION_SCHEMA", "PK_MODEL_COLUMN_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "OPTION_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_OPTION_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "OPTION_NAME", "", "INFORMATION_SCHEMA", "PK_MODEL_COLUMN_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "OPTION_TYPE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_OPTION_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_COLUMN_OPTIONS", "OPTION_VALUE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_COLUMN_OPTIONS_OPTION_VALUE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "MODEL_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_OPTIONS_MODEL_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "MODEL_CATALOG", "", "INFORMATION_SCHEMA", "PK_MODEL_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "MODEL_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_OPTIONS_MODEL_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "MODEL_NAME", "", "INFORMATION_SCHEMA", "PK_MODEL_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "MODEL_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_OPTIONS_MODEL_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "MODEL_SCHEMA", "", "INFORMATION_SCHEMA", "PK_MODEL_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "OPTION_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_OPTIONS_OPTION_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "OPTION_NAME", "", "INFORMATION_SCHEMA", "PK_MODEL_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "OPTION_TYPE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_OPTIONS_OPTION_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "MODEL_OPTIONS", "OPTION_VALUE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_MODEL_OPTIONS_OPTION_VALUE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PLACEMENTS", "IS_DEFAULT", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENTS_IS_DEFAULT"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PLACEMENTS", "PLACEMENT_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENTS_PLACEMENT_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PLACEMENTS", "PLACEMENT_NAME", "", "INFORMATION_SCHEMA", "PK_PLACEMENTS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "OPTION_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENT_OPTIONS_OPTION_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "OPTION_TYPE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENT_OPTIONS_OPTION_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "OPTION_VALUE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENT_OPTIONS_OPTION_VALUE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "PLACEMENT_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PLACEMENT_OPTIONS_PLACEMENT_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PLACEMENT_OPTIONS", "PLACEMENT_NAME", "", "INFORMATION_SCHEMA", "PK_PLACEMENT_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "PROPERTY_GRAPH_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PROPERTY_GRAPHS_PROPERTY_GRAPH_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "PROPERTY_GRAPH_CATALOG", "", "INFORMATION_SCHEMA", "PK_PROPERTY_GRAPHS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "PROPERTY_GRAPH_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PROPERTY_GRAPHS_PROPERTY_GRAPH_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "PROPERTY_GRAPH_NAME", "", "INFORMATION_SCHEMA", "PK_PROPERTY_GRAPHS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "PROPERTY_GRAPH_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_PROPERTY_GRAPHS_PROPERTY_GRAPH_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "PROPERTY_GRAPHS", "PROPERTY_GRAPH_SCHEMA", "", "INFORMATION_SCHEMA", "PK_PROPERTY_GRAPHS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CONSTRAINT_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_CONSTRAINT_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CONSTRAINT_CATALOG", "", "INFORMATION_SCHEMA", "PK_REFERENTIAL_CONSTRAINTS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CONSTRAINT_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_CONSTRAINT_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CONSTRAINT_NAME", "", "INFORMATION_SCHEMA", "PK_REFERENTIAL_CONSTRAINTS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CONSTRAINT_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_CONSTRAINT_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "CONSTRAINT_SCHEMA", "", "INFORMATION_SCHEMA", "PK_REFERENTIAL_CONSTRAINTS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "DELETE_RULE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_DELETE_RULE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "MATCH_OPTION", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_MATCH_OPTION"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "SPANNER_STATE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_SPANNER_STATE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "REFERENTIAL_CONSTRAINTS", "UPDATE_RULE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_REFERENTIAL_CONSTRAINTS_UPDATE_RULE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SCHEMATA", "CATALOG_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SCHEMATA_CATALOG_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SCHEMATA", "CATALOG_NAME", "", "INFORMATION_SCHEMA", "PK_SCHEMATA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SCHEMATA", "SCHEMA_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SCHEMATA_SCHEMA_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SCHEMATA", "SCHEMA_NAME", "", "INFORMATION_SCHEMA", "PK_SCHEMATA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCES", "CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCES_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCES", "CATALOG", "", "INFORMATION_SCHEMA", "PK_SEQUENCES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCES", "DATA_TYPE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCES_DATA_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCES", "NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCES_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCES", "NAME", "", "INFORMATION_SCHEMA", "PK_SEQUENCES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCES", "SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCES_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCES", "SCHEMA", "", "INFORMATION_SCHEMA", "PK_SEQUENCES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "CATALOG", "", "INFORMATION_SCHEMA", "PK_SEQUENCE_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "NAME", "", "INFORMATION_SCHEMA", "PK_SEQUENCE_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "OPTION_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_OPTION_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "OPTION_NAME", "", "INFORMATION_SCHEMA", "PK_SEQUENCE_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "OPTION_TYPE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_OPTION_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "OPTION_VALUE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_OPTION_VALUE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SEQUENCE_OPTIONS_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SEQUENCE_OPTIONS", "SCHEMA", "", "INFORMATION_SCHEMA", "PK_SEQUENCE_OPTIONS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "ALLOW_GC", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SPANNER_STATISTICS_ALLOW_GC"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "CATALOG_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SPANNER_STATISTICS_CATALOG_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "CATALOG_NAME", "", "INFORMATION_SCHEMA", "PK_SPANNER_STATISTICS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "PACKAGE_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SPANNER_STATISTICS_PACKAGE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "PACKAGE_NAME", "", "INFORMATION_SCHEMA", "PK_SPANNER_STATISTICS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "SCHEMA_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_SPANNER_STATISTICS_SCHEMA_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "SPANNER_STATISTICS", "SCHEMA_NAME", "", "INFORMATION_SCHEMA", "PK_SPANNER_STATISTICS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLES", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLES_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLES", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "PK_TABLES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLES", "TABLE_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLES_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLES", "TABLE_NAME", "", "INFORMATION_SCHEMA", "PK_TABLES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLES", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLES_TABLE_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLES", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "PK_TABLES"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CONSTRAINT_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_CONSTRAINT_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CONSTRAINT_CATALOG", "", "INFORMATION_SCHEMA", "PK_TABLE_CONSTRAINTS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CONSTRAINT_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_CONSTRAINT_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CONSTRAINT_NAME", "", "INFORMATION_SCHEMA", "PK_TABLE_CONSTRAINTS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CONSTRAINT_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_CONSTRAINT_SCHEMA"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CONSTRAINT_SCHEMA", "", "INFORMATION_SCHEMA", "PK_TABLE_CONSTRAINTS"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "CONSTRAINT_TYPE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_CONSTRAINT_TYPE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "ENFORCED", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_ENFORCED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "INITIALLY_DEFERRED", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_INITIALLY_DEFERRED"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "IS_DEFERRABLE", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_IS_DEFERRABLE"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "TABLE_CATALOG", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_TABLE_CATALOG"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "TABLE_NAME", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_TABLE_NAME"},  // NOLINT
      {"", "INFORMATION_SCHEMA", "TABLE_CONSTRAINTS", "TABLE_SCHEMA", "", "INFORMATION_SCHEMA", "CK_IS_NOT_NULL_TABLE_CONSTRAINTS_TABLE_SCHEMA"},  // NOLINT
    });
    CheckResultsAgainstExpected(results, expected);
  }
}

TEST_P(InformationSchemaTest, DefaultTables) {
  // GSQL uses an empty string for the default schema and PG doesn't.
  std::string filter = "";
  std::vector<ValueRow> expected;
  if (GetParam() == database_api::DatabaseDialect::GOOGLE_STANDARD_SQL) {
    std::string expected_interval = "OLDER_THAN(created_at, INTERVAL 7 DAY)";
    filter = "t.table_catalog = '' and ";
    // clang-format off
    expected = std::vector<ValueRow>({
      {"BASE TABLE", "base", Ns(), "COMMITTED", Ns(), Ns(), Ns()},
      {"VIEW", "base_view", Ns(), Ns(), Ns(), Ns(), Ns()},
      {"BASE TABLE", "cascade_child", "base", "COMMITTED", "CASCADE", "IN PARENT", Ns()}, // NOLINT
      {"BASE TABLE", "edge_table", Ns(), "COMMITTED", Ns(), Ns(), Ns()},  // NOLINT
      {"BASE TABLE", "filter_test", Ns(), "COMMITTED", Ns(), Ns(), Ns()},  // NOLINT
      {"BASE TABLE", "no_action_child", "base", "COMMITTED", "NO ACTION", "IN PARENT", Ns()},  // NOLINT
      {"BASE TABLE", "node_table", Ns(), "COMMITTED", Ns(), Ns(), Ns()},  // NOLINT
      {"BASE TABLE", "npi_child", "base", "COMMITTED", Ns(), "IN", Ns()},
      {"BASE TABLE", "row_deletion_policy", Ns(), "COMMITTED", Ns(), Ns(), expected_interval}, // NOLINT
      {"BASE TABLE", "vector_table", Ns(), "COMMITTED", Ns(), Ns(), Ns()},  // NOLINT
    });
    // clang-format on
  } else {
    std::string expected_interval = "INTERVAL '7 DAYS' ON created_at";
    // clang-format off
    expected = std::vector<ValueRow>({
      {"BASE TABLE", "base", Ns(), "COMMITTED", Ns(), Ns(), Ns()},
      {"VIEW", "base_view", Ns(), Ns(), Ns(), Ns(), Ns()},
      {"BASE TABLE", "cascade_child", "base", "COMMITTED", "CASCADE", "IN PARENT", Ns()}, // NOLINT
      {"BASE TABLE", "filter_test", Ns(), "COMMITTED", Ns(), Ns(), Ns()}, // NOLINT
      {"BASE TABLE", "no_action_child", "base", "COMMITTED", "NO ACTION", "IN PARENT", Ns()}, // NOLINT
      {"BASE TABLE", "npi_child", "base", "COMMITTED", Ns(), "IN", Ns()},
      {"BASE TABLE", "row_deletion_policy", Ns(), "COMMITTED", Ns(), Ns(), expected_interval}, // NOLINT
      {"BASE TABLE", "vector_table", Ns(), "COMMITTED", Ns(), Ns(), Ns()}, // NOLINT
    });
    // clang-format on
  }
  auto results = Query(absl::Substitute(
      R"(
        select
          t.table_type,
          t.table_name,
          t.parent_table_name,
          t.spanner_state,
          t.on_delete_action,
          t.interleave_type,
          t.row_deletion_policy_expression
        from
          information_schema.tables AS t
        where
          $0
          t.table_schema = '$1'
        order by
          t.table_catalog,
          t.table_schema,
          t.table_name
      )",
      filter, (GetParam() == POSTGRESQL ? "public" : "")));
  LogResults(results);
  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

TEST_P(InformationSchemaTest, NamedSchemaTables) {
  absl::StatusOr<std::vector<ValueRow>> results = Query(R"(
        select
          t.table_type,
          t.table_name,
          t.parent_table_name,
          t.spanner_state,
          t.on_delete_action,
          t.row_deletion_policy_expression
        from
          information_schema.tables AS t
        where
          t.table_schema = 'named_schema'
        order by
          t.table_catalog,
          t.table_schema,
          t.table_name
      )");

  LogResults(results);
  // clang-format off
  auto expected = std::vector<ValueRow>({
    {"BASE TABLE", "ns_table_1", Ns(), "COMMITTED", Ns(), Ns()}, // NOLINT
    {"BASE TABLE", "ns_table_2", Ns(), "COMMITTED", Ns(), Ns()}, // NOLINT
    {"VIEW", "ns_view", Ns(), Ns(), Ns(), Ns()}, // NOLINT
  });
  // clang-format on
  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

TEST_P(InformationSchemaTest, GSQLDefaultColumns) {
  // Since the query and output for the PG dialect is significantly different,
  // we test this logic in a separate function just for the GSQL dialect.
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }

  auto results = Query(R"(
      select
        t.table_catalog,
        t.table_schema,
        t.table_name,
        t.column_name,
        t.ordinal_position,
        t.column_default,
        t.data_type,
        t.is_nullable,
        t.spanner_type,
        t.is_generated,
        t.generation_expression,
        t.is_stored,
        t.spanner_state
      from
        information_schema.columns AS t
      where
        t.table_catalog = ''
        and t.table_schema = ''
      order by
        t.table_name,
        t.ordinal_position
    )");
  LogResults(results);
  // clang-format off
  auto expected = std::vector<ValueRow>({
    {"", "", "base", "key1", 1, Ns(), Ns(), "YES", "INT64", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "key2", 2, Ns(), Ns(), "YES", "STRING(256)", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "bool_value", 3, Ns(), Ns(), "YES", "BOOL", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "int_value", 4, Ns(), Ns(), "NO", "INT64", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "float_value", 5, Ns(), Ns(), "YES", "FLOAT32", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "double_value", 6, Ns(), Ns(), "YES", "FLOAT64", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "str_value", 7, Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "byte_value", 8, Ns(), Ns(), "YES", "BYTES(256)", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "timestamp_value", 9, Ns(), Ns(), "YES", "TIMESTAMP", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "date_value", 10, Ns(), Ns(), "YES", "DATE", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "bool_array", 11, Ns(), Ns(), "NO", "ARRAY<BOOL>", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "int_array", 12, Ns(), Ns(), "YES", "ARRAY<INT64>", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "float_array", 13, Ns(), Ns(), "YES", "ARRAY<FLOAT32>", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "double_array", 14, Ns(), Ns(), "YES", "ARRAY<FLOAT64>", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "str_array", 15, Ns(), Ns(), "YES", "ARRAY<STRING(256)>", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "byte_array", 16, Ns(), Ns(), "YES", "ARRAY<BYTES(MAX)>", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "timestamp_array", 17, Ns(), Ns(), "YES", "ARRAY<TIMESTAMP>", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "date_array", 18, Ns(), Ns(), "YES", "ARRAY<DATE>", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "gen_value", 19, Ns(), Ns(), "YES", "INT64", "ALWAYS", "key1 + 1", "YES", "COMMITTED"},  // NOLINT
    {"", "", "base", "gen_function_value", 20, Ns(), Ns(), "YES", "INT64", "ALWAYS", "LENGTH(key2)", "NO", "COMMITTED"},  // NOLINT
    {"", "", "base", "default_col_value", 21, "100", Ns(), "YES", "INT64", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "default_timestamp_col_value", 22, "CURRENT_TIMESTAMP()", Ns(), "YES", "TIMESTAMP", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "identity_no_params_col", 23, Ns(), Ns(), "YES", "INT64", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "identity_col", 24, Ns(), Ns(), "YES", "INT64", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "on_update_col", 25, "PENDING_COMMIT_TIMESTAMP()", Ns(), "YES", "TIMESTAMP", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "base", "str_value_tokens", 26, Ns(), Ns(), "YES", "TOKENLIST", "ALWAYS", "TOKEN(str_value)", "NO", "COMMITTED"},  // NOLINT
    {"", "", "base_view", "key1", 1, Ns(), Ns(), "YES", "INT64", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "cascade_child", "key1", 1, Ns(), Ns(), "YES", "INT64", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "cascade_child", "key2", 2, Ns(), Ns(), "YES", "STRING(256)", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "cascade_child", "child_key", 3, Ns(), Ns(), "YES", "BOOL", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "cascade_child", "value1", 4, Ns(), Ns(), "NO", "STRING(MAX)", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "cascade_child", "value2", 5, Ns(), Ns(), "YES", "BOOL", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "cascade_child", "created_at", 6, Ns(), Ns(), "YES", "TIMESTAMP", "NEVER", Ns(), Ns(), "COMMITTED"}, // NOLINT
    {"", "", "filter_test", "k", 1, Ns(), Ns(), "YES", "INT64", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "filter_test", "v1", 2, Ns(), Ns(), "YES", "INT64", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "filter_test", "v2", 3, Ns(), Ns(), "YES", "INT64", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "no_action_child", "key1", 1, Ns(), Ns(), "YES", "INT64", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "no_action_child", "key2", 2, Ns(), Ns(), "YES", "STRING(256)", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "no_action_child", "child_key", 3, Ns(), Ns(), "YES", "BOOL", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "no_action_child", "value", 4, Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "npi_child", "key1", 1, Ns(), Ns(), "YES", "INT64", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "npi_child", "key2", 2, Ns(), Ns(), "YES", "STRING(256)", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "npi_child", "child_key", 3, Ns(), Ns(), "YES", "BOOL", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "npi_child", "value", 4, Ns(), Ns(), "YES", "STRING(MAX)", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "row_deletion_policy", "key", 1, Ns(), Ns(), "YES", "INT64", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "row_deletion_policy", "created_at", 2, Ns(), Ns(), "YES", "TIMESTAMP", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "edge_table", "FromId", 1, Ns(), Ns(), "NO", "INT64", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "edge_table", "ToId", 2, Ns(), Ns(), "NO", "INT64", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "node_table", "Id", 1, Ns(), Ns(), "NO", "INT64", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "vector_table", "id", 1, Ns(), Ns(), "YES", "INT64", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
    {"", "", "vector_table", "embedding", 2, Ns(), Ns(), "YES", "ARRAY<FLOAT32>(vector_length=>2)", "NEVER", Ns(), Ns(), "COMMITTED"},  // NOLINT
  });
  // clang-format on
  CheckResultsAgainstExpected(results, expected);
}

TEST_P(InformationSchemaTest, PGDefaultColumns) {
  // Since the query and output for the PG dialect is significantly different,
  // we test this logic in a separate function for the PG dialect.
  if (GetParam() == database_api::DatabaseDialect::GOOGLE_STANDARD_SQL) {
    GTEST_SKIP();
  }

  auto results = Query(R"(
      select
        t.table_schema,
        t.table_name,
        t.column_name,
        t.ordinal_position,
        t.column_default,
        t.data_type,
        t.is_nullable,
        t.spanner_type,
        t.is_generated,
        t.generation_expression,
        t.is_stored,
        t.spanner_state,
        t.character_maximum_length,
        t.numeric_precision,
        t.numeric_precision_radix,
        t.numeric_scale
      from
        information_schema.columns AS t
      where
        t.table_schema = 'public'
        and t.table_name = any (array['base', 'base_view', 'vector_table'])
      order by
        t.table_name,
        t.ordinal_position
    )");
  LogResults(results);
  // clang-format off
  auto expected = std::vector<ValueRow>({
    {"public", "base", "key1", 1, Ns(), "bigint", "NO", "bigint", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), 64, 2, 0},  // NOLINT
    {"public", "base", "key2", 2, Ns(), "character varying", "NO", "character varying(256)", "NEVER", Ns(), Ns(), "COMMITTED", 256, Ni(), Ni(), Ni()},  // NOLINT
    {"public", "base", "bool_value", 3, Ns(), "boolean", "YES", "boolean", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), Ni(), Ni(), Ni()},  // NOLINT
    {"public", "base", "int_value", 4, Ns(), "bigint", "NO", "bigint", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), 64, 2, 0},  // NOLINT
    {"public", "base", "float_value", 5, Ns(), "real", "YES", "real", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), 24, 2, Ni()},  // NOLINT
    {"public", "base", "double_value", 6, Ns(), "double precision", "YES", "double precision", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), 53, 2, Ni()},  // NOLINT
    {"public", "base", "str_value", 7, Ns(), "character varying", "YES", "character varying", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), Ni(), Ni(), Ni()},  // NOLINT
    {"public", "base", "byte_value", 8, Ns(), "bytea", "YES", "bytea", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), Ni(), Ni(), Ni()},  // NOLINT
    {"public", "base", "timestamp_value", 9, Ns(), "spanner.commit_timestamp", "YES", "spanner.commit_timestamp", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), Ni(), Ni(), Ni()},  // NOLINT
    {"public", "base", "date_value", 10, Ns(), "date", "YES", "date", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), Ni(), Ni(), Ni()},  // NOLINT
    {"public", "base", "bool_array", 11, Ns(), "ARRAY", "NO", "boolean[]", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), Ni(), Ni(), Ni()},  // NOLINT
    {"public", "base", "int_array", 12, Ns(), "ARRAY", "YES", "bigint[]", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), Ni(), Ni(), Ni()},  // NOLINT
    {"public", "base", "float_array", 13, Ns(), "ARRAY", "YES", "real[]", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), Ni(), Ni(), Ni()},  // NOLINT
    {"public", "base", "double_array", 14, Ns(), "ARRAY", "YES", "double precision[]", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), Ni(), Ni(), Ni()},  // NOLINT
    {"public", "base", "str_array", 15, Ns(), "ARRAY", "YES", "character varying(256)[]", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), Ni(), Ni(), Ni()},  // NOLINT
    {"public", "base", "byte_array", 16, Ns(), "ARRAY", "YES", "bytea[]", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), Ni(), Ni(), Ni()},  // NOLINT
    {"public", "base", "timestamp_array", 17, Ns(), "ARRAY", "YES", "timestamp with time zone[]", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), Ni(), Ni(), Ni()},  // NOLINT
    {"public", "base", "date_array", 18, Ns(), "ARRAY", "YES", "date[]", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), Ni(), Ni(), Ni()},  // NOLINT
    {"public", "base", "gen_value", 19, Ns(), "bigint", "YES", "bigint", "ALWAYS", "(key1 + '1'::bigint)", "YES", "COMMITTED", Ni(), 64, 2, 0},  // NOLINT
    {"public", "base", "gen_function_value", 20, Ns(), "bigint", "YES", "bigint", "ALWAYS", "length(key2)", "NO", "COMMITTED", Ni(), 64, 2, 0},  // NOLINT
    {"public", "base", "default_col_value", 21, "'100'::bigint", "bigint", "YES", "bigint", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), 64, 2, 0},  // NOLINT
    {"public", "base", "default_timestamp_col_value", 22, "CURRENT_TIMESTAMP", "timestamp with time zone", "YES", "timestamp with time zone", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), Ni(), Ni(), Ni()},  // NOLINT
    {"public", "base", "identity_no_params_col", 23, Ns(), "bigint", "YES", "bigint", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), 64, 2, 0},  // NOLINT
    {"public", "base", "identity_col", 24, Ns(), "bigint", "YES", "bigint", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), 64, 2, 0},  // NOLINT
    {"public", "base", "on_update_col", 25, "spanner.pending_commit_timestamp()", "spanner.commit_timestamp", "YES", "spanner.commit_timestamp", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), Ni(), Ni(), Ni()},  // NOLINT
    {"public", "base", "str_value_tokens", 26, Ns(), "spanner.tokenlist", "YES", "spanner.tokenlist", "ALWAYS", "spanner.token(str_value)", "YES", "COMMITTED", Ni(), Ni(), Ni(), Ni()},  // NOLINT
    {"public", "base_view", "key1", 1, Ns(), "bigint", "YES", "bigint", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), 64, 2, 0},  // NOLINT
    {"public", "vector_table", "id", 1, Ns(), "bigint", "NO", "bigint", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), 64, 2, 0},  // NOLINT
    {"public", "vector_table", "embedding", 2, Ns(), "ARRAY", "YES", "real[] vector length 2", "NEVER", Ns(), Ns(), "COMMITTED", Ni(), Ni(), Ni(), Ni()},  // NOLINT
  });
  // clang-format on
  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

TEST_P(InformationSchemaTest, NamedSchemaColumns) {
  absl::StatusOr<std::vector<ValueRow>> results = Query(
      R"(
        select
          t.table_schema,
          t.table_name,
          t.column_name,
          t.ordinal_position,
          t.column_default,
          t.data_type,
          t.is_nullable,
          t.spanner_type,
          t.is_generated,
          t.generation_expression,
          t.is_stored,
          t.spanner_state
        from
          information_schema.columns AS t
        where
          t.table_schema = 'named_schema'
        order by
          t.table_name,
          t.ordinal_position
      )");
  LogResults(results);

  if (GetParam() == POSTGRESQL) {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {"named_schema", "ns_table_1", "key1", 1, Ns(), "bigint", "NO", "bigint", "NEVER", Ns(), Ns(), "COMMITTED"}, // NOLINT
      {"named_schema", "ns_table_1", "key2", 2, Ns(), "character varying", "YES", "character varying(256)", "NEVER", Ns(), Ns(), "COMMITTED"}, // NOLINT
      {"named_schema", "ns_table_1", "bool_value", 3, Ns(), "boolean", "YES", "boolean", "NEVER", Ns(), Ns(), "COMMITTED"}, // NOLINT
      {"named_schema", "ns_table_2", "key1", 1, Ns(), "bigint", "NO", "bigint", "NEVER", Ns(), Ns(), "COMMITTED"}, // NOLINT
      {"named_schema", "ns_table_2", "key2", 2, Ns(), "bigint", "YES", "bigint", "NEVER", Ns(), Ns(), "COMMITTED"}, // NOLINT
      {"named_schema", "ns_view", "key1", 1, Ns(), "bigint", "YES", "bigint", "NEVER", Ns(), Ns(), "COMMITTED"} // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {"named_schema", "ns_table_1", "key1", 1, Ns(), Ns(), "YES", "INT64", "NEVER", Ns(), Ns(), "COMMITTED"}, // NOLINT
      {"named_schema", "ns_table_1", "key2", 2, Ns(), Ns(), "YES", "STRING(256)", "NEVER",  Ns(), Ns(), "COMMITTED"},  // NOLINT
      {"named_schema", "ns_table_1", "bool_value", 3,  Ns(), Ns(), "YES", "BOOL", "NEVER",  Ns(), Ns(), "COMMITTED"}, // NOLINT
      {"named_schema", "ns_table_2", "key1", 1,  Ns(), Ns(), "YES", "INT64", "NEVER",  Ns(), Ns(), "COMMITTED"}, // NOLINT
      {"named_schema", "ns_table_2", "key2", 2,  Ns(), Ns(), "YES", "INT64", "NEVER",  Ns(), Ns(), "COMMITTED"}, // NOLINT
      {"named_schema", "ns_view", "key1", 1,  Ns(), Ns(), "YES", "INT64", "NEVER",  Ns(), Ns(), "COMMITTED"} // NOLINT
  });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  }
}

TEST_P(InformationSchemaTest, DefaultIndexes) {
  // GSQL uses an empty string for the default schema and PG doesn't.
  std::string filter = "";
  if (GetParam() == database_api::DatabaseDialect::GOOGLE_STANDARD_SQL) {
    filter = "t.table_catalog = '' and ";
  }

  auto results = Query(absl::Substitute(
      R"(
      select
        t.table_catalog,
        t.table_schema,
        t.table_name,
        t.index_name,
        t.index_type,
        t.parent_table_name,
        t.is_unique,
        t.is_null_filtered,
        t.index_state,
        t.spanner_is_managed,
        t.search_partition_by,
        t.search_order_by
      from
        information_schema.indexes AS t
      where
        $0
        t.table_schema = '$1'
      order by
        t.table_name,
        t.index_name
    )",
      filter, (GetParam() == POSTGRESQL ? "public" : "")));
  LogResults(results);
  if (GetParam() == POSTGRESQL) {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {TableCatalogForDialect(), "public", "base", "IDX_base_bool_value_key2_N_\\w{16}", "INDEX", "", "NO", "YES", "READ_WRITE", "YES", Nvs(), Nvs()},  // NOLINT
      {TableCatalogForDialect(), "public", "base", "PRIMARY_KEY", "PRIMARY_KEY", "", "YES", "NO", Ns(), "NO", Nvs(), Nvs()},  // NOLINT
      {TableCatalogForDialect(), "public", "base", "base_search_idx", "SEARCH", "", "YES", "NO", "READ_WRITE", "NO", std::vector<std::string>({"key1"}), std::vector<std::string>({"int_value"})},  // NOLINT
      {TableCatalogForDialect(), "public", "base", "remote_index_int", "INDEX", "row_deletion_policy", "NO", "NO", "READ_WRITE", "NO", Nvs(), Nvs()},  // NOLINT
      {TableCatalogForDialect(), "public", "cascade_child", "IDX_cascade_child_child_key_value1_U_\\w{16}", "INDEX", "", "YES", "NO", "READ_WRITE", "YES", Nvs(), Nvs()},  // NOLINT
      {TableCatalogForDialect(), "public", "cascade_child", "PRIMARY_KEY", "PRIMARY_KEY", "", "YES", "NO", Ns(), "NO", Nvs(), Nvs()},  // NOLINT
      {TableCatalogForDialect(), "public", "cascade_child", "cascade_child_by_value", "INDEX", "base", "YES", "NO", "READ_WRITE", "NO", Nvs(), Nvs()},  // NOLINT
      {TableCatalogForDialect(), "public", "filter_test", "PRIMARY_KEY", "PRIMARY_KEY", "", "YES", "NO", Ns(), "NO", Nvs(), Nvs()},  // NOLINT
      {TableCatalogForDialect(), "public", "filter_test", "idx_normal", "INDEX", "", "NO", "NO", "READ_WRITE", "NO", Nvs(), Nvs()},  // NOLINT
      {TableCatalogForDialect(), "public", "filter_test", "idx_partial", "INDEX", "", "NO", "NO", "READ_WRITE", "NO", Nvs(), Nvs()},  // NOLINT
      {TableCatalogForDialect(), "public", "filter_test", "idx_partial_multi", "INDEX", "", "NO", "NO", "READ_WRITE", "NO", Nvs(), Nvs()},  // NOLINT
      {TableCatalogForDialect(), "public", "no_action_child", "PRIMARY_KEY", "PRIMARY_KEY", "", "YES", "NO", Ns(), "NO", Nvs(), Nvs()},  // NOLINT
      {TableCatalogForDialect(), "public", "no_action_child", "no_action_child_by_value", "INDEX", "", "NO", "NO", "READ_WRITE", "NO", Nvs(), Nvs()},  // NOLINT
      {TableCatalogForDialect(), "public", "npi_child", "PRIMARY_KEY", "PRIMARY_KEY", "", "YES", "NO", Ns(), "NO", Nvs(), Nvs()},  // NOLINT
      {TableCatalogForDialect(), "public", "row_deletion_policy", "PRIMARY_KEY", "PRIMARY_KEY", "", "YES", "NO", Ns(), "NO", Nvs(), Nvs()},  // NOLINT
      {TableCatalogForDialect(), "public", "vector_table", "PRIMARY_KEY", "PRIMARY_KEY", "", "YES", "NO", Ns(), "NO", Nvs(), Nvs()},  // NOLINT
      {TableCatalogForDialect(), "public", "vector_table", "vec_index", "ScaNN", "", "NO", "NO", "READ_WRITE", "NO", Nvs(), Nvs()},  // NOLINT
    });
    // clang-format on
    // Remove the table_catalog column from the expected results since we don't
    // currently set that to its correct value for PG.
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    // clang-format off
    auto expected = ExpectedRows(results, {
        {"", "", "base", "IDX_base_bool_value_key2_N_\\w{16}", "INDEX", "", false, true, "READ_WRITE", true, Nvs(), Nvs()},  // NOLINT
        {"", "", "base", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns(), false, Nvs(), Nvs()},  // NOLINT
        {"", "", "base", "base_search_idx", "SEARCH", "", true, false, "READ_WRITE", false, std::vector<std::string>({"key1"}), std::vector<std::string>({"int_value"})},  // NOLINT
        {"", "", "base", "remote_index_int", "INDEX", "row_deletion_policy", false, false, "READ_WRITE", false, Nvs(), Nvs()},  // NOLINT
        {"", "", "cascade_child", "IDX_cascade_child_child_key_value1_U_\\w{16}", "INDEX", "", true, true, "READ_WRITE", true, Nvs(), Nvs()},  // NOLINT
        {"", "", "cascade_child", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns(), false, Nvs(), Nvs()},  // NOLINT
        {"", "", "cascade_child", "cascade_child_by_value", "INDEX", "base", true, true, "READ_WRITE", false, Nvs(), Nvs()},  // NOLINT
        {"", "", "filter_test", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns(), false, Nvs(), Nvs()},  // NOLINT
        {"", "", "filter_test", "idx_normal", "INDEX", "", false, false, "READ_WRITE", false, Nvs(), Nvs()},  // NOLINT
        {"", "", "filter_test", "idx_partial", "INDEX", "", false, false, "READ_WRITE", false, Nvs(), Nvs()},  // NOLINT
        {"", "", "filter_test", "idx_partial_multi", "INDEX", "", false, false, "READ_WRITE", false, Nvs(), Nvs()},  // NOLINT
        {"", "", "no_action_child", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns(), false, Nvs(), Nvs()},  // NOLINT
        {"", "", "no_action_child", "no_action_child_by_value", "INDEX", "", false, false, "READ_WRITE", false, Nvs(), Nvs()},  // NOLINT
        {"", "", "npi_child", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns(), false, Nvs(), Nvs()},  // NOLINT
        {"", "", "row_deletion_policy", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns(), false, Nvs(), Nvs()},  // NOLINT
        {"", "", "edge_table", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns(), false, Nvs(), Nvs()},  // NOLINT
        {"", "", "node_table", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns(), false, Nvs(), Nvs()},  // NOLINT
        {"", "", "vector_table", "PRIMARY_KEY", "PRIMARY_KEY", "", true, false, Ns(), false, Nvs(), Nvs()},  // NOLINT
        {"", "", "vector_table", "vec_index", "VECTOR", "", false, false, "READ_WRITE", false, Nvs(), Nvs()},  // NOLINT
    });
    // clang-format on
    CheckResultsAgainstExpected(results, expected);
  }
}

TEST_P(InformationSchemaTest, NamedSchemaIndexes) {
  auto results = Query(R"(
    SELECT
      t.table_schema,
      t.table_name,
      t.index_name,
      t.index_type
    FROM
      information_schema.indexes AS t
    WHERE
      t.table_schema = 'named_schema'
    ORDER BY
      t.table_name,
      t.index_name
  )");

  LogResults(results);
  if (GetParam() == POSTGRESQL) {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {"named_schema", "ns_table_1", "PRIMARY_KEY", "PRIMARY_KEY"},  // NOLINT
      {"named_schema", "ns_table_1", "ns_index", "INDEX"}, // NOLINT
      {"named_schema", "ns_table_2","PRIMARY_KEY", "PRIMARY_KEY"} // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, expected);
  } else {
    // clang-format off
    auto expected =  ExpectedRows(results, {
      {"named_schema", "ns_table_1", "PRIMARY_KEY", "PRIMARY_KEY"},  // NOLINT
      {"named_schema", "ns_table_1", "ns_index", "INDEX"}, // NOLINT
      {"named_schema", "ns_table_2", "IDX_ns_table_2_key1_N_\\w{16}", "INDEX"}, // NOLINT
      {"named_schema", "ns_table_2","PRIMARY_KEY", "PRIMARY_KEY"} // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  }
}

TEST_P(InformationSchemaTest, DefaultIndexColumns) {
  // GSQL uses an empty string for the default schema and PG doesn't.
  std::string filter = "";
  if (GetParam() == database_api::DatabaseDialect::GOOGLE_STANDARD_SQL) {
    filter = "t.table_catalog = '' and ";
  } else {
    // TODO: value2 in cascade_child_by_value is a
    // null-filtered-column by WHERE syntax. This feature is not supported yet
    // in the emulator for either dialect so the emulator thinks value2 is
    // nullable when it's not. So we have to filter out this row until the
    // feature is supported. PG doesn't support the NULL_FILTERED clause for us
    // to use as an alternative, which is supported in GSQL.
    filter = "t.column_name <> 'value2' and ";
  }

  auto results = Query(absl::Substitute(
      R"(
      select
        t.table_catalog,
        t.table_schema,
        t.table_name,
        t.index_name,
        t.column_name,
        t.ordinal_position,
        t.column_ordering,
        t.is_nullable,
        t.spanner_type
      from
        information_schema.index_columns AS t
      where
        $0
        t.table_schema = '$1'
      order by
        t.table_name,
        t.index_name,
        t.ordinal_position
    )",
      filter, (GetParam() == POSTGRESQL ? "public" : "")));
  LogResults(results);
  if (GetParam() == POSTGRESQL) {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {TableCatalogForDialect(), "public", "base", "IDX_base_bool_value_key2_N_\\w{16}", "bool_value", 1, "ASC NULLS FIRST", "NO", "boolean"},  // NOLINT
      {TableCatalogForDialect(), "public", "base", "IDX_base_bool_value_key2_N_\\w{16}", "key2", 2, "ASC", "NO", "character varying(256)"},  // NOLINT
      {TableCatalogForDialect(), "public", "base", "PRIMARY_KEY", "key1", 1, "ASC", "NO", "bigint"},  // NOLINT
      {TableCatalogForDialect(), "public", "base", "PRIMARY_KEY", "key2", 2, "ASC", "NO", "character varying(256)"},  // NOLINT
      {TableCatalogForDialect(), "public", "base", "base_search_idx", "str_value_tokens", 1, Ns(), "YES", "spanner.tokenlist"},  // NOLINT
      {TableCatalogForDialect(), "public", "base", "base_search_idx", "key1", 2, "ASC", "NO", "bigint"},  // NOLINT
      {TableCatalogForDialect(), "public", "base", "base_search_idx", "int_value", 3, "ASC", "NO", "bigint"},  // NOLINT
      {TableCatalogForDialect(), "public", "base", "remote_index_int", "int_value", 1, "ASC", "NO", "bigint"},  // NOLINT
      {TableCatalogForDialect(), "public", "cascade_child", "IDX_cascade_child_child_key_value1_U_\\w{16}", "child_key", 1, "ASC", "NO", "boolean"},  // NOLINT
      {TableCatalogForDialect(), "public", "cascade_child", "IDX_cascade_child_child_key_value1_U_\\w{16}", "value1", 2, "ASC NULLS FIRST", "NO", "character varying(256)"},  // NOLINT
      {TableCatalogForDialect(), "public", "cascade_child", "PRIMARY_KEY", "key1", 1, "ASC", "NO", "bigint"},  // NOLINT
      {TableCatalogForDialect(), "public", "cascade_child", "PRIMARY_KEY", "key2", 2, "ASC", "NO", "character varying(256)"},  // NOLINT
      {TableCatalogForDialect(), "public", "cascade_child", "PRIMARY_KEY", "child_key", 3, "ASC", "NO", "boolean"},  // NOLINT
      {TableCatalogForDialect(), "public", "cascade_child", "cascade_child_by_value", "key1", 1, "ASC", "NO", "bigint"},  // NOLINT
      {TableCatalogForDialect(), "public", "cascade_child", "cascade_child_by_value", "key2", 2, "ASC", "NO", "character varying(256)"},  // NOLINT
      {TableCatalogForDialect(), "public", "cascade_child", "cascade_child_by_value", "value1", Ni(), Ns(), "NO", "character varying(256)"},  // NOLINT
      {TableCatalogForDialect(), "public", "filter_test", "PRIMARY_KEY", "k", 1, "ASC", "NO", "bigint"},  // NOLINT
      {TableCatalogForDialect(), "public", "filter_test", "idx_normal", "v1", 1, "ASC", "YES", "bigint"},  // NOLINT
      {TableCatalogForDialect(), "public", "filter_test", "idx_partial", "v1", 1, "ASC", "NO", "bigint"},  // NOLINT
      {TableCatalogForDialect(), "public", "filter_test", "idx_partial_multi", "v1", 1, "ASC", "NO", "bigint"},  // NOLINT
      {TableCatalogForDialect(), "public", "filter_test", "idx_partial_multi", "v2", 2, "ASC", "NO", "bigint"},  // NOLINT
      {TableCatalogForDialect(), "public", "no_action_child", "PRIMARY_KEY", "key1", 1, "ASC", "NO", "bigint"},  // NOLINT
      {TableCatalogForDialect(), "public", "no_action_child", "PRIMARY_KEY", "key2", 2, "ASC", "NO", "character varying(256)"},  // NOLINT
      {TableCatalogForDialect(), "public", "no_action_child", "PRIMARY_KEY", "child_key", 3, "ASC", "NO", "boolean"},  // NOLINT
      {TableCatalogForDialect(), "public", "no_action_child", "no_action_child_by_value", "value", 1, "ASC", "YES", "character varying"},  // NOLINT
      {TableCatalogForDialect(), "public", "npi_child", "PRIMARY_KEY", "key1", 1, "ASC", "NO", "bigint"},  // NOLINT
      {TableCatalogForDialect(), "public", "npi_child", "PRIMARY_KEY", "key2", 2, "ASC", "NO", "character varying(256)"},  // NOLINT
      {TableCatalogForDialect(), "public", "npi_child", "PRIMARY_KEY", "child_key", 3, "ASC", "NO", "boolean"},  // NOLINT
      {TableCatalogForDialect(), "public", "row_deletion_policy", "PRIMARY_KEY", "key", 1, "ASC", "NO", "bigint"},  // NOLINT
      {TableCatalogForDialect(), "public", "vector_table", "PRIMARY_KEY", "id", 1, "ASC", "NO", "bigint"},  // NOLINT
      {TableCatalogForDialect(), "public", "vector_table", "vec_index", "embedding", 1, Ns(), "NO", "real[] vector length 2"},  // NOLINT
    });
    // clang-format on
    // Remove the table_catalog column from the expected results since we don't
    // currently set that to its correct value for PG.
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    // clang-format off
    auto expected = ExpectedRows(results, {
        {"", "", "base", "IDX_base_bool_value_key2_N_\\w{16}", "bool_value", 1, "ASC", "NO", "BOOL"},  // NOLINT
        {"", "", "base", "IDX_base_bool_value_key2_N_\\w{16}", "key2", 2, "DESC", "NO", "STRING(256)"},  // NOLINT
        {"", "", "base", "PRIMARY_KEY", "key1", 1, "ASC", "YES", "INT64"},  // NOLINT
        {"", "", "base", "PRIMARY_KEY", "key2", 2, "DESC", "YES", "STRING(256)"},  // NOLINT
        {"", "", "base", "base_search_idx", "str_value_tokens", 1, Ns(), "YES", "TOKENLIST"},  // NOLINT
        {"", "", "base", "base_search_idx", "key1", 2, "ASC", "YES", "INT64"},  // NOLINT
        {"", "", "base", "base_search_idx", "int_value", 3, "ASC", "NO", "INT64"},  // NOLINT
        {"", "", "base", "remote_index_int", "int_value", 1, "ASC", "NO", "INT64"},  // NOLINT
        {"", "", "cascade_child", "IDX_cascade_child_child_key_value1_U_\\w{16}", "child_key", 1, "ASC", "NO", "BOOL"},  // NOLINT
        {"", "", "cascade_child", "IDX_cascade_child_child_key_value1_U_\\w{16}", "value1", 2, "ASC", "NO", "STRING(MAX)"},  // NOLINT
        {"", "", "cascade_child", "PRIMARY_KEY", "key1", 1, "ASC", "YES", "INT64"},  // NOLINT
        {"", "", "cascade_child", "PRIMARY_KEY", "key2", 2, "DESC", "YES", "STRING(256)"},  // NOLINT
        {"", "", "cascade_child", "PRIMARY_KEY", "child_key", 3, "ASC", "YES", "BOOL"},  // NOLINT
        {"", "", "cascade_child", "cascade_child_by_value", "value1", Ni(), Ns(), "NO", "STRING(MAX)"},  // NOLINT
        {"", "", "cascade_child", "cascade_child_by_value", "key1", 1, "ASC", "NO", "INT64"},  // NOLINT
        {"", "", "cascade_child", "cascade_child_by_value", "key2", 2, "DESC", "NO", "STRING(256)"},  // NOLINT
        {"", "", "cascade_child", "cascade_child_by_value", "value2", 3, "ASC", "NO", "BOOL"},  // NOLINT
        {"", "", "filter_test", "PRIMARY_KEY", "k", 1, "ASC", "YES", "INT64"},  // NOLINT
        {"", "", "filter_test", "idx_normal", "v1", 1, "ASC", "YES", "INT64"},  // NOLINT
        {"", "", "filter_test", "idx_partial", "v1", 1, "ASC", "NO", "INT64"},  // NOLINT
        {"", "", "filter_test", "idx_partial_multi", "v1", 1, "ASC", "NO", "INT64"},  // NOLINT
        {"", "", "filter_test", "idx_partial_multi", "v2", 2, "ASC", "NO", "INT64"},  // NOLINT
        {"", "", "no_action_child", "PRIMARY_KEY", "key1", 1, "ASC", "YES", "INT64"},  // NOLINT
        {"", "", "no_action_child", "PRIMARY_KEY", "key2", 2, "DESC", "YES", "STRING(256)"},  // NOLINT
        {"", "", "no_action_child", "PRIMARY_KEY", "child_key", 3, "ASC", "YES", "BOOL"},  // NOLINT
        {"", "", "no_action_child", "no_action_child_by_value", "value", 1, "ASC", "YES", "STRING(MAX)"},  // NOLINT
        {"", "", "npi_child", "PRIMARY_KEY", "key1", 1, "ASC", "YES", "INT64"},  // NOLINT
        {"", "", "npi_child", "PRIMARY_KEY", "key2", 2, "DESC", "YES", "STRING(256)"},  // NOLINT
        {"", "", "npi_child", "PRIMARY_KEY", "child_key", 3, "ASC", "YES", "BOOL"},  // NOLINT
        {"", "", "row_deletion_policy", "PRIMARY_KEY", "key", 1, "ASC", "YES", "INT64"},  // NOLINT
        {"", "", "edge_table", "PRIMARY_KEY", "FromId", 1, "ASC", "NO", "INT64"},  // NOLINT
        {"", "", "edge_table", "PRIMARY_KEY", "ToId", 2, "ASC", "NO", "INT64"},  // NOLINT
        {"", "", "node_table", "PRIMARY_KEY", "Id", 1, "ASC", "NO", "INT64"},  // NOLINT
        {"", "", "vector_table", "PRIMARY_KEY", "id", 1, "ASC", "YES", "INT64"},  // NOLINT
        {"", "", "vector_table", "vec_index", "embedding", 1, Ns(), "NO", "ARRAY<FLOAT32>(vector_length=>2)"},  // NOLINT
    });
    // clang-format on
    CheckResultsAgainstExpected(results, expected);
  }
}

TEST_P(InformationSchemaTest, NamedSchemaIndexColumns) {
  auto results = Query(R"(
      select
        t.table_schema,
        t.table_name,
        t.index_name,
        t.index_type
      from
        information_schema.index_columns AS t
      where
        t.table_schema = 'named_schema'
      order by
        t.table_name,
        t.index_name,
        t.ordinal_position
    )");
  LogResults(results);

  if (GetParam() == POSTGRESQL) {
    // clang-format off
  auto expected = ExpectedRows(results, {
      {"named_schema", "ns_table_1", "PRIMARY_KEY", "PRIMARY_KEY"},  // NOLINT
      {"named_schema", "ns_table_1", "ns_index", "INDEX"}, // NOLINT
      {"named_schema", "ns_table_2", "PRIMARY_KEY", "PRIMARY_KEY"} // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    // clang-format off
  auto expected = ExpectedRows(results, {
      {"named_schema", "ns_table_1", "PRIMARY_KEY", "PRIMARY_KEY"},  // NOLINT
      {"named_schema", "ns_table_1", "ns_index", "INDEX"}, // NOLINT
      {"named_schema", "ns_table_2", "IDX_ns_table_2_key1_N_\\w{16}", "INDEX"} ,// NOLINT
      {"named_schema", "ns_table_2", "PRIMARY_KEY", "PRIMARY_KEY"} // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  }
}

TEST_P(InformationSchemaTest, DefaultDatabaseOptions) {
  auto results = Query(R"(
      select
        t.option_name,
        t.option_type,
        t.option_value
      from
        information_schema.database_options AS t
      where
        t.option_name = 'columnar_policy' OR
        t.option_name = 'database_dialect' OR
        t.option_name = 'default_sequence_kind' OR
        t.option_name = 'version_retention_period' OR
        t.option_name = 'default_transaction_isolation' OR
        t.option_name = 'default_read_lock_mode'
      order by
        t.option_name
    )");
  LogResults(results);
  std::string type =
      (GetParam() == POSTGRESQL) ? "character varying" : "STRING";
  // clang-format off
  auto expected = std::vector<ValueRow>({
    {"columnar_policy", type, "enabled"},  // NOLINT
    {"database_dialect", type, database_api::DatabaseDialect_Name(GetParam())},  // NOLINT
    {"default_read_lock_mode", type, "optimistic"},  // NOLINT
    {"default_sequence_kind", type, "bit_reversed_positive"},  // NOLINT
    {"default_transaction_isolation", type, "repeatable read"},  // NOLINT
    {"version_retention_period", type, "2h"},  // NOLINT
  });
  // clang-format on
  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

TEST_P(InformationSchemaTest, IdentityColumns) {
  auto results = Query(R"(
      select
        t.column_name,
        t.is_identity,
        t.identity_generation,
        t.identity_kind,
        t.identity_start_with_counter,
        t.identity_skip_range_min,
        t.identity_skip_range_max
      from
        information_schema.columns AS t
      where
        t.table_name = 'base' AND
        (t.column_name = 'identity_no_params_col' OR t.column_name = 'identity_col')
      order by
        t.column_name
    )");
  LogResults(results);
  // clang-format off
  auto expected = std::vector<ValueRow>({
    {"identity_col", "YES", "BY DEFAULT", "BIT_REVERSED_POSITIVE_SEQUENCE", "1111", "2222", "3333"},  // NOLINT
    {"identity_no_params_col", "YES", "BY DEFAULT", Ns(), Ns(), Ns(), Ns()},
  });
  // clang-format on
  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

TEST_P(InformationSchemaTest, OnUpdateColumns) {
  auto results = Query(R"(
      select
        t.column_name,
        t.on_update_expression
      from
        information_schema.columns AS t
      where
        t.table_name = 'base' AND
        (t.column_name = 'timestamp_value' OR t.column_name = 'on_update_col')
      order by
        t.column_name
    )");
  LogResults(results);
  // clang-format off
  auto expected = std::vector<ValueRow>({
    {"on_update_col", "(?i).*PENDING_COMMIT_TIMESTAMP.*"},  // NOLINT
    {"timestamp_value", Ns()},
  });
  // clang-format on
  EXPECT_THAT(results, IsOkAndHoldsRows(ExpectedRows(results, expected)));
}

TEST_P(InformationSchemaTest, DefaultColumnOptions) {
  std::string catalog = TableCatalogForDialect();
  std::string schema = GetParam() == POSTGRESQL ? "public" : "";
  auto results = Query(R"(
      select
        t.table_catalog,
        t.table_schema,
        t.table_name,
        t.column_name,
        t.option_name,
        t.option_type,
        t.option_value
      from
        information_schema.column_options AS t
      where
        t.option_value != 'default'
      order by
        t.table_name,
        t.column_name,
        t.option_name
    )");
  LogResults(results);
  auto expected = std::vector<ValueRow>({
      {catalog, schema, "base", "on_update_col", "allow_commit_timestamp",
       GetParam() == POSTGRESQL ? "boolean" : "BOOL", "TRUE"},  // NOLINT
      {catalog, schema, "base", "timestamp_value", "allow_commit_timestamp",
       GetParam() == POSTGRESQL ? "boolean" : "BOOL", "TRUE"},  // NOLINT
  });
  // clang-format on
  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

TEST_P(InformationSchemaTest, DefaultTableConstraints) {
  std::string default_schema = "";
  std::string constraint_catalog_col = "";
  std::string table_catalog_col = "";
  if (GetParam() == POSTGRESQL) {
    default_schema = "public";
    // We don't include the catalog columns as the name is different between
    // production and the emulator due to the emulator information schema
    // catalog not having access to the database name.
  } else {
    constraint_catalog_col = "t.constraint_catalog,";
    table_catalog_col = "t.table_catalog,";
  }

  auto results = Query(absl::Substitute(R"(
      select
        $0
        t.constraint_schema,
        t.constraint_name,
        $1
        t.table_schema,
        t.table_name,
        t.constraint_type,
        t.is_deferrable,
        t.initially_deferred,
        t.enforced
      from
        information_schema.table_constraints as t
      where
        t.constraint_schema = '$2'
      order by
        t.constraint_name
  )",
                                        constraint_catalog_col,
                                        table_catalog_col, default_schema));
  LogResults(results);
  if (GetParam() == POSTGRESQL) {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {"public", "CK_IS_NOT_NULL_base_bool_array", "public", "base", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "CK_IS_NOT_NULL_base_int_value", "public", "base", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "CK_IS_NOT_NULL_base_key1", "public", "base", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "CK_IS_NOT_NULL_base_key2", "public", "base", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "CK_IS_NOT_NULL_cascade_child_child_key", "public", "cascade_child", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "CK_IS_NOT_NULL_cascade_child_key1", "public", "cascade_child", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "CK_IS_NOT_NULL_cascade_child_key2", "public", "cascade_child", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "CK_IS_NOT_NULL_cascade_child_value1", "public", "cascade_child", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "CK_IS_NOT_NULL_filter_test_k", "public", "filter_test", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "CK_IS_NOT_NULL_no_action_child_child_key", "public", "no_action_child", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "CK_IS_NOT_NULL_no_action_child_key1", "public", "no_action_child", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "CK_IS_NOT_NULL_no_action_child_key2", "public", "no_action_child", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "CK_IS_NOT_NULL_npi_child_child_key", "public", "npi_child", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "CK_IS_NOT_NULL_npi_child_key1", "public", "npi_child", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "CK_IS_NOT_NULL_npi_child_key2", "public", "npi_child", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "CK_IS_NOT_NULL_row_deletion_policy_key", "public", "row_deletion_policy", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "CK_IS_NOT_NULL_vector_table_id", "public", "vector_table", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "CK_base_\\w{16}_1", "public", "base", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "IDX_cascade_child_child_key_value1_U_\\w{16}", "public", "cascade_child", "UNIQUE", "NO", "NO", "YES"},  // NOLINT
      {"public", "PK_base", "public", "base", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"public", "PK_cascade_child", "public", "cascade_child", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"public", "PK_filter_test", "public", "filter_test", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"public", "PK_no_action_child", "public", "no_action_child", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"public", "PK_npi_child", "public", "npi_child", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"public", "PK_row_deletion_policy", "public", "row_deletion_policy", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"public", "PK_vector_table", "public", "vector_table", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"public", "check_constraint_name", "public", "base", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"public", "fk_base_cascade_child", "public", "base", "FOREIGN KEY", "NO", "NO", "YES"},  // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    auto expected = ExpectedRows(
        results,
        {
            {"", "", "CK_IS_NOT_NULL_base_bool_array", "", "", "base", "CHECK",
             "NO", "NO", "YES"},  // NOLINT
            {"", "", "CK_IS_NOT_NULL_base_int_value", "", "", "base", "CHECK",
             "NO", "NO", "YES"},  // NOLINT
            {"", "", "CK_IS_NOT_NULL_cascade_child_value1", "", "",
             "cascade_child", "CHECK", "NO", "NO", "YES"},  // NOLINT
            {"", "", "CK_base_\\w{16}_1", "", "", "base", "CHECK", "NO", "NO",
             "YES"},  // NOLINT
            {"", "", "IDX_cascade_child_child_key_value1_U_\\w{16}", "", "",
             "cascade_child", "UNIQUE", "NO", "NO", "YES"},  // NOLINT
            {"", "", "PK_base", "", "", "base", "PRIMARY KEY", "NO", "NO",
             "YES"},  // NOLINT
            {"", "", "PK_cascade_child", "", "", "cascade_child", "PRIMARY KEY",
             "NO", "NO", "YES"},  // NOLINT
            {"", "", "PK_filter_test", "", "", "filter_test", "PRIMARY KEY",
             "NO", "NO", "YES"},  // NOLINT
            {"", "", "PK_no_action_child", "", "", "no_action_child",
             "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
            {"", "", "PK_npi_child", "", "", "npi_child", "PRIMARY KEY", "NO",
             "NO", "YES"},  // NOLINT
            {"", "", "PK_row_deletion_policy", "", "", "row_deletion_policy",
             "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
            {"", "", "check_constraint_name", "", "", "base", "CHECK", "NO",
             "NO", "YES"},  // NOLINT
            {"", "", "fk_base_cascade_child", "", "", "base", "FOREIGN KEY",
             "NO", "NO", "YES"},  // NOLINT
            {"", "", "CK_IS_NOT_NULL_edge_table_FromId", "", "", "edge_table",
             "CHECK", "NO", "NO", "YES"},  // NOLINT
            {"", "", "CK_IS_NOT_NULL_edge_table_ToId", "", "", "edge_table",
             "CHECK", "NO", "NO", "YES"},  // NOLINT
            {"", "", "CK_IS_NOT_NULL_node_table_Id", "", "", "node_table",
             "CHECK", "NO", "NO", "YES"},  // NOLINT
            {"", "", "PK_edge_table", "", "", "edge_table", "PRIMARY KEY", "NO",
             "NO", "YES"},  // NOLINT
            {"", "", "PK_node_table", "", "", "node_table", "PRIMARY KEY", "NO",
             "NO", "YES"},  // NOLINT
            {"", "", "PK_vector_table", "", "", "vector_table", "PRIMARY KEY",
             "NO", "NO", "YES"},  // NOLINT
        });
    // clang-format off
    // clang-format on
    CheckResultsAgainstExpected(results, expected);
  }
}

TEST_P(InformationSchemaTest, NamedSchemaTableConstraints) {
  auto results = Query(R"(
      select
        t.table_schema,
        t.table_name,
        t.constraint_type,
        t.is_deferrable,
        t.initially_deferred,
        t.enforced
      from
        information_schema.table_constraints as t
      where
        t.table_schema = 'named_schema'
      order by
        t.constraint_name
  )");
  LogResults(results);
  if (GetParam() == POSTGRESQL) {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {"named_schema", "ns_table_1", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"named_schema", "ns_table_2", "CHECK", "NO", "NO", "YES"},  // NOLINT
      {"named_schema", "ns_table_1", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"named_schema", "ns_table_2", "PRIMARY KEY", "NO", "NO", "YES"},  // NOLINT
      {"named_schema", "ns_table_2", "FOREIGN KEY", "NO", "NO", "YES"},  // NOLINT
      {"named_schema", "ns_table_2", "FOREIGN KEY", "NO", "NO", "YES"},  // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {"named_schema", "ns_table_1", "PRIMARY KEY", "NO", "NO", "YES"}, // NOLINT
      {"named_schema", "ns_table_2", "PRIMARY KEY", "NO", "NO", "YES"}, // NOLINT
      {"named_schema", "ns_table_2", "FOREIGN KEY", "NO", "NO", "YES"}, // NOLINT
      {"named_schema", "ns_table_2", "FOREIGN KEY", "NO", "NO", "YES"}, // NOLINT
    });

    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  }
}

TEST_P(InformationSchemaTest, DefaultConstraintTableUsage) {
  std::string schema = "";
  std::string table_catalog_col = "";
  std::string constraint_catalog_col = "";
  if (GetParam() == POSTGRESQL) {
    schema = "public";
    // We don't include the catalog columns as the name is different between
    // production and the emulator due to the emulator information schema
    // catalog not having access to the database name.
  } else {
    table_catalog_col = "t.table_catalog,";
    constraint_catalog_col = "t.constraint_catalog,";
  }

  auto results = Query(absl::Substitute(R"(
      select
        $0
        t.table_schema,
        t.table_name,
        $1
        t.constraint_schema,
        t.constraint_name
      from
        information_schema.constraint_table_usage as t
      where
        t.table_schema = '$2'
      order by
        t.table_name,
        t.constraint_name
  )",
                                        table_catalog_col,
                                        constraint_catalog_col, schema));
  LogResults(results);

  if (GetParam() == POSTGRESQL) {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {schema, "base", schema, "PK_base"},  // NOLINT
      {schema, "cascade_child", schema, "IDX_cascade_child_child_key_value1_U_\\w{16}"},  // NOLINT
      {schema, "cascade_child", schema, "PK_cascade_child"},  // NOLINT
      {schema, "cascade_child", schema, "fk_base_cascade_child"},  // NOLINT
      {schema, "filter_test", schema, "PK_filter_test"},  // NOLINT
      {schema, "no_action_child", schema, "PK_no_action_child"},  // NOLINT
      {schema, "npi_child", schema, "PK_npi_child"},  // NOLINT
      {schema, "row_deletion_policy", schema, "PK_row_deletion_policy"},  // NOLINT
      {schema, "vector_table", schema, "PK_vector_table"},  // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {"", "", "base", "", "", "CK_IS_NOT_NULL_base_bool_array"},  // NOLINT
      {"", "", "base", "", "", "CK_IS_NOT_NULL_base_int_value"},  // NOLINT
      {"", "", "base", "", "", "CK_base_\\w{16}_1"},  // NOLINT
      {"", "", "base", "", "", "PK_base"},  // NOLINT
      {"", "", "base", "", "", "check_constraint_name"},  // NOLINT
      {"", "", "cascade_child", "", "", "CK_IS_NOT_NULL_cascade_child_value1"},  // NOLINT
      {"", "", "cascade_child", "", "", "IDX_cascade_child_child_key_value1_U_\\w{16}"},  // NOLINT
      {"", "", "cascade_child", "", "", "PK_cascade_child"},  // NOLINT
      {"", "", "cascade_child", "", "", "fk_base_cascade_child"},  // NOLINT
      {"", "", "filter_test", "", "", "PK_filter_test"},  // NOLINT
      {"", "", "no_action_child", "", "", "PK_no_action_child"},  // NOLINT
      {"", "", "npi_child", "", "", "PK_npi_child"},  // NOLINT
      {"", "", "row_deletion_policy", "", "", "PK_row_deletion_policy"},  // NOLINT
      {"", "", "vector_table", "", "", "PK_vector_table"},  // NOLINT
      {"", "", "edge_table", "", "", "CK_IS_NOT_NULL_edge_table_FromId"},  // NOLINT
      {"", "", "edge_table", "", "", "CK_IS_NOT_NULL_edge_table_ToId"},  // NOLINT
      {"", "", "edge_table", "", "", "PK_edge_table"},  // NOLINT
      {"", "", "node_table", "", "", "CK_IS_NOT_NULL_node_table_Id"},  // NOLINT
      {"", "", "node_table", "", "", "PK_node_table"},  // NOLINT
    });
    // clang-format on
    CheckResultsAgainstExpected(results, expected);
  }
}

TEST_P(InformationSchemaTest, NamedSchemaConstraintTableUsage) {
  std::string table_catalog_col = "";
  std::string constraint_catalog_col = "";
  if (GetParam() != POSTGRESQL) {
    table_catalog_col = "t.table_catalog,";
    constraint_catalog_col = "t.constraint_catalog,";
  }

  auto results =
      Query(absl::Substitute(R"(
      select
        $0
        t.table_schema,
        t.table_name,
        $1
        t.constraint_schema,
        t.constraint_name
      from
        information_schema.constraint_table_usage as t
      where
        t.table_schema = 'named_schema'
      order by
        t.table_name,
        t.constraint_name
  )",
                             table_catalog_col, constraint_catalog_col));

  LogResults(results);
  if (GetParam() == POSTGRESQL) {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {"named_schema", "ns_table_1", "named_schema", "PK_ns_table_1"},  // NOLINT
      {"named_schema", "ns_table_1", "named_schema", "fk_ns_table_2_delete_cascade"},  // NOLINT
      {"named_schema", "ns_table_2", "named_schema", "PK_ns_table_2"},  // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {"", "named_schema", "ns_table_1", "", "named_schema", "PK_ns_table_1"}, // NOLINT
      {"", "named_schema", "ns_table_1", "", "named_schema", "fk_ns_table_2_delete_cascade"}, // NOLINT
      {"", "named_schema", "ns_table_2", "", "named_schema", "PK_ns_table_2"} // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  }
}

TEST_P(InformationSchemaTest, DefaultReferentialConstraints) {
  std::string schema = "";
  std::string constraint_catalog_col = "";
  std::string unique_constraint_catalog_col = "";
  if (GetParam() == POSTGRESQL) {
    schema = "public";
    // Since we don't set the catalog name to the value expected by PG due to
    // the database name not being available to the information schema catalog
    // that populates the data, we exclude these two columns from the PG
    // query.
  } else {
    constraint_catalog_col = "t.constraint_catalog,";
    unique_constraint_catalog_col = "t.unique_constraint_catalog,";
  }

  auto results = Query(absl::Substitute(
      R"(
      select
        $0
        t.constraint_schema,
        t.constraint_name,
        $1
        t.unique_constraint_schema,
        t.unique_constraint_name,
        t.match_option,
        t.update_rule,
        t.delete_rule,
        t.spanner_state
      from
        information_schema.referential_constraints as t
      where
        t.constraint_schema = '$2'
      order by
        t.constraint_name
  )",
      constraint_catalog_col, unique_constraint_catalog_col, schema));
  LogResults(results);

  if (GetParam() == POSTGRESQL) {
    // clang-format off
    auto expected = ExpectedRows(results, {
        {schema, "fk_base_cascade_child", schema, "IDX_cascade_child_child_key_value1_U_\\w{16}", "NONE", "NO ACTION", "NO ACTION", "COMMITTED"},  // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    // clang-format off
    auto expected = ExpectedRows(results, {
        {"", schema, "fk_base_cascade_child", "", schema, "IDX_cascade_child_child_key_value1_U_\\w{16}", "SIMPLE", "NO ACTION", "NO ACTION", "COMMITTED"},  // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  }
}

TEST_P(InformationSchemaTest, NamedSchemaReferentialConstraints) {
  std::string constraint_catalog_col = "t.constraint_catalog,";
  std::string unique_constraint_catalog_col = "t.unique_constraint_catalog,";
  if (GetParam() == POSTGRESQL) {
    constraint_catalog_col = "";
    unique_constraint_catalog_col = "";
  }
  auto results = Query(absl::Substitute(
      R"(
      select
        $0
        t.constraint_schema,
        t.constraint_name,
        $1
        t.unique_constraint_schema,
        t.unique_constraint_name,
        t.match_option,
        t.update_rule,
        t.delete_rule,
        t.spanner_state
      from
        information_schema.referential_constraints as t
      where
        t.constraint_schema = 'named_schema'
      order by
        t.constraint_name
  )",
      constraint_catalog_col, unique_constraint_catalog_col));

  LogResults(results);
  if (GetParam() == POSTGRESQL) {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {"named_schema", "fk_ns_table_2", "named_schema2", "PK_ns_table_1", "NONE", "NO ACTION", "NO ACTION", "COMMITTED"},  // NOLINT
      {"named_schema", "fk_ns_table_2_delete_cascade", "named_schema", "PK_ns_table_1", "NONE", "NO ACTION", "CASCADE", "COMMITTED"},  // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {"","named_schema", "fk_ns_table_2", "", "named_schema2", "PK_ns_table_1", "SIMPLE", "NO ACTION", "NO ACTION", "COMMITTED"},  // NOLINT
      {"", "named_schema", "fk_ns_table_2_delete_cascade", "", "named_schema", "PK_ns_table_1", "SIMPLE", "NO ACTION", "CASCADE", "COMMITTED"},  // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  }
}

TEST_P(InformationSchemaTest, CrossSchemaForeignKey) {
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK(SetSchema({R"(CREATE TABLE t (id VARCHAR(255) PRIMARY KEY))",
                         R"(CREATE SCHEMA s)",
                         R"(CREATE TABLE s.f (
            id VARCHAR(255) PRIMARY KEY,
            t_id VARCHAR(255),
            CONSTRAINT fk_t FOREIGN KEY (t_id) REFERENCES t(id))
        )"}));
  } else {
    GOOGLESQL_ASSERT_OK(SetSchema({R"(CREATE TABLE t (id STRING(MAX)) PRIMARY KEY(id))",
                         R"(CREATE SCHEMA s)",
                         R"(CREATE TABLE s.f (
            id STRING(MAX),
            t_id STRING(MAX),
            CONSTRAINT fk_t FOREIGN KEY (t_id) REFERENCES t(id)
          ) PRIMARY KEY (id))"}));
  }

  auto results = Query(R"(
      SELECT constraint_schema, unique_constraint_schema
      FROM information_schema.referential_constraints
      WHERE constraint_name = 'fk_t')");

  if (GetParam() == POSTGRESQL) {
    EXPECT_THAT(results, IsOkAndHoldsRows({{"s", "public"}}));
  } else {
    EXPECT_THAT(results, IsOkAndHoldsRows({{"s", ""}}));
  }
}

TEST_P(InformationSchemaTest, DefaultKeyColumnUsage) {
  std::string schema = "";
  std::string constraint_catalog_col = "";
  std::string table_catalog_col = "";
  if (GetParam() == POSTGRESQL) {
    schema = "public";
    // We currently don't store the correct value for the catalog name in PG
    // as the emulator information schema doesn't have access to the database
    // name when populating the information schema tables. So we don't query
    // these columns in PG.
  } else {
    constraint_catalog_col = "t.constraint_catalog,";
    table_catalog_col = "t.table_catalog,";
  }

  auto results = Query(absl::Substitute(R"(
      select
        $0
        t.constraint_schema,
        t.constraint_name,
        $1
        t.table_schema,
        t.table_name,
        t.column_name,
        t.ordinal_position,
        t.position_in_unique_constraint
      from
        information_schema.key_column_usage as t
      where
        t.constraint_schema = '$2'
      order by
        t.constraint_name,
        t.table_name,
        t.ordinal_position
  )",
                                        constraint_catalog_col,
                                        table_catalog_col, schema));
  LogResults(results);

  if (GetParam() == POSTGRESQL) {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {schema, "IDX_cascade_child_child_key_value1_U_\\w{16}", schema, "cascade_child", "child_key", 1, Ni()},  // NOLINT
      {schema, "IDX_cascade_child_child_key_value1_U_\\w{16}", schema, "cascade_child", "value1", 2, Ni()},  // NOLINT
      {schema, "PK_base", schema, "base", "key1", 1, Ni()},  // NOLINT
      {schema, "PK_base", schema, "base", "key2", 2, Ni()},  // NOLINT
      {schema, "PK_cascade_child", schema, "cascade_child", "key1", 1, Ni()},  // NOLINT
      {schema, "PK_cascade_child", schema, "cascade_child", "key2", 2, Ni()},  // NOLINT
      {schema, "PK_cascade_child", schema, "cascade_child", "child_key", 3, Ni()},  // NOLINT
      {schema, "PK_filter_test", schema, "filter_test", "k", 1, Ni()},  // NOLINT
      {schema, "PK_no_action_child", schema, "no_action_child", "key1", 1, Ni()},  // NOLINT
      {schema, "PK_no_action_child", schema, "no_action_child", "key2", 2, Ni()},  // NOLINT
      {schema, "PK_no_action_child", schema, "no_action_child", "child_key", 3, Ni()},  // NOLINT
      {schema, "PK_npi_child", schema, "npi_child", "key1", 1, Ni()},  // NOLINT
      {schema, "PK_npi_child", schema, "npi_child", "key2", 2, Ni()},  // NOLINT
      {schema, "PK_npi_child", schema, "npi_child", "child_key", 3, Ni()},  // NOLINT
      {schema, "PK_row_deletion_policy", schema, "row_deletion_policy", "key", 1, Ni()},  // NOLINT
      {schema, "PK_vector_table", schema, "vector_table", "id", 1, Ni()},  // NOLINT
      {schema, "fk_base_cascade_child", schema, "base", "bool_value", 1, 1},  // NOLINT
      {schema, "fk_base_cascade_child", schema, "base", "key2", 2, 2},  // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {"", "", "IDX_cascade_child_child_key_value1_U_\\w{16}", "", "", "cascade_child", "child_key", 1, Ni()},  // NOLINT
      {"", "", "IDX_cascade_child_child_key_value1_U_\\w{16}", "", "", "cascade_child", "value1", 2, Ni()},  // NOLINT
      {"", "", "PK_base", "", "", "base", "key1", 1, Ni()},  // NOLINT
      {"", "", "PK_base", "", "", "base", "key2", 2, Ni()},  // NOLINT
      {"", "", "PK_cascade_child", "", "", "cascade_child", "key1", 1, Ni()},  // NOLINT
      {"", "", "PK_cascade_child", "", "", "cascade_child", "key2", 2, Ni()},  // NOLINT
      {"", "", "PK_cascade_child", "", "", "cascade_child", "child_key", 3, Ni()},  // NOLINT
      {"", "", "PK_filter_test", "", "", "filter_test", "k", 1, Ni()},  // NOLINT
      {"", "", "PK_no_action_child", "", "", "no_action_child", "key1", 1, Ni()},  // NOLINT
      {"", "", "PK_no_action_child", "", "", "no_action_child", "key2", 2, Ni()},  // NOLINT
      {"", "", "PK_no_action_child", "", "", "no_action_child", "child_key", 3, Ni()},  // NOLINT
      {"", "", "PK_npi_child", "", "", "npi_child", "key1", 1, Ni()},  // NOLINT
      {"", "", "PK_npi_child", "", "", "npi_child", "key2", 2, Ni()},  // NOLINT
      {"", "", "PK_npi_child", "", "", "npi_child", "child_key", 3, Ni()},  // NOLINT
      {"", "", "PK_row_deletion_policy", "", "", "row_deletion_policy", "key", 1, Ni()},  // NOLINT
      {"", "", "fk_base_cascade_child", "", "", "base", "bool_value", 1, 1},  // NOLINT
      {"", "", "fk_base_cascade_child", "", "", "base", "key2", 2, 2},  // NOLINT
      {"", "", "PK_edge_table", "", "", "edge_table", "FromId", 1, Ni()},  // NOLINT
      {"", "", "PK_edge_table", "", "", "edge_table", "ToId", 2, Ni()},  // NOLINT
      {"", "", "PK_node_table", "", "", "node_table", "Id", 1, Ni()},  // NOLINT
      {"", "", "PK_vector_table", "", "", "vector_table", "id", 1, Ni()},  // NOLINT
    });
    // clang-format on
    CheckResultsAgainstExpected(results, expected);
  }
}

TEST_P(InformationSchemaTest, NamedSchemaKeyColumnUsage) {
  std::string constraint_catalog_col = "";
  std::string table_catalog_col = "";
  if (GetParam() != POSTGRESQL) {
    constraint_catalog_col = "t.constraint_catalog,";
    table_catalog_col = "t.table_catalog,";
  }
  auto results =
      Query(absl::Substitute(R"(
      select
        $0
        t.constraint_schema,
        t.constraint_name,
        $1
        t.table_schema,
        t.table_name,
        t.column_name,
        t.ordinal_position,
        t.position_in_unique_constraint
      from
        information_schema.key_column_usage as t
      where
        t.constraint_schema = 'named_schema'
      order by
        t.constraint_name,
        t.table_name,
        t.ordinal_position
  )",
                             constraint_catalog_col, table_catalog_col));

  LogResults(results);
  if (GetParam() == POSTGRESQL) {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {"named_schema", "PK_ns_table_1", "named_schema", "ns_table_1", "key1", 1, Ni()},  // NOLINT
      {"named_schema", "PK_ns_table_2", "named_schema", "ns_table_2", "key1", 1, Ni()}, // NOLINT
      {"named_schema", "fk_ns_table_2", "named_schema", "ns_table_2", "key1", 1, 1},  // NOLINT
      {"named_schema", "fk_ns_table_2_delete_cascade", "named_schema", "ns_table_2", "key1", 1, 1},  // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {"", "named_schema", "PK_ns_table_1", "", "named_schema", "ns_table_1", "key1", 1, Ni()},  // NOLINT
      {"", "named_schema", "PK_ns_table_2", "","named_schema", "ns_table_2", "key1", 1, Ni()}, // NOLINT
      {"", "named_schema", "fk_ns_table_2", "", "named_schema", "ns_table_2", "key1", 1, 1},  // NOLINT
      {"", "named_schema", "fk_ns_table_2_delete_cascade", "", "named_schema", "ns_table_2", "key1", 1, 1},  // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  }
}

TEST_P(InformationSchemaTest, DefaultConstraintColumnUsage) {
  std::string schema = "";
  std::string table_catalog_col = "";
  std::string constraint_catalog_col = "";
  if (GetParam() == POSTGRESQL) {
    schema = "public";
    // We currently don't store the correct value for the catalog name in PG
    // as the emulator information schema doesn't have access to the database
    // name when populating the information schema tables. So we don't query
    // these columns in PG.
  } else {
    table_catalog_col = "t.table_catalog,";
    constraint_catalog_col = "t.constraint_catalog,";
  }
  auto results = Query(absl::Substitute(R"(
      select
        $0
        t.table_schema,
        t.table_name,
        t.column_name,
        $1
        t.constraint_schema,
        t.constraint_name
      from
        information_schema.constraint_column_usage as t
      where
        t.table_schema = '$2'
      order by
        t.table_name,
        t.column_name,
        t.constraint_name
  )",
                                        table_catalog_col,
                                        constraint_catalog_col, schema));
  LogResults(results);

  if (GetParam() == POSTGRESQL) {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {schema, "base", "bool_array", schema, "CK_IS_NOT_NULL_base_bool_array"},  // NOLINT
      {schema, "base", "int_value", schema, "CK_IS_NOT_NULL_base_int_value"},  // NOLINT
      {schema, "base", "int_value", schema, "CK_base_\\w{16}_1"},  // NOLINT
      {schema, "base", "int_value", schema, "check_constraint_name"},  // NOLINT
      {schema, "base", "key1", schema, "CK_IS_NOT_NULL_base_key1"},  // NOLINT
      {schema, "base", "key1", schema, "PK_base"},  // NOLINT
      {schema, "base", "key2", schema, "CK_IS_NOT_NULL_base_key2"},  // NOLINT
      {schema, "base", "key2", schema, "PK_base"},  // NOLINT
      {schema, "cascade_child", "child_key", schema, "CK_IS_NOT_NULL_cascade_child_child_key"},  // NOLINT
      {schema, "cascade_child", "child_key", schema, "IDX_cascade_child_child_key_value1_U_\\w{16}"},  // NOLINT
      {schema, "cascade_child", "child_key", schema, "PK_cascade_child"},  // NOLINT
      {schema, "cascade_child", "child_key", schema, "fk_base_cascade_child"},  // NOLINT
      {schema, "cascade_child", "key1", schema, "CK_IS_NOT_NULL_cascade_child_key1"},  // NOLINT
      {schema, "cascade_child", "key1", schema, "PK_cascade_child"},  // NOLINT
      {schema, "cascade_child", "key2", schema, "CK_IS_NOT_NULL_cascade_child_key2"},  // NOLINT
      {schema, "cascade_child", "key2", schema, "PK_cascade_child"},  // NOLINT
      {schema, "cascade_child", "value1", schema, "CK_IS_NOT_NULL_cascade_child_value1"},  // NOLINT
      {schema, "cascade_child", "value1", schema, "IDX_cascade_child_child_key_value1_U_\\w{16}"},  // NOLINT
      {schema, "cascade_child", "value1", schema, "fk_base_cascade_child"},  // NOLINT
      {schema, "filter_test", "k", schema, "CK_IS_NOT_NULL_filter_test_k"},  // NOLINT
      {schema, "filter_test", "k", schema, "PK_filter_test"},  // NOLINT
      {schema, "no_action_child", "child_key", schema, "CK_IS_NOT_NULL_no_action_child_child_key"},  // NOLINT
      {schema, "no_action_child", "child_key", schema, "PK_no_action_child"},  // NOLINT
      {schema, "no_action_child", "key1", schema, "CK_IS_NOT_NULL_no_action_child_key1"},  // NOLINT
      {schema, "no_action_child", "key1", schema, "PK_no_action_child"},  // NOLINT
      {schema, "no_action_child", "key2", schema, "CK_IS_NOT_NULL_no_action_child_key2"},  // NOLINT
      {schema, "no_action_child", "key2", schema, "PK_no_action_child"},  // NOLINT
      {schema, "npi_child", "child_key", schema, "CK_IS_NOT_NULL_npi_child_child_key"},  // NOLINT
      {schema, "npi_child", "child_key", schema, "PK_npi_child"},  // NOLINT
      {schema, "npi_child", "key1", schema, "CK_IS_NOT_NULL_npi_child_key1"},  // NOLINT
      {schema, "npi_child", "key1", schema, "PK_npi_child"},  // NOLINT
      {schema, "npi_child", "key2", schema, "CK_IS_NOT_NULL_npi_child_key2"},  // NOLINT
      {schema, "npi_child", "key2", schema, "PK_npi_child"},  // NOLINT
      {schema, "row_deletion_policy", "key", schema, "CK_IS_NOT_NULL_row_deletion_policy_key"},  // NOLINT
      {schema, "row_deletion_policy", "key", schema, "PK_row_deletion_policy"},  // NOLINT
      {schema, "vector_table", "id", schema, "CK_IS_NOT_NULL_vector_table_id"},  // NOLINT
      {schema, "vector_table", "id", schema, "PK_vector_table"},  // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    // clang-format off
    auto expected = ExpectedRows(results, std::vector<ValueRow>{
      {"", "", "base", "bool_array", "", "", "CK_IS_NOT_NULL_base_bool_array"},  // NOLINT
      {"", "", "base", "int_value", "", "", "CK_IS_NOT_NULL_base_int_value"},  // NOLINT
      {"", "", "base", "int_value", "", "", "CK_base_\\w{16}_1"},  // NOLINT
      {"", "", "base", "int_value", "", "", "check_constraint_name"},  // NOLINT
      {"", "", "base", "key1", "", "", "PK_base"},  // NOLINT
      {"", "", "base", "key2", "", "", "PK_base"},  // NOLINT
      {"", "", "cascade_child", "child_key", "", "", "IDX_cascade_child_child_key_value1_U_\\w{16}"},  // NOLINT
      {"", "", "cascade_child", "child_key", "", "", "PK_cascade_child"},  // NOLINT
      {"", "", "cascade_child", "child_key", "", "", "fk_base_cascade_child"},  // NOLINT
      {"", "", "cascade_child", "key1", "", "", "PK_cascade_child"},  // NOLINT
      {"", "", "cascade_child", "key2", "", "", "PK_cascade_child"},  // NOLINT
      {"", "", "cascade_child", "value1", "", "", "CK_IS_NOT_NULL_cascade_child_value1"},  // NOLINT
      {"", "", "cascade_child", "value1", "", "", "IDX_cascade_child_child_key_value1_U_\\w{16}"},  // NOLINT
      {"", "", "cascade_child", "value1", "", "", "fk_base_cascade_child"},  // NOLINT
      {"", "", "filter_test", "k", "", "", "PK_filter_test"},  // NOLINT
      {"", "", "no_action_child", "child_key", "", "", "PK_no_action_child"},  // NOLINT
      {"", "", "no_action_child", "key1", "", "", "PK_no_action_child"},  // NOLINT
      {"", "", "no_action_child", "key2", "", "", "PK_no_action_child"},  // NOLINT
      {"", "", "npi_child", "child_key", "", "", "PK_npi_child"},  // NOLINT
      {"", "", "npi_child", "key1", "", "", "PK_npi_child"},  // NOLINT
      {"", "", "npi_child", "key2", "", "", "PK_npi_child"},  // NOLINT
      {"", "", "row_deletion_policy", "key", "", "", "PK_row_deletion_policy"},  // NOLINT
      {"", "", "edge_table", "FromId", "", "", "CK_IS_NOT_NULL_edge_table_FromId"},  // NOLINT
      {"", "", "edge_table", "FromId", "", "", "PK_edge_table"},  // NOLINT
      {"", "", "edge_table", "ToId", "", "", "CK_IS_NOT_NULL_edge_table_ToId"},  // NOLINT
      {"", "", "edge_table", "ToId", "", "", "PK_edge_table"},  // NOLINT
      {"", "", "node_table", "Id", "", "", "CK_IS_NOT_NULL_node_table_Id"},  // NOLINT
      {"", "", "node_table", "Id", "", "", "PK_node_table"},  // NOLINT
      {"", "", "vector_table", "id", "", "", "PK_vector_table"},  // NOLINT
    });
    // clang-format on
    CheckResultsAgainstExpected(results, expected);
  }
}

TEST_P(InformationSchemaTest, NamedSchemaConstraintColumnUsage) {
  std::string table_catalog_col = "";
  std::string constraint_catalog_col = "";
  if (GetParam() != POSTGRESQL) {
    table_catalog_col = "t.table_catalog,";
    constraint_catalog_col = "t.constraint_catalog,";
  }
  auto results =
      Query(absl::Substitute(R"(
      select
        $0
        t.table_schema,
        t.table_name,
        t.column_name,
        $1
        t.constraint_schema,
        t.constraint_name
      from
        information_schema.constraint_column_usage as t
      where
        t.table_schema = 'named_schema'
      order by
        t.table_name,
        t.column_name,
        t.constraint_name
  )",
                             table_catalog_col, constraint_catalog_col));

  if (GetParam() == POSTGRESQL) {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {"named_schema", "ns_table_1", "key1", "named_schema", "CK_IS_NOT_NULL_ns_table_1_key1"}, // NOLINT
      {"named_schema", "ns_table_1", "key1", "named_schema", "PK_ns_table_1"},  // NOLINT
      {"named_schema", "ns_table_1", "key1", "named_schema", "fk_ns_table_2_delete_cascade"},  // NOLINT
      {"named_schema", "ns_table_2", "key1", "named_schema", "CK_IS_NOT_NULL_ns_table_2_key1"},  // NOLINT
      {"named_schema", "ns_table_2", "key1", "named_schema", "PK_ns_table_2"} // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {"", "named_schema", "ns_table_1", "key1", "", "named_schema", "PK_ns_table_1"},  // NOLINT
      {"", "named_schema", "ns_table_1", "key1", "", "named_schema", "fk_ns_table_2_delete_cascade"},  // NOLINT
      {"", "named_schema", "ns_table_2", "key1", "", "named_schema", "PK_ns_table_2"} // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  }
}

TEST_P(InformationSchemaTest, SpannerSysTables) {
  auto results = Query(R"(
      -- Using LOWER because GoogleSQL uses upper case, while PG uses lowercase.
      select LOWER(table_name)
      from information_schema.tables
      where LOWER(table_schema) = 'spanner_sys';
    )");

  EXPECT_THAT(results, IsOkAndContainsRows({{"supported_optimizer_versions"}}));
}

// Tests information schema behavior in the presence of generated columns.
class ColumnColumnUsageInformationSchemaTest : public InformationSchemaTest {
 public:
  ColumnColumnUsageInformationSchemaTest()
      : feature_flags_({.enable_postgresql_interface = true}) {}

  void SetUp() override {
    dialect_ = GetParam();
    DatabaseTest::SetUp();
  }

  absl::Status SetUpDatabase() override {
    if (GetParam() == POSTGRESQL) {
      return SetSchema({R"(
        CREATE TABLE generated_columns (
          user_id bigint,
          first_name varchar(100),
          last_name varchar(100),
          full_name varchar(200) GENERATED ALWAYS AS (CONCAT(first_name, ', '::text, last_name)) STORED,
          uppercase_name varchar GENERATED ALWAYS AS (UPPER(first_name)) VIRTUAL,
          PRIMARY KEY(user_id)
        )
      )"});
    } else {
      return SetSchema({R"(
        CREATE TABLE generated_columns (
          user_id INT64,
          first_name STRING(100),
          last_name STRING(100),
          full_name STRING(200) AS (CONCAT(first_name, ", ", last_name)) STORED,
          uppercase_name STRING(MAX) AS (UPPER(first_name)),
        ) PRIMARY KEY(user_id)
      )"});
    }
  }

 private:
  test::ScopedEmulatorFeatureFlagsSetter feature_flags_;
};

TEST_P(InformationSchemaTest, DefaultViews) {
  std::string filter;
  if (GetParam() == POSTGRESQL) {
    filter = "t.table_schema = 'public'";
  } else {
    filter = "t.table_catalog = '' and t.table_schema = ''";
  }
  auto results = Query(absl::Substitute(R"(
      select
        t.table_catalog,
        t.table_schema,
        t.table_name,
        t.view_definition
      from
        information_schema.views AS t
      where
        $0
      order by
        t.table_name
    )",
                                        filter));
  LogResults(results);

  if (GetParam() == POSTGRESQL) {
    auto expected = std::vector<ValueRow>({
        {TableCatalogForDialect(), "public", "base_view",
         "SELECT key1 FROM base"},
    });
    // Remove the table_catalog column from the expected results since we
    // don't currently set that to its correct value for PG.
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    auto expected = std::vector<ValueRow>({
        {"", "", "base_view", "SELECT base.key1 FROM base"},
    });
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  }
}

TEST_P(InformationSchemaTest, DefaultCheckConstraints) {
  auto results = Query(absl::Substitute(
      R"(
      select
        t.constraint_catalog,
        t.constraint_schema,
        t.constraint_name,
        t.check_clause,
        t.spanner_state
      from
        information_schema.check_constraints as t
      where
        t.constraint_schema = '$0'
      order by
        t.constraint_name
  )",
      (GetParam() == POSTGRESQL ? "public" : "")));
  LogResults(results);

  if (GetParam() == POSTGRESQL) {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {TableCatalogForDialect(), "public", "CK_IS_NOT_NULL_base_bool_array", "bool_array IS NOT NULL", "COMMITTED"},  // NOLINT
      {TableCatalogForDialect(), "public", "CK_IS_NOT_NULL_base_int_value", "int_value IS NOT NULL", "COMMITTED"},  // NOLINT
      {TableCatalogForDialect(), "public", "CK_IS_NOT_NULL_base_key1", "key1 IS NOT NULL", "COMMITTED"},  // NOLINT
      {TableCatalogForDialect(), "public", "CK_IS_NOT_NULL_base_key2", "key2 IS NOT NULL", "COMMITTED"},  // NOLINT
      {TableCatalogForDialect(), "public", "CK_IS_NOT_NULL_cascade_child_child_key", "child_key IS NOT NULL", "COMMITTED"},  // NOLINT
      {TableCatalogForDialect(), "public", "CK_IS_NOT_NULL_cascade_child_key1", "key1 IS NOT NULL", "COMMITTED"},  // NOLINT
      {TableCatalogForDialect(), "public", "CK_IS_NOT_NULL_cascade_child_key2", "key2 IS NOT NULL", "COMMITTED"},  // NOLINT
      {TableCatalogForDialect(), "public", "CK_IS_NOT_NULL_cascade_child_value1", "value1 IS NOT NULL", "COMMITTED"},  // NOLINT
      {TableCatalogForDialect(), "public", "CK_IS_NOT_NULL_filter_test_k", "k IS NOT NULL", "COMMITTED"},  // NOLINT
      {TableCatalogForDialect(), "public", "CK_IS_NOT_NULL_no_action_child_child_key", "child_key IS NOT NULL", "COMMITTED"},  // NOLINT
      {TableCatalogForDialect(), "public", "CK_IS_NOT_NULL_no_action_child_key1", "key1 IS NOT NULL", "COMMITTED"},  // NOLINT
      {TableCatalogForDialect(), "public", "CK_IS_NOT_NULL_no_action_child_key2", "key2 IS NOT NULL", "COMMITTED"},  // NOLINT
      {TableCatalogForDialect(), "public", "CK_IS_NOT_NULL_npi_child_child_key", "child_key IS NOT NULL", "COMMITTED"},  // NOLINT
      {TableCatalogForDialect(), "public", "CK_IS_NOT_NULL_npi_child_key1", "key1 IS NOT NULL", "COMMITTED"},  // NOLINT
      {TableCatalogForDialect(), "public", "CK_IS_NOT_NULL_npi_child_key2", "key2 IS NOT NULL", "COMMITTED"},  // NOLINT
      {TableCatalogForDialect(), "public", "CK_IS_NOT_NULL_row_deletion_policy_key", "key IS NOT NULL", "COMMITTED"},  // NOLINT
      {TableCatalogForDialect(), "public", "CK_IS_NOT_NULL_vector_table_id", "id IS NOT NULL", "COMMITTED"},  // NOLINT
      {TableCatalogForDialect(), "public", "CK_base_\\w{16}_1", "(int_value > '0'::bigint)", "COMMITTED"},  // NOLINT
      {TableCatalogForDialect(), "public", "check_constraint_name", "(int_value > '0'::bigint)", "COMMITTED"},  // NOLINT
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    // clang-format off
    auto expected = ExpectedRows(results, std::vector<ValueRow>({
      {"", "", "CK_IS_NOT_NULL_base_bool_array", "bool_array IS NOT NULL", "COMMITTED"},  // NOLINT
      {"" , "", "CK_IS_NOT_NULL_base_int_value", "int_value IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "", "CK_IS_NOT_NULL_cascade_child_value1", "value1 IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "", "CK_base_\\w{16}_1", "int_value > 0", "COMMITTED"},  // NOLINT
      {"", "", "check_constraint_name", "int_value > 0", "COMMITTED"},  // NOLINT
      {"", "", "CK_IS_NOT_NULL_edge_table_FromId", "FromId IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "", "CK_IS_NOT_NULL_edge_table_ToId", "ToId IS NOT NULL", "COMMITTED"},  // NOLINT
      {"", "", "CK_IS_NOT_NULL_node_table_Id", "Id IS NOT NULL", "COMMITTED"},  // NOLINT
    }));
    // clang-format on
    CheckResultsAgainstExpected(results, expected);
  }
}

INSTANTIATE_TEST_SUITE_P(
    PerDialectColumnColumnUsageInformationSchemaTests,
    ColumnColumnUsageInformationSchemaTest,
    testing::Values(database_api::DatabaseDialect::GOOGLE_STANDARD_SQL,
                    POSTGRESQL),
    [](const testing::TestParamInfo<
        ColumnColumnUsageInformationSchemaTest::ParamType>& info) {
      return database_api::DatabaseDialect_Name(info.param);
    });

TEST_P(ColumnColumnUsageInformationSchemaTest, DefaultColumnColumnUsage) {
  // GSQL uses an empty string for the default schema and PG doesn't.
  std::string filter = "";
  if (GetParam() == database_api::DatabaseDialect::GOOGLE_STANDARD_SQL) {
    filter = "t.table_catalog = '' and ";
  }
  auto results = Query(absl::Substitute(
      R"(
      select
        t.table_name,
        t.dependent_column,
        t.column_name
      from
        information_schema.column_column_usage as t
      where
        $0
        t.table_schema = '$1'
      order by
        t.table_name, t.dependent_column, t.column_name
  )",
      filter, (GetParam() == POSTGRESQL ? "public" : "")));
  LogResults(results);
  // clang-format off
  auto expected = ExpectedRows(results, {
    {"generated_columns",  "full_name",       "first_name"},
    {"generated_columns",  "full_name",       "last_name"},
    {"generated_columns",  "uppercase_name",  "first_name"},
  });
  // clang-format on
  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

// Tests information schema behavior in the presence of a foreign key which
// uses the referenced table's primary key as the backing index. Inspired by
// https://github.com/GoogleCloudPlatform/cloud-spanner-emulator/issues/10
class ForeignKeyInformationSchemaTest : public InformationSchemaTest {
 public:
  ForeignKeyInformationSchemaTest()
      : feature_flags_({.enable_postgresql_interface = true}) {}

  void SetUp() override {
    dialect_ = GetParam();
    DatabaseTest::SetUp();
  }

  absl::Status SetUpDatabase() override {
    if (GetParam() == POSTGRESQL) {
      return SetSchema({R"(
        CREATE TABLE table1 (
          name1  character varying(64)  NOT NULL,
          value1 bigint                 NOT NULL,
          PRIMARY KEY(name1)
        )
      )",
                        R"(
        CREATE TABLE table2 (
          name2      character varying(64)  NOT NULL,
          value2     bigint                 NOT NULL,
          other_name character varying(64)  NOT NULL,
          PRIMARY KEY(name2)
        )
      )",
                        R"(
        ALTER TABLE table2 ADD FOREIGN KEY(other_name) REFERENCES table1(name1)
      )"});
    } else {
      return SetSchema({R"(
        CREATE TABLE table1 (
          name1  STRING(64)  NOT NULL,
          value1 INT64       NOT NULL,
        ) PRIMARY KEY(name1)
      )",
                        R"(
        CREATE TABLE table2 (
          name2      STRING(64)  NOT NULL,
          value2     INT64       NOT NULL,
          other_name STRING(64)  NOT NULL,
        ) PRIMARY KEY(name2)
      )",
                        R"(
        ALTER TABLE table2 ADD FOREIGN KEY(other_name) REFERENCES table1(name1)
      )"});
    }
  }

 private:
  test::ScopedEmulatorFeatureFlagsSetter feature_flags_;
};

INSTANTIATE_TEST_SUITE_P(
    PerDialectForeignKeyInformationSchemaTests, ForeignKeyInformationSchemaTest,
    testing::Values(database_api::DatabaseDialect::GOOGLE_STANDARD_SQL,
                    POSTGRESQL),
    [](const testing::TestParamInfo<ForeignKeyInformationSchemaTest::ParamType>&
           info) { return database_api::DatabaseDialect_Name(info.param); });

TEST_P(ForeignKeyInformationSchemaTest, DefaultTableConstraints) {
  auto results = Query(absl::Substitute(
      R"(
      select
        t.constraint_name,
        t.table_name,
        t.constraint_type
      from
        information_schema.table_constraints as t
      where
        t.constraint_schema = '$0'
      order by
        t.constraint_name
  )",
      (GetParam() == POSTGRESQL ? "public" : "")));
  LogResults(results);
  // clang-format off
  auto expected = ExpectedRows(results, {
    {"CK_IS_NOT_NULL_table1_name1",      "table1", "CHECK"},
    {"CK_IS_NOT_NULL_table1_value1",     "table1", "CHECK"},
    {"CK_IS_NOT_NULL_table2_name2",      "table2", "CHECK"},
    {"CK_IS_NOT_NULL_table2_other_name", "table2", "CHECK"},
    {"CK_IS_NOT_NULL_table2_value2",     "table2", "CHECK"},
    {"FK_table2_table1_\\w{16}_1",       "table2", "FOREIGN KEY"},
    {"PK_table1",                        "table1", "PRIMARY KEY"},
    {"PK_table2",                        "table2", "PRIMARY KEY"},
  });
  // clang-format on
  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

TEST_P(ForeignKeyInformationSchemaTest, DefaultConstraintTableUsage) {
  auto results = Query(absl::Substitute(
      R"(
      select
        t.table_name,
        t.constraint_name
      from
        information_schema.constraint_table_usage as t
      where
        t.table_schema = '$0'
      order by
        t.table_name,
        t.constraint_name
  )",
      GetParam() == POSTGRESQL ? "public" : ""));
  LogResults(results);

  if (GetParam() == POSTGRESQL) {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {"table1", "FK_table2_table1_\\w{16}_1"},
      {"table1", "PK_table1"},
      {"table2", "PK_table2"},
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    // clang-format off
    auto expected = ExpectedRows(results, {
      {"table1", "CK_IS_NOT_NULL_table1_name1"},
      {"table1", "CK_IS_NOT_NULL_table1_value1"},
      {"table1", "FK_table2_table1_\\w{16}_1"},
      {"table1", "PK_table1"},
      {"table2", "CK_IS_NOT_NULL_table2_name2"},
      {"table2", "CK_IS_NOT_NULL_table2_other_name"},
      {"table2", "CK_IS_NOT_NULL_table2_value2"},
      {"table2", "PK_table2"},
    });
    // clang-format on
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  }
}

TEST_P(ForeignKeyInformationSchemaTest, DefaultKeyColumnUsage) {
  auto results = Query(absl::Substitute(
      R"(
      select
        t.constraint_name,
        t.table_name,
        t.column_name,
        t.ordinal_position,
        t.position_in_unique_constraint
      from
        information_schema.key_column_usage as t
      where
        t.constraint_schema = '$0'
      order by
        t.constraint_name,
        t.table_name,
        t.ordinal_position
  )",
      GetParam() == POSTGRESQL ? "public" : ""));
  LogResults(results);
  // clang-format off
  auto expected = ExpectedRows(results, {
    {"FK_table2_table1_\\w{16}_1", "table2", "other_name", 1, 1},
    {"PK_table1", "table1", "name1", 1, Ni()},
    {"PK_table2", "table2", "name2", 1, Ni()},
  });
  // clang-format on
  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

TEST_P(ForeignKeyInformationSchemaTest, DefaultReferentialConstraints) {
  auto results = Query(absl::Substitute(
      R"(
      select
        t.constraint_name,
        t.unique_constraint_name
      from
        information_schema.referential_constraints as t
      where
        t.constraint_schema = '$0'
      order by
        t.constraint_name
  )",
      (GetParam() == POSTGRESQL ? "public" : "")));
  LogResults(results);
  // clang-format off
  auto expected = ExpectedRows(results, {
      {"FK_table2_table1_\\w{16}_1", "PK_table1"},
  });
  // clang-format on
  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

TEST_P(ForeignKeyInformationSchemaTest, DefaultConstraintColumnUsage) {
  auto results = Query(absl::Substitute(
      R"(
      select
        t.table_name,
        t.column_name,
        t.constraint_name
      from
        information_schema.constraint_column_usage as t
      where
        t.table_schema = '$0'
      order by
        t.table_name,
        t.column_name,
        t.constraint_name
  )",
      GetParam() == POSTGRESQL ? "public" : ""));
  LogResults(results);
  // clang-format off
  auto expected = ExpectedRows(results, {
    {"table1", "name1",      "CK_IS_NOT_NULL_table1_name1"},
    {"table1", "name1",      "FK_table2_table1_\\w{16}_1"},
    {"table1", "name1",      "PK_table1"},
    {"table1", "value1",     "CK_IS_NOT_NULL_table1_value1"},
    {"table2", "name2",      "CK_IS_NOT_NULL_table2_name2"},
    {"table2", "name2",      "PK_table2"},
    {"table2", "other_name", "CK_IS_NOT_NULL_table2_other_name"},
    {"table2", "value2",     "CK_IS_NOT_NULL_table2_value2"},
  });
  // clang-format on
  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

TEST_P(InformationSchemaTest, DefaultChangeStreams) {
  auto results = Query(absl::Substitute(
      R"(
      select
       *
      from
        information_schema.change_streams AS t
      where
        t.change_stream_schema = '$0'
      order by
        t.change_stream_name
    )",
      GetParam() == POSTGRESQL ? "public" : ""));
  LogResults(results);

  if (GetParam() == POSTGRESQL) {
    auto expected = std::vector<ValueRow>({
        {TableCatalogForDialect(), "public", "test_stream", "NO"},
        {TableCatalogForDialect(), "public", "test_stream2", "NO"},
        {TableCatalogForDialect(), "public", "test_stream3", "YES"},
        {TableCatalogForDialect(), "public", "test_stream4", "NO"},
    });
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    auto expected = std::vector<ValueRow>({
        {"", "", "test_stream", false},
        {"", "", "test_stream2", false},
        {"", "", "test_stream3", true},
        {"", "", "test_stream4", false},
    });
    GOOGLESQL_ASSERT_OK(results);
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  }
}

TEST_P(InformationSchemaTest, DefaultChangeStreamTables) {
  // Select table_catalog as the first column to strip it out later.
  auto results = Query(absl::Substitute(
      R"(
      select
       t.change_stream_catalog,
       t.change_stream_name,
       t.table_schema,
       t.table_name,
       t.all_columns
      from
        information_schema.change_stream_tables AS t
      where
        t.change_stream_schema = '$0'
      order by
        t.change_stream_name, t.table_name
    )",
      GetParam() == POSTGRESQL ? "public" : ""));
  LogResults(results);

  if (GetParam() == POSTGRESQL) {
    auto expected = std::vector<ValueRow>({
        {TableCatalogForDialect(), "test_stream", "public", "base", "NO"},
        {TableCatalogForDialect(), "test_stream", "public", "no_action_child",
         "YES"},
        {TableCatalogForDialect(), "test_stream2", "public", "base", "YES"},
        {TableCatalogForDialect(), "test_stream2", "public", "cascade_child",
         "NO"},
        {TableCatalogForDialect(), "test_stream2", "public", "no_action_child",
         "NO"},
    });
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    auto expected = std::vector<ValueRow>({
        {"", "test_stream", "", "base", false},
        {"", "test_stream", "", "no_action_child", true},
        {"", "test_stream2", "", "base", true},
        {"", "test_stream2", "", "cascade_child", false},
        {"", "test_stream2", "", "no_action_child", false},
    });
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  }
}

TEST_P(InformationSchemaTest, DefaultChangeStreamsOptions) {
  EmulatorFeatureFlags::Flags flags;
  flags.enable_mutable_key_range_change_stream = true;
  test::ScopedEmulatorFeatureFlagsSetter setter(flags);

  GOOGLESQL_ASSERT_OK(UpdateSchema(
      {GetParam() == POSTGRESQL
           ? "CREATE CHANGE STREAM test_mutable_key_range_stream WITH "
             "(partition_mode = 'MUTABLE_KEY_RANGE')"
           : "CREATE CHANGE STREAM test_mutable_key_range_stream OPTIONS "
             "(partition_mode = 'MUTABLE_KEY_RANGE')"}));

  auto results = Query(absl::Substitute(
      R"(
      select
      *
      from
        information_schema.change_stream_options AS t
      where
        t.change_stream_schema = '$0'
      order by
        t.change_stream_name, t.option_name
    )",
      GetParam() == POSTGRESQL ? "public" : ""));
  LogResults(results);
  std::string type =
      (GetParam() == POSTGRESQL) ? "character varying" : "STRING";
  if (GetParam() == POSTGRESQL) {
    auto expected = std::vector<ValueRow>({
        {TableCatalogForDialect(), "public", "test_mutable_key_range_stream",
         "partition_mode", type, "MUTABLE_KEY_RANGE"},
        {TableCatalogForDialect(), "public", "test_stream", "retention_period",
         type, "36h"},
        {TableCatalogForDialect(), "public", "test_stream2", "retention_period",
         type, "2d"},
        {TableCatalogForDialect(), "public", "test_stream2",
         "value_capture_type", type, "OLD_AND_NEW_VALUES"},
    });
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    auto expected = std::vector<ValueRow>({
        {"", "", "test_mutable_key_range_stream", "partition_mode", type,
         "MUTABLE_KEY_RANGE"},
        {"", "", "test_stream", "retention_period", type, "36h"},
        {"", "", "test_stream2", "retention_period", type, "2d"},
        {"", "", "test_stream2", "value_capture_type", type,
         "OLD_AND_NEW_VALUES"},
    });
    GOOGLESQL_ASSERT_OK(results);
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  }
}

TEST_P(InformationSchemaTest, ChangeStreamOptionsAfterAlter) {
  const bool is_pg = GetParam() == POSTGRESQL;
  GOOGLESQL_ASSERT_OK(UpdateSchema(
      {is_pg ? "CREATE CHANGE STREAM altered_stream WITH ("
               "retention_period = '7d', value_capture_type = 'NEW_ROW', "
               "exclude_insert = true, exclude_update = false, "
               "exclude_ttl_deletes = false, allow_txn_exclusion = true)"
             : "CREATE CHANGE STREAM altered_stream OPTIONS ("
               "retention_period = '7d', value_capture_type = 'NEW_ROW', "
               "exclude_insert = true, exclude_update = false, "
               "exclude_ttl_deletes = false, allow_txn_exclusion = true)"}));
  GOOGLESQL_ASSERT_OK(
      UpdateSchema({is_pg ? "ALTER CHANGE STREAM altered_stream SET ("
                            "retention_period = '36h', exclude_delete = true, "
                            "allow_txn_exclusion = false)"
                          : "ALTER CHANGE STREAM altered_stream SET OPTIONS ("
                            "retention_period = '36h', exclude_delete = true, "
                            "allow_txn_exclusion = false)"}));
  GOOGLESQL_ASSERT_OK(UpdateSchema(
      {is_pg ? "ALTER CHANGE STREAM altered_stream SET ("
               "value_capture_type = NULL, exclude_insert = NULL)"
             : "ALTER CHANGE STREAM altered_stream SET OPTIONS ("
               "value_capture_type = NULL, exclude_insert = NULL)"}));

  auto results = Query(R"(
      select
        t.change_stream_name,
        t.option_name,
        t.option_type,
        t.option_value
      from
        information_schema.change_stream_options AS t
      where
        t.change_stream_name = 'altered_stream'
      order by
        t.option_name
    )");
  LogResults(results);
  const std::string string_type = is_pg ? "character varying" : "STRING";
  const std::string bool_type = is_pg ? "boolean" : "BOOL";
  auto expected = std::vector<ValueRow>({
      {"altered_stream", "allow_txn_exclusion", bool_type, "FALSE"},
      {"altered_stream", "exclude_delete", bool_type, "TRUE"},
      {"altered_stream", "exclude_ttl_deletes", bool_type, "FALSE"},
      {"altered_stream", "exclude_update", bool_type, "FALSE"},
      {"altered_stream", "retention_period", string_type, "36h"},
  });
  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

TEST_P(InformationSchemaTest, DefaultChangeStreamColumns) {
  auto results = Query(absl::Substitute(
      R"(
      select
       t.table_catalog,
       t.change_stream_name,
       t.table_schema,
       t.table_name,
       t.column_name
      from
        information_schema.change_stream_columns AS t
      where
        t.change_stream_schema = '$0'
      order by
        t.change_stream_name, t.column_name
    )",
      GetParam() == POSTGRESQL ? "public" : ""));
  LogResults(results);

  if (GetParam() == POSTGRESQL) {
    auto expected = std::vector<ValueRow>({
        {TableCatalogForDialect(), "test_stream", "public", "base",
         "bool_value"},
        {TableCatalogForDialect(), "test_stream", "public", "base",
         "int_value"},
        {TableCatalogForDialect(), "test_stream2", "public", "cascade_child",
         "created_at"},
        {TableCatalogForDialect(), "test_stream2", "public", "cascade_child",
         "value1"},
        {TableCatalogForDialect(), "test_stream2", "public", "cascade_child",
         "value2"},
    });
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  } else {
    auto expected = std::vector<ValueRow>({
        {"", "test_stream", "", "base", "bool_value"},
        {"", "test_stream", "", "base", "int_value"},
        {"", "test_stream2", "", "cascade_child", "created_at"},
        {"", "test_stream2", "", "cascade_child", "value1"},
        {"", "test_stream2", "", "cascade_child", "value2"},
    });
    GOOGLESQL_ASSERT_OK(results);
    EXPECT_THAT(results, IsOkAndHoldsRows(expected));
  }
}

TEST_P(InformationSchemaTest, DefaultModels) {
  if (GetParam() == POSTGRESQL) {
    return;
  }

  auto results = Query(R"(
      select *
      from information_schema.models AS t
      order by model_name
    )");
  LogResults(results);
  GOOGLESQL_ASSERT_OK(results);

  auto expected = std::vector<ValueRow>({
      {"", "", "test_model1", true},  // NOLINT
      {"", "", "test_model2", true},  // NOLINT
  });
  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

TEST_P(InformationSchemaTest, DefaultModelOptions) {
  if (GetParam() == POSTGRESQL) {
    return;
  }

  auto results = Query(R"(
      select *
      from information_schema.model_options AS t
      order by model_name, option_name
    )");
  LogResults(results);
  GOOGLESQL_ASSERT_OK(results);

  auto expected = std::vector<ValueRow>({
      {"", "", "test_model1", "endpoint", "STRING",
       "//aiplatform.googleapis.com/projects/tp/locations/tl/endpoints/"
       "schemaless"},                                               // NOLINT
      {"", "", "test_model2", "default_batch_size", "INT64", "1"},  // NOLINT
      {"", "", "test_model2", "endpoints", "ARRAY<STRING>",
       "['//aiplatform.googleapis.com/projects/tp/locations/tl/endpoints/"
       "schemaless']"},  // NOLINT
  });
  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

TEST_P(InformationSchemaTest, DefaultModelColumns) {
  if (GetParam() == POSTGRESQL) {
    return;
  }

  auto results = Query(R"(
      select *
      from information_schema.model_columns AS t
      order by model_name, column_name
    )");
  LogResults(results);
  GOOGLESQL_ASSERT_OK(results);

  auto expected = std::vector<ValueRow>({
      {"", "", "test_model1", "INPUT", "feature", 1, "INT64", true},  // NOLINT
      {"", "", "test_model1", "OUTPUT", "label", 1, "STRING(MAX)",
       true},                                                         // NOLINT
      {"", "", "test_model2", "INPUT", "feature", 1, "INT64", true},  // NOLINT
      {"", "", "test_model2", "OUTPUT", "label", 1, "STRING(MAX)",
       true},  // NOLINT
      {"", "", "test_model2", "INPUT", "optional_feature", 2, "BOOL",
       true},  // NOLINT
  });
  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

TEST_P(InformationSchemaTest, DefaultModelColumnOptions) {
  if (GetParam() == POSTGRESQL) {
    return;
  }

  auto results = Query(R"(
      select *
      from information_schema.model_column_options AS t
      order by model_name, column_name, option_name
    )");
  LogResults(results);
  GOOGLESQL_ASSERT_OK(results);

  auto expected = std::vector<ValueRow>({
      {"", "", "test_model1", "INPUT", "feature", "required", "BOOL",
       "TRUE"},  // NOLINT
      {"", "", "test_model1", "OUTPUT", "label", "required", "BOOL",
       "TRUE"},  // NOLINT
      {"", "", "test_model2", "INPUT", "feature", "required", "BOOL",
       "TRUE"},  // NOLINT
      {"", "", "test_model2", "OUTPUT", "label", "required", "BOOL",
       "FALSE"},  // NOLINT
      {"", "", "test_model2", "INPUT", "optional_feature", "required", "BOOL",
       "FALSE"},  // NOLINT
  });
  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

TEST_P(InformationSchemaTest, DefaultPropertyGraphs) {
  // TODO: remove this immediately when info schema proto is
  // updated and fix this test.
  GTEST_SKIP() << "Skipping test due to conformance test on proto update.";
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    return;
  }

  auto results = Query(R"(
      select *
      from information_schema.property_graphs AS t
      order by property_graph_name
    )");
  LogResults(results);
  GOOGLESQL_ASSERT_OK(results);
  Json property_graph_json = results.value()[0].values()[3].get<Json>().value();
  google::spanner::emulator::backend::catalog::PropertyGraphProto proto;
  GOOGLESQL_ASSERT_OK(google::protobuf::util::JsonStringToMessage(std::string(property_graph_json),
                                              &proto));
  EXPECT_THAT(
      proto,
      test::proto::IgnoringRepeatedFieldOrdering(test::EqualsProto(R"pb(
        catalog: ""
        schema: ""
        name: "test_graph"
        node_tables {
          name: "node_table"
          kind: NODE
          base_catalog_name: ""
          base_schema_name: ""
          base_table_name: "node_table"
          key_columns: "Id"
          label_names: "Test"
          property_definitions {
            property_declaration_name: "Id"
            value_expression_sql: "Id"
          }
        }
        edge_tables {
          name: "edge_table"
          kind: EDGE
          base_catalog_name: ""
          base_schema_name: ""
          base_table_name: "edge_table"
          key_columns: "FromId"
          key_columns: "ToId"
          label_names: "edge_table"
          property_definitions {
            property_declaration_name: "FromId"
            value_expression_sql: "FromId"
          }
          property_definitions {
            property_declaration_name: "ToId"
            value_expression_sql: "ToId"
          }
          source_node_table {
            node_table_name: "node_table"
            edge_table_columns: "FromId"
            node_table_columns: "Id"
          }
          destination_node_table {
            node_table_name: "node_table"
            edge_table_columns: "ToId"
            node_table_columns: "Id"
          }
        }
        labels { name: "Test" property_declaration_names: "Id" }
        labels {
          name: "edge_table"
          property_declaration_names: "FromId"
          property_declaration_names: "ToId"
        }
        property_declarations { name: "Id" type: "INT64" }
        property_declarations { name: "FromId" type: "INT64" }
        property_declarations { name: "ToId" type: "INT64" }
      )pb")));
}

// Tests information schema behavior in the presence of a sequence.
class SequenceInformationSchemaTest : public InformationSchemaTest {
 public:
  SequenceInformationSchemaTest()
      : feature_flags_(
            {.enable_postgresql_interface = true,
             .enable_bit_reversed_positive_sequences = true,
             .enable_bit_reversed_positive_sequences_postgresql = true}) {}

  void SetUp() override {
    dialect_ = GetParam();
    DatabaseTest::SetUp();
  }

  absl::Status SetUpDatabase() override {
    if (GetParam() == POSTGRESQL) {
      return SetSchema({R"(
            CREATE SEQUENCE myseq BIT_REVERSED_POSITIVE;
          )",
                        R"(
            CREATE SEQUENCE myseq2 BIT_REVERSED_POSITIVE
                START COUNTER 20 SKIP RANGE 100 99999;
          )"});
    } else {
      return SetSchema({
          R"(
        CREATE SEQUENCE myseq OPTIONS (
          sequence_kind = "bit_reversed_positive"
        )
      )",
          R"(
        CREATE SEQUENCE myseq2 OPTIONS (
          sequence_kind = "bit_reversed_positive",
          start_with_counter = 20,
          skip_range_min = 100,
          skip_range_max = 99999
        )
      )",
      });
    }
  }

 private:
  test::ScopedEmulatorFeatureFlagsSetter feature_flags_;
};

INSTANTIATE_TEST_SUITE_P(
    PerDialectSequenceInformationSchemaTests, SequenceInformationSchemaTest,
    testing::Values(database_api::DatabaseDialect::GOOGLE_STANDARD_SQL,
                    POSTGRESQL),
    [](const testing::TestParamInfo<SequenceInformationSchemaTest::ParamType>&
           info) { return database_api::DatabaseDialect_Name(info.param); });

TEST_P(SequenceInformationSchemaTest, PGSequencesTable) {
  if (GetParam() != POSTGRESQL) {
    return;
  }
  if (in_prod_env()) {
    GTEST_SKIP() << "Skipping test for PG dialect in prod env temporarily.";
  }
  auto results = Query("select * from information_schema.sequences");
  LogResults(results);
  // clang-format off
  GOOGLESQL_EXPECT_OK(results);
  auto expected = ExpectedRows(results, {
    {TableCatalogForDialect(), "public", "myseq", "INT64", Ni(), Ni(), Ni(),
     Ni(), Ni(), Ni(), Ni(), "NO", "bit_reversed_positive", 1, Ni(), Ni()},
    {TableCatalogForDialect(), "public", "myseq2", "INT64", Ni(), Ni(), Ni(),
     Ni(), Ni(), Ni(), Ni(), "NO", "bit_reversed_positive", 20, 100, 99999},
  });
  // clang-format on
  EXPECT_THAT(results, IsOkAndHoldsUnorderedRows(expected));
}

TEST_P(SequenceInformationSchemaTest, GSQLSequencesTable) {
  if (GetParam() != database_api::DatabaseDialect::GOOGLE_STANDARD_SQL) {
    return;
  }
  auto results = Query("select * from information_schema.sequences");
  LogResults(results);
  // clang-format off
  auto expected = ExpectedRows(results, {
    {"", "", "myseq", "INT64"},
    {"", "", "myseq2", "INT64"},
  });
  // clang-format on
  EXPECT_THAT(results, IsOkAndHoldsUnorderedRows(expected));
}

TEST_P(SequenceInformationSchemaTest, SequenceOptionsTable) {
  if (GetParam() == POSTGRESQL) {
    // PostgreSQL dialect doesn't have this table.
    return;
  }

  std::string query = "select * from information_schema.sequence_options";

  auto results = Query(query);
  LogResults(results);
  // clang-format off
  auto expected = std::vector<ValueRow>({
    {"", "", "myseq2", "sequence_kind", "STRING", "bit_reversed_positive"},
    {"", "", "myseq2", "skip_range_max", "INT64", "99999"},
    {"", "", "myseq", "sequence_kind", "STRING", "bit_reversed_positive"},
    {"", "", "myseq2", "skip_range_min", "INT64", "100"},
    {"", "", "myseq2", "start_with_counter", "INT64", "20"}});
  // clang-format on
  EXPECT_THAT(results, IsOkAndHoldsUnorderedRows(expected));
}

TEST_P(InformationSchemaTest, VectorIndex) {
  std::string expected_index_type =
      (GetParam() == POSTGRESQL) ? "ScaNN" : "VECTOR";
  std::string expected_spanner_type = (GetParam() == POSTGRESQL)
                                          ? "real[] vector length 2"
                                          : "ARRAY<FLOAT32>(vector_length=>2)";

  EXPECT_THAT(Query(R"sql(
      SELECT index_name, index_type
      FROM information_schema.indexes
      WHERE index_name = 'vec_index'
    )sql"),
              IsOkAndHoldsRows({{"vec_index", expected_index_type}}));

  EXPECT_THAT(Query(R"sql(
      SELECT spanner_type
      FROM information_schema.columns
      WHERE table_name = 'vector_table' AND column_name = 'embedding'
    )sql"),
              IsOkAndHoldsRows({{expected_spanner_type}}));
}

TEST_P(InformationSchemaTest, VectorIndexInformationSchemaPG) {
  if (GetParam() != POSTGRESQL) {
    GTEST_SKIP();
  }

  GOOGLESQL_ASSERT_OK(UpdateSchema({
      R"sql(
      CREATE TABLE vec_items (
        id bigint PRIMARY KEY,
        title varchar(100),
        tag bigint NOT NULL,
        emb_f32 real[] vector length 4,
        emb_f64 double precision[] vector length 4 NOT NULL
      )
    )sql",
      R"sql(
      CREATE INDEX pg_vec_idx ON vec_items USING ScaNN (emb_f32)
        INCLUDE (title, tag)
        WITH (num_leaves = 2, tree_depth = 2, distance_type = 'cosine')
        WHERE emb_f32 IS NOT NULL
    )sql"}));

  EXPECT_THAT(
      Query(R"sql(
      SELECT column_name, data_type, is_nullable, spanner_type
      FROM information_schema.columns
      WHERE table_name = 'vec_items' AND column_name IN ('emb_f32', 'emb_f64')
      ORDER BY ordinal_position
    )sql"),
      IsOkAndHoldsRows(
          {{"emb_f32", "ARRAY", "YES", "real[] vector length 4"},
           {"emb_f64", "ARRAY", "NO", "double precision[] vector length 4"}}));

  EXPECT_THAT(Query(R"sql(
      SELECT index_name, index_type, is_unique, is_null_filtered, index_state, filter
      FROM information_schema.indexes
      WHERE table_name = 'vec_items' AND index_name = 'pg_vec_idx'
    )sql"),
              IsOkAndHoldsRows({{"pg_vec_idx", "ScaNN", "NO", "NO",
                                 "READ_WRITE", "emb_f32 IS NOT NULL"}}));

  EXPECT_THAT(
      Query(R"sql(
      SELECT index_type, column_name, ordinal_position, column_ordering, is_nullable, spanner_type
      FROM information_schema.index_columns
      WHERE table_name = 'vec_items' AND index_name = 'pg_vec_idx'
      ORDER BY ordinal_position NULLS FIRST, column_name
    )sql"),
      IsOkAndHoldsRows(
          {{"ScaNN", "tag", Ni(), Ns(), "NO", "bigint"},
           {"ScaNN", "title", Ni(), Ns(), "YES", "character varying(100)"},
           {"ScaNN", "emb_f32", 1, Ns(), "NO", "real[] vector length 4"}}));
}

TEST_P(InformationSchemaTest, IndexesFilter) {
  auto results = Query(R"(
      SELECT
        table_name,
        index_name,
        is_null_filtered,
        filter
      FROM
        information_schema.indexes
      WHERE
        table_name LIKE 'filter_test%'
      ORDER BY
        table_name,
        index_name
    )");
  LogResults(results);

  // clang-format off
  auto no_val = (GetParam() == POSTGRESQL)
                    ? google::cloud::spanner::Value("NO")
                    : google::cloud::spanner::Value(false);
  auto expected = std::vector<ValueRow>({
      {"filter_test", "PRIMARY_KEY", no_val, Ns()},
      {"filter_test", "idx_normal", no_val, Ns()},
      {"filter_test", "idx_partial", no_val, "v1 IS NOT NULL"},
      {"filter_test", "idx_partial_multi", no_val,
       "v1 IS NOT NULL AND v2 IS NOT NULL"},
  });
  // clang-format on

  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

TEST_P(InformationSchemaTest, ForeignKeyEnforcementReporting) {
  if (GetParam() == POSTGRESQL) {
    return;
  }

  GOOGLESQL_ASSERT_OK(UpdateSchema({R"(
    CREATE TABLE ref_table (
      id INT64 NOT NULL,
    ) PRIMARY KEY (id)
  )",
                          R"(
    CREATE TABLE fk_table (
      id INT64 NOT NULL,
      ref_id INT64,
      CONSTRAINT fk_unenforced FOREIGN KEY (ref_id)
        REFERENCES ref_table (id) NOT ENFORCED,
    ) PRIMARY KEY (id)
  )"}));

  auto results = Query(R"(
      SELECT
        constraint_name,
        enforced
      FROM
        information_schema.table_constraints
      WHERE
        table_name = 'fk_table'
        AND constraint_type = 'FOREIGN KEY'
    )");

  EXPECT_THAT(results, IsOkAndHoldsRow({"fk_unenforced", "NO"}));
}

// Verifies that the PROTO_BUNDLE column exists in INFORMATION_SCHEMA.COLUMNS
// for the SCHEMATA table and has the correct type for GSQL dialect.
// For PG dialect, verifies that the PROTO_BUNDLE column does not exist.
TEST_P(InformationSchemaTest, SchemataProtoBundleColumn) {
  if (in_prod_env()) {
    GTEST_SKIP() << "Skipping in prod environment temporarily until the column "
                    "is active in prod.";
  }

  auto results = Query(absl::Substitute(R"(
      SELECT
        table_name,
        column_name,
        spanner_type
      FROM
        information_schema.columns
      WHERE
        table_name = '$0'
        AND column_name = '$1'
    )",
                                        GetNameForDialect("SCHEMATA"),
                                        GetNameForDialect("PROTO_BUNDLE")));
  LogResults(results);

  std::vector<ValueRow> expected;
  if (GetParam() != POSTGRESQL) {
    expected = std::vector<ValueRow>(
        {{"SCHEMATA", "PROTO_BUNDLE", "PROTO<proto2.FileDescriptorSet>"}});
  }

  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

// Verifies that the PROTO_BUNDLE column returns NULL when no proto bundle
// has been defined in the database.
TEST_P(InformationSchemaTest, SchemataProtoBundleQuery) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP() << "PROTO_BUNDLE is only added for GoogleSQL dialect.";
  }
  if (in_prod_env()) {
    GTEST_SKIP() << "Skipping in prod environment temporarily.";
  }

  auto results = Query(R"(
      SELECT
        catalog_name,
        schema_name,
        proto_bundle IS NULL
      FROM
        information_schema.schemata
      WHERE
        schema_name = ''
    )");
  LogResults(results);

  auto expected = std::vector<ValueRow>({{"", "", true}});

  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

// Verifies that the PROTO_BUNDLE column returns a non-NULL value when a proto
// bundle has been defined in the database.
TEST_P(InformationSchemaTest, SchemataWithProtoBundleQuery) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP() << "PROTO_BUNDLE is only added for GoogleSQL dialect.";
  }
  if (in_prod_env()) {
    GTEST_SKIP() << "Skipping in prod environment temporarily.";
  }

  // Define a proto bundle.
  google::protobuf::FileDescriptorSet file_descriptor_set;
  ::emulator::tests::common::Simple::descriptor()->file()->CopyTo(
      file_descriptor_set.add_file());
  std::string proto_descriptors = file_descriptor_set.SerializeAsString();

  database_api::UpdateDatabaseDdlRequest request;
  request.set_database(database()->FullName());
  request.add_statements(R"sql(
    CREATE PROTO BUNDLE (
      emulator.tests.common.Simple
    )
  )sql");
  request.set_proto_descriptors(proto_descriptors);

  operations_api::Operation operation;
  grpc::ClientContext context;
  GOOGLESQL_ASSERT_OK(
      raw_database_client()->UpdateDatabaseDdl(&context, request, &operation));

  GOOGLESQL_ASSERT_OK(WaitForOperation(operation.name(), &operation));
  ASSERT_FALSE(operation.error().code())
      << "DDL operation failed: " << operation.error().message();

  // Proto bundle should be populated now. "IS NOT NULL" should be true.
  auto results = Query(R"(
      SELECT
        catalog_name,
        schema_name,
        proto_bundle IS NOT NULL
      FROM
        information_schema.schemata
      WHERE
        schema_name = ''
    )");
  LogResults(results);

  auto expected = std::vector<ValueRow>({{"", "", true}});

  EXPECT_THAT(results, IsOkAndHoldsRows(expected));
}

TEST_P(InformationSchemaTest, DefaultPlacementsAndPlacementOptions) {
  auto placements_results = Query(R"(
      SELECT
        placement_name,
        is_default
      FROM
        information_schema.placements
      ORDER BY
        placement_name
    )");
  LogResults(placements_results);
  if (GetParam() == POSTGRESQL) {
    auto expected_placements = std::vector<ValueRow>({
        {"default", "YES"},
    });
    EXPECT_THAT(placements_results, IsOkAndHoldsRows(expected_placements));
  } else {
    auto expected_placements = std::vector<ValueRow>({
        {"default", true},
    });
    EXPECT_THAT(placements_results, IsOkAndHoldsRows(expected_placements));
  }

  auto options_results = Query(R"(
      SELECT
        placement_name,
        option_name,
        option_type,
        option_value
      FROM
        information_schema.placement_options
      ORDER BY
        placement_name, option_name
    )");
  LogResults(options_results);
  std::string type =
      (GetParam() == POSTGRESQL) ? "character varying" : "STRING(MAX)";
  auto expected_options = std::vector<ValueRow>({
      {"default", "instance_partition", type, "default"},
  });
  EXPECT_THAT(options_results, IsOkAndHoldsRows(expected_options));
}

TEST_P(InformationSchemaTest, CustomPlacementsAndPlacementOptions) {
  if (in_prod_env()) {
    GTEST_SKIP() << "Instance configuration in prod test environment does not "
                    "support default_leader settings.";
  }

  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK(UpdateSchema({
        "ALTER DATABASE db SET spanner.default_leader = 'us-east1'",
        "CREATE PLACEMENT p1 WITH (instance_partition = 'us-central1')",
        "CREATE PLACEMENT p2 WITH (instance_partition = 'us-west1', "
        "default_leader = 'us-west1-a')",
    }));
  } else {
    GOOGLESQL_ASSERT_OK(UpdateSchema({
        "ALTER DATABASE db SET OPTIONS (default_leader = 'us-east1')",
        "CREATE PLACEMENT p1 OPTIONS (instance_partition = 'us-central1')",
        "CREATE PLACEMENT p2 OPTIONS (instance_partition = 'us-west1', "
        "default_leader = 'us-west1-a')",
    }));
  }

  auto placements_results = Query(R"(
      SELECT
        placement_name,
        is_default
      FROM
        information_schema.placements
      ORDER BY
        placement_name
    )");
  LogResults(placements_results);
  if (GetParam() == POSTGRESQL) {
    auto expected_placements = std::vector<ValueRow>({
        {"default", "YES"},
        {"p1", "NO"},
        {"p2", "NO"},
    });
    EXPECT_THAT(placements_results, IsOkAndHoldsRows(expected_placements));
  } else {
    auto expected_placements = std::vector<ValueRow>({
        {"default", true},
        {"p1", false},
        {"p2", false},
    });
    EXPECT_THAT(placements_results, IsOkAndHoldsRows(expected_placements));
  }

  std::string type =
      (GetParam() == POSTGRESQL) ? "character varying" : "STRING(MAX)";
  auto options_results = Query(R"(
      SELECT
        placement_name,
        option_name,
        option_type,
        option_value
      FROM
        information_schema.placement_options
      ORDER BY
        placement_name, option_name
    )");
  LogResults(options_results);
  auto expected_options = std::vector<ValueRow>({
      {"default", "default_leader", type, "us-east1"},
      {"default", "instance_partition", type, "default"},
      {"p1", "instance_partition", type, "us-central1"},
      {"p2", "default_leader", type, "us-west1-a"},
      {"p2", "instance_partition", type, "us-west1"},
  });
  EXPECT_THAT(options_results, IsOkAndHoldsRows(expected_options));

  // Also verify default_leader in database_options.
  std::string db_option_type =
      (GetParam() == POSTGRESQL) ? "character varying" : "STRING";
  auto db_options_results = Query(R"(
      SELECT
        option_name,
        option_type,
        option_value
      FROM
        information_schema.database_options
      WHERE
        option_name = 'default_leader'
    )");
  LogResults(db_options_results);
  EXPECT_THAT(
      db_options_results,
      IsOkAndHoldsRows({{"default_leader", db_option_type, "us-east1"}}));

  // Verify ALTER PLACEMENT and DROP PLACEMENT update INFORMATION_SCHEMA.
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK(UpdateSchema({
        "ALTER PLACEMENT p1 SET (instance_partition = 'us-central1', "
        "default_leader = 'us-central1-a')",
        "DROP PLACEMENT p2",
    }));
  } else {
    GOOGLESQL_ASSERT_OK(UpdateSchema({
        "ALTER PLACEMENT p1 SET OPTIONS (instance_partition = 'us-central1', "
        "default_leader = 'us-central1-a')",
        "DROP PLACEMENT p2",
    }));
  }

  auto updated_options_results = Query(R"(
      SELECT
        placement_name,
        option_name,
        option_type,
        option_value
      FROM
        information_schema.placement_options
      ORDER BY
        placement_name, option_name
    )");
  LogResults(updated_options_results);
  auto expected_updated_options = std::vector<ValueRow>({
      {"default", "default_leader", type, "us-east1"},
      {"default", "instance_partition", type, "default"},
      {"p1", "default_leader", type, "us-central1-a"},
      {"p1", "instance_partition", type, "us-central1"},
  });
  EXPECT_THAT(updated_options_results,
              IsOkAndHoldsRows(expected_updated_options));
}

TEST_P(InformationSchemaTest, Queues) {
  if (in_prod_env()) {
    GTEST_SKIP() << "Skipping in prod environment.";
  }

  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK(UpdateSchema({R"sql(
      CREATE TABLE queue_parent (
        id bigint NOT NULL,
        PRIMARY KEY (id)
      )
    )sql",
                            R"sql(
      CREATE QUEUE test_queue_1 (
        id bigint NOT NULL,
        payload bytea NOT NULL,
        PRIMARY KEY (id)
      ) WITH (receive_mode = 'PULL')
    )sql",
                            R"sql(
      CREATE QUEUE test_queue_2 (
        id bigint NOT NULL,
        commit_ts spanner.commit_timestamp NOT NULL,
        payload text NOT NULL,
        PRIMARY KEY (id, commit_ts)
      ) INTERLEAVE IN PARENT queue_parent ON DELETE CASCADE
        TTL INTERVAL '1 day' ON commit_ts
        WITH (receive_mode = 'PULL')
    )sql"}));
  } else {
    GOOGLESQL_ASSERT_OK(UpdateSchema({R"sql(
      CREATE TABLE QueueParent (
        Id INT64 NOT NULL,
      ) PRIMARY KEY (Id)
    )sql",
                            R"sql(
      CREATE QUEUE TestQueue1 (
        Id INT64 NOT NULL,
        Payload BYTES(MAX) NOT NULL,
      ) PRIMARY KEY (Id),
        OPTIONS (receive_mode = 'PULL')
    )sql",
                            R"sql(
      CREATE QUEUE TestQueue2 (
        Id INT64 NOT NULL,
        CommitTimestamp TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
        Payload STRING(MAX) NOT NULL,
      ) PRIMARY KEY (Id, CommitTimestamp),
        INTERLEAVE IN PARENT QueueParent ON DELETE CASCADE,
        ROW DELETION POLICY (OLDER_THAN(CommitTimestamp, INTERVAL 1 DAY)),
        OPTIONS (receive_mode = 'PULL')
    )sql"}));
  }

  auto tables_results = Query(R"(
      SELECT
        table_name,
        table_type,
        parent_table_name,
        on_delete_action,
        interleave_type,
        spanner_state,
        row_deletion_policy_expression
      FROM
        information_schema.tables
      WHERE
        table_type = 'QUEUE'
      ORDER BY
        table_name
    )");
  LogResults(tables_results);

  if (GetParam() == POSTGRESQL) {
    auto expected_tables = std::vector<ValueRow>({
        {"test_queue_1", "QUEUE", Ns(), Ns(), Ns(), Ns(), Ns()},
        {"test_queue_2", "QUEUE", "queue_parent", "CASCADE", "IN PARENT", Ns(),
         "INTERVAL '24 HOURS' ON commit_ts"},
    });
    EXPECT_THAT(tables_results, IsOkAndHoldsRows(expected_tables));
  } else {
    auto expected_tables = std::vector<ValueRow>({
        {"TestQueue1", "QUEUE", Ns(), Ns(), Ns(), Ns(), Ns()},
        {"TestQueue2", "QUEUE", "QueueParent", "CASCADE", "IN PARENT", Ns(),
         "OLDER_THAN(CommitTimestamp, INTERVAL 1 DAY)"},
    });
    EXPECT_THAT(tables_results, IsOkAndHoldsRows(expected_tables));
  }

  auto columns_results = Query(R"(
      SELECT
        table_name,
        column_name,
        ordinal_position,
        is_nullable,
        spanner_type
      FROM
        information_schema.columns
      WHERE
        table_name IN (
          SELECT table_name FROM information_schema.tables WHERE table_type = 'QUEUE'
        )
      ORDER BY
        table_name,
        ordinal_position
    )");
  LogResults(columns_results);

  if (GetParam() == POSTGRESQL) {
    auto expected_columns = std::vector<ValueRow>({
        {"test_queue_1", "deliver_time", 1, "NO", "timestamp with time zone"},
        {"test_queue_1", "id", 2, "NO", "bigint"},
        {"test_queue_1", "payload", 3, "NO", "bytea"},
        {"test_queue_2", "deliver_time", 1, "NO", "timestamp with time zone"},
        {"test_queue_2", "id", 2, "NO", "bigint"},
        {"test_queue_2", "commit_ts", 3, "NO", "spanner.commit_timestamp"},
        {"test_queue_2", "payload", 4, "NO", "character varying"},
    });
    EXPECT_THAT(columns_results, IsOkAndHoldsRows(expected_columns));
  } else {
    auto expected_columns = std::vector<ValueRow>({
        {"TestQueue1", "Id", 1, "NO", "INT64"},
        {"TestQueue1", "Payload", 2, "NO", "BYTES(MAX)"},
        {"TestQueue1", "DeliverTime", 3, "NO", "TIMESTAMP"},
        {"TestQueue2", "Id", 1, "NO", "INT64"},
        {"TestQueue2", "CommitTimestamp", 2, "NO", "TIMESTAMP"},
        {"TestQueue2", "Payload", 3, "NO", "STRING(MAX)"},
        {"TestQueue2", "DeliverTime", 4, "NO", "TIMESTAMP"},
    });
    EXPECT_THAT(columns_results, IsOkAndHoldsRows(expected_columns));
  }

  auto indexes_results = Query(R"(
      SELECT
        table_name,
        index_name,
        index_type
      FROM
        information_schema.indexes
      WHERE
        table_name IN (
          SELECT table_name FROM information_schema.tables WHERE table_type = 'QUEUE'
        )
      ORDER BY
        table_name,
        index_name
    )");
  LogResults(indexes_results);

  if (GetParam() == POSTGRESQL) {
    auto expected_indexes = std::vector<ValueRow>({
        {"test_queue_1", "PRIMARY_KEY", "PRIMARY_KEY"},
        {"test_queue_2", "PRIMARY_KEY", "PRIMARY_KEY"},
    });
    EXPECT_THAT(indexes_results, IsOkAndHoldsRows(expected_indexes));
  } else {
    auto expected_indexes = std::vector<ValueRow>({
        {"TestQueue1", "PRIMARY_KEY", "PRIMARY_KEY"},
        {"TestQueue2", "PRIMARY_KEY", "PRIMARY_KEY"},
    });
    EXPECT_THAT(indexes_results, IsOkAndHoldsRows(expected_indexes));
  }

  auto column_options_results = Query(R"(
      SELECT
        table_name,
        column_name,
        option_name,
        option_value
      FROM
        information_schema.column_options
      WHERE
        table_name IN (
          SELECT table_name FROM information_schema.tables WHERE table_type = 'QUEUE'
        )
      ORDER BY
        table_name,
        column_name,
        option_name
    )");
  LogResults(column_options_results);

  if (GetParam() == POSTGRESQL) {
    auto expected_options = std::vector<ValueRow>({
        {"test_queue_2", "commit_ts", "allow_commit_timestamp", "TRUE"},
    });
    EXPECT_THAT(column_options_results, IsOkAndHoldsRows(expected_options));
  } else {
    auto expected_options = std::vector<ValueRow>({
        {"TestQueue2", "CommitTimestamp", "allow_commit_timestamp", "TRUE"},
    });
    EXPECT_THAT(column_options_results, IsOkAndHoldsRows(expected_options));
  }
}

TEST_P(InformationSchemaTest, LocalityGroupOptions) {
  if (in_prod_env()) {
    GTEST_SKIP() << "Tiered storage locality group options are not enabled by "
                    "default in the prod test environment.";
  }

  constexpr absl::string_view kQuery = R"sql(
      SELECT locality_group_name, option_name, option_value
      FROM information_schema.locality_group_options
      ORDER BY locality_group_name, option_name
    )sql";

  // Before any DDL, only the implicit default locality group is present.
  EXPECT_THAT(Query(std::string(kQuery)),
              IsOkAndHoldsRows({
                  {"default", "ssd_to_hdd_spill_timespan", Ns()},
                  {"default", "storage", "ssd"},
              }));

  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK(UpdateSchema({
        "CREATE LOCALITY GROUP plain",
        "CREATE LOCALITY GROUP ssd_group STORAGE 'ssd'",
        "CREATE LOCALITY GROUP hdd_group STORAGE 'hdd' "
        "SSD_TO_HDD_SPILL_TIMESPAN '10d'",
        "CREATE LOCALITY GROUP spill_group SSD_TO_HDD_SPILL_TIMESPAN '1h'",
    }));
  } else {
    GOOGLESQL_ASSERT_OK(UpdateSchema({
        "CREATE LOCALITY GROUP plain",
        "CREATE LOCALITY GROUP ssd_group OPTIONS (storage = 'ssd')",
        "CREATE LOCALITY GROUP hdd_group OPTIONS "
        "(storage = 'hdd', ssd_to_hdd_spill_timespan = '10d')",
        "CREATE LOCALITY GROUP spill_group OPTIONS "
        "(ssd_to_hdd_spill_timespan = '1h')",
    }));
  }

  EXPECT_THAT(Query(std::string(kQuery)),
              IsOkAndHoldsRows({
                  {"default", "ssd_to_hdd_spill_timespan", Ns()},
                  {"default", "storage", "ssd"},
                  {"hdd_group", "ssd_to_hdd_spill_timespan", "10d"},
                  {"hdd_group", "storage", "hdd"},
                  {"plain", "ssd_to_hdd_spill_timespan", Ns()},
                  {"plain", "storage", "ssd"},
                  {"spill_group", "ssd_to_hdd_spill_timespan", "1h"},
                  {"spill_group", "storage", "ssd"},
                  {"ssd_group", "ssd_to_hdd_spill_timespan", Ns()},
                  {"ssd_group", "storage", "ssd"},
              }));

  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK(UpdateSchema({
        "ALTER LOCALITY GROUP hdd_group STORAGE NULL "
        "SSD_TO_HDD_SPILL_TIMESPAN NULL",
        "DROP LOCALITY GROUP spill_group",
    }));
  } else {
    GOOGLESQL_ASSERT_OK(UpdateSchema({
        "ALTER LOCALITY GROUP hdd_group SET OPTIONS "
        "(storage = NULL, ssd_to_hdd_spill_timespan = NULL)",
        "DROP LOCALITY GROUP spill_group",
    }));
  }

  EXPECT_THAT(Query(std::string(kQuery)),
              IsOkAndHoldsRows({
                  {"default", "ssd_to_hdd_spill_timespan", Ns()},
                  {"default", "storage", "ssd"},
                  {"hdd_group", "ssd_to_hdd_spill_timespan", Ns()},
                  {"hdd_group", "storage", "ssd"},
                  {"plain", "ssd_to_hdd_spill_timespan", Ns()},
                  {"plain", "storage", "ssd"},
                  {"ssd_group", "ssd_to_hdd_spill_timespan", Ns()},
                  {"ssd_group", "storage", "ssd"},
              }));

  // Overriding `default` updates groups without an explicit `storage` option
  // while leaving explicit overrides intact.
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK(UpdateSchema({
        R"sql(ALTER LOCALITY GROUP "default" STORAGE 'hdd')sql",
    }));
  } else {
    GOOGLESQL_ASSERT_OK(UpdateSchema({
        "ALTER LOCALITY GROUP default SET OPTIONS (storage = 'hdd')",
    }));
  }

  EXPECT_THAT(Query(std::string(kQuery)),
              IsOkAndHoldsRows({
                  {"default", "ssd_to_hdd_spill_timespan", Ns()},
                  {"default", "storage", "hdd"},
                  {"hdd_group", "ssd_to_hdd_spill_timespan", Ns()},
                  {"hdd_group", "storage", "hdd"},
                  {"plain", "ssd_to_hdd_spill_timespan", Ns()},
                  {"plain", "storage", "hdd"},
                  {"ssd_group", "ssd_to_hdd_spill_timespan", Ns()},
                  {"ssd_group", "storage", "ssd"},
              }));

  // Resetting `default` storage to NULL restores 'ssd' for `default` and
  // inheriting groups, while `ssd_to_hdd_spill_timespan` on `default` does not
  // propagate to other groups.
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK(UpdateSchema({
        R"sql(ALTER LOCALITY GROUP "default" STORAGE NULL )sql"
        "SSD_TO_HDD_SPILL_TIMESPAN '5d'",
    }));
  } else {
    GOOGLESQL_ASSERT_OK(UpdateSchema({
        "ALTER LOCALITY GROUP default SET OPTIONS "
        "(storage = NULL, ssd_to_hdd_spill_timespan = '5d')",
    }));
  }

  EXPECT_THAT(Query(std::string(kQuery)),
              IsOkAndHoldsRows({
                  {"default", "ssd_to_hdd_spill_timespan", "5d"},
                  {"default", "storage", "ssd"},
                  {"hdd_group", "ssd_to_hdd_spill_timespan", Ns()},
                  {"hdd_group", "storage", "ssd"},
                  {"plain", "ssd_to_hdd_spill_timespan", Ns()},
                  {"plain", "storage", "ssd"},
                  {"ssd_group", "ssd_to_hdd_spill_timespan", Ns()},
                  {"ssd_group", "storage", "ssd"},
              }));
}

}  // namespace

}  // namespace test
}  // namespace emulator
}  // namespace spanner
}  // namespace google
