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
#include <tuple>
#include <vector>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "tests/common/proto_matchers.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/substitute.h"
#include "google/cloud/spanner/json.h"
#include "google/cloud/spanner/numeric.h"
#include "common/feature_flags.h"
#include "tests/common/scoped_feature_flags_setter.h"
#include "tests/conformance/common/database_test_base.h"

namespace google {
namespace spanner {
namespace emulator {
namespace test {

namespace {

using cloud::spanner::JsonB;
using cloud::spanner::MakePgNumeric;
using cloud::spanner::PgNumeric;
using googlesql_base::testing::StatusIs;

class DmlTest
    : public DatabaseTest,
      public testing::WithParamInterface<database_api::DatabaseDialect> {
 public:
  DmlTest()
      : feature_flags_({.enable_postgresql_interface = true,
                        .enable_insert_on_conflict_dml = true}) {}

  void SetUp() override {
    dialect_ = GetParam();
    DatabaseTest::SetUp();
  }

  absl::Status SetUpDatabase() override {
    EmulatorFeatureFlags::Flags flags;
    emulator::test::ScopedEmulatorFeatureFlagsSetter setter(flags);
    return SetSchemaFromFile("dml.test");
  }

 protected:
  void PopulateDatabase() {
    // Write fixure data to use in delete tests.
    GOOGLESQL_EXPECT_OK(
        CommitDml({SqlStatement("INSERT INTO users(id, name, age) VALUES "
                                "(1, 'Levin', 27), (2, 'Mark', 32), "
                                "(10, 'Douglas', 31)")}));
  }

 private:
  test::ScopedEmulatorFeatureFlagsSetter feature_flags_;
};

INSTANTIATE_TEST_SUITE_P(
    PerDialectDmlTests, DmlTest,
    testing::Values(database_api::DatabaseDialect::GOOGLE_STANDARD_SQL,
                    database_api::DatabaseDialect::POSTGRESQL),
    [](const testing::TestParamInfo<DmlTest::ParamType>& info) {
      return database_api::DatabaseDialect_Name(info.param);
    });

TEST_P(DmlTest, CanInsertAndUpdateInSameTransaction) {
  // Note that column Age is not part of update columns.
  GOOGLESQL_ASSERT_OK(CommitDml(
      {SqlStatement("INSERT INTO users(id, name, age) VALUES (1, 'Levin', 27)"),
       SqlStatement("UPDATE users SET name = 'Mark' WHERE id = 1")}));
  EXPECT_THAT(Query("SELECT id, name, age FROM users"),
              IsOkAndHoldsRows({{1, "Mark", 27}}));
}

TEST_P(DmlTest, InsertsNullValuesForUnspecifiedColumns) {
  // Nullable columns that are not specified are assigned default null values.
  GOOGLESQL_ASSERT_OK(
      CommitDml({SqlStatement("INSERT INTO users(id, updated) VALUES "
                              "(10, '2015-10-13T02:19:40Z')")}));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto timestamp,
                       ParseRFC3339TimeSeconds("2015-10-13T02:19:40Z"));
  EXPECT_THAT(Query("SELECT id, name, age, updated FROM users"),
              IsOkAndHoldsRows({{10, Null<std::string>(), Null<std::int64_t>(),
                                 timestamp}}));
}

TEST_P(DmlTest, CanInsertPrimaryKeyOnly) {
  GOOGLESQL_ASSERT_OK(CommitDml({SqlStatement("INSERT INTO users(id) VALUES (10)")}));
  EXPECT_THAT(Query("SELECT id, name, age, updated FROM users"),
              IsOkAndHoldsRows({{10, Null<std::string>(), Null<std::int64_t>(),
                                 Null<Timestamp>()}}));
}

TEST_P(DmlTest, CanDeleteFromTable) {
  PopulateDatabase();
  EXPECT_THAT(Query("SELECT id, name, age FROM users ORDER BY id"),
              IsOkAndHoldsRows(
                  {{1, "Levin", 27}, {2, "Mark", 32}, {10, "Douglas", 31}}));

  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    // PG doesn't need a WHERE clause.
    GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement("DELETE FROM users")}));
  } else {
    GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement("DELETE FROM users WHERE true")}));
  }

  EXPECT_THAT(Query("SELECT id, name, age FROM users"), IsOkAndHoldsRows({}));
}

TEST_P(DmlTest, CanDeleteRangeFromTable) {
  PopulateDatabase();
  EXPECT_THAT(Query("SELECT id, name, age FROM users ORDER BY id"),
              IsOkAndHoldsRows(
                  {{1, "Levin", 27}, {2, "Mark", 32}, {10, "Douglas", 31}}));

  // Should delete only user with id 2.
  GOOGLESQL_EXPECT_OK(
      CommitDml({SqlStatement("DELETE FROM users WHERE id > 1 AND id < 10")}));

  EXPECT_THAT(Query("SELECT id, name, age FROM users ORDER BY id"),
              IsOkAndHoldsRows({{1, "Levin", 27}, {10, "Douglas", 31}}));
}

TEST_P(DmlTest, DeleteWithEmptyKeysIsNoOp) {
  PopulateDatabase();
  EXPECT_THAT(Query("SELECT id, name, age FROM users ORDER BY id"),
              IsOkAndHoldsRows(
                  {{1, "Levin", 27}, {2, "Mark", 32}, {10, "Douglas", 31}}));

  GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement("DELETE FROM users WHERE false")}));

  EXPECT_THAT(Query("SELECT id, name, age FROM users ORDER BY id"),
              IsOkAndHoldsRows(
                  {{1, "Levin", 27}, {2, "Mark", 32}, {10, "Douglas", 31}}));
}

TEST_P(DmlTest, CanExecuteUpdateAfterDelete) {
  GOOGLESQL_ASSERT_OK(
      CommitDml({SqlStatement("INSERT INTO users(id, updated) VALUES "
                              "(10, '2015-10-13T02:19:40Z')")}));
  GOOGLESQL_EXPECT_OK(CommitDml(
      {SqlStatement("DELETE FROM users WHERE id = 10"),
       SqlStatement("UPDATE users SET name = 'Mark' WHERE id = 10")}));

  EXPECT_THAT(Query("SELECT id, name, age FROM users"), IsOkAndHoldsRows({}));
}

TEST_P(DmlTest, CanUpdateWithNullValue) {
  GOOGLESQL_ASSERT_OK(
      CommitDml({SqlStatement("INSERT INTO users(id, name, age) "
                              "VALUES (1, 'Levin', 27)")}));
  ASSERT_THAT(Query("SELECT id, name, age FROM users WHERE name IS NOT NULL"),
              IsOkAndHoldsRows({{1, "Levin", 27}}));

  // Update name to Null in the existing row.
  GOOGLESQL_ASSERT_OK(
      CommitDml({SqlStatement("UPDATE users SET name = NULL WHERE true")}));
  EXPECT_THAT(Query("SELECT id, name, age FROM users WHERE name IS NOT NULL"),
              IsOkAndHoldsRows({}));
}

TEST_P(DmlTest, CanUpdateWithPDMLMaxParallelism) {
  // pdml_max_parallelism hint is not supported with PG dialect.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  GOOGLESQL_ASSERT_OK(
      CommitDml({SqlStatement("INSERT INTO users(id, name, age) "
                              "VALUES (1, 'Levin', 27)")}));
  ASSERT_THAT(Query("SELECT id, name, age FROM users WHERE name IS NOT NULL"),
              IsOkAndHoldsRows({{1, "Levin", 27}}));

  // Update statement with pdml_max_parallelism.
  GOOGLESQL_ASSERT_OK(
      CommitDml({SqlStatement("@{pdml_max_parallelism=3} UPDATE users "
                              "SET name = NULL WHERE true")}));
  EXPECT_THAT(Query("SELECT id, name, age FROM users WHERE name IS NOT NULL"),
              IsOkAndHoldsRows({}));
}

TEST_P(DmlTest, CanInsertIntoTableWithNullableKey) {
  // Spanner PG dialect doesn't support nullable primary keys.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  GOOGLESQL_ASSERT_OK(
      CommitDml({SqlStatement("INSERT INTO nullable(key, value) "
                              "Values (NULL, 'Value1')")}));
  EXPECT_THAT(Query("SELECT key, value FROM nullable"),
              IsOkAndHoldsRows({{Null<std::int64_t>(), "Value1"}}));
}

TEST_P(DmlTest, CannotInsertMultipleRowsIntoSingletonTable) {
  // Spanner PG dialect doesn't support tables without primary keys.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  // Cannot insert multiple rows in same dml statement in a singleton table.
  EXPECT_THAT(
      CommitDml({SqlStatement("INSERT INTO singleton (col1, col2) Values "
                              "('val11', 'val21'), ('val12', 'val22')")}),
      StatusIs(in_prod_env() ? absl::StatusCode::kInvalidArgument
                             : absl::StatusCode::kAlreadyExists));

  // Cannot insert multiple rows in multiple dml statements either in a
  // singleton table.
  GOOGLESQL_ASSERT_OK(
      CommitDml({SqlStatement("INSERT INTO singleton (col1, col2) Values "
                              "('val11', 'val21')")}));
  EXPECT_THAT(
      CommitDml({SqlStatement("INSERT INTO singleton (col1, col2) Values "
                              "('val12', 'val22')")}),
      StatusIs(absl::StatusCode::kAlreadyExists));
}

TEST_P(DmlTest, CanUpdateEmptySingletonTable) {
  // Spanner PG dialect doesn't support tables without primary keys.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  GOOGLESQL_EXPECT_OK(CommitDml(
      {SqlStatement("UPDATE singleton SET col1 = 'val1' WHERE true")}));
  EXPECT_THAT(Query("SELECT col1, col2 FROM singleton"), IsOkAndHoldsRows({}));
}

TEST_P(DmlTest, CanUpdateSingletonTable) {
  // Spanner PG dialect doesn't support tables without primary keys.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  GOOGLESQL_ASSERT_OK(
      CommitDml({SqlStatement("INSERT INTO singleton (col1, col2) Values "
                              "('val11', 'val21')")}));
  GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement(
      "UPDATE singleton SET col1 = 'val12', col2 = 'val22' WHERE true")}));
  EXPECT_THAT(Query("SELECT col1, col2 FROM singleton"),
              IsOkAndHoldsRows({{"val12", "val22"}}));
}

TEST_P(DmlTest, CanDeleteFromEmptySingletonTable) {
  // Spanner PG dialect doesn't support tables without primary keys.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  EXPECT_THAT(Query("SELECT col1, col2 FROM singleton"), IsOkAndHoldsRows({}));
  GOOGLESQL_ASSERT_OK(CommitDml({SqlStatement("DELETE FROM singleton WHERE true")}));
  EXPECT_THAT(Query("SELECT col1, col2 FROM singleton"), IsOkAndHoldsRows({}));
}

TEST_P(DmlTest, CanDeleteFromSingletonTable) {
  // Spanner PG dialect doesn't support tables without primary keys.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  GOOGLESQL_ASSERT_OK(
      CommitDml({SqlStatement("INSERT INTO singleton (col1, col2) Values "
                              "('val11', 'val21')")}));
  GOOGLESQL_ASSERT_OK(CommitDml({SqlStatement("DELETE FROM singleton WHERE true")}));
  EXPECT_THAT(Query("SELECT col1, col2 FROM singleton"), IsOkAndHoldsRows({}));
}

TEST_P(DmlTest, DeleteWithEmptyKeysIsNoOpForSingletonTable) {
  // Spanner PG dialect doesn't support tables without primary keys.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  GOOGLESQL_ASSERT_OK(
      CommitDml({SqlStatement("INSERT INTO singleton (col1, col2) Values "
                              "('val11', 'val21')")}));
  GOOGLESQL_ASSERT_OK(CommitDml({SqlStatement("DELETE FROM singleton WHERE false")}));
  EXPECT_THAT(Query("SELECT col1, col2 FROM singleton"),
              IsOkAndHoldsRows({{"val11", "val21"}}));
}

TEST_P(DmlTest, CannotUseReadOnlyTransaction) {
  EXPECT_THAT(
      ExecuteDmlTransaction(Transaction(Transaction::ReadOnlyOptions()),
                            SqlStatement("INSERT INTO users(id) VALUES(1)")),
      StatusIs(absl::StatusCode::kInvalidArgument));

  EXPECT_THAT(QuerySingleUseTransaction(
                  Transaction::SingleUseOptions{Transaction::ReadOnlyOptions{}},
                  SqlStatement("INSERT INTO users(id) VALUES(1)")),
              StatusIs(absl::StatusCode::kInvalidArgument));
}

TEST_P(DmlTest, CanInsertToArrayColumns) {
  std::string values = (GetParam() == database_api::DatabaseDialect::POSTGRESQL)
                           ? "VALUES(1, ARRAY [10])"
                           : "VALUES(1, ARRAY<INT64>[10])";

  // Array literals.
  GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement(
      absl::StrCat("INSERT INTO arrayfields(key, arraycol) ", values))}));

  // Array parameters.
  values = (GetParam() == database_api::DatabaseDialect::POSTGRESQL)
               ? "VALUES($1, $2)"
               : "VALUES(@p1, @p2)";
  GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement(
      absl::StrCat("INSERT INTO arrayfields(key, arraycol) ", values),
      SqlStatement::ParamType{
          {"p1", Value(2)},
          {"p2", Value(std::vector<int64_t>{10, 20, 30})}})}));

  EXPECT_THAT(Query("SELECT key, arraycol FROM arrayfields ORDER BY key"),
              IsOkAndHoldsRows({
                  {1, Value(std::vector<int64_t>{10})},
                  {2, Value(std::vector<int64_t>{10, 20, 30})},
              }));
}

TEST_P(DmlTest, CanInsertMultipleRowsUsingStructParam) {
  // Spanner PG dialect doesn't support STRUCTs.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  using StructType = std::tuple<int64_t, std::string>;
  GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement(
      "INSERT INTO users(id, name) "
      "SELECT * FROM UNNEST(@p1)",
      SqlStatement::ParamType{
          {"p1", Value(std::vector<StructType>{StructType{1, "abc"},
                                               StructType{2, "def"}})}})}));

  EXPECT_THAT(Query("SELECT id, name FROM users ORDER BY id"),
              IsOkAndHoldsRows({{1, "abc"}, {2, "def"}}));
}

TEST_P(DmlTest, CannotCommitWithBadMutation) {
  std::string value = GetParam() == database_api::DatabaseDialect::POSTGRESQL
                          ? "'abc'"
                          : "\"abc\"";

  Transaction txn{Transaction::ReadWriteOptions{}};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto result,
      ExecuteDmlTransaction(
          txn, SqlStatement(absl::Substitute(
                   "INSERT INTO users(id, name) VALUES(1, $0)", value))));

  // Check read-your-writes
  EXPECT_THAT(QueryTransaction(txn, "SELECT id, name FROM users"),
              IsOkAndHoldsRow({1, "abc"}));

  // Build an invalid mutation referencing a non-existent column.
  auto mut1 = MakeInsert("users", {"id"}, 2);
  auto mut2 = MakeInsert("users", {"NON_EXISTENT_COLUMN"}, 3);
  auto mut3 = MakeInsert("users", {"id"}, 4);

  // Try to commit the transaction, it should fail.
  EXPECT_THAT(
      CommitTransaction(txn,
                        {
                            MakeInsert("users", {"id"}, 2),
                            MakeInsert("users", {"NON_EXISTENT_COLUMN"}, 3),
                            MakeInsert("users", {"id"}, 4),
                        }),
      StatusIs(absl::StatusCode::kNotFound));

  // Check that the DML statement was not committed.
  EXPECT_THAT(Query("SELECT id FROM users"), IsOkAndHoldsRows({}));
}

TEST_P(DmlTest, CanUseIndexHintInInsertStatement) {
  // Spanner PG dialect doesn't support nullable indexes.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }

  GOOGLESQL_EXPECT_OK(Insert("nullable", {"key", "value"}, {1, "Peter"}));

  GOOGLESQL_EXPECT_OK(
      CommitDml({SqlStatement("INSERT INTO users(id, name) "
                              "SELECT key, value "
                              "FROM nullable@{force_index=nullableindex} ")}));

  EXPECT_THAT(Query("SELECT id, name FROM users ORDER BY id"),
              IsOkAndHoldsRow({1, "Peter"}));
}

TEST_P(DmlTest, CanUseIndexHintInDeleteStatement) {
  // Spanner PG dialect doesn't support nullable indexes or this hint syntax.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }

  GOOGLESQL_EXPECT_OK(Insert("nullable", {"key", "value"}, {1, "Peter"}));

  EXPECT_THAT(Query("SELECT key, value FROM nullable"),
              IsOkAndHoldsRow({1, "Peter"}));

  GOOGLESQL_EXPECT_OK(CommitDml(
      {SqlStatement("DELETE FROM nullable@{force_index=nullableindex} "
                    "WHERE value = 'Peter'")}));

  EXPECT_THAT(Query("SELECT key, value FROM nullable"), IsOkAndHoldsRows({}));
}

TEST_P(DmlTest, CanUseForceIndexHintInUpdateStatement) {
  // Spanner PG dialect doesn't support nullable indexes or this hint syntax.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }

  GOOGLESQL_EXPECT_OK(Insert("nullable", {"key", "value"}, {1, "Peter"}));
  GOOGLESQL_EXPECT_OK(Insert("nullable", {"key", "value"}, {2, "James"}));

  EXPECT_THAT(Query("SELECT key, value FROM nullable ORDER BY key"),
              IsOkAndHoldsRows({{1, "Peter"}, {2, "James"}}));

  // This UPDATE should use the index to find the row.
  GOOGLESQL_EXPECT_OK(
      CommitDml({SqlStatement("UPDATE nullable@{force_index=nullableindex} n "
                              "SET n.value = 'Smith' "
                              "WHERE n.value = 'Peter'")}));

  EXPECT_THAT(Query("SELECT key, value FROM nullable ORDER BY key"),
              IsOkAndHoldsRows({{1, "Smith"}, {2, "James"}}));
}

TEST_P(DmlTest, GroupByScanOptimizationHintSyntax) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) GTEST_SKIP();

  GOOGLESQL_EXPECT_OK(Insert("users", {"id", "name", "age"}, {1, "John", 30}));
  GOOGLESQL_EXPECT_OK(Insert("users", {"id", "name", "age"}, {2, "Jane", 30}));

  GOOGLESQL_EXPECT_OK(Query(
      "SELECT age FROM users@{GROUPBY_SCAN_OPTIMIZATION=TRUE} GROUP BY age"));
  GOOGLESQL_EXPECT_OK(Query(
      "SELECT age FROM users@{GROUPBY_SCAN_OPTIMIZATION=FALSE} GROUP BY age"));
}

TEST_P(DmlTest, IndexStrategyForceIndexUnionHint) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) GTEST_SKIP();

  GOOGLESQL_ASSERT_OK(UpdateSchema(
      {"CREATE TABLE TableWithMultiIndex (K INT64, ColA INT64, ColB INT64, Val "
       "STRING(MAX)) PRIMARY KEY(K)",
       "CREATE INDEX IndexColA ON TableWithMultiIndex(ColA)",
       "CREATE INDEX IndexColB ON TableWithMultiIndex(ColB)"}));
  GOOGLESQL_EXPECT_OK(Insert("TableWithMultiIndex", {"K", "ColA", "ColB", "Val"},
                   {1, 10, 100, "A"}));
  GOOGLESQL_EXPECT_OK(Insert("TableWithMultiIndex", {"K", "ColA", "ColB", "Val"},
                   {2, 20, 200, "B"}));
  GOOGLESQL_EXPECT_OK(Insert("TableWithMultiIndex", {"K", "ColA", "ColB", "Val"},
                   {3, 10, 300, "C"}));

  EXPECT_THAT(Query("SELECT K, Val FROM "
                    "TableWithMultiIndex@{INDEX_STRATEGY=FORCE_INDEX_UNION} "
                    "WHERE ColA = 10 OR ColB = 200 ORDER BY K"),
              IsOkAndHoldsRows({{1, "A"}, {2, "B"}, {3, "C"}}));
}

TEST_P(DmlTest, HintsWithScanMethod) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  GOOGLESQL_EXPECT_OK(Insert("users", {"id", "name"}, {1, "John"}));
  GOOGLESQL_EXPECT_OK(
      Query("SELECT ID, Name FROM "
            "users@{SCAN_METHOD=BATCH}"));
}
TEST_P(DmlTest, SeekableKeySizeHintTest) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK(
      UpdateSchema({"CREATE TABLE SeekTable (K1 INT64, K2 INT64, V INT64) "
                    "PRIMARY KEY(K1, K2)",
                    "CREATE INDEX SeekIndex ON SeekTable(K1, K2)"}));
  GOOGLESQL_EXPECT_OK(Insert("SeekTable", {"K1", "K2", "V"}, {1, 1, 100}));

  if (in_prod_env()) {
    GOOGLESQL_EXPECT_OK(
        Query("SELECT V FROM SeekTable@{FORCE_INDEX=SeekIndex, "
              "SEEKABLE_KEY_SIZE=1} WHERE K1 = 1 AND K2 = 1"));
    GOOGLESQL_EXPECT_OK(
        Query("SELECT V FROM SeekTable@{FORCE_INDEX=SeekIndex, "
              "SEEKABLE_KEY_SIZE=0} WHERE K1 = 1 AND K2 = 1"));
  } else {  // Emulator behavior
    const std::string expected_error = "Unsupported hint: SEEKABLE_KEY_SIZE";
    EXPECT_THAT(Query("SELECT V FROM SeekTable@{FORCE_INDEX=SeekIndex, "
                      "SEEKABLE_KEY_SIZE=1} WHERE K1 = 1 AND K2 = 1"),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         testing::HasSubstr(expected_error)));
    EXPECT_THAT(Query("SELECT V FROM SeekTable@{FORCE_INDEX=SeekIndex, "
                      "SEEKABLE_KEY_SIZE=0} WHERE K1 = 1 AND K2 = 1"),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         testing::HasSubstr(expected_error)));
    EXPECT_THAT(Query("SELECT V FROM SeekTable@{FORCE_INDEX=SeekIndex, "
                      "SEEKABLE_KEY_SIZE=17} WHERE K1 = 1 AND K2 = 1"),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         testing::HasSubstr(expected_error)));
    EXPECT_THAT(Query("SELECT V FROM SeekTable@{SEEKABLE_KEY_SIZE=1} "
                      "WHERE K1 = 1 AND K2 = 1"),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         testing::HasSubstr(expected_error)));
  }
}

TEST_P(DmlTest, CanUseIndexHintInUpdateStatement) {
  // Spanner PG dialect doesn't support nullable indexes.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }

  GOOGLESQL_EXPECT_OK(Insert("nullable", {"key", "value"}, {1, "Peter"}));
  GOOGLESQL_EXPECT_OK(Insert("users", {"id", "name"}, {1, "Paul"}));

  GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement(
      "UPDATE users SET name = 'Peter' "
      "WHERE id IN "
      "(SELECT key FROM nullable@{force_index=nullableindex})")}));

  EXPECT_THAT(Query("SELECT id, name FROM users ORDER BY id"),
              IsOkAndHoldsRow({1, "Peter"}));
}

TEST_P(DmlTest, NumericKey) {
  // TODO: Unskip after PG.NUMERIC indexing is supported.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }

  // Insert DML
  GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement(
      "INSERT INTO numerictable(key, val) VALUES (NUMERIC'-12.3', -1), "
      "(NUMERIC'0', 0), (NUMERIC'12.3', 1)")}));

  // Update DML
  GOOGLESQL_EXPECT_OK(CommitDml(
      {SqlStatement("UPDATE numerictable SET val = 2 WHERE key = 12.3")}));

  EXPECT_THAT(Query("SELECT t.val FROM numerictable t ORDER BY t.key"),
              IsOkAndHoldsRows({{-1}, {0}, {2}}));

  // Delete DML
  GOOGLESQL_EXPECT_OK(
      CommitDml({SqlStatement("DELETE FROM numerictable t WHERE t.key < 0")}));

  EXPECT_THAT(Query("SELECT t.val FROM numerictable t ORDER BY t.key"),
              IsOkAndHoldsRows({{0}, {2}}));
}

TEST_P(DmlTest, NumericType) {
  // TODO: Remove test after PG.NUMERIC indexing is supported and
  // this test can be combined with the NumericKey test above.
  if (GetParam() == database_api::DatabaseDialect::GOOGLE_STANDARD_SQL) {
    GTEST_SKIP();
  }

  // Insert DML
  GOOGLESQL_EXPECT_OK(CommitDml(
      {SqlStatement("INSERT INTO numerictable(id, val) VALUES (-1, -12.3), "
                    "(0, 0.1), (1, 12.3)")}));

  // Update DML
  GOOGLESQL_EXPECT_OK(CommitDml(
      {SqlStatement("UPDATE numerictable SET val = 2.2 WHERE id = 1")}));

  EXPECT_THAT(Query("SELECT t.val FROM numerictable t ORDER BY t.id"),
              IsOkAndHoldsRows({{*MakePgNumeric("-12.3")},
                                {*MakePgNumeric("0.1")},
                                {*MakePgNumeric("2.2")}}));

  // Delete DML
  GOOGLESQL_EXPECT_OK(
      CommitDml({SqlStatement("DELETE FROM numerictable t WHERE t.id < 0")}));

  EXPECT_THAT(
      Query("SELECT t.val FROM numerictable t ORDER BY t.id"),
      IsOkAndHoldsRows({{*MakePgNumeric("0.1")}, {*MakePgNumeric("2.2")}}));
}

TEST_P(DmlTest, JsonType) {
  std::string value = GetParam() == database_api::DatabaseDialect::POSTGRESQL
                          ? R"('{"a":"str"}')"
                          : R"(JSON '{"a":"str"}')";

  // Insert DML
  GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement(absl::Substitute(R"(
        INSERT INTO jsontable(id, val) VALUES (3, $0)
  )",
                                                     value))}));

  GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement(R"(
        INSERT INTO jsontable(id, val) VALUES (4, NULL)
  )")}));

  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    // Can't insert a text value as a jsonb value.
    EXPECT_THAT(CommitDml({SqlStatement(R"(
          INSERT INTO jsontable(id, val) VALUES (10, 'abc'::text)
    )")}),
                StatusIs(absl::StatusCode::kInvalidArgument));
  }

  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(Query("SELECT t.val FROM jsontable t WHERE id = 3"),
                IsOkAndHoldsRow({JsonB(R"({"a": "str"})")}));
  } else {
    EXPECT_THAT(
        Query("SELECT TO_JSON_STRING(t.Val) FROM jsontable t WHERE id = 3"),
        IsOkAndHoldsRow({R"({"a":"str"})"}));
  }
  EXPECT_THAT(Query("SELECT id FROM jsontable t WHERE val IS NULL"),
              IsOkAndHoldsRow({Value(4)}));
  EXPECT_THAT(Query("SELECT id FROM jsontable t WHERE val IS NOT NULL"),
              IsOkAndHoldsRow({Value(3)}));

  // Update DML
  value = GetParam() == database_api::DatabaseDialect::POSTGRESQL
              ? R"('{"a":"newstr", "b":123}')"
              : R"(JSON '{"a":"newstr", "b":123}')";
  GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement(absl::Substitute(
      R"(UPDATE jsontable SET val = $0 WHERE id = 3)", value))}));

  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(Query("SELECT t.Val FROM jsontable t WHERE id = 3"),
                IsOkAndHoldsRow({JsonB(R"({"a": "newstr", "b": 123})")}));
  } else {
    EXPECT_THAT(
        Query("SELECT TO_JSON_STRING(t.Val) FROM jsontable t WHERE id = 3"),
        IsOkAndHoldsRow({R"({"a":"newstr","b":123})"}));
  }
}

TEST_P(DmlTest, ReturningCommitTimestamp) {
  EmulatorFeatureFlags::Flags flags;
  flags.enable_dml_returning = true;
  emulator::test::ScopedEmulatorFeatureFlagsSetter setter(flags);

  std::string returning =
      (GetParam() == database_api::DatabaseDialect::POSTGRESQL) ? "RETURNING"
                                                                : "THEN RETURN";

  // Commit timestamp columns can be returned as long as the value is not
  // PENDING_COMMIT_TIMESTAMP.
  std::vector<ValueRow> result;
  GOOGLESQL_EXPECT_OK(CommitDmlReturning(
      {SqlStatement(absl::Substitute(
          "INSERT INTO committimestamptable(id, commit_ts) VALUES "
          "(1, '2000-01-01') $0 commit_ts;",
          returning))},
      result));

  // They cannot be directly returned if the value is PENDING_COMMIT_TIMESTAMP.
  std::string pct = (GetParam() == database_api::DatabaseDialect::POSTGRESQL)
                        ? "SPANNER.PENDING_COMMIT_TIMESTAMP()"
                        : "PENDING_COMMIT_TIMESTAMP()";
  EXPECT_THAT(CommitDmlReturning(
                  {SqlStatement(absl::Substitute(
                      "INSERT INTO committimestamptable(id, commit_ts) VALUES "
                      "(2, $0) $1 commit_ts;",
                      pct, returning))},
                  result),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       testing::HasSubstr(
                           "The PENDING_COMMIT_TIMESTAMP() function may only "
                           "be used as a value for INSERT or UPDATE")));

  // They cannot be used by an expression that is returned if the value is
  // PENDING_COMMIT_TIMESTAMP.
  std::string cast_type =
      (GetParam() == database_api::DatabaseDialect::POSTGRESQL) ? "varchar"
                                                                : "string";
  EXPECT_THAT(
      CommitDmlReturning(
          {SqlStatement(absl::Substitute(
              "UPDATE committimestamptable SET commit_ts = $0 WHERE id = 1 "
              "$1 cast(commit_ts AS $2);",
              pct, returning, cast_type))},
          result),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          testing::HasSubstr("The PENDING_COMMIT_TIMESTAMP() function may only "
                             "be used as a value for INSERT or UPDATE")));
}

TEST_P(DmlTest, Returning) {
  EmulatorFeatureFlags::Flags flags;
  flags.enable_dml_returning = true;
  emulator::test::ScopedEmulatorFeatureFlagsSetter setter(flags);

  std::string returning =
      (GetParam() == database_api::DatabaseDialect::POSTGRESQL) ? "RETURNING"
                                                                : "THEN RETURN";

  // Insert THEN RETURN
  std::vector<ValueRow> result_for_insert;
  GOOGLESQL_EXPECT_OK(CommitDmlReturning(
      {SqlStatement(absl::Substitute(
          "INSERT INTO users(id, name, age) VALUES (1, 'Levin', 27) "
          "$0 age;",
          returning))},
      result_for_insert));

  absl::StatusOr<std::vector<ValueRow>> result_or = result_for_insert;
  EXPECT_THAT(result_or, IsOkAndHoldsRow({Value(27)}));

  EXPECT_THAT(Query("SELECT age FROM users WHERE id = 1;"),
              IsOkAndHoldsRows({{27}}));

  // Update THEN RETURN
  std::vector<ValueRow> result_for_update;
  GOOGLESQL_EXPECT_OK(
      CommitDmlReturning({SqlStatement(absl::Substitute(
                             "UPDATE users SET age = age + 1 WHERE id = 1 "
                             "$0 age, name;",
                             returning))},
                         result_for_update));
  result_or = result_for_update;
  EXPECT_THAT(result_or, IsOkAndHoldsRow({28, "Levin"}));

  EXPECT_THAT(Query("SELECT age, name FROM users WHERE id = 1;"),
              IsOkAndHoldsRow({28, "Levin"}));

  // Delete THEN RETURN
  std::vector<ValueRow> result_for_delete;
  GOOGLESQL_EXPECT_OK(CommitDmlReturning(
      {SqlStatement(absl::Substitute("DELETE FROM users WHERE id = 1 "
                                     "$0 name, age;",
                                     returning))},
      result_for_delete));
  result_or = result_for_delete;
  EXPECT_THAT(result_or, IsOkAndHoldsRow({"Levin", 28}));
  EXPECT_THAT(Query("SELECT age, name FROM users WHERE id = 1;"),
              IsOkAndHoldsRows({}));
}

TEST_P(DmlTest, ReturningWithAction) {
  // WITH ACTION is available in GoogleSQL only.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }

  EmulatorFeatureFlags::Flags flags;
  flags.enable_upsert_queries_with_returning = true;
  emulator::test::ScopedEmulatorFeatureFlagsSetter setter(flags);

  // Insert THEN RETURN WITH ACTION returns "INSERT" as action string
  std::vector<ValueRow> result_for_insert;
  GOOGLESQL_EXPECT_OK(CommitDmlReturning(
      {SqlStatement("INSERT INTO users(id, name, age) VALUES (1, 'Levin', 27) "
                    "THEN RETURN WITH ACTION AS action age;")},
      result_for_insert));

  absl::StatusOr<std::vector<ValueRow>> result_or = result_for_insert;
  EXPECT_THAT(result_or, IsOkAndHoldsRow({Value(27), "INSERT"}));

  // Update THEN RETURN WITH ACTION returns "UPDATE" as action string
  std::vector<ValueRow> result_for_update;
  GOOGLESQL_EXPECT_OK(CommitDmlReturning(
      {SqlStatement("UPDATE users SET age = age + 1 WHERE id = 1 "
                    "THEN RETURN WITH ACTION AS action age, name;")},
      result_for_update));
  result_or = result_for_update;
  EXPECT_THAT(result_or, IsOkAndHoldsRow({28, "Levin", "UPDATE"}));

  // Delete THEN RETURN WITH ACTION returns "DELETE" as action string
  std::vector<ValueRow> result_for_delete;
  GOOGLESQL_EXPECT_OK(CommitDmlReturning(
      {SqlStatement("DELETE FROM users WHERE id = 1 "
                    "THEN RETURN WITH ACTION AS action name, age;")},
      result_for_delete));
  result_or = result_for_delete;
  EXPECT_THAT(result_or, IsOkAndHoldsRow({"Levin", 28, "DELETE"}));
}

TEST_P(DmlTest, ReturningGeneratedColumns) {
  std::string returning =
      (GetParam() == database_api::DatabaseDialect::POSTGRESQL) ? "RETURNING"
                                                                : "THEN RETURN";

  // Insert THEN RETURN
  std::vector<ValueRow> result_for_insert;
  GOOGLESQL_EXPECT_OK(
      CommitDmlReturning({SqlStatement(absl::Substitute(
                             "INSERT INTO tablegen(k, v1, v2) VALUES (1, 1, 1) "
                             "$0 g1, g2, g3 + 1, v3;",
                             returning))},
                         result_for_insert));
  absl::StatusOr<std::vector<ValueRow>> result_or = result_for_insert;

  EXPECT_THAT(result_or, IsOkAndHoldsRow({3, 2, 4, 2}));
  EXPECT_THAT(Query("SELECT g1, g2, g3 + 1, v3 FROM tablegen WHERE k = 1;"),
              IsOkAndHoldsRow({3, 2, 4, 2}));

  // Update THEN RETURN
  std::vector<ValueRow> result_for_update;
  GOOGLESQL_EXPECT_OK(CommitDmlReturning(
      {SqlStatement(absl::Substitute("UPDATE tablegen SET v1 = 3 WHERE k = 1 "
                                     "$0 g1, g2, g3 + 1;",
                                     returning))},
      result_for_update));
  result_or = result_for_update;
  EXPECT_THAT(result_or, IsOkAndHoldsRow({5, 4, 6}));
  EXPECT_THAT(Query("SELECT g1, g2, g3 + 1 FROM tablegen WHERE k = 1;"),
              IsOkAndHoldsRow({5, 4, 6}));

  // Delete THEN RETURN
  std::vector<ValueRow> result_for_delete;
  GOOGLESQL_EXPECT_OK(CommitDmlReturning(
      {SqlStatement(absl::Substitute("DELETE FROM tablegen WHERE k = 1 "
                                     "$0 g1, g2, g3 + 1, v3;",
                                     returning))},
      result_for_delete));
  result_or = result_for_delete;
  EXPECT_THAT(result_or, IsOkAndHoldsRow({5, 4, 6, 2}));
  EXPECT_THAT(Query("SELECT g1, g2, g3 + 1 FROM tablegen WHERE k = 1;"),
              IsOkAndHoldsRows({}));
}

TEST_P(DmlTest, ReadGeneratedColumnsWithIntervalExpression) {
  GOOGLESQL_EXPECT_OK(CommitDml(
      {SqlStatement("INSERT INTO tablegen(k, v1, v2) VALUES (1, 1, 1) ")}));

  EXPECT_THAT(Query("SELECT v1, v2, b1, b2 FROM tablegen WHERE k = 1;"),
              IsOkAndHoldsRow({1, 1, false, true}));
}

TEST_P(DmlTest, InsertGPK) {
  // Insert with `gpktable1`.
  GOOGLESQL_EXPECT_OK(CommitDml(
      {SqlStatement("INSERT INTO gpktable1(k1, v1, v2) VALUES (1, 1, 0) ")}));
  EXPECT_THAT(Query("SELECT k1, k2_stored, v2 + 5 FROM gpktable1 WHERE k1 = 1"),
              IsOkAndHoldsRow({1, 2, 5}));

  // Insert with `gpktable2`.
  GOOGLESQL_EXPECT_OK(
      CommitDml({SqlStatement("INSERT INTO gpktable2(k1, v1) VALUES (1, 1)")}));
  EXPECT_THAT(
      Query("SELECT k1, k2_stored, v2_stored + 5 FROM gpktable2 WHERE k1 = 1"),
      IsOkAndHoldsRow({1, 3, 11}));
}

TEST_P(DmlTest, UpsertDmlSimpleTable) {
  PopulateDatabase();

  // INSERT OR IGNORE DML.
  std::string sql =
      "INSERT $0 INTO users(id, name, age) "
      "VALUES (3, 'John', 30), (1, 'Bob', 31), (5, 'Susan', 28) $1";
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    sql = absl::Substitute(sql, "", "ON CONFLICT(id) DO NOTHING");
  } else {
    sql = absl::Substitute(sql, "OR IGNORE", "");
  }
  GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement(sql)}));
  EXPECT_THAT(
      Query("SELECT id, name, age FROM users WHERE id < 10 ORDER BY id"),
      IsOkAndHoldsRows({{1, "Levin", 27},
                        {2, "Mark", 32},
                        {3, "John", 30},
                        {5, "Susan", 28}}));

  // INSERT OR UPDATE DML.
  sql =
      "INSERT $0 INTO users(id, name, age) "
      "VALUES (3, 'John', 35), (1, 'Bob', 31), (5, 'Susan', 25) $1";
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    sql = absl::Substitute(sql, "",
                           "ON CONFLICT(id) DO UPDATE SET id = excluded.id, "
                           "name = excluded.name, age = excluded.age");
  } else {
    sql = absl::Substitute(sql, "OR UPDATE", "");
  }
  GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement(sql)}));
  EXPECT_THAT(
      Query("SELECT id, name, age FROM users WHERE id < 10 ORDER BY id"),
      IsOkAndHoldsRows({{1, "Bob", 31},
                        {2, "Mark", 32},
                        {3, "John", 35},
                        {5, "Susan", 25}}));
}

TEST_P(DmlTest, InsertOnConflictDmlSimpleTable) {
  PopulateDatabase();
  std::vector<ValueRow> returning_rows;
  std::string returning_clause =
      (GetParam() == database_api::DatabaseDialect::POSTGRESQL)
          ? "RETURNING id, name, age"
          : "THEN RETURN WITH ACTION AS action id, name, age";

  // INSERT ON CONFLICT DO NOTHING DML.
  std::string sql = absl::StrCat(
      "INSERT INTO users(id, name, age) "
      "VALUES (3, 'John', 30), (1, 'Bob', 31), (5, 'Susan', 28) "
      "ON CONFLICT(id) DO NOTHING ",
      returning_clause);
  GOOGLESQL_EXPECT_OK(CommitDmlReturning({SqlStatement(sql)}, returning_rows));
  absl::StatusOr<std::vector<ValueRow>> rows_or = returning_rows;
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(rows_or,
                IsOkAndHoldsUnorderedRows({{3, "John", 30}, {5, "Susan", 28}}));
  } else {
    EXPECT_THAT(rows_or,
                IsOkAndHoldsUnorderedRows(
                    {{3, "John", 30, "INSERT"}, {5, "Susan", 28, "INSERT"}}));
  }

  EXPECT_THAT(
      Query("SELECT id, name, age FROM users WHERE id < 10 ORDER BY id"),
      IsOkAndHoldsRows({{1, "Levin", 27},
                        {2, "Mark", 32},
                        {3, "John", 30},
                        {5, "Susan", 28}}));

  returning_rows.clear();
  // INSERT ON CONFLICT DO UPDATE DML.
  sql = absl::StrCat(
      "INSERT INTO users(id, name, age) "
      "VALUES (3, 'John', 35), (1, 'Bob', 31), "
      "(5, 'Susan', 25), (6, 'Bill', 25) "
      "ON CONFLICT(id) DO UPDATE SET age = excluded.age + users.age ",
      returning_clause);
  GOOGLESQL_EXPECT_OK(CommitDmlReturning({SqlStatement(sql)}, returning_rows));
  rows_or = returning_rows;
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(rows_or, IsOkAndHoldsUnorderedRows({{3, "John", 65},
                                                    {1, "Levin", 58},
                                                    {5, "Susan", 53},
                                                    {6, "Bill", 25}}));
  } else {
    EXPECT_THAT(rows_or,
                IsOkAndHoldsUnorderedRows({{3, "John", 65, "UPDATE"},
                                           {1, "Levin", 58, "UPDATE"},
                                           {5, "Susan", 53, "UPDATE"},
                                           {6, "Bill", 25, "INSERT"}}));
  }
  EXPECT_THAT(
      Query("SELECT id, name, age FROM users WHERE id < 10 ORDER BY id"),
      IsOkAndHoldsRows({{1, "Levin", 58},
                        {2, "Mark", 32},
                        {3, "John", 65},
                        {5, "Susan", 53},
                        {6, "Bill", 25}}));
}

TEST_P(DmlTest, MultipleInsertOnConflictDmlInTransaction) {
  // INSERT ON CONFLICT DO NOTHING DML.
  auto txn = Transaction(Transaction::ReadWriteOptions());
  std::vector<SqlStatement> sql_statements;
  // This DML inserts the 3 new rows.
  sql_statements.push_back(
      SqlStatement("INSERT INTO users(id, name, age) "
                   "VALUES (3, 'John', 30), (1, 'Bob', 31), (5, 'Susan', 28) "
                   "ON CONFLICT(id) DO NOTHING"));
  // This DML updates the existing rows with id(s) 1, 3, 5 and then inserts
  // two new rows with id 6.
  sql_statements.push_back(SqlStatement(
      "INSERT INTO users(id, name, age) "
      "VALUES (3, 'John', 35), (1, 'Bob', 31), "
      "(5, 'Susan', 25), (6, 'Bill', 25) "
      "ON CONFLICT(id) DO UPDATE SET age = excluded.age + users.age "));
  GOOGLESQL_EXPECT_OK(CommitDmlTransaction(txn, sql_statements));

  EXPECT_THAT(
      Query("SELECT id, name, age FROM users WHERE id < 10 ORDER BY id"),
      IsOkAndHoldsRows({{1, "Bob", 62},
                        {3, "John", 65},
                        {5, "Susan", 53},
                        {6, "Bill", 25}}));
}

TEST_P(DmlTest, InsertOnConflictDmlOnUniqueIndexAsConflictTarget) {
  // Skip the test in PG since we cannot create a non null filtered unique index
  // in PG.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) GTEST_SKIP();

  GOOGLESQL_ASSERT_OK(UpdateSchema(
      {"CREATE TABLE TableWithIndex (K INT64, ColA INT64, ColB INT64, Val "
       "STRING(MAX)) PRIMARY KEY(K)",
       "CREATE UNIQUE INDEX IndexColA ON TableWithIndex(ColA)"}));
  // Load data
  GOOGLESQL_EXPECT_OK(Insert("TableWithIndex", {"K", "ColA", "ColB", "Val"},
                   {1, 10, 100, "A"}));

  std::vector<ValueRow> returning_rows;
  // INSERT ON CONFLICT DO NOTHING DML.
  // 1st row is ignored because ColA already exists in the index.
  // 2nd row is a new row and is inserted.
  std::string sql =
      "INSERT INTO TableWithIndex(K, ColA, ColB) "
      "VALUES (5, 10, 10), (2, 2, 2) "
      "ON CONFLICT(ColA) DO NOTHING THEN RETURN K, ColA, ColB";
  GOOGLESQL_EXPECT_OK(CommitDmlReturning({SqlStatement(sql)}, returning_rows));
  absl::StatusOr<std::vector<ValueRow>> rows_or = returning_rows;
  EXPECT_THAT(rows_or, IsOkAndHoldsUnorderedRows({{2, 2, 2}}));

  // Existing rows are ignored.
  returning_rows.clear();
  sql =
      "INSERT INTO TableWithIndex(K, ColA, ColB) "
      "VALUES (5, 10, 10), (2, 2, 2), (100, 100, 100) "
      "ON CONFLICT ON UNIQUE CONSTRAINT IndexColA DO NOTHING "
      "THEN RETURN K, ColA, ColB";
  GOOGLESQL_EXPECT_OK(CommitDmlReturning({SqlStatement(sql)}, returning_rows));
  rows_or = returning_rows;
  EXPECT_THAT(rows_or, IsOkAndHoldsUnorderedRows({{100, 100, 100}}));

  returning_rows.clear();
  // INSERT ON CONFLICT DO UPDATE DML.
  // 1st row is updated because ColA already exists in the index.
  // The 2nd row is a new row and is inserted.
  sql =
      "INSERT INTO TableWithIndex(K, ColA, ColB, Val) "
      "VALUES (5, 10, 10, '5'), (20, 20, 20, '20') "
      "ON CONFLICT(ColA) DO UPDATE SET ColB = excluded.ColB + 1, "
      "Val = CONCAT('updated_', TableWithIndex.Val) "
      "THEN RETURN WITH ACTION AS action K, ColA, ColB, Val";
  GOOGLESQL_EXPECT_OK(CommitDmlReturning({SqlStatement(sql)}, returning_rows));
  rows_or = returning_rows;
  EXPECT_THAT(rows_or,
              IsOkAndHoldsUnorderedRows({{20, 20, 20, "20", "INSERT"},
                                         {1, 10, 11, "updated_A", "UPDATE"}}));
}

TEST_P(DmlTest, InsertOnConflictDmlNamedSchema) {
  // Skip the test in PG since we cannot create a non null filtered unique index
  // in PG.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) GTEST_SKIP();

  GOOGLESQL_ASSERT_OK(UpdateSchema(
      {"CREATE SCHEMA s1",
       "CREATE TABLE s1.TestTable (K INT64, Val INT64) PRIMARY KEY(K)",
       "CREATE UNIQUE INDEX s1.TestIndex ON s1.TestTable(Val)"}));
  // Load data
  GOOGLESQL_EXPECT_OK(Insert("s1.TestTable", {"K", "Val"}, {1, 1}));

  std::vector<ValueRow> returning_rows;
  // INSERT ON CONFLICT DO NOTHING DML.
  // 1st row is ignored because K:1 already exists.
  // 2nd row is a new row and is inserted.
  std::string sql =
      "INSERT INTO s1.TestTable(K, Val) "
      "VALUES (1, 1), (2, 2) "
      "ON CONFLICT(K) DO NOTHING "
      "THEN RETURN K, Val";
  GOOGLESQL_EXPECT_OK(CommitDmlReturning({SqlStatement(sql)}, returning_rows));
  absl::StatusOr<std::vector<ValueRow>> rows_or = returning_rows;
  EXPECT_THAT(rows_or, IsOkAndHoldsUnorderedRows({{2, 2}}));

  // INSERT ON CONFLICT DO UPDATE DML.
  // Insert a new row in the table and index.
  returning_rows.clear();
  sql =
      "INSERT INTO s1.TestTable(K, Val) "
      "VALUES (3, 3)  "
      "ON CONFLICT ON UNIQUE CONSTRAINT TestIndex "
      "DO UPDATE SET Val = excluded.Val "
      "THEN RETURN K, Val";
  GOOGLESQL_EXPECT_OK(CommitDmlReturning({SqlStatement(sql)}, returning_rows));
  rows_or = returning_rows;
  EXPECT_THAT(rows_or, IsOkAndHoldsUnorderedRows({{3, 3}}));

  returning_rows.clear();
  // INSERT ON CONFLICT DO UPDATE DML.
  // The row is updated because Val already exists in the index.
  sql =
      "INSERT INTO s1.TestTable(K, Val) "
      "VALUES (3, 3) "
      "ON CONFLICT ON UNIQUE CONSTRAINT TestIndex "
      "DO UPDATE SET TestTable.Val = excluded.Val + 1 "
      "THEN RETURN WITH ACTION AS action K, Val";
  GOOGLESQL_EXPECT_OK(CommitDmlReturning({SqlStatement(sql)}, returning_rows));
  rows_or = returning_rows;
  EXPECT_THAT(rows_or, IsOkAndHoldsUnorderedRows({{3, 4, "UPDATE"}}));
}

TEST_P(DmlTest, UpsertDmlGeneratedColumnTable) {
  // Populate `tablegen` table
  GOOGLESQL_EXPECT_OK(CommitDml(
      {SqlStatement("INSERT INTO tablegen(k, v1, v2) VALUES (1, 1, 1);")}));

  // INSERT OR IGNORE DML.
  std::string sql =
      "INSERT $0 INTO tablegen(k, v1, v2) "
      "VALUES (2, 2, 2), (1, 2, 2), (5, 5, 5) $1";
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    sql = absl::Substitute(sql, "", "ON CONFLICT(k) DO NOTHING");
  } else {
    sql = absl::Substitute(sql, "OR IGNORE", "");
  }
  GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement(sql)}));
  EXPECT_THAT(Query("SELECT k, g2, v3 FROM tablegen WHERE TRUE ORDER BY k"),
              IsOkAndHoldsRows({{1, 2, 2}, {2, 4, 2}, {5, 10, 2}}));

  // INSERT OR UPDATE DML.
  sql =
      "INSERT $0 INTO tablegen(k, v1, v2, v3) "
      "VALUES (2, 20, 20, 2), (1, 10, 10, 1), (5, 50, 50, 5) $1";
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    sql = absl::Substitute(sql, "",
                           "ON CONFLICT(k) DO UPDATE SET k = excluded.k, "
                           "v1 = excluded.v1, v2 = excluded.v2, "
                           "v3 = excluded.v3");
  } else {
    sql = absl::Substitute(sql, "OR UPDATE", "");
  }
  GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement(sql)}));
  EXPECT_THAT(
      Query("SELECT k, g1, g2, v3 FROM tablegen WHERE TRUE ORDER BY k"),
      IsOkAndHoldsRows({{1, 21, 20, 1}, {2, 41, 40, 2}, {5, 101, 100, 5}}));
}

TEST_P(DmlTest, InsertOnConflictDmlGeneratedColumnTable) {
  std::vector<ValueRow> returning_rows;
  std::string returning_clause =
      (GetParam() == database_api::DatabaseDialect::POSTGRESQL)
          ? "RETURNING k, v1, v2, v3"
          : "THEN RETURN WITH ACTION AS action k, v1, v2, v3, g1, g2";
  // Populate `tablegen` table
  GOOGLESQL_EXPECT_OK(CommitDml(
      {SqlStatement("INSERT INTO tablegen(k, v1, v2) VALUES (1, 1, 1);")}));

  // INSERT ON CONFLICT DO NOTHING DML.
  std::string sql = absl::StrCat(
      "INSERT INTO tablegen(k, v1, v2) "
      "VALUES (2, 2, 2), (1, 2, 2) ON CONFLICT(k) DO NOTHING ",
      returning_clause);

  GOOGLESQL_EXPECT_OK(CommitDmlReturning({SqlStatement(sql)}, returning_rows));
  absl::StatusOr<std::vector<ValueRow>> rows_or = returning_rows;
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(rows_or, IsOkAndHoldsUnorderedRows({{2, 2, 2, 2}}));
  } else {
    EXPECT_THAT(rows_or,
                IsOkAndHoldsUnorderedRows({{2, 2, 2, 2, 5, 4, "INSERT"}}));
  }
  EXPECT_THAT(Query("SELECT k, g2, v3 FROM tablegen WHERE TRUE ORDER BY k"),
              IsOkAndHoldsRows({{1, 2, 2}, {2, 4, 2}}));

  returning_rows.clear();
  // INSERT ON CONFLICT DO UPDATE DML.
  sql = absl::StrCat(
      "INSERT INTO tablegen(k, v1, v2, v3) "
      "VALUES (2, 20, 20, 2), (1, 10, 10, 1), (5, 50, 50, 5) "
      "ON CONFLICT(k) DO UPDATE SET "
      "v1 = excluded.v1 + tablegen.v1 + 1, v3 = excluded.v3 * 2 ",
      returning_clause);
  GOOGLESQL_EXPECT_OK(CommitDmlReturning({SqlStatement(sql)}, returning_rows));
  rows_or = returning_rows;
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(rows_or, IsOkAndHoldsUnorderedRows(
                             {{5, 50, 50, 5}, {1, 12, 1, 2}, {2, 23, 2, 4}}));
  } else {
    EXPECT_THAT(rows_or,
                IsOkAndHoldsUnorderedRows({{5, 50, 50, 5, 101, 100, "INSERT"},
                                           {1, 12, 1, 2, 14, 13, "UPDATE"},
                                           {2, 23, 2, 4, 26, 25, "UPDATE"}}));
  }

  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(Query("SELECT k, v1, v2, v3, g1, g2 FROM tablegen WHERE TRUE "
                      "ORDER BY k"),
                IsOkAndHoldsRows({{1, 12, 1, 2, 14, 13},
                                  {2, 23, 2, 4, 26, 25},
                                  {5, 50, 50, 5, 101, 100}}));
  } else {
    EXPECT_THAT(Query("SELECT k, v1, v2, v3, g1, g2 FROM tablegen WHERE TRUE "
                      "ORDER BY k"),
                IsOkAndHoldsRows({{1, 12, 1, 2, 14, 13},
                                  {2, 23, 2, 4, 26, 25},
                                  {5, 50, 50, 5, 101, 100}}));
  }
}

TEST_P(DmlTest, ReturningUpsertDml) {
  // Populate `tablegen` table
  GOOGLESQL_EXPECT_OK(CommitDml(
      {SqlStatement("INSERT INTO tablegen(k, v1, v2) VALUES (1, 1, 1);")}));

  // Test UPSERT queries with returning clause.
  // In GSQL, SQL has WITH ACTION clause as it is supported in GSQL only.
  // In PG, returning generated columns do not work. Test returning with
  // non-generated columns. b/310194797.

  std::vector<ValueRow> result_for_insert_ignore;
  // 1. INSERT OR IGNORE DML with returning clause.
  std::string sql =
      "INSERT $0 INTO tablegen(k, v1, v2) "
      "VALUES (1, 2, 2), (2, 2, 2) $1 $2";
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    sql = absl::Substitute(sql, "", "ON CONFLICT(k) DO NOTHING",
                           "RETURNING k, v1, v2, v3");
  } else {
    sql = absl::Substitute(sql, "OR IGNORE", "",
                           "THEN RETURN WITH ACTION AS action k, g1, g2, v3");
  }
  GOOGLESQL_EXPECT_OK(CommitDmlReturning({SqlStatement(sql)}, result_for_insert_ignore));
  absl::StatusOr<std::vector<ValueRow>> result_or = result_for_insert_ignore;
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(result_or, IsOkAndHoldsRow({2, 2, 2, 2}));
  } else {
    EXPECT_THAT(result_or, IsOkAndHoldsRow({2, 5, 4, 2, "INSERT"}));
  }
  // Read generated column values when run in GSQL dialect.
  if (GetParam() == database_api::DatabaseDialect::GOOGLE_STANDARD_SQL) {
    EXPECT_THAT(
        Query("SELECT k, g1, g2, v3 FROM tablegen WHERE TRUE ORDER BY k"),
        IsOkAndHoldsRows({{1, 3, 2, 2}, {2, 5, 4, 2}}));
  }

  // 2. Insert new row with INSERT OR UPDATE DML with returning clause.
  std::vector<ValueRow> result_for_insert_update;
  sql =
      "INSERT $0 INTO tablegen(k, v1, v2, v3) "
      "VALUES (5, 50, 50, 5) $1 $2";
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    sql = absl::Substitute(sql, "",
                           "ON CONFLICT(k) DO UPDATE SET k = excluded.k, "
                           "v1 = excluded.v1, v2 = excluded.v2, "
                           "v3 = excluded.v3",
                           "RETURNING k, v1, v2, v3");
  } else {
    sql = absl::Substitute(sql, "OR UPDATE", "",
                           "THEN RETURN WITH ACTION AS action k, g1, g2, v3");
  }
  GOOGLESQL_EXPECT_OK(CommitDmlReturning({SqlStatement(sql)}, result_for_insert_update));
  absl::StatusOr<std::vector<ValueRow>> result_or1 = result_for_insert_update;
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(result_or1, IsOkAndHoldsRow({5, 50, 50, 5}));
  } else {
    EXPECT_THAT(result_or1, IsOkAndHoldsRow({5, 101, 100, 5, "INSERT"}));
  }
  // Read generated column values of inserted row when run in GSQL dialect.
  if (GetParam() == database_api::DatabaseDialect::GOOGLE_STANDARD_SQL) {
    EXPECT_THAT(
        Query("SELECT k, g1, g2, v3 FROM tablegen WHERE k = 5 ORDER BY k"),
        IsOkAndHoldsRow({5, 101, 100, 5}));
  }

  // 3. Update existing row with INSERT OR UPDATE DML with returning clause.
  std::vector<ValueRow> result_for_insert_update2;
  sql =
      "INSERT $0 INTO tablegen(k, v1, v2, v3) "
      "VALUES (2, 20, 20, 20) $1 $2";
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    sql = absl::Substitute(sql, "",
                           "ON CONFLICT(k) DO UPDATE SET k = excluded.k, "
                           "v1 = excluded.v1, v2 = excluded.v2, "
                           "v3 = excluded.v3",
                           "RETURNING k, v1, v2, v3");
  } else {
    sql = absl::Substitute(sql, "OR UPDATE", "",
                           "THEN RETURN WITH ACTION AS action k, g1, g2, v3");
  }
  GOOGLESQL_EXPECT_OK(CommitDmlReturning({SqlStatement(sql)}, result_for_insert_update2));
  absl::StatusOr<std::vector<ValueRow>> result_or2 = result_for_insert_update2;
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_THAT(result_or2, IsOkAndHoldsRow({2, 20, 20, 20}));
  } else {
    EXPECT_THAT(result_or2, IsOkAndHoldsRow({2, 41, 40, 20, "UPDATE"}));
  }
  // Read generated column values of updated row when run in GSQL dialect.
  if (GetParam() == database_api::DatabaseDialect::GOOGLE_STANDARD_SQL) {
    EXPECT_THAT(
        Query("SELECT k, g1, g2, v3 FROM tablegen WHERE k = 2 ORDER BY k"),
        IsOkAndHoldsRow({2, 41, 40, 20}));
  }
}

TEST_P(DmlTest, UpsertDmlGeneratedPrimaryKeyTable) {
  // Populate `gpktable2` table
  GOOGLESQL_EXPECT_OK(CommitDml(
      {SqlStatement("INSERT INTO gpktable2(k1, v1) VALUES (1, 1);")}));

  // INSERT OR IGNORE DML.
  std::string sql =
      "INSERT $0 INTO gpktable2(k1, v1) VALUES (2, 2), (1, 2), (5, 5) $1";
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    sql = absl::Substitute(sql, "", "ON CONFLICT(k2_stored) DO NOTHING");
  } else {
    sql = absl::Substitute(sql, "OR IGNORE", "");
  }

  GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement(sql)}));
  EXPECT_THAT(Query("SELECT k1, k2_stored, v1, v2_stored FROM gpktable2 "
                    "WHERE TRUE ORDER BY k1"),
              IsOkAndHoldsRows({{1, 3, 1, 6}, {2, 6, 2, 7}, {5, 15, 5, 10}}));

  // INSERT OR UPDATE DML.
  sql = "INSERT $0 INTO gpktable2(k1, v1) VALUES (2, 20), (1, 10), (5, 50) $1";
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    sql = absl::Substitute(sql, "",
                           "ON CONFLICT(k2_stored) DO UPDATE "
                           "SET k1 = excluded.k1, v1 = excluded.v1");
  } else {
    sql = absl::Substitute(sql, "OR UPDATE", "");
  }
  GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement(sql)}));
  EXPECT_THAT(
      Query("SELECT k1, k2_stored, v1, v2_stored FROM gpktable2 "
            "WHERE TRUE ORDER BY k1"),
      IsOkAndHoldsRows({{1, 3, 10, 15}, {2, 6, 20, 25}, {5, 15, 50, 55}}));
}

TEST_P(DmlTest, ReturningGPK) {
  EmulatorFeatureFlags::Flags flags;
  flags.enable_dml_returning = true;
  emulator::test::ScopedEmulatorFeatureFlagsSetter setter(flags);

  std::string returning =
      (GetParam() == database_api::DatabaseDialect::POSTGRESQL) ? "RETURNING"
                                                                : "THEN RETURN";

  // Insert THEN RETURN with `gpktable1`.
  std::vector<ValueRow> result_for_insert1;
  GOOGLESQL_EXPECT_OK(CommitDmlReturning(
      {SqlStatement(
          absl::Substitute("INSERT INTO gpktable1(k1, v1, v2) VALUES (1, 1, 0) "
                           "$0 k1, k2_stored, v2 + 5;",
                           returning))},
      result_for_insert1));
  absl::StatusOr<std::vector<ValueRow>> result_or = result_for_insert1;
  EXPECT_THAT(result_or, IsOkAndHoldsRow({1, 2, 5}));
  EXPECT_THAT(Query("SELECT k1, k2_stored, v2 + 5 FROM gpktable1 WHERE k1 = 1"),
              IsOkAndHoldsRow({1, 2, 5}));

  // Insert THEN RETURN with `gpktable2`.
  std::vector<ValueRow> result_for_insert2;
  GOOGLESQL_EXPECT_OK(
      CommitDmlReturning({SqlStatement(absl::Substitute(
                             "INSERT INTO gpktable2(k1, v1) VALUES (1, 1) "
                             "$0 k1, k2_stored, v2_stored + 5;",
                             returning))},
                         result_for_insert2));
  result_or = result_for_insert2;
  EXPECT_THAT(result_or, IsOkAndHoldsRow({1, 3, 11}));
  EXPECT_THAT(
      Query("SELECT k1, k2_stored, v2_stored + 5 FROM gpktable2 WHERE k1 = 1"),
      IsOkAndHoldsRow({1, 3, 11}));
}

TEST_P(DmlTest, ReturningStructValues) {
  EmulatorFeatureFlags::Flags flags;
  flags.enable_dml_returning = true;
  emulator::test::ScopedEmulatorFeatureFlagsSetter setter(flags);

  // Spanner PG dialect doesn't support STRUCT and array subquery expressions.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }

  // Insert THEN RETURN
  std::vector<ValueRow> result_for_insert;
  EXPECT_THAT(
      CommitDmlReturning(
          {SqlStatement(
              "INSERT INTO users(id, name, age) VALUES (1, 'Levin', 27) "
              "THEN RETURN STRUCT< int64_f INT64 > (100) AS expr0;")},
          result_for_insert),
      StatusIs(absl::StatusCode::kUnimplemented,
               testing::HasSubstr(
                   "A struct value cannot be returned as a column value.")));
}

TEST_P(DmlTest, LockScannedRangesHintInInsert) {
  PopulateDatabase();

  auto txn = Transaction(Transaction::ReadWriteOptions());
  std::string lock_hint =
      GetParam() == database_api::DatabaseDialect::POSTGRESQL
          ? "/*@lock_scanned_ranges=exclusive*/"
          : "@{lock_scanned_ranges=EXCLUSIVE}";
  GOOGLESQL_ASSERT_OK(CommitDml({SqlStatement(absl::Substitute(
      "$0INSERT INTO users(id, name, age) VALUES (5, 'Levin', 27)",
      lock_hint))}));
  EXPECT_THAT(Query("SELECT id, name, age FROM users WHERE id = 5"),
              IsOkAndHoldsRows({{5, "Levin", 27}}));
}

TEST_P(DmlTest, LockScannedRangesHintInUpdate) {
  PopulateDatabase();

  auto txn = Transaction(Transaction::ReadWriteOptions());
  std::string lock_hint =
      GetParam() == database_api::DatabaseDialect::POSTGRESQL
          ? "/*@lock_scanned_ranges=exclusive*/"
          : "@{lock_scanned_ranges=EXCLUSIVE}";
  GOOGLESQL_ASSERT_OK(CommitDml({SqlStatement(absl::Substitute(
      "$0UPDATE users SET name = 'Mark' WHERE id = 1", lock_hint))}));
  EXPECT_THAT(Query("SELECT id, name, age FROM users WHERE id = 1"),
              IsOkAndHoldsRows({{1, "Mark", 27}}));
}

TEST_P(DmlTest, LockScannedRangesHintInDelete) {
  PopulateDatabase();

  auto txn = Transaction(Transaction::ReadWriteOptions());
  std::string lock_hint =
      GetParam() == database_api::DatabaseDialect::POSTGRESQL
          ? "/*@lock_scanned_ranges=exclusive*/"
          : "@{lock_scanned_ranges=EXCLUSIVE}";
  GOOGLESQL_ASSERT_OK(CommitDml({SqlStatement(
      absl::Substitute("$0DELETE FROM users WHERE id = 10", lock_hint))}));
  EXPECT_THAT(Query("SELECT id, name, age FROM users WHERE id = 10"),
              IsOkAndHoldsRows({}));
}

TEST_P(DmlTest, JsonSubfieldAndSubscriptUpdate) {
  if (in_prod_env()) {
    GTEST_SKIP();
  }
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GOOGLESQL_ASSERT_OK(CommitDml(
        {SqlStatement(R"(INSERT INTO jsontable(id, val) VALUES )"
                      R"((1, '{"a": 1, "b": [10, 20]}'::jsonb), (2, NULL))")}));

    // Subscript update on object and array.
    GOOGLESQL_ASSERT_OK(CommitDml({SqlStatement(R"(
        UPDATE jsontable SET val['a'] = '2'::jsonb,
                             val['b'][1] = '30'::jsonb,
                             val['c'] = '"hello"'::jsonb
        WHERE id = 1)")}));
    EXPECT_THAT(Query("SELECT id, val FROM jsontable WHERE id = 1"),
                IsOkAndHoldsRows(
                    {{1, JsonB(R"({"a": 2, "b": [10, 30], "c": "hello"})")}}));

    // Subscript update using a negative array index.
    GOOGLESQL_ASSERT_OK(CommitDml({SqlStatement(
        "UPDATE jsontable SET val['b'][-2] = '5'::jsonb WHERE id = 1")}));
    EXPECT_THAT(Query("SELECT id, val FROM jsontable WHERE id = 1"),
                IsOkAndHoldsRows(
                    {{1, JsonB(R"({"a": 2, "b": [5, 30], "c": "hello"})")}}));

    // Assigning SQL NULL (becomes jsonb null in PostgreSQL, contrasting with
    // member deletion in GoogleSQL).
    GOOGLESQL_ASSERT_OK(CommitDml(
        {SqlStatement("UPDATE jsontable SET val['a'] = NULL WHERE id = 1")}));
    EXPECT_THAT(
        Query("SELECT id, val FROM jsontable WHERE id = 1"),
        IsOkAndHoldsRows(
            {{1, JsonB(R"({"a": null, "b": [5, 30], "c": "hello"})")}}));

    // Updating top-level SQL NULL JSONB column.
    GOOGLESQL_ASSERT_OK(CommitDml({SqlStatement(
        "UPDATE jsontable SET val['x'] = '42'::jsonb WHERE id = 2")}));
    EXPECT_THAT(Query("SELECT id, val FROM jsontable WHERE id = 2"),
                IsOkAndHoldsRows({{2, JsonB(R"({"x": 42})")}}));

    // INSERT ON CONFLICT DO UPDATE with JSONB subscript
    GOOGLESQL_ASSERT_OK(CommitDml({SqlStatement(
        R"(INSERT INTO jsontable(id, val) VALUES (1, '{"a": 99}'::jsonb) )"
        "ON CONFLICT(id) DO UPDATE SET val['b'][0] = '100'::jsonb")}));
    EXPECT_THAT(
        Query("SELECT id, val FROM jsontable WHERE id = 1"),
        IsOkAndHoldsRows(
            {{1, JsonB(R"({"a": null, "b": [100, 30], "c": "hello"})")}}));
  } else {
    GOOGLESQL_ASSERT_OK(CommitDml(
        {SqlStatement(R"(INSERT INTO jsontable(id, val) VALUES )"
                      R"((1, JSON '{"a": 1, "b": [10, 20]}'), (2, NULL))")}));

    // Field update.
    GOOGLESQL_ASSERT_OK(CommitDml(
        {SqlStatement("UPDATE jsontable SET val.a = 2 WHERE id = 1")}));
    EXPECT_THAT(Query("SELECT id, val FROM jsontable WHERE id = 1"),
                IsOkAndHoldsRows({{1, Json(R"({"a":2,"b":[10,20]})")}}));

    // Subscript update on array and new field.
    GOOGLESQL_ASSERT_OK(CommitDml({SqlStatement(
        R"(UPDATE jsontable SET val["b"][1] = 30, val["c"] = "hello" )"
        "WHERE id = 1")}));
    EXPECT_THAT(
        Query("SELECT id, val FROM jsontable WHERE id = 1"),
        IsOkAndHoldsRows({{1, Json(R"({"a":2,"b":[10,30],"c":"hello"})")}}));

    // Removing member by assigning SQL NULL.
    GOOGLESQL_ASSERT_OK(CommitDml(
        {SqlStatement("UPDATE jsontable SET val.a = NULL WHERE id = 1")}));
    EXPECT_THAT(Query("SELECT id, val FROM jsontable WHERE id = 1"),
                IsOkAndHoldsRows({{1, Json(R"({"b":[10,30],"c":"hello"})")}}));

    // Assigning JSON null literal.
    GOOGLESQL_ASSERT_OK(CommitDml({SqlStatement(
        "UPDATE jsontable SET val.c = JSON 'null' WHERE id = 1")}));
    EXPECT_THAT(Query("SELECT id, val FROM jsontable WHERE id = 1"),
                IsOkAndHoldsRows({{1, Json(R"({"b":[10,30],"c":null})")}}));

    // Updating top-level SQL NULL JSON column.
    GOOGLESQL_ASSERT_OK(CommitDml(
        {SqlStatement("UPDATE jsontable SET val.x = 42 WHERE id = 2")}));
    EXPECT_THAT(Query("SELECT id, val FROM jsontable WHERE id = 2"),
                IsOkAndHoldsRows({{2, Json(R"({"x":42})")}}));

    // INSERT ON CONFLICT DO UPDATE with JSON subscript
    GOOGLESQL_ASSERT_OK(CommitDml({SqlStatement(
        R"(INSERT INTO jsontable(id, val) VALUES (1, JSON '{"a": 99}') )"
        R"(ON CONFLICT(id) DO UPDATE SET val["b"][0] = 100)")}));
    EXPECT_THAT(Query("SELECT id, val FROM jsontable WHERE id = 1"),
                IsOkAndHoldsRows({{1, Json(R"({"b":[100,30],"c":null})")}}));
  }
}

}  // namespace

}  // namespace test
}  // namespace emulator
}  // namespace spanner
}  // namespace google
