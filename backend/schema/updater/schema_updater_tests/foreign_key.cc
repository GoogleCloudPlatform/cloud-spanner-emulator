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

#include "backend/schema/catalog/foreign_key.h"

#include <string>
#include <vector>

#include "google/spanner/admin/database/v1/common.pb.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "tests/common/proto_matchers.h"
#include "absl/algorithm/container.h"
#include "absl/log/log.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "absl/strings/substitute.h"
#include "backend/schema/updater/global_schema_names.h"
#include "backend/schema/updater/schema_updater_tests/base.h"
#include "common/errors.h"
#include "common/feature_flags.h"
#include "tests/common/scoped_feature_flags_setter.h"

namespace google {
namespace spanner {
namespace emulator {
namespace backend {
namespace test {

using database_api::DatabaseDialect::GOOGLE_STANDARD_SQL;
using database_api::DatabaseDialect::POSTGRESQL;
using ::google::spanner::emulator::test::ScopedEmulatorFeatureFlagsSetter;

namespace {
class ForeignKeyTest : public SchemaUpdaterTest {
 public:
  ForeignKeyTest()
      : flag_setter_({
            .enable_fk_delete_cascade_action = true,
            .enable_fk_delete_set_null_action = true,
            .enable_fk_enforcement_option = true,
        }) {}
  const ScopedEmulatorFeatureFlagsSetter flag_setter_;
};

INSTANTIATE_TEST_SUITE_P(
    SchemaUpdaterPerDialectTests, ForeignKeyTest,
    testing::Values(GOOGLE_STANDARD_SQL, POSTGRESQL),
    [](const testing::TestParamInfo<ForeignKeyTest::ParamType>& info) {
      return database_api::DatabaseDialect_Name(info.param);
    });

struct Expected {
  std::string constraint_name;
  std::string generated_name;

  const Table* referencing_table;
  std::vector<const Column*> referencing_columns;
  const Index* referencing_index;

  const Table* referenced_table;
  std::vector<const Column*> referenced_columns;
  const Index* referenced_index;
  const std::string foreign_key_delete_action;
  const bool enforced;
};

Expected BuildExpected(const Schema* schema, const std::string& constraint_name,
                       const std::string& referencing_table_name,
                       const std::vector<std::string>& referencing_column_names,
                       const std::string& referencing_index_name,
                       const std::string& referenced_table_name,
                       const std::vector<std::string>& referenced_column_names,
                       const std::string& referenced_index_name,
                       const std::string& foreign_key_delete_action,
                       bool enforced = true, int sequence_number = 1) {
  // Generates and returns a constraint name if one was not provided. Returns an
  // empty string if a name was provided.
  auto generated_name = [&]() -> std::string {
    if (!constraint_name.empty()) {
      return "";
    }
    GlobalSchemaNames names;
    for (int i = 1; true; ++i) {
      std::string name = names
                             .GenerateForeignKeyName(referencing_table_name,
                                                     referenced_table_name)
                             .value();
      if (i == sequence_number) {
        return name;
      }
    }
  };

  // Returns a vector of catalog columns corresponding to a given list of name.
  auto columns = [&](const Table* table,
                     absl::Span<const std::string> column_names) {
    std::vector<const Column*> columns;
    for (const std::string& column_name : column_names) {
      columns.push_back(ASSERT_NOT_NULL(table->FindColumn(column_name)));
    }
    return columns;
  };

  // Looks up the expected schema objects.
  const Table* referencing_table =
      ASSERT_NOT_NULL(schema->FindTable(referencing_table_name));
  const Index* referencing_index =
      referencing_index_name.empty()
          ? nullptr
          : ASSERT_NOT_NULL(schema->FindIndex(referencing_index_name));
  const Table* referenced_table =
      ASSERT_NOT_NULL(schema->FindTable(referenced_table_name));
  const Index* referenced_index =
      referenced_index_name.empty()
          ? nullptr
          : ASSERT_NOT_NULL(schema->FindIndex(referenced_index_name));

  // Returns the expected results.
  return {constraint_name,
          generated_name(),
          referencing_table,
          columns(referencing_table, referencing_column_names),
          referencing_index,
          referenced_table,
          columns(referenced_table, referenced_column_names),
          referenced_index,
          foreign_key_delete_action,
          enforced};
}

std::string Print(const Index* index) {
  return index == nullptr ? "PK" : index->Name();
}

std::string Print(const Expected& expected) {
  return absl::Substitute(
      "FK:$0:$1($2)[$3]:$4($5)[$6][$7][$8]",
      absl::StrCat(expected.constraint_name, expected.generated_name),
      expected.referencing_table->Name(),
      PrintNames(expected.referencing_columns),
      Print(expected.referencing_index), expected.referenced_table->Name(),
      PrintNames<Column>(expected.referenced_columns),
      Print(expected.referenced_index),
      expected.foreign_key_delete_action.empty()
          ? ""
          : absl::StrCat(kDeleteAction, " ",
                         expected.foreign_key_delete_action),
      expected.enforced ? "" : "NOT ENFORCED");
}

MATCHER_P2(IsForeignKeyOf, table, expected, Print(expected)) {
  bool match = true;
  auto check = [&](bool condition, absl::string_view message) {
    if (!condition) {
      if (match) {
        match = false;
        *result_listener << message;
      } else {
        *result_listener << ", " << message;
      }
    }
  };

  check(table == expected.referencing_table, "Wrong expected tables");

  const ForeignKey* fk = table->FindForeignKey(arg->Name());
  check(fk != nullptr, "Foreign key not found");
  if (fk == nullptr) {
    return false;
  }
  check(fk == arg, "Wrong foreign key");

  check(fk->referencing_table() == expected.referencing_table,
        "Wrong referencing table");
  check(fk->referenced_table() == expected.referenced_table,
        "Wrong referenced table");
  check(expected.referenced_table->FindReferencingForeignKey(arg->Name()) == fk,
        "Referencing foreign key not found");

  if (fk->referencing_table() == arg->referenced_table()) {
    check(expected.referencing_table->FindReferencingForeignKey(arg->Name()) ==
              arg,
          "Self-referencing foreign key not found on the referencing table");
    check(expected.referenced_table->FindForeignKey(arg->Name()) == arg,
          "Self-referencing foreign key not found on the referenced table");
  } else {
    check(expected.referencing_table->FindReferencingForeignKey(arg->Name()) ==
              nullptr,
          "Referencing foreign key found on the referencing table");
    check(expected.referenced_table->FindForeignKey(arg->Name()) == nullptr,
          "Foreign key found on the referenced table");
  }

  check(fk->constraint_name() == expected.constraint_name,
        "Wrong constraint name");
  check(fk->generated_name() == expected.generated_name,
        "Wrong generated name");

  auto check_columns = [&](absl::string_view label,
                           absl::Span<const Column* const> actual,
                           absl::Span<const Column* const> expected) {
    check(actual.size() == expected.size(),
          absl::StrCat("Wrong number of ", label, " columns"));
    if (actual.size() == expected.size()) {
      for (int i = 0; i < actual.size(); ++i) {
        check(actual.at(i) == expected.at(i),
              absl::StrCat("Wrong ", label, " column at index ", i));
      }
    }
  };
  check_columns("referencing", fk->referencing_columns(),
                expected.referencing_columns);
  check_columns("referenced", fk->referenced_columns(),
                expected.referenced_columns);

  auto contains_managing_node = [](const Index* index, const ForeignKey* node) {
    auto managing_nodes = index->managing_nodes();
    return absl::c_find(managing_nodes, node) != managing_nodes.end();
  };
  check(fk->referencing_index() == expected.referencing_index,
        "Wrong referencing index");
  if (expected.referencing_index != nullptr) {
    check(contains_managing_node(expected.referencing_index, fk),
          "Foreign key not found in the referencing index managing nodes");
  }
  check(fk->referenced_index() == expected.referenced_index,
        "Wrong referenced index");
  if (expected.referenced_index != nullptr) {
    check(contains_managing_node(expected.referenced_index, fk),
          "Foreign key not found in the referenced index managing nodes");
  }

  if (!expected.foreign_key_delete_action.empty()) {
    check(ForeignKey::ActionName(fk->on_delete_action()) ==
              expected.foreign_key_delete_action,
          "Wrong foreign key delete action");
  }
  check(fk->enforced() == expected.enforced, "Wrong enforcement option");
  return match;
}

TEST_P(ForeignKeyTest, CreateTableWithForeignKey) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"(
      CREATE TABLE T (
        X INT64,
        Y INT64,
      ) PRIMARY KEY (X)
    )",
                                        R"(
      CREATE TABLE U (
        A INT64,
        B INT64,
        CONSTRAINT C FOREIGN KEY (A, B) REFERENCES T (X, Y),
      ) PRIMARY KEY (A)
    )"}));

  const Table* u = ASSERT_NOT_NULL(schema->FindTable("U"));
  const ForeignKey* c = ASSERT_NOT_NULL(u->FindForeignKey("C"));
  EXPECT_THAT(
      c, IsForeignKeyOf(
             u, BuildExpected(schema.get(), "C", "U", {"A", "B"},
                              "IDX_U_A_B_N_8C11B65ACA7F01B9", "T", {"X", "Y"},
                              "IDX_T_X_Y_U_5AD6E41B495C5BB9", "")));
}

TEST_P(ForeignKeyTest, CreateTableWithForeignKeyAction) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"(
      CREATE TABLE T (
        X INT64,
        Y INT64,
      ) PRIMARY KEY (X)
    )",
                                        R"(
      CREATE TABLE U (
        A INT64,
        B INT64,
        CONSTRAINT C FOREIGN KEY (A, B) REFERENCES T (X, Y) ON DELETE CASCADE,
      ) PRIMARY KEY (A)
    )"}));

  const Table* u = ASSERT_NOT_NULL(schema->FindTable("U"));
  const ForeignKey* c = ASSERT_NOT_NULL(u->FindForeignKey("C"));
  EXPECT_THAT(
      c, IsForeignKeyOf(
             u, BuildExpected(schema.get(), "C", "U", {"A", "B"},
                              "IDX_U_A_B_N_8C11B65ACA7F01B9", "T", {"X", "Y"},
                              "IDX_T_X_Y_U_5AD6E41B495C5BB9", "CASCADE")));
}

TEST_P(ForeignKeyTest, CreateTableWithForeignKeyActionSetNull) {
  // TODO: Enable for POSTGRESQL.
  if (GetParam() != GOOGLE_STANDARD_SQL) {
    return;
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"(CREATE TABLE T (
                                             X INT64,
                                             Y INT64,
                                           ) PRIMARY KEY (X)
                                           )",
                                        R"(CREATE TABLE U (
                                             K INT64,
                                             A INT64,
                                             B INT64,
                                             CONSTRAINT C FOREIGN KEY (A, B)
                                               REFERENCES T (X, Y)
                                               ON DELETE SET NULL,
                                           ) PRIMARY KEY (K)
                                           )"}));

  const Table* u = ASSERT_NOT_NULL(schema->FindTable("U"));
  const ForeignKey* c = ASSERT_NOT_NULL(u->FindForeignKey("C"));
  EXPECT_THAT(
      c, IsForeignKeyOf(
             u, BuildExpected(schema.get(), "C", "U", {"A", "B"},
                              "IDX_U_A_B_N_8C11B65ACA7F01B9", "T", {"X", "Y"},
                              "IDX_T_X_Y_U_5AD6E41B495C5BB9", "SET NULL")));
}

TEST_P(ForeignKeyTest,
       CreateTableWithForeignKeyActionSetNullOnNotNullColumns_Fails) {
  // TODO: Enable for POSTGRESQL.
  if (GetParam() != GOOGLE_STANDARD_SQL) {
    return;
  }
  EXPECT_THAT(
      CreateSchema({
          R"(CREATE TABLE T (
               X INT64,
               Y INT64,
             ) PRIMARY KEY (X)
             )",
          R"(CREATE TABLE U (
               K INT64,
               A INT64 NOT NULL,
               B INT64,
               CONSTRAINT C FOREIGN KEY (A, B)
                 REFERENCES T (X, Y) ON DELETE SET NULL,
             ) PRIMARY KEY (K)
             )"}),
      StatusIs(error::ForeignKeySetNullActionOnNotNullColumns("C", "U")));
}

TEST_P(ForeignKeyTest,
       CreateTableWithForeignKeyActionSetNullOnGeneratedColumn_Fails) {
  // TODO: Enable for POSTGRESQL.
  if (GetParam() != GOOGLE_STANDARD_SQL) {
    return;
  }
  EXPECT_THAT(
      CreateSchema({
          R"(CREATE TABLE T (
               X INT64,
               Y INT64,
             ) PRIMARY KEY (X)
             )",
          R"(CREATE TABLE U (
               A INT64,
               B INT64,
               C INT64 AS (B + 1) STORED,
               CONSTRAINT FK FOREIGN KEY (C) REFERENCES T (X)
                 ON DELETE SET NULL,
             ) PRIMARY KEY (A)
             )"}),
      StatusIs(error::ForeignKeySetNullActionOnGeneratedColumn("SET NULL")));
}

TEST_P(ForeignKeyTest,
       CreateTableWithForeignKeyActionSetNullOnPrimaryKeyColumns_Fails) {
  // TODO: Enable for POSTGRESQL.
  if (GetParam() != GOOGLE_STANDARD_SQL) {
    return;
  }
  EXPECT_THAT(CreateSchema({
                  R"(CREATE TABLE T (
                       X INT64,
                       Y INT64,
                     ) PRIMARY KEY (X)
                     )",
                  R"(CREATE TABLE U (
                       A INT64,
                       B INT64,
                       CONSTRAINT C FOREIGN KEY (A) REFERENCES T (X)
                         ON DELETE SET NULL,
                     ) PRIMARY KEY (A)
                     )"}),
              StatusIs(error::ForeignKeyOnDeleteActionUnsupportedOnKeyColumn(
                  "SET NULL")));
}

TEST_P(ForeignKeyTest, CreateTableWithForeignKeyOnDeleteNoAction) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"(
      CREATE TABLE T (
        X INT64,
        Y INT64,
      ) PRIMARY KEY (X)
    )",
                                        R"(
      CREATE TABLE U (
        A INT64,
        B INT64,
        CONSTRAINT C FOREIGN KEY (A, B) REFERENCES T (X, Y) ON DELETE NO ACTION,
      ) PRIMARY KEY (A)
    )"}));

  const Table* u = ASSERT_NOT_NULL(schema->FindTable("U"));
  const ForeignKey* c = ASSERT_NOT_NULL(u->FindForeignKey("C"));
  EXPECT_THAT(
      c, IsForeignKeyOf(
             u, BuildExpected(schema.get(), "C", "U", {"A", "B"},
                              "IDX_U_A_B_N_8C11B65ACA7F01B9", "T", {"X", "Y"},
                              "IDX_T_X_Y_U_5AD6E41B495C5BB9", "NO ACTION")));
}

TEST_P(ForeignKeyTest, CreateTableWithForeignKeyActionWhenFlagDisabled) {
  EmulatorFeatureFlags::Flags flags;
  flags.enable_fk_delete_cascade_action = false;
  test::ScopedEmulatorFeatureFlagsSetter setter(flags);
  EXPECT_THAT(CreateSchema({
                  R"(
      CREATE TABLE T (
        X INT64,
        Y INT64,
      ) PRIMARY KEY (X)
    )",
                  R"(
      CREATE TABLE U (
        A INT64,
        B INT64,
        CONSTRAINT C FOREIGN KEY (A, B)
          REFERENCES T (X, Y) ON DELETE CASCADE,
      ) PRIMARY KEY (A)
    )"}),
              StatusIs(error::ForeignKeyOnDeleteActionUnsupported("CASCADE")));
}

TEST_P(ForeignKeyTest,
       CreateTableWithForeignKeyActionSetNullWhenFlagDisabled_Fails) {
  // TODO: Enable for POSTGRESQL.
  if (GetParam() != GOOGLE_STANDARD_SQL) {
    return;
  }
  EmulatorFeatureFlags::Flags flags;
  flags.enable_fk_delete_set_null_action = false;
  test::ScopedEmulatorFeatureFlagsSetter setter(flags);
  EXPECT_THAT(CreateSchema({
                  R"(CREATE TABLE T (
                       X INT64,
                       Y INT64,
                     ) PRIMARY KEY (X)
                     )",
                  R"(CREATE TABLE U (
                       A INT64,
                       B INT64,
                       CONSTRAINT C FOREIGN KEY (A, B)
                         REFERENCES T (X, Y) ON DELETE SET NULL,
                     ) PRIMARY KEY (A)
                     )"}),
              StatusIs(error::ForeignKeyOnDeleteActionUnsupported("SET NULL")));
}

TEST_P(SchemaUpdaterTest,
       CreateTableWithForeignKeyOnDeleteNoActionWhenFlagDisabled) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"(
      CREATE TABLE T (
        X INT64,
        Y INT64,
      ) PRIMARY KEY (X)
    )",
                                        R"(
      CREATE TABLE U (
        A INT64,
        B INT64,
        CONSTRAINT C FOREIGN KEY (A, B) REFERENCES T (X, Y) ON DELETE NO ACTION,
      ) PRIMARY KEY (A)
    )"}));

  const Table* u = ASSERT_NOT_NULL(schema->FindTable("U"));
  const ForeignKey* c = ASSERT_NOT_NULL(u->FindForeignKey("C"));
  EXPECT_THAT(
      c, IsForeignKeyOf(
             u, BuildExpected(schema.get(), "C", "U", {"A", "B"},
                              "IDX_U_A_B_N_8C11B65ACA7F01B9", "T", {"X", "Y"},
                              "IDX_T_X_Y_U_5AD6E41B495C5BB9", "NO ACTION")));
}

TEST_P(SchemaUpdaterTest,
       CreateTableWithUnnamedForeignKeyActionWhenFlagDisabled) {
  EmulatorFeatureFlags::Flags flags;
  flags.enable_fk_delete_cascade_action = false;
  test::ScopedEmulatorFeatureFlagsSetter setter(flags);
  EXPECT_THAT(CreateSchema({
                  R"(
      CREATE TABLE T (
        X INT64,
        Y INT64,
      ) PRIMARY KEY (X)
    )",
                  R"(
      CREATE TABLE U (
        A INT64,
        B INT64,
        FOREIGN KEY (A, B)
          REFERENCES T (X, Y) ON DELETE CASCADE,
      ) PRIMARY KEY (A)
    )"}),
              StatusIs(error::ForeignKeyOnDeleteActionUnsupported("CASCADE")));
}

TEST_P(ForeignKeyTest, CreateTableWithUnnamedForeignKey) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"(
      CREATE TABLE T (
        X INT64,
      ) PRIMARY KEY (X)
    )",
                                        R"(
      CREATE TABLE U (
        A INT64 NOT NULL,
        FOREIGN KEY (A) REFERENCES T (X),
      ) PRIMARY KEY (A)
    )"}));

  Expected expected =
      BuildExpected(schema.get(), "", "U", {"A"}, "", "T", {"X"}, "", "");

  const Table* u = ASSERT_NOT_NULL(schema->FindTable("U"));
  const ForeignKey* c =
      ASSERT_NOT_NULL(u->FindForeignKey(expected.generated_name));
  EXPECT_THAT(c, IsForeignKeyOf(u, expected));
}

TEST_P(ForeignKeyTest, CreateTableWithSelfReferencingForeignKey) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"(
      CREATE TABLE U (
        A INT64,
        B INT64,
        CONSTRAINT C FOREIGN KEY (B) REFERENCES U (A),
      ) PRIMARY KEY (A)
    )"}));

  const Table* u = ASSERT_NOT_NULL(schema->FindTable("U"));
  const ForeignKey* c = ASSERT_NOT_NULL(u->FindForeignKey("C"));
  EXPECT_THAT(c, IsForeignKeyOf(u, BuildExpected(schema.get(), "C", "U", {"B"},
                                                 "IDX_U_B_N_DC7E529471D378CF",
                                                 "U", {"A"}, "", "")));
}

TEST_P(ForeignKeyTest, AddForeignKey) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"(
      CREATE TABLE T (
        X INT64,
        Y INT64,
      ) PRIMARY KEY (X)
    )",
                                        R"(
      CREATE TABLE U (
        A INT64 NOT NULL,
      ) PRIMARY KEY (A)
    )",
                                        R"(
      ALTER TABLE U ADD CONSTRAINT C FOREIGN KEY (A) REFERENCES T (Y)
    )"}));

  const Table* u = ASSERT_NOT_NULL(schema->FindTable("U"));
  const ForeignKey* c = ASSERT_NOT_NULL(u->FindForeignKey("C"));
  EXPECT_THAT(
      c, IsForeignKeyOf(
             u, BuildExpected(schema.get(), "C", "U", {"A"}, "", "T", {"Y"},
                              "IDX_T_Y_U_3E1CA8A966CF5C7A", "")));
}

TEST_P(ForeignKeyTest, DropForeignKey) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"(
      CREATE TABLE T (
        X INT64,
      ) PRIMARY KEY (X)
    )",
                                        R"(
      CREATE TABLE U (
        A INT64,
        CONSTRAINT C FOREIGN KEY (A) REFERENCES T (X),
      ) PRIMARY KEY (A)
    )",
                                        R"(
      ALTER TABLE U DROP CONSTRAINT C
    )"}));

  const Table* t = ASSERT_NOT_NULL(schema->FindTable("T"));
  const Table* u = ASSERT_NOT_NULL(schema->FindTable("U"));
  EXPECT_EQ(u->FindForeignKey("C"), nullptr);
  EXPECT_EQ(u->foreign_keys().size(), 0);
  EXPECT_EQ(t->referencing_foreign_keys().size(), 0);
}

TEST_P(ForeignKeyTest, AddForeignKeyAction) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"(
      CREATE TABLE T (
        X INT64,
        Y INT64,
      ) PRIMARY KEY (X)
    )",
                                        R"(
      CREATE TABLE U (
        A INT64 NOT NULL,
      ) PRIMARY KEY (A)
    )",
                                        R"(
      ALTER TABLE U ADD CONSTRAINT C FOREIGN KEY (A) REFERENCES T (Y)
        ON DELETE CASCADE
    )"}));

  const Table* u = ASSERT_NOT_NULL(schema->FindTable("U"));
  const ForeignKey* c = ASSERT_NOT_NULL(u->FindForeignKey("C"));
  EXPECT_THAT(
      c, IsForeignKeyOf(u, BuildExpected(schema.get(), "C", "U", {"A"}, "", "T",
                                         {"Y"}, "IDX_T_Y_U_3E1CA8A966CF5C7A",
                                         "CASCADE", /*enforced=*/true)));
}

TEST_P(ForeignKeyTest, AddForeignKeyActionSetNull) {
  // TODO: Enable for POSTGRESQL.
  if (GetParam() != GOOGLE_STANDARD_SQL) {
    return;
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"(CREATE TABLE T (
                                             X INT64,
                                             Y INT64,
                                           ) PRIMARY KEY (X)
                                           )",
                                        R"(CREATE TABLE U (
                                             A INT64 NOT NULL,
                                             B INT64,
                                           ) PRIMARY KEY (A)
                                           )",
                                        R"(ALTER TABLE U ADD CONSTRAINT C
                                             FOREIGN KEY (B) REFERENCES T (Y)
                                             ON DELETE SET NULL
                                           )"}));

  const Table* u = ASSERT_NOT_NULL(schema->FindTable("U"));
  const ForeignKey* c = ASSERT_NOT_NULL(u->FindForeignKey("C"));
  EXPECT_THAT(
      c, IsForeignKeyOf(u, BuildExpected(schema.get(), "C", "U", {"B"},
                                         "IDX_U_B_N_DC7E529471D378CF", "T",
                                         {"Y"}, "IDX_T_Y_U_3E1CA8A966CF5C7A",
                                         "SET NULL", /*enforced=*/true)));
}

TEST_P(ForeignKeyTest, AddForeignKeyActionCascadeWhenSetNullExists) {
  // TODO: Enable for POSTGRESQL.
  if (GetParam() != GOOGLE_STANDARD_SQL) {
    return;
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"(CREATE TABLE T (
                                             X INT64,
                                             Y INT64,
                                           ) PRIMARY KEY (X)
                                           )",
                                        R"(CREATE TABLE U (
                                             A INT64 NOT NULL,
                                             B INT64,
                                             CONSTRAINT C1 FOREIGN KEY (B)
                                               REFERENCES T (Y)
                                               ON DELETE SET NULL,
                                           ) PRIMARY KEY (A)
                                           )",
                                        R"(ALTER TABLE U ADD CONSTRAINT C2
                                             FOREIGN KEY (A) REFERENCES T (X)
                                             ON DELETE CASCADE
                                           )"}));

  const Table* u = ASSERT_NOT_NULL(schema->FindTable("U"));
  const ForeignKey* c1 = ASSERT_NOT_NULL(u->FindForeignKey("C1"));
  EXPECT_THAT(
      c1, IsForeignKeyOf(u, BuildExpected(schema.get(), "C1", "U", {"B"},
                                          "IDX_U_B_N_DC7E529471D378CF", "T",
                                          {"Y"}, "IDX_T_Y_U_3E1CA8A966CF5C7A",
                                          "SET NULL", /*enforced=*/true)));
  const ForeignKey* c2 = ASSERT_NOT_NULL(u->FindForeignKey("C2"));
  EXPECT_THAT(
      c2, IsForeignKeyOf(u, BuildExpected(schema.get(), "C2", "U", {"A"}, "",
                                          "T", {"X"}, "", "CASCADE",
                                          /*enforced=*/true)));
}

TEST_P(ForeignKeyTest, AddForeignKeyActionSetNullWhenCascadeExists) {
  // TODO: Enable for POSTGRESQL.
  if (GetParam() != GOOGLE_STANDARD_SQL) {
    return;
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"(CREATE TABLE T (
                                             X INT64,
                                             Y INT64,
                                           ) PRIMARY KEY (X)
                                           )",
                                        R"(CREATE TABLE U (
                                             A INT64 NOT NULL,
                                             B INT64,
                                             CONSTRAINT C1 FOREIGN KEY (A)
                                               REFERENCES T (X)
                                               ON DELETE CASCADE,
                                           ) PRIMARY KEY (A)
                                           )",
                                        R"(ALTER TABLE U ADD CONSTRAINT C2
                                             FOREIGN KEY (B) REFERENCES T (Y)
                                             ON DELETE SET NULL
                                           )"}));

  const Table* u = ASSERT_NOT_NULL(schema->FindTable("U"));
  const ForeignKey* c1 = ASSERT_NOT_NULL(u->FindForeignKey("C1"));
  EXPECT_THAT(
      c1, IsForeignKeyOf(u, BuildExpected(schema.get(), "C1", "U", {"A"}, "",
                                          "T", {"X"}, "", "CASCADE",
                                          /*enforced=*/true)));
  const ForeignKey* c2 = ASSERT_NOT_NULL(u->FindForeignKey("C2"));
  EXPECT_THAT(
      c2, IsForeignKeyOf(u, BuildExpected(schema.get(), "C2", "U", {"B"},
                                          "IDX_U_B_N_DC7E529471D378CF", "T",
                                          {"Y"}, "IDX_T_Y_U_3E1CA8A966CF5C7A",
                                          "SET NULL", /*enforced=*/true)));
}

TEST_P(ForeignKeyTest, AddForeignKeyActionSetNullWithoutFlag_Fails) {
  // TODO: Enable for POSTGRESQL.
  if (GetParam() != GOOGLE_STANDARD_SQL) {
    return;
  }
  EmulatorFeatureFlags::Flags flags;
  flags.enable_fk_delete_set_null_action = false;
  test::ScopedEmulatorFeatureFlagsSetter setter(flags);
  EXPECT_THAT(CreateSchema({
                  R"(CREATE TABLE T (
                       X INT64,
                       Y INT64,
                     ) PRIMARY KEY (X)
                     )",
                  R"(CREATE TABLE U (
                       A INT64,
                       B INT64,
                       CONSTRAINT C FOREIGN KEY (B)
                         REFERENCES T (Y) ON DELETE SET NULL,
                     ) PRIMARY KEY (A)
                     )"}),
              StatusIs(error::ForeignKeyOnDeleteActionUnsupported("SET NULL")));
}

TEST_P(ForeignKeyTest, AddForeignKeyActionSetNullOnNotNullColumns_Fails) {
  // TODO: Enable for POSTGRESQL.
  if (GetParam() != GOOGLE_STANDARD_SQL) {
    return;
  }
  EXPECT_THAT(
      CreateSchema({
          R"(CREATE TABLE T (
               X INT64,
               Y INT64,
             ) PRIMARY KEY (X)
             )",
          R"(CREATE TABLE U (
               K INT64,
               A INT64 NOT NULL,
               B INT64,
             ) PRIMARY KEY (K)
             )",
          R"(ALTER TABLE U ADD CONSTRAINT C
               FOREIGN KEY (A, B) REFERENCES T (X, Y) ON DELETE SET NULL
             )"}),
      StatusIs(error::ForeignKeySetNullActionOnNotNullColumns("C", "U")));
}

TEST_P(ForeignKeyTest, AddForeignKeyActionSetNullOnGeneratedColumn_Fails) {
  // TODO: Enable for POSTGRESQL.
  if (GetParam() != GOOGLE_STANDARD_SQL) {
    return;
  }
  EXPECT_THAT(
      CreateSchema({
          R"(CREATE TABLE T (
               X INT64,
               Y INT64,
             ) PRIMARY KEY (X)
             )",
          R"(CREATE TABLE U (
               A INT64,
               B INT64,
               C INT64 AS (B + 1) STORED,
             ) PRIMARY KEY (A)
             )",
          R"(ALTER TABLE U ADD CONSTRAINT FK
               FOREIGN KEY (C) REFERENCES T (X) ON DELETE SET NULL
             )"}),
      StatusIs(error::ForeignKeySetNullActionOnGeneratedColumn("SET NULL")));
}

TEST_P(ForeignKeyTest, AddForeignKeyActionSetNullOnPrimaryKeyColumns_Fails) {
  // TODO: Enable for POSTGRESQL.
  if (GetParam() != GOOGLE_STANDARD_SQL) {
    return;
  }
  EXPECT_THAT(CreateSchema({
                  R"(CREATE TABLE T (
                       X INT64,
                       Y INT64,
                     ) PRIMARY KEY (X)
                     )",
                  R"(CREATE TABLE U (
                       A INT64,
                       B INT64,
                     ) PRIMARY KEY (A)
                     )",
                  R"(ALTER TABLE U ADD CONSTRAINT C
                       FOREIGN KEY (A) REFERENCES T (X) ON DELETE SET NULL
                     )"}),
              StatusIs(error::ForeignKeyOnDeleteActionUnsupportedOnKeyColumn(
                  "SET NULL")));
}

TEST_P(ForeignKeyTest, AddForeignKeyEnforcementOption) {
  if (GetParam() != GOOGLE_STANDARD_SQL) {
    return;
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"(
      CREATE TABLE T (
        X INT64,
        Y INT64,
      ) PRIMARY KEY (X)
    )",
                                        R"(
      CREATE TABLE U (
        A INT64 NOT NULL,
      ) PRIMARY KEY (A)
    )",
                                        R"(
      ALTER TABLE U ADD CONSTRAINT C FOREIGN KEY (A) REFERENCES T (Y)
        ON DELETE NO ACTION NOT ENFORCED
    )"}));

  const Table* u = ASSERT_NOT_NULL(schema->FindTable("U"));
  const ForeignKey* c = ASSERT_NOT_NULL(u->FindForeignKey("C"));
  EXPECT_THAT(
      c, IsForeignKeyOf(u, BuildExpected(schema.get(), "C", "U", {"A"}, "", "T",
                                         {"Y"}, "IDX_T_Y_U_3E1CA8A966CF5C7A",
                                         "NO ACTION", /*enforced=*/false)));
}

TEST_P(ForeignKeyTest, CannotAddForeignKeyEnforcementOptionWithoutFlag) {
  if (GetParam() != GOOGLE_STANDARD_SQL) {
    return;
  }
  EmulatorFeatureFlags::Flags flags;
  flags.enable_fk_enforcement_option = false;
  test::ScopedEmulatorFeatureFlagsSetter setter(flags);
  EXPECT_THAT(CreateSchema({
                  R"(
      CREATE TABLE T (
        X INT64,
        Y INT64,
      ) PRIMARY KEY (X)
    )",
                  R"(
      CREATE TABLE U (
        A INT64,
        B INT64,
        CONSTRAINT C FOREIGN KEY (A, B)
          REFERENCES T (X, Y) NOT ENFORCED,
      ) PRIMARY KEY (A)
    )"}),
              googlesql_base::testing::StatusIs(absl::StatusCode::kInvalidArgument,
                                        testing::HasSubstr("not supported")));
}

std::vector<std::string> SchemaForCaseSensitivityTests() {
  return {
      R"sql(
                CREATE TABLE T (
                  X INT64,
                ) PRIMARY KEY (X)
            )sql",
  };
}

TEST_P(ForeignKeyTest, TableNameIsCaseSensitive) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                       CreateSchema(SchemaForCaseSensitivityTests()));

  EXPECT_THAT(UpdateSchema(schema.get(), {R"(
      CREATE TABLE T2 (
        A INT64,
        CONSTRAINT C FOREIGN KEY (A) REFERENCES t (X),
      ) PRIMARY KEY (A)
    )"}),
              StatusIs(error::TableNotFound("t")));
}

TEST_P(ForeignKeyTest, ReferencedColumnNameIsCaseSensitive) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                       CreateSchema(SchemaForCaseSensitivityTests()));

  EXPECT_THAT(UpdateSchema(schema.get(), {R"(
      CREATE TABLE T2 (
        A INT64,
        CONSTRAINT C FOREIGN KEY (A) REFERENCES T (x),
      ) PRIMARY KEY (A)
    )"}),
              StatusIs(error::ForeignKeyColumnNotFound("x", "T", "C")));

  // Validate referenced column case sensitivity for ALTER TABLE.
  EXPECT_THAT(UpdateSchema(schema.get(), {R"(
      CREATE TABLE T2 (
        A INT64,
      ) PRIMARY KEY (A)
    )",
                                          R"(
      ALTER TABLE T2 ADD CONSTRAINT C FOREIGN KEY (A) REFERENCES T (x)
    )"}),
              StatusIs(error::ForeignKeyColumnNotFound("x", "T", "C")));
}

TEST_P(ForeignKeyTest, ReferencingColumnNameIsCaseSensitive) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                       CreateSchema(SchemaForCaseSensitivityTests()));

  EXPECT_THAT(UpdateSchema(schema.get(), {R"(
      CREATE TABLE T2 (
        A INT64,
        CONSTRAINT C FOREIGN KEY (a) REFERENCES T (X),
      ) PRIMARY KEY (A)
    )"}),
              StatusIs(error::ForeignKeyColumnNotFound("a", "T2", "C")));

  // Validate referencing column case sensitivity for ALTER TABLE.
  EXPECT_THAT(UpdateSchema(schema.get(), {R"(
      CREATE TABLE T2 (
        A INT64,
      ) PRIMARY KEY (A)
    )",
                                          R"(
      ALTER TABLE T2 ADD CONSTRAINT C FOREIGN KEY (a) REFERENCES T (X)
    )"}),
              StatusIs(error::ForeignKeyColumnNotFound("a", "T2", "C")));
}

TEST_P(ForeignKeyTest, ConstraintNameIsCaseInsensitive) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                       CreateSchema(SchemaForCaseSensitivityTests()));

  GOOGLESQL_EXPECT_OK(UpdateSchema(schema.get(), {R"(
      CREATE TABLE T2 (
        A INT64,
      ) PRIMARY KEY (A)
    )",
                                        R"(
      ALTER TABLE T2 ADD CONSTRAINT C FOREIGN KEY (A) REFERENCES T (X)
    )",
                                        R"(
      ALTER TABLE T2 DROP CONSTRAINT c
    )"}));
}

}  // namespace

}  // namespace test
}  // namespace backend
}  // namespace emulator
}  // namespace spanner
}  // namespace google
