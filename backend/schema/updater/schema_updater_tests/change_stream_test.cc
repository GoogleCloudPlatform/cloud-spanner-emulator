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

#include "backend/schema/catalog/change_stream.h"

#include <algorithm>
#include <optional>
#include <string>
#include <vector>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "tests/common/proto_matchers.h"
#include "absl/status/status.h"
#include "absl/time/clock.h"
#include "backend/schema/catalog/column.h"
#include "backend/schema/catalog/table.h"
#include "backend/schema/ddl/operations.pb.h"
#include "backend/schema/printer/print_ddl.h"
#include "backend/schema/updater/schema_updater_tests/base.h"
#include "common/errors.h"
#include "common/feature_flags.h"

namespace google {
namespace spanner {
namespace emulator {
namespace backend {
namespace test {

namespace {

using database_api::DatabaseDialect::POSTGRESQL;
using testing::ElementsAre;
using testing::HasSubstr;
using googlesql_base::testing::IsOk;
TEST_P(SchemaUpdaterTest, CreateChangeStreamBasic) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
      CREATE TABLE T (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                                  R"(
    CREATE CHANGE STREAM C FOR ALL)"}));
  const ChangeStream* change_stream = schema->FindChangeStream("C");
  EXPECT_NE(change_stream, nullptr);
  EXPECT_EQ(schema->FindTable("T")->FindChangeStream(change_stream->Name()),
            change_stream);
  EXPECT_EQ(schema->FindTable("T")->FindColumn("k1")->FindChangeStream(
                change_stream->Name()),
            nullptr);
  EXPECT_EQ(schema->FindTable("T")->FindColumn("c1")->FindChangeStream(
                change_stream->Name()),
            change_stream);

  const Table* change_stream_partition_table =
      change_stream->change_stream_partition_table();
  EXPECT_NE(change_stream_partition_table, nullptr);
  EXPECT_NE(change_stream_partition_table->FindColumn("partition_token"),
            nullptr);
  EXPECT_NE(change_stream_partition_table->FindColumn("start_time"), nullptr);
  EXPECT_NE(change_stream_partition_table->FindColumn("end_time"), nullptr);
  EXPECT_NE(change_stream_partition_table->FindColumn("parents"), nullptr);
  EXPECT_NE(change_stream_partition_table->FindColumn("children"), nullptr);
  EXPECT_NE(change_stream_partition_table->FindColumn("next_churn"), nullptr);

  auto t = schema->FindChangeStream("C");
  EXPECT_NE(t, nullptr);
  if (GetParam() == POSTGRESQL) {
    EXPECT_EQ(t->tvf_name(), "read_json_C");
  } else {
    EXPECT_EQ(t->tvf_name(), "READ_C");
  }
  ASSERT_TRUE((t->creation_time() < absl::Now()));
  EXPECT_EQ(t->parsed_retention_period(),
            kChangeStreamRetentionPeriodDefaultSeconds);

  const Table* change_stream_data_table =
      change_stream->change_stream_data_table();
  EXPECT_NE(change_stream_data_table, nullptr);
  EXPECT_NE(change_stream_data_table->FindColumn("partition_token"), nullptr);
  EXPECT_NE(change_stream_data_table->FindColumn("commit_timestamp"), nullptr);
  EXPECT_NE(change_stream_data_table->FindColumn("record_sequence"), nullptr);
  EXPECT_NE(change_stream_data_table->FindColumn("server_transaction_id"),
            nullptr);
  EXPECT_NE(change_stream_data_table->FindColumn(
                "is_last_record_in_transaction_in_partition"),
            nullptr);
  EXPECT_NE(change_stream_data_table->FindColumn("table_name"), nullptr);
  EXPECT_NE(change_stream_data_table->FindColumn("column_types_name"), nullptr);
  EXPECT_NE(change_stream_data_table->FindColumn("column_types_type"), nullptr);
  EXPECT_NE(change_stream_data_table->FindColumn("column_types_is_primary_key"),
            nullptr);
  EXPECT_NE(
      change_stream_data_table->FindColumn("column_types_ordinal_position"),
      nullptr);
  EXPECT_NE(change_stream_data_table->FindColumn("mods_keys"), nullptr);
  EXPECT_NE(change_stream_data_table->FindColumn("mods_new_values"), nullptr);
  EXPECT_NE(change_stream_data_table->FindColumn("mods_old_values"), nullptr);
  EXPECT_NE(change_stream_data_table->FindColumn("mod_type"), nullptr);
  EXPECT_NE(change_stream_data_table->FindColumn("value_capture_type"),
            nullptr);
  EXPECT_NE(
      change_stream_data_table->FindColumn("number_of_records_in_transaction"),
      nullptr);
  EXPECT_NE(change_stream_data_table->FindColumn(
                "number_of_partitions_in_transaction"),
            nullptr);
  EXPECT_NE(change_stream_data_table->FindColumn("transaction_tag"), nullptr);
  EXPECT_NE(change_stream_data_table->FindColumn("is_system_transaction"),
            nullptr);
}

TEST_P(SchemaUpdaterTest, CanDropExplicitlyTrackedTablesAfterDropChangeStream) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                       CreateSchema({R"(
          CREATE TABLE Users(
            UserId     INT64 NOT NULL,
            Name       STRING(MAX),
            Age        INT64,
          ) PRIMARY KEY (UserId)
        )",
                                     R"(CREATE CHANGE STREAM C FOR Users)"}));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto updated_schema, UpdateSchema(schema.get(), {
                                                                           R"(
      DROP CHANGE STREAM C)"}));
  EXPECT_EQ(updated_schema->FindTable("Users")->change_streams().size(), 0);
  EXPECT_THAT(UpdateSchema(updated_schema.get(),
                           {
                               R"(
      DROP TABLE Users)"})
                  .status(),
              IsOk());
}

TEST_P(SchemaUpdaterTest,
       CanDropExplicitlyTrackedTablesAfterAlterChangeStream) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                       CreateSchema({R"(
          CREATE TABLE Users(
            UserId     INT64 NOT NULL,
            Name       STRING(MAX),
            Age        INT64,
          ) PRIMARY KEY (UserId)
        )",
                                     R"(CREATE CHANGE STREAM C FOR Users)"}));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto updated_schema, UpdateSchema(schema.get(), {
                                                                           R"(
      ALTER CHANGE STREAM C SET FOR ALL)"}));
  EXPECT_EQ(updated_schema->FindTable("Users")->change_streams().size(), 1);
  EXPECT_TRUE(updated_schema->FindChangeStream("C")->track_all());
  EXPECT_THAT(UpdateSchema(updated_schema.get(),
                           {
                               R"(
      DROP TABLE Users)"})
                  .status(),
              IsOk());
}

TEST_P(SchemaUpdaterTest, CanDropImplicitlyTrackedTablesColumns) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                       CreateSchema({R"(
          CREATE TABLE Users(
            UserId     INT64 NOT NULL,
            Name       STRING(MAX),
            Age        INT64,
          ) PRIMARY KEY (UserId)
        )",
                                     R"(CREATE CHANGE STREAM C FOR ALL)"}));
  // It's allowed to drop a column when it's only tracked by a change stream
  // tracking ALL.
  EXPECT_THAT(UpdateSchema(schema.get(),
                           {
                               R"(
      ALTER TABLE Users DROP Column Name)"})
                  .status(),
              IsOk());
  // It's allowed to drop a table when it's only tracked by a change stream
  // tracking ALL.
  EXPECT_THAT(UpdateSchema(schema.get(),
                           {
                               R"(
      Drop Table Users)"})
                  .status(),
              IsOk());
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema, CreateSchema({R"(
          CREATE TABLE Users(
            UserId     INT64 NOT NULL,
            Name       STRING(MAX),
            Age        INT64,
          ) PRIMARY KEY (UserId)
        )",
                            R"(CREATE CHANGE STREAM CS_Users FOR Users)"}));
  // It's allowed to drop a column when it's only tracked by a change stream
  // tracking the entire table implicitly.
  EXPECT_THAT(UpdateSchema(schema.get(),
                           {
                               R"(
      ALTER TABLE Users DROP Column Name)"})
                  .status(),
              IsOk());
  // It's not allowed to drop a table when it's tracked by a change stream
  // tracking the entire table by the table name.
  EXPECT_THAT(
      UpdateSchema(schema.get(),
                   {
                       R"(
      Drop Table Users)"}),
      StatusIs(error::DropTableWithChangeStream("Users", 1, "CS_Users")));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema,
      CreateSchema({R"(
          CREATE TABLE Users(
            UserId     INT64 NOT NULL,
            Name       STRING(MAX),
            Age        INT64,
          ) PRIMARY KEY (UserId)
        )",
                    R"(CREATE CHANGE STREAM CS_Users FOR Users(Name))"}));
  // It's not allowed to drop a column when it's tracked by a change stream
  // tracking the column explicitly.
  EXPECT_THAT(UpdateSchema(schema.get(),
                           {
                               R"(
      ALTER TABLE Users DROP Column Name)"}),
              StatusIs(error::DropColumnWithChangeStream("Users", "Name", 1,
                                                         "CS_Users")));
  EXPECT_THAT(
      UpdateSchema(schema.get(),
                   {
                       R"(
      DROP TABLE Users)"}),
      StatusIs(error::DropTableWithChangeStream("Users", 1, "CS_Users")));
}

// A table can be dropped once a change stream that tracked it by explicit
// columns, or by its primary key only, is altered to track something else.
TEST_P(SchemaUpdaterTest, DropTableAfterAlterChangeStreamStopsTrackingIt) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto schema,
      CreateSchema({R"(
      CREATE TABLE T1 (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                    R"(
      CREATE TABLE T2 (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                    R"(
      CREATE TABLE T3 (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                    R"(CREATE CHANGE STREAM C FOR T1(c1), T2())"}));
  // Neither table is tracked as a whole, but both are named in the FOR clause.
  const ChangeStream* c = schema->FindChangeStream("C");
  EXPECT_FALSE(c->track_all());
  for (const char* table_name : {"T1", "T2"}) {
    const Table* table = schema->FindTable(table_name);
    EXPECT_EQ(table->FindChangeStream("C"), c);
    EXPECT_FALSE(c->TracksWholeTable(table_name));
  }
  EXPECT_THAT(UpdateSchema(schema.get(), {R"(DROP TABLE T1)"}),
              StatusIs(error::DropTableWithChangeStream("T1", 1, "C")));
  EXPECT_THAT(UpdateSchema(schema.get(), {R"(DROP TABLE T2)"}),
              StatusIs(error::DropTableWithChangeStream("T2", 1, "C")));

  // Repointing the change stream at T3 releases T1 and T2.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema,
      UpdateSchema(schema.get(), {R"(ALTER CHANGE STREAM C SET FOR T3)"}));
  for (const char* table_name : {"T1", "T2"}) {
    const Table* table = schema->FindTable(table_name);
    EXPECT_TRUE(table->change_streams().empty());
    EXPECT_EQ(table->FindChangeStream("C"), nullptr);
  }
  EXPECT_THAT(UpdateSchema(schema.get(), {R"(DROP TABLE T3)"}),
              StatusIs(error::DropTableWithChangeStream("T3", 1, "C")));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema,
      UpdateSchema(schema.get(), {R"(DROP TABLE T1)", R"(DROP TABLE T2)"}));
  EXPECT_EQ(schema->FindTable("T1"), nullptr);
  EXPECT_EQ(schema->FindTable("T2"), nullptr);

  // Suspending the change stream releases T3, and the ALTER and the DROP can
  // be part of the same batch.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema,
      UpdateSchema(schema.get(), {R"(ALTER CHANGE STREAM C DROP FOR ALL)",
                                  R"(DROP TABLE T3)"}));
  EXPECT_EQ(schema->FindTable("T3"), nullptr);
  EXPECT_NE(schema->FindChangeStream("C"), nullptr);
}

// Table and column names in a FOR clause must match the schema exactly,
// including case, so a case variant is reported as a nonexistent object rather
// than registering the change stream under a second, non-canonical name.
TEST_P(SchemaUpdaterTest, ChangeStreamForClauseIsCaseSensitive) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
      CREATE TABLE T (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )"}));
  EXPECT_THAT(
      UpdateSchema(schema.get(), {R"(CREATE CHANGE STREAM C FOR t)"}),
      StatusIs(error::UnsupportedTrackedObjectOrNonExistentTableInChangeStream(
          "C", "t")));
  EXPECT_THAT(
      UpdateSchema(schema.get(), {R"(CREATE CHANGE STREAM C FOR T, t)"}),
      StatusIs(error::UnsupportedTrackedObjectOrNonExistentTableInChangeStream(
          "C", "t")));
  EXPECT_THAT(
      UpdateSchema(schema.get(), {R"(CREATE CHANGE STREAM C FOR T(), t)"}),
      StatusIs(error::UnsupportedTrackedObjectOrNonExistentTableInChangeStream(
          "C", "t")));
  EXPECT_THAT(
      UpdateSchema(schema.get(), {R"(CREATE CHANGE STREAM C FOR T(C1))"}),
      StatusIs(error::NonexistentTrackedColumnInChangeStream("C", "C1", "T")));
  EXPECT_THAT(
      UpdateSchema(schema.get(), {R"(CREATE CHANGE STREAM C FOR T(c1, C1))"}),
      StatusIs(error::NonexistentTrackedColumnInChangeStream("C", "C1", "T")));

  // The same checks apply to ALTER CHANGE STREAM SET FOR.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema, UpdateSchema(schema.get(), {R"(CREATE CHANGE STREAM C)"}));
  EXPECT_THAT(
      UpdateSchema(schema.get(), {R"(ALTER CHANGE STREAM C SET FOR t(), T)"}),
      StatusIs(error::UnsupportedTrackedObjectOrNonExistentTableInChangeStream(
          "C", "t")));
  EXPECT_THAT(
      UpdateSchema(schema.get(),
                   {R"(ALTER CHANGE STREAM C SET FOR T(C1, c1))"}),
      StatusIs(error::NonexistentTrackedColumnInChangeStream("C", "C1", "T")));

  // A matching name is tracked under its canonical spelling, and adding a
  // column to the table extends that single entry.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema, UpdateSchema(schema.get(), {R"(ALTER CHANGE STREAM C SET FOR T)",
                                          R"(
      ALTER TABLE T ADD COLUMN c2 STRING(100)
    )"}));
  EXPECT_THAT(schema->FindChangeStream("C")->tracked_tables_columns(),
              testing::UnorderedElementsAre(testing::Pair(
                  "T", testing::UnorderedElementsAre("k1", "c1", "c2"))));
}

// A `FOR ALL` change stream never blocks DROP TABLE, even when it shares the
// table with a change stream that names the table explicitly.
TEST_P(SchemaUpdaterTest, DropTableWithForAllAndExplicitChangeStreams) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto schema, CreateSchema({R"(
      CREATE TABLE T1 (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                 R"(
      CREATE TABLE T2 (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                 R"(CREATE CHANGE STREAM C_all FOR ALL)",
                                 R"(CREATE CHANGE STREAM C_col FOR T1(c1))"}));
  const Table* t1 = schema->FindTable("T1");
  EXPECT_EQ(t1->change_streams().size(), 2);
  EXPECT_THAT(t1->change_streams_explicitly_tracking_table(),
              ElementsAre(schema->FindChangeStream("C_col")));
  // Only C_col blocks the drop, and only C_col is named in the error.
  EXPECT_THAT(UpdateSchema(schema.get(), {R"(DROP TABLE T1)"}),
              StatusIs(error::DropTableWithChangeStream("T1", 1, "C_col")));

  // Once C_col stops naming T1, the table can be dropped even though C_all
  // still tracks it.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema,
      UpdateSchema(schema.get(), {R"(ALTER CHANGE STREAM C_col SET FOR T2)"}));
  t1 = schema->FindTable("T1");
  EXPECT_EQ(t1->change_streams().size(), 1);
  EXPECT_TRUE(t1->change_streams_explicitly_tracking_table().empty());
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema,
                       UpdateSchema(schema.get(), {R"(DROP TABLE T1)"}));
  EXPECT_EQ(schema->FindTable("T1"), nullptr);
}

// When several change streams name a table, repointing one of them keeps the
// table blocked by the others until they stop naming it too.
TEST_P(SchemaUpdaterTest,
       DropTableBlockedUntilAllExplicitChangeStreamsRelease) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                       CreateSchema({R"(
      CREATE TABLE T1 (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                     R"(
      CREATE TABLE T2 (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                     R"(CREATE CHANGE STREAM C1 FOR T1(c1))",
                                     R"(CREATE CHANGE STREAM C2 FOR T1())"}));
  EXPECT_THAT(UpdateSchema(schema.get(), {R"(DROP TABLE T1)"}),
              StatusIs(error::DropTableWithChangeStream("T1", 2, "C1,C2")));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema,
      UpdateSchema(schema.get(), {R"(ALTER CHANGE STREAM C1 SET FOR T2)"}));
  EXPECT_THAT(UpdateSchema(schema.get(), {R"(DROP TABLE T1)"}),
              StatusIs(error::DropTableWithChangeStream("T1", 1, "C2")));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema,
      UpdateSchema(schema.get(), {R"(ALTER CHANGE STREAM C2 SET FOR T2)"}));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema,
                       UpdateSchema(schema.get(), {R"(DROP TABLE T1)"}));
  EXPECT_EQ(schema->FindTable("T1"), nullptr);
}

// Only the change streams that name a column explicitly block dropping it, and
// only those are reported in the error.
TEST_P(SchemaUpdaterTest, DropColumnErrorListsOnlyExplicitlyTrackingStreams) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto schema,
      CreateSchema({R"(
      CREATE TABLE Users(
        UserId     INT64 NOT NULL,
        Name       STRING(MAX),
        Age        INT64,
      ) PRIMARY KEY (UserId)
    )",
                    R"(CREATE CHANGE STREAM CS_All FOR ALL)",
                    R"(CREATE CHANGE STREAM CS_Users FOR Users)",
                    R"(CREATE CHANGE STREAM CS_Name FOR Users(Name))"}));
  const Column* name = schema->FindTable("Users")->FindColumn("Name");
  EXPECT_EQ(name->change_streams().size(), 3);
  EXPECT_THAT(name->change_streams_explicitly_tracking_column(),
              ElementsAre(schema->FindChangeStream("CS_Name")));
  EXPECT_THAT(
      UpdateSchema(schema.get(), {R"(ALTER TABLE Users DROP COLUMN Name)"}),
      StatusIs(
          error::DropColumnWithChangeStream("Users", "Name", 1, "CS_Name")));
  // Age is only tracked by whole-table change streams, so it can be dropped.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema,
      UpdateSchema(schema.get(), {R"(ALTER TABLE Users DROP COLUMN Age)"}));
  EXPECT_EQ(schema->FindTable("Users")->FindColumn("Age"), nullptr);
}

// A change stream tracks a table by its name; a synonym is rejected in the FOR
// clause, which matches production.
TEST_P(SchemaUpdaterTest, ChangeStreamForClauseRejectsSynonym) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                       CreateSchema({R"(
      CREATE TABLE T (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                     R"(ALTER TABLE T ADD SYNONYM S)",
                                     R"(CREATE CHANGE STREAM C FOR T)"}));
  EXPECT_THAT(
      UpdateSchema(schema.get(), {R"(CREATE CHANGE STREAM C2 FOR S)"}),
      StatusIs(error::UnsupportedTrackedObjectOrNonExistentTableInChangeStream(
          "C2", "S")));
  EXPECT_THAT(
      UpdateSchema(schema.get(), {R"(CREATE CHANGE STREAM C2 FOR S(c1))"}),
      StatusIs(error::UnsupportedTrackedObjectOrNonExistentTableInChangeStream(
          "C2", "S")));
  EXPECT_THAT(
      UpdateSchema(schema.get(), {R"(ALTER CHANGE STREAM C SET FOR S)"}),
      StatusIs(error::UnsupportedTrackedObjectOrNonExistentTableInChangeStream(
          "C", "S")));
}

// Renaming a table keeps every change stream tracking it in sync: the FOR
// clause and the tracked tables follow the new name, newly added columns are
// still picked up, and DROP TABLE is still blocked by the streams that name it.
TEST_P(SchemaUpdaterTest, RenameTableKeepsChangeStreamsInSync) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto schema, CreateSchema({R"(
      CREATE TABLE T (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                 R"(CREATE CHANGE STREAM C_all FOR ALL)",
                                 R"(CREATE CHANGE STREAM C_table FOR T)",
                                 R"(CREATE CHANGE STREAM C_col FOR T(c1))"}));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema, UpdateSchema(schema.get(), {R"(ALTER TABLE T RENAME TO U)"}));
  const Table* u = schema->FindTable("U");
  ASSERT_NE(u, nullptr);
  const ChangeStream* c_all = schema->FindChangeStream("C_all");
  const ChangeStream* c_table = schema->FindChangeStream("C_table");
  const ChangeStream* c_col = schema->FindChangeStream("C_col");
  EXPECT_THAT(u->change_streams(), ElementsAre(c_all, c_table, c_col));
  EXPECT_THAT(u->change_streams_explicitly_tracking_table(),
              ElementsAre(c_table, c_col));
  for (const ChangeStream* change_stream : {c_all, c_table, c_col}) {
    EXPECT_TRUE(change_stream->tracked_tables_columns().contains("U"))
        << change_stream->Name();
    EXPECT_FALSE(change_stream->tracked_tables_columns().contains("T"))
        << change_stream->Name();
  }
  EXPECT_TRUE(c_all->TracksWholeTable("U"));
  EXPECT_TRUE(c_table->TracksWholeTable("U"));
  EXPECT_FALSE(c_col->TracksWholeTable("U"));
  EXPECT_EQ(c_table->for_clause()->tracked_tables().table_entry(0).table_name(),
            "U");
  EXPECT_EQ(c_col->for_clause()->tracked_tables().table_entry(0).table_name(),
            "U");

  // Whole-table change streams pick up a column added after the rename.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema, UpdateSchema(schema.get(),
                           {R"(ALTER TABLE U ADD COLUMN c2 STRING(100))"}));
  const Column* c2 = schema->FindTable("U")->FindColumn("c2");
  EXPECT_THAT(c2->change_streams(),
              ElementsAre(schema->FindChangeStream("C_all"),
                          schema->FindChangeStream("C_table")));
  EXPECT_THAT(
      schema->FindChangeStream("C_table")->tracked_tables_columns().at("U"),
      testing::Contains("c2"));

  // The change streams that name the table still block dropping it, and
  // dropping them releases it.
  EXPECT_THAT(
      UpdateSchema(schema.get(), {R"(DROP TABLE U)"}),
      StatusIs(error::DropTableWithChangeStream("U", 2, "C_table,C_col")));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema, UpdateSchema(schema.get(), {R"(DROP CHANGE STREAM C_table)",
                                          R"(DROP CHANGE STREAM C_col)"}));
  EXPECT_THAT(schema->FindTable("U")->change_streams(),
              ElementsAre(schema->FindChangeStream("C_all")));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, UpdateSchema(schema.get(), {R"(DROP TABLE U)"}));
  EXPECT_EQ(schema->FindTable("U"), nullptr);
}

// RENAME TABLE renames several tables at once; every change stream naming any
// of them follows.
TEST_P(SchemaUpdaterTest, RenameTableStatementKeepsChangeStreamsInSync) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP() << "RENAME TABLE is not supported in PostgreSQL.";
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto schema, CreateSchema({R"(
      CREATE TABLE T1 (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                 R"(
      CREATE TABLE T2 (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                 R"(CREATE CHANGE STREAM C FOR T1, T2(c1))"}));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema,
      UpdateSchema(schema.get(), {R"(RENAME TABLE T1 TO U1, T2 TO U2)"}));
  const ChangeStream* c = schema->FindChangeStream("C");
  EXPECT_THAT(schema->FindTable("U1")->change_streams(), ElementsAre(c));
  EXPECT_THAT(schema->FindTable("U2")->change_streams(), ElementsAre(c));
  EXPECT_TRUE(c->TracksWholeTable("U1"));
  EXPECT_FALSE(c->TracksWholeTable("U2"));
  EXPECT_TRUE(c->tracked_tables_columns().contains("U1"));
  EXPECT_TRUE(c->tracked_tables_columns().contains("U2"));
  EXPECT_EQ(c->tracked_tables_columns().size(), 2);
  EXPECT_THAT(UpdateSchema(schema.get(), {R"(DROP TABLE U1)"}),
              StatusIs(error::DropTableWithChangeStream("U1", 1, "C")));
  EXPECT_THAT(UpdateSchema(schema.get(), {R"(DROP TABLE U2)"}),
              StatusIs(error::DropTableWithChangeStream("U2", 1, "C")));
}

TEST_P(SchemaUpdaterTest, CreateChangeStreamTrackingInterleavedTables) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                       CreateSchema({R"(
          CREATE TABLE Users(
            UserId     INT64 NOT NULL,
            Name       STRING(MAX),
            Age        INT64,
          ) PRIMARY KEY (UserId)
        )",
                                     R"(
          CREATE TABLE Threads (
            UserId     INT64 NOT NULL,
            ThreadId   INT64 NOT NULL,
            Starred    BOOL,
          ) PRIMARY KEY (UserId, ThreadId),
          INTERLEAVE IN PARENT Users ON DELETE CASCADE
        )",
                                     R"(CREATE CHANGE STREAM C FOR ALL)"}));

  const Table* parent = schema->FindTable("Users");
  const Table* child = schema->FindTable("Threads");
  EXPECT_EQ(parent->change_streams().size(), 1);
  EXPECT_EQ(child->change_streams().size(), 1);
  EXPECT_EQ(parent->FindColumn("UserId")->change_streams().size(), 0);
  EXPECT_EQ(child->FindColumn("UserId")->change_streams().size(), 0);
  EXPECT_EQ(child->FindColumn("ThreadId")->change_streams().size(), 0);
  EXPECT_EQ(parent->FindColumn("Name")->change_streams().size(), 1);
  EXPECT_EQ(parent->FindColumn("Age")->change_streams().size(), 1);
  EXPECT_EQ(child->FindColumn("Starred")->change_streams().size(), 1);
}

TEST_P(SchemaUpdaterTest, CreateChangeStreamAlreadyExists) {
  EXPECT_THAT(CreateSchema({
                  R"(
      CREATE CHANGE STREAM C FOR ALL)",
                  R"(
      CREATE CHANGE STREAM C FOR ALL)"}),
              StatusIs(error::SchemaObjectAlreadyExists("Change Stream", "C")));
}

TEST_P(SchemaUpdaterTest, CreateChangeStreamIfNotExists) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"(
      CREATE CHANGE STREAM C FOR ALL)",
                                        R"(
      CREATE CHANGE STREAM IF NOT EXISTS C FOR ALL)"}));
  EXPECT_NE(schema->FindChangeStream("C"), nullptr);
}

TEST_P(SchemaUpdaterTest, CreateChangeStreamIfNotExistsIntermediateStatement) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
      CREATE CHANGE STREAM C FOR ALL)",
                                                  R"(
      CREATE CHANGE STREAM IF NOT EXISTS C FOR ALL)",
                                                  R"(
      CREATE TABLE T (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )"}));
  // Check that change stream C tracks table T.
  const Table* table = schema->FindTable("T");
  const Column* pk_col = table->FindColumn("k1");
  const Column* c1_col = table->FindColumn("c1");
  EXPECT_EQ(table->change_streams().size(), 1);
  EXPECT_EQ(pk_col->change_streams().size(), 0);
  EXPECT_EQ(c1_col->change_streams().size(), 1);
  const ChangeStream* change_stream = schema->FindChangeStream("C");
  EXPECT_TRUE(change_stream->tracked_tables_columns().contains("T"));
  EXPECT_THAT(change_stream->tracked_tables_columns().find("T")->second,
              testing::UnorderedElementsAre("k1", "c1"));
  EXPECT_TRUE(schema->FindTable("T")->FindChangeStream("C"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema,
      UpdateSchema(schema.get(), {R"(ALTER TABLE T ADD COLUMN c2 INT64)"}));
  ASSERT_EQ(schema->FindTable("T")->FindColumn("c2")->change_streams().size(),
            1);
  EXPECT_EQ(
      schema->FindTable("T")->FindColumn("c2")->change_streams()[0]->Name(),
      "C");
  EXPECT_THAT(
      schema->FindChangeStream("C")->tracked_tables_columns().find("T")->second,
      testing::UnorderedElementsAre("k1", "c1", "c2"));
}

// Setting an option to NULL resets it to its default.
TEST_P(SchemaUpdaterTest, AlterChangeStreamSetOptionsNullResetsToDefault) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
              CREATE TABLE Singers (
  SingerId STRING(20) NOT NULL,
  Name STRING(20),
) PRIMARY KEY(SingerId)
            )",
                                                  R"(
              CREATE CHANGE STREAM change_stream FOR Singers OPTIONS (
                retention_period = '36h',
                value_capture_type = 'NEW_ROW',
                exclude_update = true
              )
            )"}));
  const ChangeStream* change_stream = schema->FindChangeStream("change_stream");
  ASSERT_NE(change_stream, nullptr);
  EXPECT_EQ(change_stream->retention_period(), "36h");
  EXPECT_EQ(change_stream->parsed_retention_period(), 36 * 60 * 60);
  EXPECT_EQ(change_stream->value_capture_type(), "NEW_ROW");
  EXPECT_EQ(change_stream->exclude_update(), true);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema,
      UpdateSchema(
          schema.get(),
          {R"(ALTER CHANGE STREAM change_stream SET OPTIONS (value_capture_type = NULL, retention_period = NULL, exclude_update = NULL))"}));
  change_stream = schema->FindChangeStream("change_stream");
  ASSERT_NE(change_stream, nullptr);
  EXPECT_EQ(change_stream->retention_period(), std::nullopt);
  EXPECT_EQ(change_stream->parsed_retention_period(),
            kChangeStreamRetentionPeriodDefaultSeconds);
  EXPECT_EQ(change_stream->value_capture_type(), std::nullopt);
  EXPECT_EQ(change_stream->exclude_update(), std::nullopt);
  EXPECT_FALSE(change_stream->HasExplicitValidOptions());
  EXPECT_TRUE(change_stream->options().empty());

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::vector<std::string> ddl_statements,
                       PrintDDLStatements(schema.get()));
  if (GetParam() == POSTGRESQL) {
    EXPECT_THAT(ddl_statements,
                testing::Contains(testing::AllOf(
                    HasSubstr("CREATE CHANGE STREAM change_stream"),
                    testing::Not(HasSubstr("WITH")))));
  } else {
    EXPECT_THAT(ddl_statements,
                testing::Contains("CREATE CHANGE STREAM change_stream FOR "
                                  "Singers"));
  }
}

// Every boolean option can be reset to its default with NULL, and NULL in
// CREATE CHANGE STREAM leaves the option unset.
TEST_P(SchemaUpdaterTest, ChangeStreamBooleanOptionsNullResetsToDefault) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
              CREATE CHANGE STREAM change_stream OPTIONS (
                exclude_insert = true,
                exclude_update = true,
                exclude_delete = true,
                allow_txn_exclusion = true,
                exclude_ttl_deletes = NULL
              )
            )"}));
  const ChangeStream* change_stream = schema->FindChangeStream("change_stream");
  ASSERT_NE(change_stream, nullptr);
  EXPECT_EQ(change_stream->exclude_insert(), true);
  EXPECT_EQ(change_stream->exclude_update(), true);
  EXPECT_EQ(change_stream->exclude_delete(), true);
  EXPECT_EQ(change_stream->allow_txn_exclusion(), true);
  EXPECT_EQ(change_stream->exclude_ttl_deletes(), std::nullopt);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema,
      UpdateSchema(
          schema.get(),
          {R"(ALTER CHANGE STREAM change_stream SET OPTIONS (exclude_insert = NULL, exclude_delete = NULL, allow_txn_exclusion = NULL))"}));
  change_stream = schema->FindChangeStream("change_stream");
  EXPECT_EQ(change_stream->exclude_insert(), std::nullopt);
  EXPECT_EQ(change_stream->exclude_update(), true);
  EXPECT_EQ(change_stream->exclude_delete(), std::nullopt);
  EXPECT_EQ(change_stream->allow_txn_exclusion(), std::nullopt);
  EXPECT_EQ(change_stream->exclude_ttl_deletes(), std::nullopt);
  EXPECT_EQ(change_stream->options().size(), 1);
  EXPECT_EQ(change_stream->options().Get(0).option_name(), "exclude_update");
}

// Options that are not mentioned in ALTER CHANGE STREAM SET OPTIONS keep their
// values, and the printed DDL lists all of the options that are in effect.
TEST_P(SchemaUpdaterTest, AlterChangeStreamSetOptionsMergesExistingOptions) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
              CREATE TABLE Singers (
  SingerId STRING(20) NOT NULL,
  Name STRING(20),
) PRIMARY KEY(SingerId)
            )",
                                                  R"(
              CREATE CHANGE STREAM change_stream FOR Singers OPTIONS (
                retention_period = '7d',
                value_capture_type = 'NEW_ROW',
                exclude_insert = true,
                exclude_ttl_deletes = true
              )
            )"}));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema,
      UpdateSchema(
          schema.get(),
          {R"(ALTER CHANGE STREAM change_stream SET OPTIONS (exclude_delete = true))"}));
  const ChangeStream* change_stream = schema->FindChangeStream("change_stream");
  ASSERT_NE(change_stream, nullptr);
  EXPECT_EQ(change_stream->retention_period(), "7d");
  EXPECT_EQ(change_stream->value_capture_type(), "NEW_ROW");
  EXPECT_EQ(change_stream->exclude_insert(), true);
  EXPECT_EQ(change_stream->exclude_delete(), true);
  EXPECT_EQ(change_stream->exclude_ttl_deletes(), true);
  EXPECT_EQ(change_stream->exclude_update(), std::nullopt);

  // The options are reported in the same canonical order as production,
  // regardless of the order in which they were set.
  std::vector<std::string> option_names;
  for (const ddl::SetOption& option : change_stream->options()) {
    option_names.push_back(option.option_name());
  }
  EXPECT_THAT(option_names,
              testing::ElementsAre("value_capture_type", "retention_period",
                                   "exclude_insert", "exclude_delete",
                                   "exclude_ttl_deletes"));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::vector<std::string> ddl_statements,
                       PrintDDLStatements(schema.get()));
  if (GetParam() == POSTGRESQL) {
    EXPECT_THAT(ddl_statements,
                testing::Contains(HasSubstr(
                    "WITH (value_capture_type = 'NEW_ROW', retention_period = "
                    "'7d', exclude_insert = true, exclude_delete = true, "
                    "exclude_ttl_deletes = true)")));
  } else {
    EXPECT_THAT(ddl_statements,
                testing::Contains(
                    "CREATE CHANGE STREAM change_stream FOR Singers OPTIONS ( "
                    "value_capture_type = 'NEW_ROW', retention_period = '7d', "
                    "exclude_insert = true, exclude_delete = true, "
                    "exclude_ttl_deletes = true )"));
  }
}

// Successive ALTER CHANGE STREAM SET OPTIONS statements accumulate: a later
// statement overrides the options it mentions and keeps the rest, and the
// printed DDL lists the options in canonical order, not in the order they were
// last set.
TEST_P(SchemaUpdaterTest, AlterChangeStreamSetOptionsOverridesAndAccumulates) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
              CREATE TABLE Singers (
  SingerId STRING(20) NOT NULL,
  Name STRING(20),
) PRIMARY KEY(SingerId)
            )",
                                                  R"(
              CREATE CHANGE STREAM change_stream FOR Singers OPTIONS (
                retention_period = '7d',
                exclude_ttl_deletes = true
              )
            )"}));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema,
      UpdateSchema(
          schema.get(),
          {R"(ALTER CHANGE STREAM change_stream SET OPTIONS (retention_period = '2d', allow_txn_exclusion = true))",
           R"(ALTER CHANGE STREAM change_stream SET OPTIONS (exclude_delete = true))"}));
  const ChangeStream* change_stream = schema->FindChangeStream("change_stream");
  ASSERT_NE(change_stream, nullptr);
  EXPECT_EQ(change_stream->retention_period(), "2d");
  EXPECT_EQ(change_stream->exclude_delete(), true);
  EXPECT_EQ(change_stream->allow_txn_exclusion(), true);
  EXPECT_EQ(change_stream->exclude_ttl_deletes(), true);
  EXPECT_EQ(change_stream->value_capture_type(), std::nullopt);

  // allow_txn_exclusion sits between exclude_delete and exclude_ttl_deletes in
  // the canonical order.
  std::vector<std::string> option_names;
  for (const ddl::SetOption& option : change_stream->options()) {
    option_names.push_back(option.option_name());
  }
  EXPECT_THAT(option_names, testing::ElementsAre(
                                "retention_period", "exclude_delete",
                                "allow_txn_exclusion", "exclude_ttl_deletes"));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::vector<std::string> ddl_statements,
                       PrintDDLStatements(schema.get()));
  if (GetParam() == POSTGRESQL) {
    EXPECT_THAT(
        ddl_statements,
        testing::Contains(HasSubstr(
            "WITH (retention_period = '2d', exclude_delete = true, "
            "allow_txn_exclusion = true, exclude_ttl_deletes = true)")));
  } else {
    EXPECT_THAT(
        ddl_statements,
        testing::Contains(
            "CREATE CHANGE STREAM change_stream FOR Singers OPTIONS ( "
            "retention_period = '2d', exclude_delete = true, "
            "allow_txn_exclusion = true, exclude_ttl_deletes = true )"));
  }
}

TEST_P(SchemaUpdaterTest, CreateChangeStreamRegisteredSuccessfully) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                       CreateSchema({R"(
      CREATE TABLE T (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                     R"(CREATE CHANGE STREAM C FOR T)"}));
  absl::flat_hash_map<std::string, std::vector<std::string>>
      tracked_tables_columns =
          schema->FindChangeStream("C")->tracked_tables_columns();
  auto it = tracked_tables_columns.find("T");
  EXPECT_NE(it, tracked_tables_columns.end());
  std::vector<std::string> tracked_columns = tracked_tables_columns["T"];
  EXPECT_THAT(tracked_columns, testing::UnorderedElementsAre("k1", "c1"));
  ASSERT_TRUE(schema->FindTable("T")->FindChangeStream("C"));
  ASSERT_FALSE(schema->FindTable("T")->FindColumn("k1")->FindChangeStream("C"));
  ASSERT_TRUE(schema->FindTable("T")->FindColumn("c1")->FindChangeStream("C"));
}

// Make sure change_streams of the table object is updated
// after altering the change stream to track the entire database or track the
// entire table by table name.
TEST_P(SchemaUpdaterTest, AlterChangeStreamImplicitlyTrackingEntireTable) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
              CREATE TABLE test_table (
                int64_col INT64 NOT NULL,
                string_col STRING(MAX),
                bool_col BOOL,
              ) PRIMARY KEY (int64_col)
            )",
                                                  R"(
              CREATE CHANGE STREAM change_stream_test_table FOR test_table(string_col)
            )"}));
  EXPECT_EQ(schema->FindTable("test_table")->change_streams().size(), 1);
  EXPECT_FALSE(schema->FindChangeStream("change_stream_test_table")
                   ->TracksWholeTable("test_table"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, UpdateSchema(schema.get(), {R"(
              ALTER CHANGE STREAM change_stream_test_table SET FOR ALL
            )"}));
  std::vector<std::string> tracked_columns =
      schema->FindChangeStream("change_stream_test_table")
          ->tracked_tables_columns()["test_table"];
  EXPECT_FALSE(std::find(tracked_columns.begin(), tracked_columns.end(),
                         "bool_col") == tracked_columns.end());
  EXPECT_EQ(schema->FindTable("test_table")
                ->FindColumn("bool_col")
                ->change_streams()
                .size(),
            1);
  EXPECT_EQ(schema->FindTable("test_table")->change_streams().size(), 1);
  EXPECT_EQ(schema->FindTable("test_table")->change_streams()[0]->Name(),
            "change_stream_test_table");
  EXPECT_TRUE(schema->FindChangeStream("change_stream_test_table")
                  ->TracksWholeTable("test_table"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, UpdateSchema(schema.get(), {R"(
              ALTER CHANGE STREAM change_stream_test_table SET FOR test_table(bool_col)
            )"}));
  EXPECT_EQ(schema->FindTable("test_table")->change_streams().size(), 1);
  EXPECT_FALSE(schema->FindChangeStream("change_stream_test_table")
                   ->TracksWholeTable("test_table"));
  EXPECT_EQ(schema->FindTable("test_table")
                ->FindColumn("bool_col")
                ->change_streams()
                .size(),
            1);
  EXPECT_EQ(schema->FindTable("test_table")
                ->FindColumn("string_col")
                ->change_streams()
                .size(),
            0);
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, UpdateSchema(schema.get(), {R"(
              ALTER CHANGE STREAM change_stream_test_table SET FOR test_table
            )"}));
  EXPECT_EQ(schema->FindTable("test_table")->change_streams().size(), 1);
  EXPECT_TRUE(schema->FindChangeStream("change_stream_test_table")
                  ->TracksWholeTable("test_table"));
}

// Make sure change_streams of the table object is updated
// after dropping the change stream, which tracks the table by its name.
TEST_P(SchemaUpdaterTest,
       CreateChangeStreamImplicitlyTrackingEntireTableByTableName) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
              CREATE TABLE test_table (
                int64_col INT64 NOT NULL,
                string_col STRING(MAX)
              ) PRIMARY KEY (int64_col)
            )",
                                                  R"(
              CREATE CHANGE STREAM change_stream_test_table FOR test_table
            )"}));
  EXPECT_EQ(schema->FindTable("test_table")->change_streams()[0]->Name(),
            "change_stream_test_table");
  EXPECT_EQ(schema->FindTable("test_table")
                ->FindColumn("string_col")
                ->change_streams()
                .size(),
            1);
  EXPECT_EQ(schema->FindTable("test_table")
                ->FindColumn("string_col")
                ->change_streams()[0]
                ->Name(),
            "change_stream_test_table");
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema,
      UpdateSchema(schema.get(),
                   {R"(ALTER TABLE test_table ADD COLUMN added_col INT64)"}));
  EXPECT_EQ(schema->FindTable("test_table")
                ->FindColumn("added_col")
                ->change_streams()[0]
                ->Name(),
            "change_stream_test_table");
  EXPECT_EQ(schema->FindTable("test_table")->change_streams()[0]->Name(),
            "change_stream_test_table");
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema, UpdateSchema(schema.get(),
                           {R"(DROP CHANGE STREAM change_stream_test_table)"}));
  // Make sure table->change_streams() is updated when the
  // change stream implicitly tracking the entire table is dropped
  EXPECT_EQ(schema->FindTable("test_table")->change_streams().size(), 0);
  EXPECT_EQ(schema->FindTable("test_table")
                ->FindColumn("string_col")
                ->change_streams()
                .size(),
            0);
  EXPECT_EQ(schema->FindTable("test_table")
                ->FindColumn("added_col")
                ->change_streams()
                .size(),
            0);
}

// Make sure change_streams of each table object is
// updated after dropping the change stream, which tracks the table by tracking
// the entire database.
TEST_P(SchemaUpdaterTest,
       CreateChangeStreamImplicitlyTrackingEntireTableByAll) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
              CREATE TABLE test_table1 (
                int64_col INT64 NOT NULL,
                string_col STRING(MAX)
              ) PRIMARY KEY (int64_col)
            )",
                                                  R"(
              CREATE TABLE test_table2 (
                int64_col INT64 NOT NULL,
                string_col STRING(MAX)
              ) PRIMARY KEY (int64_col)
            )",
                                                  R"(
              CREATE CHANGE STREAM change_stream_test_table FOR ALL
            )"}));
  EXPECT_EQ(schema->FindTable("test_table1")->change_streams().size(), 1);
  EXPECT_EQ(schema->FindTable("test_table1")->change_streams()[0]->Name(),
            "change_stream_test_table");
  EXPECT_EQ(schema->FindTable("test_table2")->change_streams().size(), 1);
  EXPECT_EQ(schema->FindTable("test_table2")->change_streams()[0]->Name(),
            "change_stream_test_table");
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema,
      UpdateSchema(schema.get(),
                   {R"(ALTER TABLE test_table1 ADD COLUMN added_col INT64)"}));
  EXPECT_EQ(schema->FindTable("test_table1")
                ->FindColumn("added_col")
                ->change_streams()[0]
                ->Name(),
            "change_stream_test_table");
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema, UpdateSchema(schema.get(),
                           {R"(DROP CHANGE STREAM change_stream_test_table)"}));
  // Make sure table->change_streams() is updated when the
  // change stream implicitly tracking the entire table is dropped
  EXPECT_EQ(schema->FindTable("test_table1")->change_streams().size(), 0);
  EXPECT_EQ(schema->FindTable("test_table2")->change_streams().size(), 0);
  EXPECT_EQ(schema->FindTable("test_table1")
                ->FindColumn("string_col")
                ->change_streams()
                .size(),
            0);
  EXPECT_EQ(schema->FindTable("test_table1")
                ->FindColumn("added_col")
                ->change_streams()
                .size(),
            0);
}

// A change stream that names only some of a table's columns is registered on
// the table, but does not track the whole table.
TEST_P(SchemaUpdaterTest,
       CreateChangeStreamExplicitlyTrackingAllColumnsInATable) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
              CREATE TABLE test_table (
                int64_col INT64 NOT NULL,
                string_col STRING(MAX)
              ) PRIMARY KEY (int64_col)
            )",
                                                  R"(
              CREATE CHANGE STREAM change_stream_test_table FOR test_table(string_col)
            )"}));
  // Make sure change stremas explicitly tracking columns of a table doesn't
  // count to change streams tracking the entire table
  EXPECT_EQ(schema->FindTable("test_table")->change_streams().size(), 1);
  EXPECT_FALSE(schema->FindChangeStream("change_stream_test_table")
                   ->TracksWholeTable("test_table"));
  EXPECT_EQ(schema->FindTable("test_table")
                ->FindColumn("string_col")
                ->change_streams()[0]
                ->Name(),
            "change_stream_test_table");
}

TEST_P(SchemaUpdaterTest, CreateChangeStreamExplicitlyTrackingColumns) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
              CREATE TABLE test_table (
                int64_col INT64 NOT NULL,
                string_col STRING(MAX)
              ) PRIMARY KEY (int64_col)
            )",
                                                  R"(
              CREATE CHANGE STREAM change_stream_test_table FOR test_table(string_col)
            )"}));
  const ChangeStream* change_stream =
      schema->FindChangeStream("change_stream_test_table");
  EXPECT_EQ(change_stream->tracked_tables_columns()["test_table"].size(), 1);
  ASSERT_TRUE(
      schema->FindTable("test_table")->FindChangeStream(change_stream->Name()));
  EXPECT_FALSE(change_stream->TracksWholeTable("test_table"));
  ASSERT_TRUE(schema->FindTable("test_table")
                  ->FindColumn("string_col")
                  ->FindChangeStream(change_stream->Name()));
  ASSERT_FALSE(schema->FindTable("test_table")
                   ->FindColumn("int64_col")
                   ->FindChangeStream(change_stream->Name()));
}

TEST_P(SchemaUpdaterTest,
       CreateChangeStreamTrackOnlyPKWithChangeStreamsNoLimit) {
  GOOGLESQL_EXPECT_OK(CreateSchema({R"(
              CREATE TABLE test_table (
                int64_col INT64 NOT NULL,
                string_col STRING(MAX)
              ) PRIMARY KEY (int64_col)
            )",
                          R"(
              CREATE CHANGE STREAM c1 FOR test_table()
            )",
                          R"(CREATE CHANGE STREAM c2 FOR test_table())",
                          R"(CREATE CHANGE STREAM c3 FOR test_table())",
                          R"(CREATE CHANGE STREAM c4 FOR test_table())"}));
}

TEST_P(SchemaUpdaterTest,
       CreateChangeStreamTrackNoObjectsOverLimitChangeStreams) {
  EXPECT_THAT(CreateSchema({R"(
              CREATE TABLE test_table (
                int64_col INT64 NOT NULL,
                string_col STRING(MAX)
              ) PRIMARY KEY (int64_col)
            )",
                            R"(
              CREATE CHANGE STREAM c1
            )",
                            R"(CREATE CHANGE STREAM c2 FOR test_table)",
                            R"(CREATE CHANGE STREAM c3 FOR test_table)",
                            R"(CREATE CHANGE STREAM c4 FOR test_table)",
                            R"(CREATE CHANGE STREAM c5 FOR test_table)"}),
              StatusIs(error::TooManyChangeStreamsTrackingSameObject(
                  "c5", 3, "test_table")));
}

TEST_P(SchemaUpdaterTest, AlterChangeStreamSetOptionsTrackSameObjects) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto schema,
      CreateSchema(
          {R"(
      CREATE TABLE T (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
           R"(CREATE CHANGE STREAM C FOR T)",
           R"(ALTER CHANGE STREAM C SET OPTIONS ( retention_period = '36h' ))"}));
  absl::flat_hash_map<std::string, std::vector<std::string>>
      tracked_tables_columns =
          schema->FindChangeStream("C")->tracked_tables_columns();
  auto it = tracked_tables_columns.find("T");
  EXPECT_NE(it, tracked_tables_columns.end());
  std::vector<std::string> tracked_columns =
      schema->FindChangeStream("C")->tracked_tables_columns()["T"];
  auto itr = std::find(tracked_columns.begin(), tracked_columns.end(), "c1");
  EXPECT_NE(itr, tracked_columns.end());
}

TEST_P(SchemaUpdaterTest, AlterChangeStreamSetForClauseTrackDifferentObjects) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                       CreateSchema({R"(
      CREATE TABLE T (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                     R"(
      CREATE TABLE T1 (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                     R"(CREATE CHANGE STREAM C FOR T)",
                                     R"(ALTER CHANGE STREAM C SET FOR T1)"}));
  absl::flat_hash_map<std::string, std::vector<std::string>>
      tracked_tables_columns =
          schema->FindChangeStream("C")->tracked_tables_columns();
  auto it = tracked_tables_columns.find("T");
  EXPECT_EQ(it, tracked_tables_columns.end());
  it = tracked_tables_columns.find("T1");
  EXPECT_NE(it, tracked_tables_columns.end());
  ASSERT_TRUE(schema->FindTable("T1")->FindChangeStream("C"));
  ASSERT_FALSE(schema->FindTable("T")->FindChangeStream("C"));
}

TEST_P(SchemaUpdaterTest, AlterChangeStreamSetForClauseTrackOnlyPK) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
              CREATE TABLE test_table (
                int64_col INT64 NOT NULL,
                string_col STRING(MAX),
                string_col2 STRING(MAX)
              ) PRIMARY KEY (int64_col)
            )",
                                                  R"(
              CREATE CHANGE STREAM change_stream_test_table FOR test_table
            )",
                                                  R"(
              ALTER CHANGE STREAM change_stream_test_table SET FOR test_table()
            )"}));
  const Table* table = schema->FindTable("test_table");
  const Column* pk_col = table->FindColumn("int64_col");
  const Column* col1 = table->FindColumn("string_col");
  const Column* col2 = table->FindColumn("string_col2");
  EXPECT_NE(col2, nullptr);
  EXPECT_EQ(col1->change_streams().size(), 0);
  EXPECT_EQ(col2->change_streams().size(), 0);
  EXPECT_EQ(pk_col->change_streams().size(), 0);
  EXPECT_EQ(table->change_streams().size(), 1);
  const ChangeStream* change_stream =
      schema->FindChangeStream("change_stream_test_table");
  ASSERT_TRUE(!col1->FindChangeStream(change_stream->Name()));
  ASSERT_TRUE(!col2->FindChangeStream(change_stream->Name()));
  ASSERT_TRUE(table->FindChangeStream(change_stream->Name()));
  EXPECT_FALSE(change_stream->TracksWholeTable("test_table"));
}

TEST_P(SchemaUpdaterTest, AlterChangeStreamDropForClause) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                       CreateSchema({R"(
      CREATE TABLE T (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                     R"(CREATE CHANGE STREAM C FOR T)",
                                     R"(ALTER CHANGE STREAM C DROP FOR ALL)"}));
  const Table* table = schema->FindTable("T");
  EXPECT_EQ(table->FindChangeStream("C"), nullptr);
  EXPECT_EQ(table->change_streams().size(), 0);
  EXPECT_EQ(schema->FindChangeStream("C")->tracked_tables_columns().size(), 0);
  ASSERT_FALSE(table->FindColumn("k1")->FindChangeStream("C"));
  ASSERT_FALSE(table->FindColumn("c1")->FindChangeStream("C"));
}

TEST_P(SchemaUpdaterTest, SetOptionsRetentionPeriod) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"(
      CREATE TABLE T (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                        R"(
      CREATE CHANGE STREAM C FOR ALL OPTIONS ( retention_period = '36h' ))"}));
  EXPECT_EQ(schema->FindChangeStream("C")->retention_period(), "36h");
  EXPECT_EQ(schema->FindChangeStream("C")->parsed_retention_period(),
            36 * 60 * 60);
  EXPECT_THAT(
      UpdateSchema(
          schema.get(),
          {R"(ALTER CHANGE STREAM C SET OPTIONS ( retention_period = '360h'))"}),
      StatusIs(error::InvalidDataRetentionPeriod("360h")));
  EXPECT_THAT(
      UpdateSchema(
          schema.get(),
          {R"(ALTER CHANGE STREAM C SET OPTIONS ( retention_period = '360'))"}),
      StatusIs(error::InvalidTimeDurationFormat("360")));
}

TEST_P(SchemaUpdaterTest, SetOptions_ValueCaptureType) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto schema,
      CreateSchema({
          R"(
      CREATE TABLE T (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
          R"(
      CREATE CHANGE STREAM C FOR ALL OPTIONS ( value_capture_type = 'NEW_ROW' ))",
          R"(ALTER CHANGE STREAM C SET OPTIONS ( value_capture_type = 'NEW_VALUES' ))"}));
  EXPECT_EQ(schema->FindChangeStream("C")->value_capture_type(), "NEW_VALUES");
  EXPECT_THAT(
      UpdateSchema(
          schema.get(),
          {R"(ALTER CHANGE STREAM C SET OPTIONS ( value_capture_type = 'OLD_VALUES'))"}),
      StatusIs(error::InvalidValueCaptureType("OLD_VALUES")));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto new_schema, UpdateSchema(schema.get(), {R"(
      CREATE CHANGE STREAM C2 FOR ALL
      OPTIONS ( value_capture_type = 'NEW_ROW_AND_OLD_VALUES' ))"}));
  EXPECT_EQ(new_schema->FindChangeStream("C2")->value_capture_type(),
            "NEW_ROW_AND_OLD_VALUES");
}

TEST_P(SchemaUpdaterTest, SetOptions_ExclusionOptions) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema(
                                        {
                                            R"(
      CREATE TABLE T (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                            R"(
      CREATE CHANGE STREAM C FOR ALL OPTIONS ( exclude_insert = false, exclude_update = true, exclude_delete = false, exclude_ttl_deletes = true ))"},
                                        "", GetParam(), true));
  EXPECT_EQ(schema->FindChangeStream("C")->exclude_insert(), false);
  EXPECT_EQ(schema->FindChangeStream("C")->exclude_update(), true);
  EXPECT_EQ(schema->FindChangeStream("C")->exclude_delete(), false);
  EXPECT_EQ(schema->FindChangeStream("C")->exclude_ttl_deletes(), true);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto new_schema,
      UpdateSchema(
          schema.get(),
          {R"(CREATE CHANGE STREAM C2 OPTIONS( exclude_insert = NULL))"}));
  EXPECT_EQ(new_schema->FindChangeStream("C2")->exclude_insert(), std::nullopt);
  EXPECT_EQ(new_schema->FindChangeStream("C2")->exclude_update(), std::nullopt);
  EXPECT_EQ(new_schema->FindChangeStream("C2")->exclude_delete(), std::nullopt);
  EXPECT_EQ(new_schema->FindChangeStream("C2")->exclude_ttl_deletes(),
            std::nullopt);

  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GOOGLESQL_EXPECT_OK(UpdateSchema(
        schema.get(),
        {R"(ALTER CHANGE STREAM C SET ( exclude_insert = 'true'))"}, "",
        GetParam(), false));
  } else {
    EXPECT_THAT(
        UpdateSchema(
            schema.get(),
            {R"(ALTER CHANGE STREAM C SET OPTIONS ( exclude_insert = 'true'))"},
            "", GetParam(), true),
        ::googlesql_base::testing::StatusIs(
            absl::StatusCode::kInvalidArgument,
            HasSubstr("Supported option values are booleans and NULL.")));
  }
}

TEST_P(SchemaUpdaterTest, SetOptions_AllowTxnExclusion) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema(
                                        {
                                            R"(
      CREATE TABLE T (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                            R"(
      CREATE CHANGE STREAM C FOR ALL OPTIONS ( allow_txn_exclusion = true ))"},
                                        "", GetParam(), true));
  EXPECT_EQ(schema->FindChangeStream("C")->allow_txn_exclusion(), true);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto new_schema,
      UpdateSchema(
          schema.get(),
          {R"(CREATE CHANGE STREAM C2 OPTIONS( allow_txn_exclusion = NULL))"}));
  EXPECT_EQ(new_schema->FindChangeStream("C2")->allow_txn_exclusion(),
            std::nullopt);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      new_schema,
      UpdateSchema(
          schema.get(),
          {R"(CREATE CHANGE STREAM C2 OPTIONS( allow_txn_exclusion = false))"}));
  EXPECT_EQ(new_schema->FindChangeStream("C2")->allow_txn_exclusion(), false);
}

TEST_P(SchemaUpdaterTest, SetOptions_PartitionMode) {
  EmulatorFeatureFlags::Flags flags;
  flags.enable_mutable_key_range_change_stream = true;
  ScopedEmulatorFeatureFlagsSetter setter(flags);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema(
                                        {
                                            R"(
      CREATE TABLE T (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                            R"(
      CREATE CHANGE STREAM C1 FOR ALL OPTIONS (
        partition_mode = 'MUTABLE_KEY_RANGE'
      ))",
                                            R"(
      CREATE CHANGE STREAM C2 FOR ALL OPTIONS (
        partition_mode = 'IMMUTABLE_KEY_RANGE'
      ))"},
                                        "", GetParam(), true));
  EXPECT_EQ(schema->FindChangeStream("C1")->partition_mode(),
            kChangeStreamPartitionModeMutableKeyRange);
  EXPECT_EQ(schema->FindChangeStream("C2")->partition_mode(),
            kChangeStreamPartitionModeImmutableKeyRange);

  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    EXPECT_EQ(schema->FindChangeStream("C1")->tvf_name(),
              "read_proto_bytes_C1");
    EXPECT_EQ(schema->FindChangeStream("C2")->tvf_name(), "read_json_C2");
  } else {
    EXPECT_EQ(schema->FindChangeStream("C1")->tvf_name(), "READ_C1");
    EXPECT_EQ(schema->FindChangeStream("C2")->tvf_name(), "READ_C2");
  }

  // Dump change stream statement to cover DumpChangeStream in schema.cc
  ddl::DDLStatementList ddl_statements = schema->Dump();
  EXPECT_GT(ddl_statements.statement_size(), 0);

  // Invalid partition_mode value
  EXPECT_THAT(
      UpdateSchema(schema.get(), {R"(CREATE CHANGE STREAM C_invalid OPTIONS
            ( partition_mode = 'INVALID_MODE' ))"}),
      StatusIs(error::InvalidChangeStreamPartitionMode("INVALID_MODE")));

  // Setting partition_mode to NULL means IMMUTABLE_KEY_RANGE, so it is rejected
  // for a MUTABLE_KEY_RANGE change stream and clears the option for an
  // IMMUTABLE_KEY_RANGE one.
  EXPECT_THAT(UpdateSchema(schema.get(), {R"(ALTER CHANGE STREAM C1 SET OPTIONS
            ( partition_mode = NULL ))"}),
              StatusIs(error::AlterChangeStreamPartitionModeNotAllowed(
                  "C1", kChangeStreamPartitionModeMutableKeyRange)));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema, UpdateSchema(schema.get(), {R"(ALTER CHANGE STREAM C2 SET OPTIONS
            ( partition_mode = NULL ))"}));
  EXPECT_EQ(schema->FindChangeStream("C2")->partition_mode(), std::nullopt);
  EXPECT_TRUE(schema->FindChangeStream("C2")->options().empty());
}

TEST_P(SchemaUpdaterTest, SetOptions_PartitionModeOptionsDisabled) {
  EmulatorFeatureFlags::Flags flags;
  flags.enable_mutable_key_range_change_stream = false;
  ScopedEmulatorFeatureFlagsSetter setter(flags);

  EXPECT_THAT(CreateSchema({R"(
        CREATE CHANGE STREAM C FOR ALL OPTIONS (
          partition_mode = 'MUTABLE_KEY_RANGE'
        ))"}),
              StatusIs(error::UnsupportedChangeStreamOption("partition_mode")));
}

TEST_P(SchemaUpdaterTest, DropChangeStream) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
              CREATE TABLE test_table (
                int64_col INT64 NOT NULL
              ) PRIMARY KEY (int64_col)
            )",
                                                  R"(
              CREATE CHANGE STREAM C FOR ALL
            )"}));
  EXPECT_NE(schema->FindChangeStream("C"), nullptr);
  auto table = schema->FindTable("test_table");
  EXPECT_EQ(table->change_streams().size(), 1);
  ASSERT_TRUE(table->FindChangeStream("C"));
  ASSERT_FALSE(table->FindColumn("int64_col")->FindChangeStream("C"));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto new_schema,
                       UpdateSchema(schema.get(), {R"(DROP CHANGE STREAM C)"}));
  EXPECT_EQ(new_schema->FindTable("_change_stream_data_C"), nullptr);
  EXPECT_EQ(new_schema->FindTable("_change_stream_partition_C"), nullptr);
  auto new_table = new_schema->FindTable("test_table");
  ASSERT_FALSE(new_table->FindChangeStream("C"));
  EXPECT_EQ(new_table->change_streams().size(), 0);
  ASSERT_FALSE(new_table->FindColumn("int64_col")->FindChangeStream("C"));
  EXPECT_EQ(new_table->FindColumn("int64_col")->change_streams().size(), 0);
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      new_schema, UpdateSchema(schema.get(), {R"(DROP TABLE test_table)"}));
}

TEST_P(SchemaUpdaterTest, DropAndRecreateChangeStream) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
      CREATE TABLE T (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                                  R"(
    CREATE CHANGE STREAM C FOR ALL)"}));
  const ChangeStream* change_stream_c = schema->FindChangeStream("C");
  const Table* change_stream_data_table_c =
      change_stream_c->change_stream_data_table();
  std::string change_stream_data_table_id_0 = change_stream_data_table_c->id();
  EXPECT_NE(change_stream_data_table_c, nullptr);
  const Table* change_stream_partition_table_c =
      change_stream_c->change_stream_partition_table();
  std::string change_stream_partition_table_id_0 =
      change_stream_partition_table_c->id();
  EXPECT_NE(change_stream_partition_table_c, nullptr);
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto new_schema_1,
                       UpdateSchema(schema.get(), {R"(DROP CHANGE STREAM C)"}));
  EXPECT_EQ(new_schema_1->FindTable("_change_stream_data_C"), nullptr);
  EXPECT_EQ(new_schema_1->FindTable("_change_stream_partition_C"), nullptr);
  ASSERT_FALSE(new_schema_1->FindTable("T")->FindChangeStream("C"));
  ASSERT_FALSE(
      new_schema_1->FindTable("T")->FindColumn("k1")->FindChangeStream("C"));
  ASSERT_FALSE(
      new_schema_1->FindTable("T")->FindColumn("c1")->FindChangeStream("C"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto new_schema_2,
      UpdateSchema(new_schema_1.get(), {R"(CREATE CHANGE STREAM C FOR ALL)"}));
  change_stream_c = new_schema_2->FindChangeStream("C");
  EXPECT_NE(change_stream_c, nullptr);
  change_stream_data_table_c = change_stream_c->change_stream_data_table();
  EXPECT_NE(change_stream_data_table_c, nullptr);
  EXPECT_NE(change_stream_data_table_c->id(), change_stream_data_table_id_0);
  change_stream_partition_table_c =
      change_stream_c->change_stream_partition_table();
  EXPECT_NE(change_stream_partition_table_c, nullptr);
  EXPECT_NE(change_stream_partition_table_c->id(),
            change_stream_partition_table_id_0);
  ASSERT_TRUE(new_schema_2->FindTable("T")->FindChangeStream("C"));
  ASSERT_FALSE(
      new_schema_2->FindTable("T")->FindColumn("k1")->FindChangeStream("C"));
  ASSERT_TRUE(
      new_schema_2->FindTable("T")->FindColumn("c1")->FindChangeStream("C"));
}

TEST_P(SchemaUpdaterTest, CreateChangeStreamTrackAll_TracksNewlyAddedColumns) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
              CREATE TABLE test_table (
                int64_col INT64 NOT NULL,
                string_col STRING(MAX)
              ) PRIMARY KEY (int64_col)
            )",
                                                  R"(
              CREATE CHANGE STREAM change_stream_test_table FOR ALL
            )",
                                                  R"(
              ALTER TABLE test_table ADD COLUMN string_col2 STRING(MAX)
            )"}));

  const Table* table = schema->FindTable("test_table");
  const Column* col1 = table->FindColumn("string_col");
  const Column* col2 = table->FindColumn("string_col2");
  EXPECT_NE(col2, nullptr);
  EXPECT_EQ(col1->change_streams().size(), 1);
  EXPECT_EQ(col2->change_streams().size(), 1);
  const ChangeStream* change_stream =
      schema->FindChangeStream("change_stream_test_table");
  std::vector<std::string> column_list =
      change_stream->tracked_tables_columns()["test_table"];
  auto itr = std::find(column_list.begin(), column_list.end(), "string_col");
  EXPECT_NE(itr, column_list.end());
  ASSERT_TRUE(schema->FindTable("test_table")
                  ->FindColumn("string_col2")
                  ->FindChangeStream("change_stream_test_table"));
}

TEST_P(SchemaUpdaterTest,
       ChangeStreamTrackEntireTable_TracksNewlyAddedColumns) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
              CREATE TABLE test_table (
                int64_col INT64 NOT NULL,
                string_col STRING(MAX)
              ) PRIMARY KEY (int64_col)
            )",
                                                  R"(
              CREATE CHANGE STREAM change_stream_test_table FOR test_table
            )",
                                                  R"(
              ALTER TABLE test_table ADD COLUMN string_col2 STRING(MAX)
            )"}));

  const Table* table = schema->FindTable("test_table");
  const Column* col1 = table->FindColumn("string_col");
  const Column* col2 = table->FindColumn("string_col2");
  EXPECT_NE(col2, nullptr);
  EXPECT_EQ(col1->change_streams().size(), 1);
  EXPECT_EQ(col2->change_streams().size(), 1);
  const ChangeStream* change_stream =
      schema->FindChangeStream("change_stream_test_table");
  std::vector<std::string> column_list =
      change_stream->tracked_tables_columns()["test_table"];
  auto itr = std::find(column_list.begin(), column_list.end(), "string_col2");
  EXPECT_NE(itr, column_list.end());
  ASSERT_TRUE(schema->FindTable("test_table")
                  ->FindColumn("string_col2")
                  ->FindChangeStream("change_stream_test_table"));
}

TEST_P(SchemaUpdaterTest, ChangeStreamTrackAll_TracksNewlyAddedTable) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
              CREATE TABLE test_table (
                int64_col INT64 NOT NULL,
                string_col STRING(MAX)
              ) PRIMARY KEY (int64_col)
            )",
                                                  R"(
              CREATE CHANGE STREAM change_stream_test_table FOR ALL
            )",
                                                  R"(
              CREATE TABLE test_table_2 (
                int64_col INT64 NOT NULL,
                string_col STRING(MAX)
              ) PRIMARY KEY (int64_col)
            )"}));

  const Table* table = schema->FindTable("test_table_2");
  const Column* pk_col = table->FindColumn("int64_col");
  const Column* str_col = table->FindColumn("string_col");
  EXPECT_NE(table, nullptr);
  EXPECT_NE(pk_col, nullptr);
  EXPECT_NE(str_col, nullptr);
  EXPECT_EQ(table->change_streams().size(), 1);
  EXPECT_EQ(pk_col->change_streams().size(), 0);
  EXPECT_EQ(str_col->change_streams().size(), 1);
  const ChangeStream* change_stream =
      schema->FindChangeStream("change_stream_test_table");
  std::vector<std::string> column_list =
      change_stream->tracked_tables_columns()["test_table_2"];
  auto itr = std::find(column_list.begin(), column_list.end(), str_col->Name());
  EXPECT_NE(itr, column_list.end());
  ASSERT_TRUE(schema->FindTable("test_table_2")
                  ->FindChangeStream("change_stream_test_table"));
}

TEST_P(SchemaUpdaterTest,
       CanDropExplicitlyTrackedTablesColumnAfterDropChangeStream) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto schema, CreateSchema({R"(
          CREATE TABLE Users(
            UserId     INT64 NOT NULL,
            Name       STRING(MAX),
            Age        INT64,
          ) PRIMARY KEY (UserId)
        )",
                                 R"(CREATE CHANGE STREAM C FOR Users(Name))"}));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto updated_schema, UpdateSchema(schema.get(), {R"(
      DROP CHANGE STREAM C)"}));

  GOOGLESQL_ASSERT_OK(UpdateSchema(updated_schema.get(), {R"(
      ALTER TABLE Users DROP COLUMN Name)"}));
}

TEST_P(SchemaUpdaterTest,
       CanDropExplicitlyTrackedTablesColumnAfterAlterChangeStream) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto schema, CreateSchema({R"(
          CREATE TABLE Users(
            UserId     INT64 NOT NULL,
            Name       STRING(MAX),
            Age        INT64,
          ) PRIMARY KEY (UserId)
        )",
                                 R"(CREATE CHANGE STREAM C FOR Users(Name))"}));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto updated_schema, UpdateSchema(schema.get(), {R"(
      ALTER CHANGE STREAM C SET FOR Users(Age))"}));

  GOOGLESQL_ASSERT_OK(UpdateSchema(updated_schema.get(), {R"(
      ALTER TABLE Users DROP COLUMN Name)"}));
}

TEST_P(SchemaUpdaterTest, AlterChangeStreamSetForClauseAddsAllTrackedTables) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                       CreateSchema({R"(
      CREATE TABLE a (id INT64 NOT NULL PRIMARY KEY)
    )",
                                     R"(
      CREATE TABLE b (id INT64 NOT NULL PRIMARY KEY)
    )",
                                     R"(CREATE CHANGE STREAM s FOR a)"}));

  // Alter the change stream to track both table a and b.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto updated_schema,
      UpdateSchema(schema.get(), {R"(ALTER CHANGE STREAM s SET FOR a, b)"}));

  // Verify that both 'a' and 'b' are being tracked.
  const ChangeStream* change_stream = updated_schema->FindChangeStream("s");
  ASSERT_NE(change_stream, nullptr);
  const auto& tracked_tables = change_stream->tracked_tables_columns();

  EXPECT_TRUE(tracked_tables.contains("a"));
  EXPECT_TRUE(tracked_tables.contains("b"));
  EXPECT_EQ(tracked_tables.size(), 2);
}

TEST_P(SchemaUpdaterTest, AlterChangeStream_PartitionModeBlocked) {
  EmulatorFeatureFlags::Flags flags;
  flags.enable_mutable_key_range_change_stream = true;
  ScopedEmulatorFeatureFlagsSetter setter(flags);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
      CREATE TABLE T (
        k1 INT64,
        c1 STRING(100),
      ) PRIMARY KEY (k1)
    )",
                                                  R"(
      CREATE CHANGE STREAM C1 FOR ALL OPTIONS (
        partition_mode = 'MUTABLE_KEY_RANGE'
      ))",
                                                  R"(
      CREATE CHANGE STREAM C2 FOR ALL
    )"}));

  // Altering C1 (MUTABLE) to IMMUTABLE should fail
  EXPECT_THAT(UpdateSchema(schema.get(), {R"(ALTER CHANGE STREAM C1 SET OPTIONS
            (partition_mode = 'IMMUTABLE_KEY_RANGE'))"}),
              StatusIs(error::AlterChangeStreamPartitionModeNotAllowed(
                  "C1", "MUTABLE_KEY_RANGE")));

  // Altering C2 (default IMMUTABLE) to MUTABLE should fail
  EXPECT_THAT(UpdateSchema(schema.get(), {R"(ALTER CHANGE STREAM C2 SET OPTIONS
            (partition_mode = 'MUTABLE_KEY_RANGE'))"}),
              StatusIs(error::AlterChangeStreamPartitionModeNotAllowed(
                  "C2", "IMMUTABLE_KEY_RANGE")));

  // Altering C1 to MUTABLE (same value) should succeed
  GOOGLESQL_EXPECT_OK(UpdateSchema(schema.get(), {R"(ALTER CHANGE STREAM C1 SET OPTIONS
        (partition_mode = 'MUTABLE_KEY_RANGE'))"}));

  // Altering C2 to IMMUTABLE (same value) should succeed
  GOOGLESQL_EXPECT_OK(UpdateSchema(schema.get(), {R"(ALTER CHANGE STREAM C2 SET OPTIONS
        (partition_mode = 'IMMUTABLE_KEY_RANGE'))"}));
}

TEST_P(SchemaUpdaterTest, AlterChangeStreamAfterDroppingColumnOnTrackedTable) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
      CREATE TABLE Orders (
        OrderId STRING(36) NOT NULL,
        Status STRING(32),
        Channel STRING(32)
      ) PRIMARY KEY (OrderId)
    )",
                                                  R"(
      CREATE CHANGE STREAM OrdersStream FOR Orders
    )"}));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema_after_drop, UpdateSchema(schema.get(), {R"(
      ALTER TABLE Orders DROP COLUMN Channel
    )"}));

  EXPECT_THAT(UpdateSchema(schema_after_drop.get(), {R"(
      ALTER CHANGE STREAM OrdersStream SET FOR Orders
    )"}),
              IsOk());

  EXPECT_THAT(UpdateSchema(schema_after_drop.get(), {R"(
      ALTER CHANGE STREAM OrdersStream SET FOR Orders(Status)
    )"}),
              IsOk());

  EXPECT_THAT(UpdateSchema(schema_after_drop.get(), {R"(
      ALTER CHANGE STREAM OrdersStream SET FOR ALL
    )"}),
              IsOk());

  EXPECT_THAT(UpdateSchema(schema_after_drop.get(), {R"(
      ALTER CHANGE STREAM OrdersStream DROP FOR ALL
    )"}),
              IsOk());

  EXPECT_THAT(UpdateSchema(schema_after_drop.get(), {R"(
      ALTER CHANGE STREAM OrdersStream SET FOR Orders(Channel)
    )"}),
              StatusIs(error::NonexistentTrackedColumnInChangeStream(
                  "OrdersStream", "Channel", "Orders")));
}

TEST_P(SchemaUpdaterTest, AlterChangeStreamAfterDroppingTableOnTrackAll) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"(
      CREATE TABLE Orders (
        OrderId STRING(36) NOT NULL,
        Status STRING(32)
      ) PRIMARY KEY (OrderId)
    )",
                                                  R"(
      CREATE CHANGE STREAM CS FOR ALL
    )"}));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema_after_drop, UpdateSchema(schema.get(), {R"(
      DROP TABLE Orders
    )"}));

  EXPECT_THAT(UpdateSchema(schema_after_drop.get(), {R"(
      ALTER CHANGE STREAM CS SET FOR ALL
    )"}),
              IsOk());

  EXPECT_THAT(UpdateSchema(schema_after_drop.get(), {R"(
      ALTER CHANGE STREAM CS DROP FOR ALL
    )"}),
              IsOk());
}

TEST(ChangeStreamErrorsTest, UnsupportedChangeStreamOptionCoverage) {
  // Test with flag = true
  {
    EmulatorFeatureFlags::Flags flags;
    flags.enable_mutable_key_range_change_stream = true;
    ScopedEmulatorFeatureFlagsSetter setter(flags);

    absl::Status status = error::UnsupportedChangeStreamOption("my_option");
    absl::Status expected =
        absl::Status(absl::StatusCode::kFailedPrecondition,
                     "Invalid Change Stream Option: my_option. "
                     "Supported options are retention_period, "
                     "value_capture_type, and partition_mode.");
    EXPECT_EQ(status, expected);
  }

  // Test with flag = false
  {
    EmulatorFeatureFlags::Flags flags;
    flags.enable_mutable_key_range_change_stream = false;
    ScopedEmulatorFeatureFlagsSetter setter(flags);

    absl::Status status = error::UnsupportedChangeStreamOption("my_option");
    absl::Status expected =
        absl::Status(absl::StatusCode::kFailedPrecondition,
                     "Invalid Change Stream Option: my_option. "
                     "Supported options are retention_period "
                     "and value_capture_type.");
    EXPECT_EQ(status, expected);
  }
}

}  // namespace

}  // namespace test
}  // namespace backend
}  // namespace emulator
}  // namespace spanner
}  // namespace google
