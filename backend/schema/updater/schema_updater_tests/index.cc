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

#include "backend/schema/catalog/index.h"

#include <memory>
#include <string>
#include <vector>

#include "google/spanner/admin/database/v1/common.pb.h"
#include "googlesql/public/types/array_type.h"
#include "googlesql/public/types/type_factory.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "tests/common/proto_matchers.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "absl/strings/substitute.h"
#include "absl/types/span.h"
#include "backend/schema/catalog/schema.h"
#include "backend/schema/catalog/table.h"
#include "backend/schema/printer/print_ddl.h"
#include "backend/schema/updater/schema_updater.h"
#include "backend/schema/updater/schema_updater_tests/base.h"
#include "common/errors.h"
#include "third_party/spanner_pg/datatypes/extended/spanner_extended_type.h"

namespace google {
namespace spanner {
namespace emulator {
namespace backend {
namespace test {

namespace types = googlesql::types;

namespace {

using database_api::DatabaseDialect::POSTGRESQL;
using google::spanner::v1::TypeAnnotationCode::PG_JSONB;
using google::spanner::v1::TypeAnnotationCode::PG_NUMERIC;
using postgres_translator::spangres::datatypes::SpannerExtendedType;
using testing::IsEmpty;
using testing::UnorderedElementsAre;

TEST_P(SchemaUpdaterTest, CreateIndex) {
  std::unique_ptr<const Schema> schema;
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, CreateSchema(
                                     {
                                         R"sql(
        CREATE TABLE T (
          k1 bigint primary key,
          c1 varchar(10),
          c2 varchar,
          c3 numeric,
          c4 jsonb
        )
      )sql",
                                         R"sql(
        CREATE INDEX Idx1 ON T(c1)
      )sql",
                                         R"sql(
        CREATE INDEX Idx2 ON T(c1) INCLUDE (c2, c3, c4))sql"},
                                     /*proto_descriptor_bytes=*/"",
                                     /*dialect=*/POSTGRESQL,
                                     /*use_gsql_to_pg_translation=*/false));
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, CreateSchema({
                                     R"sql(
        CREATE TABLE T (
          k1 INT64 NOT NULL,
          c1 STRING(10),
          c2 STRING(MAX),
          c3 NUMERIC,
          c4 JSON
        ) PRIMARY KEY (k1)
      )sql",
                                     R"sql(
        CREATE INDEX Idx1 ON T(c1)
      )sql",
                                     R"sql(
        CREATE INDEX Idx2 ON T(c1) STORING(c2, c3, c4))sql",
                                 }));
  }

  auto idx = schema->FindIndex("Idx1");
  EXPECT_NE(idx, nullptr);

  auto t = schema->FindTable("T");
  EXPECT_EQ(idx->indexed_table(), t);
  EXPECT_FALSE(idx->is_null_filtered());
  EXPECT_FALSE(idx->is_unique());
  EXPECT_EQ(idx->key_columns().size(), 1);
  EXPECT_EQ(idx->stored_columns().size(), 0);

  // The data table is not discoverable in the Schema.
  EXPECT_EQ(schema->FindTable(absl::StrCat(kIndexDataTablePrefix, "Idx1")),
            nullptr);
  auto idx_data = idx->index_data_table();
  EXPECT_NE(idx_data, nullptr);
  EXPECT_TRUE(idx_data->indexes().empty());

  EXPECT_EQ(idx_data->primary_key().size(), 2);
  auto data_pk = idx_data->primary_key();

  auto t_c1 = t->FindColumn("c1");
  EXPECT_THAT(data_pk[0]->column(), ColumnIs("c1", type_factory_.get_string()));
  EXPECT_THAT(data_pk[0]->column(), SourceColumnIs(t_c1));
  EXPECT_EQ(data_pk[0], idx->key_columns()[0]);

  auto t_k1 = t->FindColumn("k1");
  EXPECT_THAT(data_pk[1]->column(), ColumnIs("k1", type_factory_.get_int64()));
  EXPECT_THAT(data_pk[1]->column(), SourceColumnIs(t_k1));

  // For non-null-filtered indexes, the nullability of column matches
  // the nullability of source column.
  EXPECT_EQ(data_pk[0]->column()->is_nullable(), t_c1->is_nullable());
  EXPECT_EQ(data_pk[1]->column()->is_nullable(), t_k1->is_nullable());

  auto idx2 = schema->FindIndex("Idx2");
  EXPECT_NE(idx2, nullptr);
  EXPECT_EQ(idx2->stored_columns().size(), 3);
  auto t_c2 = t->FindColumn("c2");
  auto idx2_c2 = idx2->stored_columns()[0];
  EXPECT_THAT(idx2_c2, ColumnIs("c2", type_factory_.get_string()));
  EXPECT_THAT(idx2_c2, SourceColumnIs(t_c2));
  auto t_c3 = t->FindColumn("c3");
  auto idx2_c3 = idx2->stored_columns()[1];
  if (GetParam() == POSTGRESQL) {
    EXPECT_TRUE(idx2_c3->GetType()->IsExtendedType());
    EXPECT_EQ(
        static_cast<const SpannerExtendedType*>(idx2_c3->GetType())->code(),
        PG_NUMERIC);
  } else {
    EXPECT_THAT(idx2_c3, ColumnIs("c3", type_factory_.get_numeric()));
  }
  EXPECT_THAT(idx2_c3, SourceColumnIs(t_c3));
  auto t_c4 = t->FindColumn("c4");
  auto idx2_c4 = idx2->stored_columns()[2];
  if (GetParam() == POSTGRESQL) {
    EXPECT_TRUE(idx2_c4->GetType()->IsExtendedType());
    EXPECT_EQ(
        static_cast<const SpannerExtendedType*>(idx2_c4->GetType())->code(),
        PG_JSONB);
  } else {
    EXPECT_THAT(idx2_c4, ColumnIs("c4", type_factory_.get_json()));
  }
  EXPECT_THAT(idx2_c4, SourceColumnIs(t_c4));
}

TEST_P(SchemaUpdaterTest, CreateIndex_NoKeys) {
  // Creating an index with no key columns is not supported in PG.
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64
      ) PRIMARY KEY (k1)
    )sql",
                            R"sql(
      CREATE INDEX Idx ON T()
    )sql"}),
              StatusIs(error::IndexWithNoKeys("Idx")));
}

TEST_P(SchemaUpdaterTest, CreateIndex_WithLocalityGroup) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  std::unique_ptr<const Schema> schema;
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64
      ) PRIMARY KEY (k1)
    )sql",
                                             R"sql(
      CREATE LOCALITY GROUP lg
      OPTIONS (storage = 'ssd', ssd_to_hdd_spill_timespan = '10m')
    )sql",
                                             R"sql(
      CREATE INDEX Idx ON T(c1) OPTIONS (locality_group = 'lg')
    )sql"}));
  const Index* idx = schema->FindIndex("Idx");
  ASSERT_NOT_NULL(idx);

  ASSERT_NOT_NULL(idx->locality_group());
  EXPECT_EQ(idx->locality_group()->Name(), "lg");
}

TEST_P(SchemaUpdaterTest, CreateIndexIfNotExists) {
  // IF NOT EXISTS isn't yet supported on the PG side of the emulator
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64
      ) PRIMARY KEY (k1)
    )sql",
                            R"sql(
      CREATE INDEX IF NOT EXISTS Idx ON T(c1)
    )sql"}),
              StatusIs(absl::OkStatus()));
}

TEST_P(SchemaUpdaterTest, CreateIndexWhereIsNotNull) {
  std::unique_ptr<const Schema> schema;
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, CreateSchema({
                                   R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64,
        s1 STRING(MAX),
      ) PRIMARY KEY (k1)
    )sql",
                                   R"sql(
      CREATE INDEX Idx ON T(c1, s1) WHERE c1 IS NOT NULL AND s1 IS NOT NULL
    )sql"}));
  const Index* idx = schema->FindIndex("Idx");
  EXPECT_NE(idx, nullptr);

  const Table* base_table = schema->FindTable("T");
  EXPECT_EQ(idx->indexed_table(), base_table);
  EXPECT_FALSE(idx->is_null_filtered());
  EXPECT_FALSE(idx->is_unique());
  EXPECT_EQ(idx->key_columns().size(), 2);
  EXPECT_EQ(idx->stored_columns().size(), 0);

  // The data table is not discoverable in the Schema.
  EXPECT_EQ(schema->FindTable(absl::StrCat(kIndexDataTablePrefix, "Idx")),
            nullptr);
  const Table* idx_data = idx->index_data_table();
  EXPECT_NE(idx_data, nullptr);
  EXPECT_TRUE(idx_data->indexes().empty());

  EXPECT_EQ(idx_data->primary_key().size(), 3);
  auto data_pk = idx_data->primary_key();

  auto t_c1 = base_table->FindColumn("c1");
  EXPECT_THAT(data_pk[0]->column(), ColumnIs("c1", type_factory_.get_int64()));
  EXPECT_THAT(data_pk[0]->column(), SourceColumnIs(t_c1));
  EXPECT_EQ(data_pk[0], idx->key_columns()[0]);
  EXPECT_FALSE(data_pk[0]->column()->is_nullable());

  auto t_s1 = base_table->FindColumn("s1");
  EXPECT_THAT(data_pk[1]->column(), ColumnIs("s1", type_factory_.get_string()));
  EXPECT_THAT(data_pk[1]->column(), SourceColumnIs(t_s1));
  EXPECT_FALSE(data_pk[1]->column()->is_nullable());

  auto t_k1 = base_table->FindColumn("k1");
  EXPECT_THAT(data_pk[2]->column(), ColumnIs("k1", type_factory_.get_int64()));
  EXPECT_THAT(data_pk[2]->column(), SourceColumnIs(t_k1));
  EXPECT_EQ(data_pk[2]->column()->is_nullable(), t_k1->is_nullable());

  if (GetParam() == database_api::DatabaseDialect::GOOGLE_STANDARD_SQL) {
    EXPECT_EQ(PrintIndexFilter(idx), "c1 IS NOT NULL AND s1 IS NOT NULL");
    ddl::CreateIndex ddl_index;
    schema->DumpIndex(idx, ddl_index);
    EXPECT_THAT(ddl_index.null_filtered_column(),
                testing::UnorderedElementsAre("c1", "s1"));
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto ddl_statements, PrintDDLStatements(schema.get()));
    EXPECT_THAT(ddl_statements,
                testing::Contains(testing::HasSubstr(
                    "WHERE c1 IS NOT NULL AND s1 IS NOT NULL")));
  } else {
    // TODO: Verify reconstruction for PostgreSQL dialect.
    EXPECT_EQ(PrintIndexFilter(idx), "c1 IS NOT NULL AND s1 IS NOT NULL");
  }
}

TEST_P(SchemaUpdaterTest, CreateIndex_CannotNullFilterColumnNotInIndex) {
  if (GetParam() == POSTGRESQL) {
    EXPECT_THAT(CreateSchema({R"sql(
          CREATE TABLE foo (
            id bigint NOT NULL,
            bar bigint,
            baz bigint,
            PRIMARY KEY (id)
          )
        )sql",
                              R"sql(
          CREATE INDEX idx_foo_baz ON foo (baz) WHERE bar IS NOT NULL
        )sql"},
                             /*proto_descriptor_bytes=*/"",
                             /*dialect=*/POSTGRESQL,
                             /*use_gsql_to_pg_translation=*/false),
                StatusIs(error::CannotNullFilterColumnNotInIndex(
                    "bar", "idx_foo_baz")));
  } else {
    EXPECT_THAT(CreateSchema({R"sql(
          CREATE TABLE foo (
            id INT64 NOT NULL,
            bar INT64,
            baz INT64,
          ) PRIMARY KEY (id)
        )sql",
                              R"sql(
          CREATE INDEX idx_foo_baz ON foo (baz) WHERE bar IS NOT NULL
        )sql"}),
                StatusIs(error::CannotNullFilterColumnNotInIndex(
                    "bar", "idx_foo_baz")));
  }
}

TEST_P(SchemaUpdaterTest, CreateIndex_IndexRefsNonexistentColumnNullFiltered) {
  if (GetParam() == POSTGRESQL) {
    EXPECT_THAT(CreateSchema({R"sql(
          CREATE TABLE foo (
            id bigint NOT NULL,
            baz bigint,
            PRIMARY KEY (id)
          )
        )sql",
                              R"sql(
          CREATE INDEX idx_foo_baz ON foo (baz) WHERE nonexistent IS NOT NULL
        )sql"},
                             /*proto_descriptor_bytes=*/"",
                             /*dialect=*/POSTGRESQL,
                             /*use_gsql_to_pg_translation=*/false),
                StatusIs(error::IndexRefsNonexistentColumnNullFiltered(
                    "idx_foo_baz", "nonexistent")));
  } else {
    EXPECT_THAT(CreateSchema({R"sql(
          CREATE TABLE foo (
            id INT64 NOT NULL,
            baz INT64,
          ) PRIMARY KEY (id)
        )sql",
                              R"sql(
          CREATE INDEX idx_foo_baz ON foo (baz) WHERE nonexistent IS NOT NULL
        )sql"}),
                StatusIs(error::IndexRefsNonexistentColumnNullFiltered(
                    "idx_foo_baz", "nonexistent")));
  }
}

TEST_P(SchemaUpdaterTest, CreateIndex_IndexCannotUseBothNullFiltered) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(CreateSchema({R"sql(
        CREATE TABLE foo (
          id INT64 NOT NULL,
          baz INT64,
        ) PRIMARY KEY (id)
      )sql",
                            R"sql(
        CREATE NULL_FILTERED INDEX idx_foo_baz ON foo (baz) WHERE baz IS NOT NULL
      )sql"}),
              StatusIs(error::IndexCannotUseBothNullFiltered("idx_foo_baz")));
}

TEST_P(SchemaUpdaterTest, CreateIndex_NullFilteredOnStoredOrPrimaryKeyColumn) {
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                         CreateSchema({R"sql(
          CREATE TABLE foo (
            id bigint NOT NULL,
            bar bigint,
            baz bigint,
            PRIMARY KEY (id)
          )
        )sql",
                                       R"sql(
          CREATE INDEX idx_foo_pk ON foo (baz) WHERE id IS NOT NULL
        )sql",
                                       R"sql(
          CREATE INDEX idx_foo_stored ON foo (baz) INCLUDE (bar) WHERE bar IS NOT NULL
        )sql"},
                                      /*proto_descriptor_bytes=*/"",
                                      /*dialect=*/POSTGRESQL,
                                      /*use_gsql_to_pg_translation=*/false));
    EXPECT_NE(schema->FindIndex("idx_foo_pk"), nullptr);
    EXPECT_NE(schema->FindIndex("idx_foo_stored"), nullptr);
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"sql(
          CREATE TABLE foo (
            id INT64 NOT NULL,
            bar INT64,
            baz INT64,
          ) PRIMARY KEY (id)
        )sql",
                                                    R"sql(
          CREATE INDEX idx_foo_pk ON foo (baz) WHERE id IS NOT NULL
        )sql",
                                                    R"sql(
          CREATE INDEX idx_foo_stored ON foo (baz) STORING (bar) WHERE bar IS NOT NULL
        )sql"}));
    EXPECT_NE(schema->FindIndex("idx_foo_pk"), nullptr);
    EXPECT_NE(schema->FindIndex("idx_foo_stored"), nullptr);
  }
}

TEST_P(SchemaUpdaterTest, CreateIndexIfNotExistsOnExistingIndex) {
  // IF NOT EXISTS isn't yet supported on the PG side of the emulator
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64
      ) PRIMARY KEY (k1)
    )sql",
                            R"sql(
      CREATE INDEX Idx ON T(c1)
    )sql",
                            R"sql(
      CREATE INDEX IF NOT EXISTS Idx ON T(c1)
    )sql"}),
              StatusIs(absl::OkStatus()));
}

TEST_P(SchemaUpdaterTest, CreateIndex_DescKeys) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64
      ) PRIMARY KEY (k1 ASC)
    )sql",
                                                  R"sql(
      CREATE INDEX Idx ON T(c1 DESC, k1 DESC)
    )sql"}));

  auto idx = schema->FindIndex("Idx");
  EXPECT_NE(idx, nullptr);
  EXPECT_EQ(idx->key_columns().size(), 2);
  EXPECT_TRUE(idx->key_columns()[0]->is_descending());
  EXPECT_TRUE(idx->key_columns()[1]->is_descending());
  EXPECT_TRUE(idx->key_columns()[0]->is_nulls_last());
  EXPECT_TRUE(idx->key_columns()[1]->is_nulls_last());
}

TEST_P(SchemaUpdaterTest, CreateIndex_AscKeys) {
  std::unique_ptr<const Schema> schema;
  if (GetParam() == POSTGRESQL) {
    // Custom DDL statements are required because the original Spanner DDL would
    // generate an ASC ordering by default. After the translation from Spanner
    // to PG, the ordering of the PG DDL is also ASC instead of ASC_NULLS_LAST.
    // If the ordering is not specified, the default ordering should be
    // ASC_NULLS_LAST in PG.
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema,
                         CreateSchema({R"sql(
        CREATE TABLE T (
          k1 bigint primary key,
          c1 bigint
        )
      )sql",
                                       R"sql(
        CREATE INDEX Idx ON T(c1, k1)
      )sql"},
                                      /*proto_descriptor_bytes=*/"", POSTGRESQL,
                                      /*use_gsql_to_pg_translation=*/false));
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, CreateSchema({R"sql(
        CREATE TABLE T (
          k1 INT64,
          c1 INT64
        ) PRIMARY KEY (k1 ASC)
      )sql",
                                               R"sql(
        CREATE INDEX Idx ON T(c1, k1)
      )sql"}));
  }

  auto idx = schema->FindIndex("Idx");
  EXPECT_NE(idx, nullptr);
  EXPECT_EQ(idx->key_columns().size(), 2);
  EXPECT_FALSE(idx->key_columns()[0]->is_descending());
  EXPECT_FALSE(idx->key_columns()[1]->is_descending());
  if (GetParam() == POSTGRESQL) {
    // Sorted NULLs last
    EXPECT_TRUE(idx->key_columns()[0]->is_nulls_last());
    EXPECT_TRUE(idx->key_columns()[1]->is_nulls_last());
  } else {
    // Sorted NULLs first
    EXPECT_FALSE(idx->key_columns()[0]->is_nulls_last());
    EXPECT_FALSE(idx->key_columns()[1]->is_nulls_last());
  }
}

TEST_P(SchemaUpdaterTest, CreateIndex_SharedPK) {
  // Null filtered indexes are not supported in PG.
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE T (
        k1 INT64 NOT NULL,
        c1 STRING(MAX),
        c2 STRING(MAX)
      ) PRIMARY KEY (k1)
    )sql",
                                        R"sql(
      CREATE NULL_FILTERED INDEX Idx ON T(k1) STORING(c2)
    )sql"}));

  auto t = schema->FindTable("T");
  auto k1 = t->FindColumn("k1");

  auto idx = schema->FindIndex("Idx");
  EXPECT_NE(idx, nullptr);
  EXPECT_EQ(idx->stored_columns().size(), 1);
  EXPECT_EQ(idx->key_columns().size(), 1);

  auto idx_data = idx->index_data_table();
  EXPECT_EQ(idx_data->primary_key().size(), 1);
  EXPECT_THAT(idx_data->primary_key()[0]->column(), SourceColumnIs(k1));
}

TEST_P(SchemaUpdaterTest, CreateIndex_NullFiltered_Unique) {
  // Null filtered indexes are not supported in PG.
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 STRING(MAX),
        c2 STRING(MAX),
        c3 STRING(MAX) NOT NULL,
      ) PRIMARY KEY (k1)
    )sql",
                                        R"sql(
      CREATE UNIQUE NULL_FILTERED INDEX Idx ON T(c1) STORING(c2,c3)
    )sql"}));

  auto idx = schema->FindIndex("Idx");
  EXPECT_TRUE(idx->is_null_filtered());
  EXPECT_TRUE(idx->is_unique());

  auto idx_data = idx->index_data_table();
  auto data_columns = idx_data->columns();
  EXPECT_EQ(data_columns.size(), 4);

  // Indexed column is not nullable.
  EXPECT_THAT(data_columns[0], ColumnIs("c1", types::StringType()));
  EXPECT_FALSE(data_columns[0]->is_nullable());

  // Table PK nullability is retained.
  EXPECT_THAT(data_columns[1], ColumnIs("k1", types::Int64Type()));
  EXPECT_TRUE(data_columns[1]->is_nullable());

  // Stored columns nullability is retained.
  EXPECT_THAT(data_columns[2], ColumnIs("c2", types::StringType()));
  EXPECT_TRUE(data_columns[2]->is_nullable());

  EXPECT_THAT(data_columns[3], ColumnIs("c3", types::StringType()));
  EXPECT_FALSE(data_columns[3]->is_nullable());
}

TEST_P(SchemaUpdaterTest, CreateIndex_InterleaveInParent) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE T1 (
        k1 INT64,
        k2 INT64
      ) PRIMARY KEY (k1)
    )sql",
                                        R"sql(
      CREATE TABLE T2 (
        k1 INT64,
        k2 INT64,
        c1 BYTES(MAX)
      ) PRIMARY KEY (k1,k2), INTERLEAVE IN PARENT T1
    )sql",
                                        R"sql(
      CREATE INDEX Idx ON T2(k1,c1), INTERLEAVE IN T1
    )sql"}));

  auto t1 = schema->FindTable("T1");
  EXPECT_NE(t1, nullptr);

  auto idx = schema->FindIndex("Idx");
  EXPECT_EQ(idx->parent(), t1);
  EXPECT_NE(idx, nullptr);
  auto idx_data = idx->index_data_table();
  EXPECT_EQ(idx_data->parent(), t1);
  EXPECT_THAT(idx_data, IsInterleavedIn(t1, Table::OnDeleteAction::kCascade));
}

TEST_P(SchemaUpdaterTest, CreateIndex_InterleaveInRemoteParent) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE T1 (
        k1 INT64,
        k2 INT64
      ) PRIMARY KEY (k1)
    )sql",
                                        R"sql(
      CREATE TABLE T2 (
        k1 INT64,
        k2 INT64,
        c1 BYTES(MAX)
      ) PRIMARY KEY (k1,k2)
    )sql",
                                        R"sql(
      CREATE INDEX RemoteIdx ON T2(k2,c1), INTERLEAVE IN T1
    )sql"}));

  auto t1 = schema->FindTable("T1");
  EXPECT_NE(t1, nullptr);

  auto idx = schema->FindIndex("RemoteIdx");
  EXPECT_EQ(idx->parent(), t1);
  EXPECT_NE(idx, nullptr);

  auto idx_data = idx->index_data_table();
  auto data_columns = idx_data->columns();
  EXPECT_EQ(data_columns.size(), 3);
  EXPECT_THAT(data_columns[0], ColumnIs("k2", types::Int64Type()));
  EXPECT_THAT(data_columns[1], ColumnIs("c1", types::BytesType()));
  // k1 is the remaining key column of T2.
  EXPECT_THAT(data_columns[2], ColumnIs("k1", types::Int64Type()));
  EXPECT_EQ(idx_data->parent(), t1);
  EXPECT_EQ(idx_data->interleave_type().value(), Table::InterleaveType::kIn);
  EXPECT_FALSE(idx_data->has_on_delete_action());
}

TEST_P(SchemaUpdaterTest, CreateIndex_RemoteIndexHasLessKeysThanParentTable) {
  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE T1 (
        k11 INT64,
        k12 INT64
      ) PRIMARY KEY (k11, k12)
    )sql",
                  R"sql(
      CREATE TABLE T2 (
        k11 INT64,
        k12 INT64,
        k21 INT64,
        c1 BYTES(MAX)
      ) PRIMARY KEY (k11,k12, k21)
    )sql",
                  R"sql(
      CREATE INDEX RemoteIdx ON T2(k12), INTERLEAVE IN T1
    )sql"}),
              StatusIs(error::IndexKeysNotInterleavePrefix("RemoteIdx", "T1")));
}

TEST_P(SchemaUpdaterTest, CreateIndex_InterleaveInRemoteParentMultiKeys) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE T1 (
        k11 INT64,
        k12 INT64
      ) PRIMARY KEY (k11, k12)
    )sql",
                                        R"sql(
      CREATE TABLE T2 (
        k11 INT64,
        k12 INT64,
        k21 INT64,
        c1 BYTES(MAX)
      ) PRIMARY KEY (k11,k12, k21)
    )sql",
                                        R"sql(
      CREATE INDEX RemoteIdx ON T2(k12, k21), INTERLEAVE IN T1
    )sql"}));

  auto t1 = schema->FindTable("T1");
  EXPECT_NE(t1, nullptr);

  auto idx = schema->FindIndex("RemoteIdx");
  EXPECT_EQ(idx->parent(), t1);
  EXPECT_NE(idx, nullptr);

  auto idx_data = idx->index_data_table();
  EXPECT_EQ(idx_data->parent(), t1);
  EXPECT_EQ(idx_data->interleave_type(), Table::InterleaveType::kIn);
  EXPECT_FALSE(idx_data->has_on_delete_action());
}

TEST_P(SchemaUpdaterTest, CreateIndex_NullFilteredInterleave) {
  // Null filtered indexes are not supported in PG.
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE T1 (
        k1 INT64,
        k2 INT64
      ) PRIMARY KEY (k1)
    )sql",
                                        R"sql(
      CREATE TABLE T2 (
        k1 INT64,
        k2 INT64,
        c1 BYTES(MAX)
      ) PRIMARY KEY (k1,k2), INTERLEAVE IN PARENT T1
    )sql",
                                        R"sql(
      CREATE NULL_FILTERED INDEX Idx ON T2(k1,c1), INTERLEAVE IN T1
    )sql"}));

  auto t1 = schema->FindTable("T1");
  EXPECT_NE(t1, nullptr);

  auto idx = schema->FindIndex("Idx");
  EXPECT_EQ(idx->parent(), t1);
  EXPECT_NE(idx, nullptr);
  auto idx_data = idx->index_data_table();
  EXPECT_EQ(idx_data->parent(), t1);
  EXPECT_THAT(idx_data, IsInterleavedIn(t1, Table::OnDeleteAction::kCascade));

  EXPECT_TRUE(t1->FindColumn("k1")->is_nullable());
  EXPECT_FALSE(idx_data->FindColumn("k1")->is_nullable());
}

TEST_P(SchemaUpdaterTest, CreateIndex_InvalidInterleaving_DifferentTypes) {
  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE T1 (
        k1 FLOAT64,
        k2 INT64
      ) PRIMARY KEY (k1)
    )sql",
                  R"sql(
      CREATE TABLE T2 (
        k1 INT64,
        k2 INT64,
        c1 BYTES(MAX)
      ) PRIMARY KEY (k1,k2)
    )sql",
                  R"sql(
      CREATE INDEX Idx ON T2(k2, c1), INTERLEAVE IN T1
    )sql"}),
              StatusIs(error::IncorrectParentKeyType("Index", "Idx", "k1",
                                                     "INT64", "FLOAT64")));
}

TEST_P(SchemaUpdaterTest, CreateIndex_InvalidInterleaving_DifferentOrder) {
  EXPECT_THAT(
      CreateSchema({
          R"sql(
      CREATE TABLE T1 (
        k1 INT64,
        k2 INT64
      ) PRIMARY KEY (k1)
    )sql",
          R"sql(
      CREATE TABLE T2 (
        k1 INT64,
        k2 INT64,
        c1 BYTES(MAX)
      ) PRIMARY KEY (k1,k2)
    )sql",
          R"sql(
      CREATE INDEX Idx ON T2(k2 DESC, c1), INTERLEAVE IN T1
    )sql"}),
      StatusIs(error::IncorrectParentKeyOrder("Index", "Idx", "k1", "ASC")));
}

TEST_P(SchemaUpdaterTest,
       CreateIndex_InvalidInterleaving_NotNullParent_NullableChild) {
  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE T1 (
        k1 INT64 NOT NULL,
        k2 INT64
      ) PRIMARY KEY (k1)
    )sql",
                  R"sql(
      CREATE TABLE T2 (
        k1 INT64,
        k2 INT64,
        c1 INT64,
      ) PRIMARY KEY (k1,k2)
    )sql",
                  R"sql(
      CREATE INDEX Idx ON T2(c1, k2), INTERLEAVE IN T1
    )sql"}),
              StatusIs(error::IncorrectParentKeyNullability(
                  "Index", "Idx", "k1", "not null", "nullable")));
}

TEST_P(SchemaUpdaterTest,
       CreateIndex_ValidInterleaving_NullableParent_NotNullChild) {
  // In PG, all key columns are NOT NULL by default.
  if (GetParam() == POSTGRESQL) GTEST_SKIP();

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE T1 (
        k1 INT64,
        k2 INT64
      ) PRIMARY KEY (k1)
    )sql",
                                        R"sql(
      CREATE TABLE T2 (
        k1 INT64,
        k2 INT64,
        c1 INT64 NOT NULL,
      ) PRIMARY KEY (k1,k2)
    )sql",
                                        R"sql(
      CREATE INDEX Idx ON T2(c1, k2), INTERLEAVE IN T1
    )sql"}));
}

TEST_P(SchemaUpdaterTest, CreateIndex_TableNotFound) {
  EXPECT_THAT(CreateSchema({"CREATE INDEX Idx ON T2(k1)"}),
              StatusIs(error::TableNotFound("T2")));
}

TEST_P(SchemaUpdaterTest, CreateIndex_ColumnNotFound) {
  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64
      ) PRIMARY KEY (k1)
    )sql",
                  R"sql(
      CREATE INDEX Idx ON T(c2)
    )sql"}),
              StatusIs(error::IndexRefsNonExistentColumn("Idx", "c2")));
}

TEST_P(SchemaUpdaterTest, CreateIndex_DuplicateColumn) {
  EXPECT_THAT(CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64
      ) PRIMARY KEY (k1)
    )sql",
                            R"sql(
      CREATE INDEX Idx ON T(c1,c1)
    )sql"}),
              StatusIs(error::IndexRefsColumnTwice("Idx", "c1")));
}

TEST_P(SchemaUpdaterTest, CreateIndex_StoredRefsIndexKey) {
  EXPECT_THAT(CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64
      ) PRIMARY KEY (k1)
    )sql",
                            R"sql(
      CREATE INDEX Idx ON T(c1) STORING(c1)
    )sql"}),
              StatusIs(error::IndexRefsKeyAsStoredColumn("Idx", "c1")));
}

TEST_P(SchemaUpdaterTest, CreateIndex_UnsupportedArrayTypeKeyColumn) {
  EXPECT_THAT(CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 ARRAY<INT64>
      ) PRIMARY KEY (k1)
    )sql",
                            R"sql(
      CREATE INDEX Idx ON T(c1)
    )sql"}),
              StatusIs(error::CannotCreateIndexOnColumn("Idx", "c1", "ARRAY")));
}

TEST_P(SchemaUpdaterTest, CreateIndex_ArrayStoredColumn) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64,
        c2 ARRAY<INT64>
      ) PRIMARY KEY (k1)
    )sql",
                                                  R"sql(
      CREATE INDEX Idx ON T(c1) STORING(c2)
    )sql"}));

  auto idx = schema->FindIndex("Idx");
  EXPECT_NE(idx, nullptr);
  EXPECT_EQ(idx->stored_columns().size(), 1);
  auto c2 = idx->stored_columns()[0];

  const googlesql::ArrayType* array_type;
  GOOGLESQL_ASSERT_OK(type_factory_.MakeArrayType(types::Int64Type(), &array_type));

  EXPECT_THAT(c2, ColumnIs("c2", array_type));
}

TEST_P(SchemaUpdaterTest, AlterIndex_AddColumn) {
  const googlesql::ArrayType* int_array_type;
  GOOGLESQL_ASSERT_OK(type_factory_.MakeArrayType(types::Int64Type(), &int_array_type));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64,
        c2 ARRAY<INT64>,
        c3 STRING(123),
      ) PRIMARY KEY (k1)
    )sql",
                                                  R"sql(
      CREATE INDEX Idx ON T(c1) STORING(c2)
    )sql"}));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto new_schema,
      UpdateSchema(schema.get(),
                   {R"sql(ALTER INDEX Idx ADD STORED COLUMN c3)sql"}));
  auto idx = new_schema->FindIndex("Idx");
  ASSERT_NOT_NULL(idx);

  EXPECT_THAT(idx->stored_columns(),
              UnorderedElementsAre(ColumnIs("c2", int_array_type),
                                   ColumnIs("c3", types::StringType())));
}

TEST_P(SchemaUpdaterTest, AlterIndex_StoreNotNullColumn) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE T (
        col1 INT64 NOT NULL,
        col2 STRING(MAX) NOT NULL,
        col3 INT64 NOT NULL,
      ) PRIMARY KEY (col1)
    )sql",
                                        R"sql(
      CREATE INDEX Idx ON T(col2)
    )sql"}));

  GOOGLESQL_EXPECT_OK(UpdateSchema(schema.get(), {R"sql(
      ALTER INDEX Idx ADD STORED COLUMN col3
    )sql"}));
}

TEST_P(SchemaUpdaterTest, AlterIndex_StoreNotNullColumnWithNullFilteredIndex) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE T (
        col1 INT64 NOT NULL,
        col2 STRING(MAX) NOT NULL,
        col3 INT64 NOT NULL,
      ) PRIMARY KEY (col1)
    )sql",
                                        R"sql(
      CREATE NULL_FILTERED INDEX Idx ON T(col2)
    )sql"}));

  GOOGLESQL_EXPECT_OK(UpdateSchema(schema.get(), {R"sql(
      ALTER INDEX Idx ADD STORED COLUMN col3
    )sql"}));
}

TEST_P(SchemaUpdaterTest, AlterIndex_AddColumnNotFound) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64
      ) PRIMARY KEY (k1)
    )sql",
                                                  R"sql(
      CREATE INDEX Idx ON T(c1)
    )sql"}));

  EXPECT_THAT(
      UpdateSchema(schema.get(),
                   {R"sql(ALTER INDEX Idx ADD STORED COLUMN not_existed)sql"}),
      StatusIs(error::ColumnNotFound("T", "not_existed")));
}

TEST_P(SchemaUpdaterTest, AlterIndex_DropColumn) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64,
        c2 ARRAY<INT64>
      ) PRIMARY KEY (k1)
    )sql",
                                                  R"sql(
      CREATE INDEX Idx ON T(c1) STORING(c2)
    )sql"}));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto new_schema,
      UpdateSchema(schema.get(),
                   {R"sql(ALTER INDEX Idx DROP STORED COLUMN c2)sql"}));

  auto idx = new_schema->FindIndex("Idx");
  ASSERT_NOT_NULL(idx);
  EXPECT_THAT(idx->stored_columns(), IsEmpty());
}

TEST_P(SchemaUpdaterTest, AlterIndex_DropColumnNotFound) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64
      ) PRIMARY KEY (k1)
    )sql",
                                                  R"sql(
      CREATE INDEX Idx ON T(c1)
    )sql"}));

  EXPECT_THAT(
      UpdateSchema(schema.get(),
                   {R"sql(ALTER INDEX Idx DROP STORED COLUMN not_existed)sql"}),
      StatusIs(error::ColumnNotFoundInIndex("Idx", "not_existed")));
}

TEST_P(SchemaUpdaterTest, AlterIndex_WithLocalityGroup) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE T (
        col1 INT64 NOT NULL,
        col2 STRING(MAX) NOT NULL,
        col3 INT64 NOT NULL,
      ) PRIMARY KEY (col1)
    )sql",
                                        R"sql(
      CREATE LOCALITY GROUP lg
      OPTIONS (storage = 'ssd', ssd_to_hdd_spill_timespan = '10m')
    )sql",
                                        R"sql(
      CREATE INDEX Idx ON T(col2)
    )sql"}));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto new_schema, UpdateSchema(schema.get(), {R"sql(
      ALTER INDEX Idx SET OPTIONS (locality_group = 'lg')
    )sql"}));

  const Index* idx = new_schema->FindIndex("Idx");
  ASSERT_NOT_NULL(idx);

  ASSERT_NOT_NULL(idx->locality_group());
  EXPECT_EQ(idx->locality_group()->Name(), "lg");
}

TEST_P(SchemaUpdaterTest, DropTable_WithIndex) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64
      ) PRIMARY KEY (k1 ASC)
    )sql",
                                                  R"sql(
      CREATE INDEX Idx1 ON T(c1 DESC, k1 DESC)
    )sql"}));

  // Global index.
  EXPECT_THAT(UpdateSchema(schema.get(), {R"sql(
      DROP TABLE T
    )sql"}),
              StatusIs(error::DropTableWithDependentIndices("T", "Idx1")));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64
      ) PRIMARY KEY (k1 ASC)
    )sql",
                                             R"sql(
      CREATE INDEX Idx2 ON T(k1), INTERLEAVE IN T
    )sql"}));

  // Interleaved index.
  EXPECT_THAT(UpdateSchema(schema.get(), {R"sql(
      DROP TABLE T
    )sql"}),
              StatusIs(error::DropTableWithDependentIndices("T", "Idx2")));
}

TEST_P(SchemaUpdaterTest, DropIndex) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64
      ) PRIMARY KEY (k1 ASC)
    )sql",
                                                  R"sql(
      CREATE INDEX Idx ON T(c1 DESC, k1 DESC)
    )sql"}));

  EXPECT_NE(schema->FindIndex("Idx"), nullptr);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto new_schema, UpdateSchema(schema.get(), {R"sql(
      DROP INDEX Idx
    )sql"}));

  EXPECT_EQ(new_schema->FindIndex("Idx"), nullptr);

  // Check that the index data table (and other dependent nodes) are
  // also deleted.
  EXPECT_EQ(new_schema->GetSchemaGraph()->GetSchemaNodes().size(), 4);
}

TEST_P(SchemaUpdaterTest, DropIndexIfExists) {
  // IF NOT EXISTS isn't yet supported on the PG side of the emulator
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64
      ) PRIMARY KEY (k1 ASC)
    )sql",
                                                  R"sql(
      CREATE INDEX Idx ON T(c1 DESC, k1 DESC)
    )sql"}));

  EXPECT_EQ(schema->GetSchemaGraph()->GetSchemaNodes().size(), 10);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto new_schema, UpdateSchema(schema.get(), {R"sql(
      DROP INDEX Idx
    )sql"}));

  EXPECT_EQ(new_schema->FindIndex("Idx"), nullptr);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto new_schema2, UpdateSchema(new_schema.get(), {R"sql(
      DROP INDEX IF EXISTS Idx
    )sql"}));

  EXPECT_EQ(new_schema2->FindIndex("Idx"), nullptr);
}

TEST_P(SchemaUpdaterTest, DropIndexIfExistsTwice) {
  // IF NOT EXISTS isn't yet supported on the PG side of the emulator
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64
      ) PRIMARY KEY (k1 ASC)
    )sql",
                                                  R"sql(
      CREATE INDEX Idx ON T(c1 DESC, k1 DESC)
    )sql"}));

  EXPECT_EQ(schema->GetSchemaGraph()->GetSchemaNodes().size(), 10);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto new_schema, UpdateSchema(schema.get(), {R"sql(
      DROP INDEX IF EXISTS Idx
    )sql"}));

  EXPECT_EQ(new_schema->FindIndex("Idx"), nullptr);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto new_schema2, UpdateSchema(new_schema.get(), {R"sql(
      DROP INDEX IF EXISTS Idx
    )sql"}));

  EXPECT_EQ(new_schema2->FindIndex("Idx"), nullptr);
}

TEST_P(SchemaUpdaterTest, DropIndexIfExistsButIndexDoesNotExist) {
  // IF NOT EXISTS isn't yet supported on the PG side of the emulator
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({R"sql(
      CREATE TABLE T (
        k1 INT64,
        c1 INT64
      ) PRIMARY KEY (k1 ASC)
    )sql"}));

  EXPECT_EQ(schema->FindIndex("Idx"), nullptr);

  // Make sure dropping an index that doesn't exist is fine.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto new_schema, UpdateSchema(schema.get(), {R"sql(
      DROP INDEX IF EXISTS Idx
    )sql"}));

  EXPECT_EQ(new_schema->FindIndex("Idx"), nullptr);
}

TEST_P(SchemaUpdaterTest, CreateIndexOnTableWithNoPK) {
  // Table with no key columns is not supported in PG.
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE T ( col1 INT64 ) PRIMARY KEY ()
    )sql",
                                        R"sql(
      CREATE INDEX Idx ON T(col1)
    )sql"}));
  auto t = schema->FindTable("T");
  ASSERT_NE(t, nullptr);
  auto col1 = t->FindColumn("col1");
  ASSERT_NE(col1, nullptr);
  auto idx = schema->FindIndex("Idx");
  ASSERT_NE(idx, nullptr);

  EXPECT_EQ(idx->key_columns().size(), 1);

  auto idx_data = idx->index_data_table();
  auto data_columns = idx_data->columns();
  EXPECT_EQ(data_columns.size(), 1);
  EXPECT_THAT(data_columns[0], ColumnIs("col1", types::Int64Type()));

  EXPECT_THAT(idx_data->primary_key()[0]->column(), SourceColumnIs(col1));
}

TEST_P(SchemaUpdaterTest, CreateIndex_NumericColumn) {
  if (GetParam() == POSTGRESQL) {
    // PG.NUMERIC does not support for indexing yet.
    EXPECT_THAT(CreateSchema(
                    {
                        R"sql(
        CREATE TABLE T (
          col1 bigint primary key,
          col2 numeric
        )
      )sql",
                        R"sql(
        CREATE INDEX Idx ON T(col2)
      )sql"},
                    /*proto_descriptor_bytes=*/"",
                    /*dialect=*/POSTGRESQL,
                    /*use_gsql_to_pg_translation=*/false),
                StatusIs(error::CannotCreateIndexOnColumn("idx", "col2",
                                                          "PG.NUMERIC")));
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                          R"sql(
        CREATE TABLE T (
          col1 INT64 NOT NULL,
          col2 NUMERIC
        ) PRIMARY KEY (col1)
      )sql",
                                          R"sql(
        CREATE INDEX Idx ON T(col2)
      )sql"}));

    auto t = schema->FindTable("T");
    auto col2 = t->FindColumn("col2");
    EXPECT_TRUE(col2->GetType()->IsNumericType());

    auto idx = schema->FindIndex("Idx");
    EXPECT_NE(idx, nullptr);
    EXPECT_EQ(idx->key_columns().size(), 1);

    auto idx_data = idx->index_data_table();
    EXPECT_THAT(idx_data->primary_key()[0]->column(), SourceColumnIs(col2));
  }
}

TEST_P(SchemaUpdaterTest, CreateIndex_JsonColumn) {
  if (GetParam() == POSTGRESQL) {
    EXPECT_THAT(
        CreateSchema(
            {
                R"sql(
        CREATE TABLE T (
          col1 bigint primary key,
          col2 jsonb
        )
      )sql",
                R"sql(
        CREATE INDEX idx ON T(col2)
      )sql"},
            /*proto_descriptor_bytes=*/"",
            /*dialect=*/POSTGRESQL,
            /*use_gsql_to_pg_translation=*/false),
        StatusIs(error::CannotCreateIndexOnColumn("idx", "col2", "PG.JSONB")));
  } else {
    EXPECT_THAT(
        CreateSchema({
            R"sql(
        CREATE TABLE T (
          col1 INT64 NOT NULL,
          col2 JSON
        ) PRIMARY KEY (col1)
      )sql",
            R"sql(
        CREATE INDEX Idx ON T(col2)
      )sql"}),
        StatusIs(error::CannotCreateIndexOnColumn("Idx", "col2", "JSON")));
  }
}

std::vector<std::string> SchemaForCaseSensitivityTests() {
  return {
      R"sql(
                CREATE TABLE T (
                  k1 INT64 NOT NULL,
                  k2 INT64 NOT NULL,
                  c1 STRING(10),
                ) PRIMARY KEY (k1)
            )sql",
      R"sql(
                CREATE INDEX Idx1 ON T(c1))sql",
  };
}

TEST_P(SchemaUpdaterTest, TableNameIsCaseSensitive) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                       CreateSchema(SchemaForCaseSensitivityTests()));

  EXPECT_THAT(UpdateSchema(schema.get(), {R"sql(
      CREATE INDEX Idx1 ON t(c1)
    )sql"}),
              StatusIs(error::TableNotFound("t")));
}

TEST_P(SchemaUpdaterTest, ColumnNameIsCaseSensitive) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                       CreateSchema(SchemaForCaseSensitivityTests()));

  EXPECT_THAT(UpdateSchema(schema.get(), {R"sql(
      CREATE INDEX Idx2 ON T(K2))sql"}),
              StatusIs(error::IndexRefsNonExistentColumn("Idx2", "K2")));
}

TEST_P(SchemaUpdaterTest, StoringColumnNameIsCaseSensitive) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                       CreateSchema(SchemaForCaseSensitivityTests()));

  EXPECT_THAT(UpdateSchema(schema.get(), {R"sql(
      CREATE INDEX Idx2 ON T(k2) STORING(C1))sql"}),
              StatusIs(error::IndexRefsNonExistentColumn("Idx2", "C1")));
}

TEST_P(SchemaUpdaterTest, DropIndexIsCaseSensitive) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema,
                       CreateSchema(SchemaForCaseSensitivityTests()));

  EXPECT_THAT(UpdateSchema(schema.get(), {R"sql(
      DROP INDEX idx1)sql"}),
              StatusIs(error::IndexNotFound("idx1")));
}
// For the following tests, a custom PG DDL statement is required as the schema
// has a generated column. Translating expressions from GSQL to PG is not
// supported in tests.

TEST_P(SchemaUpdaterTest, CannotCreateIndexOnTokenListColumn) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(
      CreateSchema({
          R"sql(
      CREATE TABLE T (
        col1 INT64 NOT NULL,
        col2 STRING(MAX),
        col3 TOKENLIST AS(TOKENIZE_FULLTEXT(col2)) STORED HIDDEN
      ) PRIMARY KEY (col1)
    )sql",
          R"sql(
      CREATE INDEX Idx ON T(col3)
    )sql"}),
      StatusIs(error::CannotCreateIndexOnColumn("Idx", "col3", "TOKENLIST")));
}

TEST_P(SchemaUpdaterTest, BasicCreateDropSearchIndex) {
  std::unique_ptr<const Schema> schema;
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema,
                         CreateSchema({R"sql(
        CREATE TABLE "T" (
          col1 bigint NOT NULL,
          col2 varchar,
          col3 spanner.tokenlist GENERATED ALWAYS AS (
            spanner.tokenize_fulltext(col2)) STORED HIDDEN,
          PRIMARY KEY (col1)
        )
        )sql",
                                       R"sql(
          CREATE SEARCH INDEX "Idx" ON "T"(col3)
        )sql"},
                                      /*proto_descriptor_bytes=*/"",
                                      /*dialect=*/POSTGRESQL,
                                      /*use_gsql_to_pg_translation=*/false));
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, CreateSchema({
                                     R"sql(
        CREATE TABLE T (
          col1 INT64 NOT NULL,
          col2 STRING(MAX),
          col3 TOKENLIST AS(TOKENIZE_FULLTEXT(col2)) STORED HIDDEN
        ) PRIMARY KEY (col1)
      )sql",
                                     R"sql(
        CREATE SEARCH INDEX Idx ON T(col3)
      )sql"}));
  }

  auto t = schema->FindTable("T");
  auto col3 = t->FindColumn("col3");
  EXPECT_TRUE(col3->GetType()->IsTokenListType());

  auto idx = schema->FindIndex("Idx");
  EXPECT_NE(idx, nullptr);
  EXPECT_EQ(idx->key_columns().size(), 1);

  auto idx_data = idx->index_data_table();
  EXPECT_THAT(idx_data->primary_key()[0]->column(), SourceColumnIs(col3));

  // Drop index
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto new_schema, UpdateSchema(schema.get(), {
                                                                       R"sql(
    DROP SEARCH INDEX Idx
  )sql"}));
  EXPECT_EQ(new_schema->FindIndex("Idx"), nullptr);

  // Drop index if exists
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto after_drop_schema,
                       UpdateSchema(schema.get(), {
                                                      R"sql(
    DROP SEARCH INDEX IF EXISTS Idx
  )sql"}));
  EXPECT_EQ(new_schema->FindIndex("Idx"), nullptr);
}

TEST_P(SchemaUpdaterTest, ComplexCreateSearchIndex) {
  std::unique_ptr<const Schema> schema;
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema,
                         CreateSchema({R"sql(
        CREATE TABLE "T" (
          col1 bigint NOT NULL,
          col2 varchar,
          col3 spanner.tokenlist GENERATED ALWAYS AS (
            spanner.tokenize_fulltext(col2)) STORED HIDDEN,
          col4 spanner.tokenlist GENERATED ALWAYS AS (
            spanner.tokenize_substring(col2)) STORED HIDDEN,
          col5 bigint,
          col6 float8,
          col7 bigint NOT NULL,
          PRIMARY KEY (col1)
        )
        )sql",
                                       R"sql(
        CREATE SEARCH INDEX "Idx"
        ON "T"(col3, col4)
        INCLUDE (col2, col5)
        PARTITION BY col1, col6
        ORDER BY col7
        )sql"},
                                      /*proto_descriptor_bytes=*/"",
                                      /*dialect=*/POSTGRESQL,
                                      /*use_gsql_to_pg_translation=*/false));
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, CreateSchema({
                                     R"sql(
        CREATE TABLE T (
          col1 INT64 NOT NULL,
          col2 STRING(MAX),
          col3 TOKENLIST AS(TOKENIZE_FULLTEXT(col2)) STORED HIDDEN,
          col4 TOKENLIST AS(TOKENIZE_SUBSTRING(col2)) STORED HIDDEN,
          col5 INT64,
          col6 FLOAT64,
          col7 INT64 NOT NULL
        ) PRIMARY KEY (col1)
      )sql",
                                     R"sql(
        CREATE SEARCH INDEX Idx
        ON T(col3, col4)
        STORING (col2, col5)
        PARTITION BY col1, col6
        ORDER BY col7
      )sql"}));
  }

  auto t = schema->FindTable("T");
  auto col3 = t->FindColumn("col3");
  EXPECT_TRUE(col3->GetType()->IsTokenListType());
  auto col4 = t->FindColumn("col4");
  EXPECT_TRUE(col4->GetType()->IsTokenListType());

  auto idx = schema->FindIndex("Idx");
  EXPECT_NE(idx, nullptr);
  EXPECT_EQ(idx->key_columns().size(), 2);

  auto idx_data = idx->index_data_table();
  EXPECT_EQ(idx_data->primary_key().size(), 3);
  EXPECT_THAT(idx_data->primary_key()[0]->column(), SourceColumnIs(col3));
  EXPECT_THAT(idx_data->primary_key()[1]->column(), SourceColumnIs(col4));
  auto col1 = t->FindColumn("col1");
  EXPECT_THAT(idx_data->primary_key()[2]->column(), SourceColumnIs(col1));

  EXPECT_EQ(idx->stored_columns().size(), 2);
  auto col2 = t->FindColumn("col2");
  EXPECT_THAT(idx->stored_columns()[0], SourceColumnIs(col2));
  auto col5 = t->FindColumn("col5");
  EXPECT_THAT(idx->stored_columns()[1], SourceColumnIs(col5));

  EXPECT_EQ(idx->partition_by().size(), 2);
  EXPECT_THAT(idx->partition_by()[0], SourceColumnIs(col1));
  auto col6 = t->FindColumn("col6");
  EXPECT_THAT(idx->partition_by()[1], SourceColumnIs(col6));
  EXPECT_NE(idx_data->FindColumn("col6"), nullptr);

  EXPECT_EQ(idx->order_by().size(), 1);
  auto col7 = t->FindColumn("col7");
  EXPECT_THAT(idx->order_by()[0]->column(), SourceColumnIs(col7));
  EXPECT_NE(idx_data->FindColumn("col7"), nullptr);
}

TEST_P(SchemaUpdaterTest, UnableToCreateSearchIndexOnJsonColumn) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE T (
        col1 INT64 NOT NULL,
        col2 STRING(MAX),
        col3 TOKENLIST AS(TOKENIZE_FULLTEXT(col2)) STORED HIDDEN,
        col4 JSON,
      ) PRIMARY KEY (col1)
    )sql",
                  R"sql(
      CREATE SEARCH INDEX SearchIndex ON T(col3, col4)
    )sql"}),
              StatusIs(error::CannotCreateIndexOnColumn("SearchIndex", "col4",
                                                        "JSON")));
}

TEST_P(SchemaUpdaterTest, CreateSearchIndexShouldNotStoreKeyColumn) {
  absl::StatusOr<std::unique_ptr<const Schema>> schema;
  if (GetParam() == POSTGRESQL) {
    schema = CreateSchema({R"sql(
        CREATE TABLE "T" (
          col1 bigint NOT NULL,
          col2 varchar,
          col3 spanner.tokenlist GENERATED ALWAYS AS (
            spanner.tokenize_fulltext(col2)) STORED HIDDEN,
          PRIMARY KEY (col1)
        )
        )sql",
                           R"sql(
          CREATE SEARCH INDEX "SearchIndex" ON "T"(col3) INCLUDE(col3)
        )sql"},
                          /*proto_descriptor_bytes=*/"",
                          /*dialect=*/POSTGRESQL,
                          /*use_gsql_to_pg_translation=*/false);
  } else {
    schema = CreateSchema({
        R"sql(
      CREATE TABLE T (
        col1 INT64 NOT NULL,
        col2 STRING(MAX),
        col3 TOKENLIST AS(TOKENIZE_FULLTEXT(col2)) STORED HIDDEN
      ) PRIMARY KEY (col1)
    )sql",
        R"sql(
      CREATE SEARCH INDEX SearchIndex ON T(col3) STORING(col3)
    )sql"});
  }
  EXPECT_THAT(schema, StatusIs(error::IndexRefsKeyAsStoredColumn("SearchIndex",
                                                                 "col3")));
}

TEST_P(SchemaUpdaterTest, CreateSearchIndexPartitionByColumnMustExist) {
  absl::StatusOr<std::unique_ptr<const Schema>> schema;
  if (GetParam() == POSTGRESQL) {
    schema = CreateSchema({R"sql(
        CREATE TABLE "T" (
          col1 bigint NOT NULL,
          col2 varchar,
          col3 spanner.tokenlist GENERATED ALWAYS AS (
            spanner.tokenize_fulltext(col2)) STORED HIDDEN,
          PRIMARY KEY (col1)
        )
        )sql",
                           R"sql(
          CREATE SEARCH INDEX "SearchIndex" ON "T"(col3) PARTITION BY col4
        )sql"},
                          /*proto_descriptor_bytes=*/"",
                          /*dialect=*/POSTGRESQL,
                          /*use_gsql_to_pg_translation=*/false);
  } else {
    schema = CreateSchema({
        R"sql(
      CREATE TABLE T (
        col1 INT64 NOT NULL,
        col2 STRING(MAX),
        col3 TOKENLIST AS(TOKENIZE_FULLTEXT(col2)) STORED HIDDEN
      ) PRIMARY KEY (col1)
      )sql",
        R"sql(
      CREATE SEARCH INDEX SearchIndex ON T(col3) PARTITION BY col4
      )sql"});
  }
  EXPECT_THAT(schema, StatusIs(error::IndexRefsNonExistentColumn("SearchIndex",
                                                                 "col4")));
}

TEST_P(SchemaUpdaterTest, CreateSearchIndexOrderByColumnMustExist) {
  absl::StatusOr<std::unique_ptr<const Schema>> schema;
  if (GetParam() == POSTGRESQL) {
    schema = CreateSchema({R"sql(
        CREATE TABLE "T" (
          col1 bigint NOT NULL,
          col2 varchar,
          col3 spanner.tokenlist GENERATED ALWAYS AS (
            spanner.tokenize_fulltext(col2)) STORED HIDDEN,
          PRIMARY KEY (col1)
        )
        )sql",
                           R"sql(
          CREATE SEARCH INDEX "SearchIndex" ON "T"(col3) ORDER BY col4
        )sql"},
                          /*proto_descriptor_bytes=*/"",
                          /*dialect=*/POSTGRESQL,
                          /*use_gsql_to_pg_translation=*/false);
  } else {
    schema = CreateSchema({
        R"sql(
      CREATE TABLE T (
        col1 INT64 NOT NULL,
        col2 STRING(MAX),
        col3 TOKENLIST AS(TOKENIZE_FULLTEXT(col2)) STORED HIDDEN
      ) PRIMARY KEY (col1)
      )sql",
        R"sql(
      CREATE SEARCH INDEX SearchIndex ON T(col3) ORDER BY col4
      )sql"});
  }
  EXPECT_THAT(schema, StatusIs(error::IndexRefsNonExistentColumn("SearchIndex",
                                                                 "col4")));
}

TEST_P(SchemaUpdaterTest, CreateSearchIndexPartitionByNotTokenListType) {
  absl::StatusOr<std::unique_ptr<const Schema>> schema;
  if (GetParam() == POSTGRESQL) {
    schema = CreateSchema({R"sql(
        CREATE TABLE "T" (
          col1 bigint NOT NULL,
          col2 varchar,
          col3 spanner.tokenlist GENERATED ALWAYS AS (
            spanner.tokenize_fulltext(col2)) STORED HIDDEN,
          col4 bigint,
          PRIMARY KEY (col1)
        )
        )sql",
                           R"sql(
          CREATE SEARCH INDEX "SearchIndex" ON "T"(col3) PARTITION BY col3
        )sql"},
                          /*proto_descriptor_bytes=*/"",
                          /*dialect=*/POSTGRESQL,
                          /*use_gsql_to_pg_translation=*/false);
  } else {
    schema = CreateSchema({
        R"sql(
      CREATE TABLE T (
        col1 INT64 NOT NULL,
        col2 STRING(MAX),
        col3 TOKENLIST AS(TOKENIZE_FULLTEXT(col2)) STORED HIDDEN,
        col4 INT64
      ) PRIMARY KEY (col1)
      )sql",
        R"sql(
      CREATE SEARCH INDEX SearchIndex ON T(col3) PARTITION BY col3
      )sql"});
  }
  EXPECT_THAT(schema, StatusIs(error::SearchIndexNotPartitionByokenListType(
                          "SearchIndex", "col3")));
}

TEST_P(SchemaUpdaterTest, CreateSearchIndexOrderByMustNotNull) {
  absl::StatusOr<std::unique_ptr<const Schema>> schema;
  if (GetParam() == POSTGRESQL) {
    schema = CreateSchema({R"sql(
        CREATE TABLE "T" (
          col1 bigint NOT NULL,
          col2 varchar,
          col3 spanner.tokenlist GENERATED ALWAYS AS (
            spanner.tokenize_fulltext(col2)) STORED HIDDEN,
          col4 bigint,
          PRIMARY KEY (col1)
        )
        )sql",
                           R"sql(
          CREATE SEARCH INDEX "SearchIndex" ON "T"(col3) ORDER BY col4
        )sql"},
                          /*proto_descriptor_bytes=*/"",
                          /*dialect=*/POSTGRESQL,
                          /*use_gsql_to_pg_translation=*/false);
  } else {
    schema = CreateSchema({
        R"sql(
      CREATE TABLE T (
        col1 INT64 NOT NULL,
        col2 STRING(MAX),
        col3 TOKENLIST AS(TOKENIZE_FULLTEXT(col2)) STORED HIDDEN,
        col4 INT64
      ) PRIMARY KEY (col1)
      )sql",
        R"sql(
      CREATE SEARCH INDEX SearchIndex ON T(col3) ORDER BY col4
      )sql"});
  }
  EXPECT_THAT(schema, StatusIs(error::SearchIndexSortMustBeNotNullError(
                          "col4", "SearchIndex")));
}

TEST_P(SchemaUpdaterTest, CreateSearchIndexNullFilteredOrderBy) {
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_EXPECT_OK(CreateSchema({R"sql(
        CREATE TABLE "T" (
          col1 bigint NOT NULL,
          col2 varchar,
          col3 spanner.tokenlist GENERATED ALWAYS AS (
            spanner.tokenize_fulltext(col2)) STORED HIDDEN,
          col4 bigint,
          PRIMARY KEY (col1)
        )
        )sql",
                            R"sql(
          CREATE SEARCH INDEX "SearchIndex" ON "T"(col3)
          ORDER BY col4
          WHERE col4 IS NOT NULL
        )sql"},
                           /*proto_descriptor_bytes=*/"",
                           /*dialect=*/POSTGRESQL,
                           /*use_gsql_to_pg_translation=*/false));
  } else {
    GOOGLESQL_EXPECT_OK(CreateSchema({
        R"sql(
      CREATE TABLE T (
        col1 INT64 NOT NULL,
        col2 STRING(MAX),
        col3 TOKENLIST AS(TOKENIZE_FULLTEXT(col2)) STORED HIDDEN,
        col4 INT64
      ) PRIMARY KEY (col1)
      )sql",
        R"sql(
      CREATE SEARCH INDEX SearchIndex ON T(col3)
      ORDER BY col4
      WHERE col4 IS NOT NULL
      )sql"}));
  }
}

TEST_P(SchemaUpdaterTest, CreateSearchIndexOrderByMustBeIntegerType) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE T (
        col1 INT64 NOT NULL,
        col2 STRING(MAX),
        col3 TOKENLIST AS(TOKENIZE_FULLTEXT(col2)) STORED HIDDEN,
        col4 JSON NOT NULL
      ) PRIMARY KEY (col1)
    )sql",
                  R"sql(
      CREATE SEARCH INDEX SearchIndex ON T(col3) ORDER BY col4
    )sql"}),
              StatusIs(error::SearchIndexOrderByMustBeIntegerType(
                  "SearchIndex", "col4", "JSON")));
}

TEST_P(SchemaUpdaterTest, CreateSearchIndexTokenColumnOrderNotAllowed) {
  auto dialect = GetParam();
  std::string create_table_ddl;
  std::string update_statement_template;
  absl::Status expected_error;
  if (GetParam() == POSTGRESQL) {
    create_table_ddl = R"sql(
      CREATE TABLE "T" (
        col1 bigint NOT NULL,
        col2 varchar,
        col3 spanner.tokenlist GENERATED ALWAYS AS (
        spanner.tokenize_fulltext(col2)) STORED HIDDEN,
        col4 bigint NOT NULL,
        PRIMARY KEY (col1)
      )
    )sql";
    update_statement_template = R"sql(
      CREATE SEARCH INDEX "SearchIndex" ON "T"(col3 $0) ORDER BY col4
    )sql";
    expected_error = absl::FailedPreconditionError(
        "Ordering is not supported for tokenlist columns in "
        "<CREATE SEARCH INDEX> statement.");
  } else {
    create_table_ddl = R"sql(
      CREATE TABLE T (
        col1 INT64 NOT NULL,
        col2 STRING(MAX),
        col3 TOKENLIST AS(TOKENIZE_FULLTEXT(col2)) STORED HIDDEN,
        col4 INT64 NOT NULL,
      ) PRIMARY KEY (col1)
    )sql";
    update_statement_template = R"sql(
      CREATE SEARCH INDEX SearchIndex ON T(col3 $0) ORDER BY col4
    )sql";
    expected_error =
        error::SearchIndexTokenlistKeyOrderUnsupported("col3", "SearchIndex");
  }

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto schema,
      CreateSchema({create_table_ddl},
                   /*proto_descriptor_bytes=*/"",
                   /*dialect=*/dialect,
                   /*use_gsql_to_pg_translation=*/dialect != POSTGRESQL));

  EXPECT_THAT(
      UpdateSchema(schema.get(),
                   {absl::Substitute(update_statement_template, "ASC")},
                   /*proto_descriptor_bytes=*/"",
                   /*dialect=*/dialect,
                   /*use_gsql_to_pg_translation=*/dialect != POSTGRESQL),
      StatusIs(expected_error));

  EXPECT_THAT(
      UpdateSchema(schema.get(),
                   {absl::Substitute(update_statement_template, "DESC")},
                   /*proto_descriptor_bytes=*/"",
                   /*dialect=*/dialect,
                   /*use_gsql_to_pg_translation=*/dialect != POSTGRESQL),
      StatusIs(expected_error));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexTwoLayers) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE Docs(
        Key STRING(MAX) NOT NULL,
        Val INT64,
        Embedding ARRAY<FLOAT32>(vector_length=>2),
        Embedding2 ARRAY<FLOAT64>(vector_length=>2),
      ) PRIMARY KEY(Key)
    )sql",
                                        R"sql(
      CREATE VECTOR INDEX VectorIndex
      ON Docs(Embedding) WHERE Embedding IS NOT NULL
      OPTIONS(distance_type='DOT_PRODUCT', num_leaves=2)
    )sql",
                                        R"sql(
      CREATE VECTOR INDEX VectorIndex2
      ON Docs(Embedding2) WHERE Embedding2 IS NOT NULL
      OPTIONS(distance_type='COSINE', num_leaves=2)
    )sql",
                                        R"sql(
      CREATE VECTOR INDEX VectorIndex3
      ON Docs(Embedding2) WHERE Embedding2 IS NOT NULL
      OPTIONS(distance_type='EUCLIDEAN', num_leaves=2)
    )sql"}));

  auto t = schema->FindTable("Docs");
  auto col = t->FindColumn("Embedding");
  auto col2 = t->FindColumn("Embedding2");
  EXPECT_TRUE(col->GetType()->IsArray());

  auto idx = schema->FindIndex("VectorIndex");
  EXPECT_NE(idx, nullptr);
  EXPECT_EQ(idx->key_columns().size(), 1);

  auto idx_data = idx->index_data_table();
  EXPECT_THAT(idx_data->primary_key()[0]->column(), SourceColumnIs(col));

  auto idx2 = schema->FindIndex("VectorIndex2");
  EXPECT_NE(idx2, nullptr);
  EXPECT_EQ(idx2->key_columns().size(), 1);

  auto idx_data2 = idx2->index_data_table();
  EXPECT_THAT(idx_data2->primary_key()[0]->column(), SourceColumnIs(col2));

  auto idx3 = schema->FindIndex("VectorIndex3");
  EXPECT_NE(idx3, nullptr);
  EXPECT_EQ(idx3->key_columns().size(), 1);

  auto idx_data3 = idx3->index_data_table();
  EXPECT_THAT(idx_data3->primary_key()[0]->column(), SourceColumnIs(col2));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto new_schema, UpdateSchema(schema.get(), {
                                                                       R"sql(
      DROP VECTOR INDEX VectorIndex
    )sql",
                                                                       R"sql(
      DROP VECTOR INDEX VectorIndex2
    )sql",
                                                                       R"sql(
      DROP VECTOR INDEX VectorIndex3
    )sql"}));
  EXPECT_EQ(new_schema->FindIndex("VectorIndex"), nullptr);
  EXPECT_EQ(new_schema->FindIndex("VectorIndex2"), nullptr);
  EXPECT_EQ(new_schema->FindIndex("VectorIndex3"), nullptr);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto new_schema2,
                       (UpdateSchema(new_schema.get(), {
                                                           R"sql(
    CREATE LOCALITY GROUP lg
    )sql",
                                                           R"sql(
    CREATE VECTOR INDEX VectorIndex
      ON Docs(Embedding) WHERE Embedding IS NOT NULL
      OPTIONS(distance_type='DOT_PRODUCT', num_leaves=2, locality_group = 'lg')
    )sql"})));
  EXPECT_EQ(new_schema2->FindIndex("VectorIndex")->locality_group()->Name(),
            "lg");
  GOOGLESQL_EXPECT_OK(UpdateSchema(new_schema2.get(), {R"sql(
    ALTER VECTOR INDEX VectorIndex REBUILD
  )sql"}));
  EXPECT_THAT(UpdateSchema(new_schema2.get(), {R"sql(
    ALTER VECTOR INDEX NonExistent REBUILD
  )sql"}),
              StatusIs(error::IndexNotFound("NonExistent")));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexWithMultipleKeyColumns) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE Products(
        id STRING(64) NOT NULL,
        embedding ARRAY<FLOAT32>(vector_length=>128),
        category STRING(64),
      ) PRIMARY KEY(id)
    )sql",
                                        R"sql(
      CREATE VECTOR INDEX ProductsVectorAndCategoryIndex
      ON Products(embedding, category)
      WHERE embedding IS NOT NULL
      OPTIONS(distance_type='COSINE', tree_depth=2, num_leaves=1000)
    )sql"}));

  auto idx = schema->FindIndex("ProductsVectorAndCategoryIndex");
  EXPECT_NE(idx, nullptr);
  EXPECT_TRUE(idx->is_vector_index());
  EXPECT_EQ(idx->key_columns().size(), 2);
  EXPECT_EQ(idx->key_columns()[0]->column()->Name(), "embedding");
  EXPECT_EQ(idx->key_columns()[1]->column()->Name(), "category");

  auto idx_data = idx->index_data_table();
  EXPECT_NE(idx_data, nullptr);
  EXPECT_EQ(idx_data->primary_key().size(), 3);  // embedding, category, id
  EXPECT_EQ(idx_data->primary_key()[0]->column()->Name(), "embedding");
  EXPECT_EQ(idx_data->primary_key()[1]->column()->Name(), "category");
  EXPECT_EQ(idx_data->primary_key()[2]->column()->Name(), "id");
}

TEST_P(SchemaUpdaterTest,
       CreateVectorIndexMultipleKeyColumnsNonLeadingArrayError) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Products(
        id STRING(64) NOT NULL,
        embedding ARRAY<FLOAT32>(vector_length=>128),
        tags ARRAY<STRING(64)>,
      ) PRIMARY KEY(id)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX ProductsVectorAndTagsIndex
      ON Products(embedding, tags)
      WHERE embedding IS NOT NULL
      OPTIONS(distance_type='COSINE', tree_depth=2, num_leaves=1000)
    )sql"}),
              StatusIs(error::VectorIndexProtoArrayKeysUnsupported(
                  "tags", "ProductsVectorAndTagsIndex")));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexWithFloat32KeyFails) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Products(
        id INT64 NOT NULL,
        embedding ARRAY<FLOAT32>(vector_length=>128) NOT NULL,
        price FLOAT32,
      ) PRIMARY KEY(id)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX ProductsVectorAndPriceIndex
      ON Products(embedding, price)
      WHERE embedding IS NOT NULL
      OPTIONS(distance_type='COSINE', tree_depth=2, num_leaves=1000)
    )sql"}),
              StatusIs(error::VectorIndexKeyRefsUnsupportedColumn(
                  "ProductsVectorAndPriceIndex", "price", "FLOAT32")));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexWithJsonKeyFails) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Products(
        id INT64 NOT NULL,
        embedding ARRAY<FLOAT32>(vector_length=>128) NOT NULL,
        metadata JSON,
      ) PRIMARY KEY(id)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX ProductsVectorAndMetadataIndex
      ON Products(embedding, metadata)
      WHERE embedding IS NOT NULL
      OPTIONS(distance_type='COSINE', tree_depth=2, num_leaves=1000)
    )sql"}),
              StatusIs(error::VectorIndexKeyRefsUnsupportedColumn(
                  "ProductsVectorAndMetadataIndex", "metadata", "JSON")));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexWithValidKeyTypesSucceeds) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE Products(
        id INT64 NOT NULL,
        embedding ARRAY<FLOAT32>(vector_length=>128) NOT NULL,
        int_col INT64,
        str_col STRING(64),
        bytes_col BYTES(64),
        bool_col BOOL,
        date_col DATE,
        ts_col TIMESTAMP,
        num_col NUMERIC,
      ) PRIMARY KEY(id)
    )sql",
                                        R"sql(
      CREATE VECTOR INDEX ProductsVectorAllValidKeysIndex
      ON Products(embedding, int_col, str_col, bytes_col, bool_col, date_col, ts_col, num_col)
      WHERE embedding IS NOT NULL
      OPTIONS(distance_type='COSINE', tree_depth=2, num_leaves=1000)
    )sql"}));

  auto idx = schema->FindIndex("ProductsVectorAllValidKeysIndex");
  ASSERT_NE(idx, nullptr);
  EXPECT_EQ(idx->key_columns().size(), 8);
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexThreelayers) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE Base(
        K INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128),
      ) PRIMARY KEY(K)
    )sql",
                                        R"sql(
      CREATE VECTOR INDEX VI ON Base(Embeddings) WHERE Embeddings IS NOT NULL
      OPTIONS(
        distance_type = 'COSINE',
        tree_depth = 3,
        num_branches = 100,
        num_leaves = 100000,
        leaf_scatter_factor = 32,
        min_branch_splits = 5,
        min_leaf_splits = 6
      )
    )sql"}));

  auto t = schema->FindTable("Base");
  auto col = t->FindColumn("Embeddings");
  EXPECT_TRUE(col->GetType()->IsArray());

  auto idx = schema->FindIndex("VI");
  EXPECT_NE(idx, nullptr);
  EXPECT_EQ(idx->key_columns().size(), 1);

  auto idx_data = idx->index_data_table();
  EXPECT_THAT(idx_data->primary_key()[0]->column(), SourceColumnIs(col));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto new_schema, UpdateSchema(schema.get(), {
                                                                       R"sql(
      DROP VECTOR INDEX VI
    )sql"}));
  EXPECT_EQ(new_schema->FindIndex("VI"), nullptr);
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexNotNullAndStoring) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE Base(
        K INT64,
        V INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128) NOT NULL,
      ) PRIMARY KEY(K)
    )sql",
                                        R"sql(
      CREATE VECTOR INDEX VI ON Base(Embeddings) STORING (V)
      OPTIONS(
        distance_type = 'COSINE',
        tree_depth = 3,
        num_branches = 100,
        leaf_scatter_factor = 0
      )
    )sql"}));

  auto t = schema->FindTable("Base");
  auto col = t->FindColumn("Embeddings");
  auto stored_col = t->FindColumn("V");
  EXPECT_TRUE(col->GetType()->IsArray());

  auto idx = schema->FindIndex("VI");
  EXPECT_NE(idx, nullptr);
  EXPECT_EQ(idx->key_columns().size(), 1);

  auto idx_data = idx->index_data_table();
  EXPECT_THAT(idx_data->primary_key()[0]->column(), SourceColumnIs(col));
  EXPECT_THAT(idx->stored_columns()[0], SourceColumnIs(stored_col));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexAlterStoringColumn) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE Base(
        K INT64,
        V INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128) NOT NULL,
      ) PRIMARY KEY(K)
    )sql",
                                        R"sql(
      CREATE VECTOR INDEX VI ON Base(Embeddings) STORING (V)
      OPTIONS(
        distance_type = 'COSINE',
        tree_depth = 3,
        num_branches = 100,
        leaf_scatter_factor = 0
      )
    )sql",
                                        R"sql(
      ALTER TABLE Base ALTER COLUMN V INT64
    )sql"}));

  auto t = schema->FindTable("Base");
  auto col = t->FindColumn("Embeddings");
  auto stored_col = t->FindColumn("V");
  EXPECT_TRUE(col->GetType()->IsArray());

  auto idx = schema->FindIndex("VI");
  EXPECT_NE(idx, nullptr);
  EXPECT_EQ(idx->key_columns().size(), 1);

  auto idx_data = idx->index_data_table();
  EXPECT_THAT(idx_data->primary_key()[0]->column(), SourceColumnIs(col));
  EXPECT_THAT(idx->stored_columns()[0], SourceColumnIs(stored_col));

  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Base(
        K INT64,
        V INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128) NOT NULL,
      ) PRIMARY KEY(K)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX VI ON Base(Embeddings) STORING (V)
      OPTIONS(
        distance_type = 'COSINE',
        tree_depth = 3,
        num_branches = 100,
        leaf_scatter_factor = 0
      )
    )sql",
                  R"sql(
      ALTER TABLE Base DROP COLUMN Embeddings
    )sql"}),
              StatusIs(error::InvalidDropColumnWithDependency("Embeddings",
                                                              "Base", "VI")));

  EXPECT_THAT(
      CreateSchema({
          R"sql(
      CREATE TABLE Base(
        K INT64,
        V INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128) NOT NULL,
      ) PRIMARY KEY(K)
    )sql",
          R"sql(
      CREATE VECTOR INDEX VI ON Base(Embeddings) STORING (V)
      OPTIONS(
        distance_type = 'COSINE',
        tree_depth = 3,
        num_branches = 100,
        leaf_scatter_factor = 0
      )
    )sql",
          R"sql(
      ALTER TABLE Base DROP COLUMN V
    )sql"}),
      StatusIs(error::InvalidDropColumnWithDependency("V", "Base", "VI")));

  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Base(
        K INT64,
        V INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128) NOT NULL,
      ) PRIMARY KEY(K)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX VI ON Base(Embeddings) STORING (Embeddings)
      OPTIONS(
        distance_type = 'COSINE',
        tree_depth = 3,
        num_branches = 100,
        leaf_scatter_factor = 0
      )
    )sql"}),
              StatusIs(error::IndexRefsKeyAsStoredColumn("VI", "Embeddings")));

  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Base(
        K INT64,
        V INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128) NOT NULL,
      ) PRIMARY KEY(K)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX VI ON Base(Embeddings) STORING (NonExistent)
      OPTIONS(
        distance_type = 'COSINE',
        tree_depth = 3,
        num_branches = 100,
        leaf_scatter_factor = 0
      )
    )sql"}),
              StatusIs(error::IndexRefsNonExistentColumn("VI", "NonExistent")));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexBasicIndexErrors) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE VECTOR INDEX V1 ON Base(Embeddings) WHERE Embeddings IS NOT NULL
        OPTIONS(distance_type = 'COSINE')
    )sql"}),
              StatusIs(error::TableNotFound("Base")));

  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Base(
        K INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128),
      ) PRIMARY KEY(K)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX PRIMARY_KEY ON Base(Embeddings) WHERE Embeddings IS NOT NULL
        OPTIONS(distance_type = 'COSINE')
    )sql"}),
              StatusIs(error::CannotNameIndexPrimaryKey()));

  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Base(
        K INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128),
      ) PRIMARY KEY(K)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX _Foo ON Base(Embeddings) WHERE Embeddings IS NOT NULL
        OPTIONS(distance_type = 'COSINE')
    )sql"}),
              StatusIs(error::InvalidSchemaName("Index", "_Foo")));

  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Base(
        K INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128),
      ) PRIMARY KEY(K)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX Base ON Base(Embeddings) WHERE Embeddings IS NOT NULL
        OPTIONS(distance_type = 'COSINE')
    )sql"}),
              StatusIs(error::SchemaObjectAlreadyExists("Index", "Base")));

  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Base(
        K INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128),
      ) PRIMARY KEY(K)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX VI ON Base(Embeddings) WHERE Embeddings IS NOT NULL
        OPTIONS(distance_type = 'COSINE')
    )sql",
                  R"sql(
      DROP TABLE Base
    )sql"}),
              StatusIs(error::DropTableWithDependentIndices("Base", "VI")));

  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Base(
        K INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128),
      ) PRIMARY KEY(K)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX VI ON Base(Embeddings) WHERE NonExistent IS NOT NULL
        OPTIONS(distance_type = 'COSINE')
    )sql"}),
              StatusIs(error::IndexRefsNonexistentColumnNullFiltered(
                  "VI", "NonExistent")));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexNonArrayTypeError) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Base(
        K INT64,
        V INT64,
      ) PRIMARY KEY(K)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX VI ON Base(V) OPTIONS(distance_type = 'COSINE')
    )sql"}),
              StatusIs(error::VectorIndexNonArrayKey("V", "VI")));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexKeyMustHaveVectorLengthError) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(
      CreateSchema({
          R"sql(
      CREATE TABLE Base(
        K INT64,
        V ARRAY<FLOAT32>,
      ) PRIMARY KEY(K)
    )sql",
          R"sql(
      CREATE VECTOR INDEX VI ON Base(V) OPTIONS(distance_type = 'COSINE')
    )sql"}),
      StatusIs(error::VectorIndexArrayKeyMustHaveVectorLength("V", "VI")));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexMustBeNotNullError) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Base(
        K INT64,
        V ARRAY<FLOAT32>(vector_length=>128),
      ) PRIMARY KEY(K)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX VI ON Base(V) OPTIONS(distance_type = 'COSINE')
    )sql"}),
              StatusIs(error::VectorIndexKeyNotNullFiltered("V", "VI")));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexVectorLengthTooLargeError) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Base(
        K INT64,
        V ARRAY<FLOAT32>(vector_length=>1000000),
      ) PRIMARY KEY(K)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX VI ON Base(V) WHERE V IS NOT NULL
      OPTIONS(distance_type = 'COSINE')
    )sql"}),
              StatusIs(error::VectorIndexArrayKeyVectorLengthTooLarge(
                  "V", "VI", 1000000, 8000)));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexNonFloatSubtypeError) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Docs(
        Key STRING(MAX) NOT NULL,
        Val INT64,
        Embedding ARRAY<INT64>,
      ) PRIMARY KEY(Key)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX VectorIndex
      ON Docs(Embedding) WHERE Embedding IS NOT NULL
      OPTIONS(distance_type='COSINE', num_leaves=2)
    )sql"}),
              StatusIs(error::CannotCreateIndexOnColumn(
                  "VectorIndex", "Embedding", "ARRAY<INT64>")));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexPartitionedByNotSupportedError) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Base(
        K INT64,
        V ARRAY<FLOAT32>(vector_length=>10),
        Data STRING(MAX),
      ) PRIMARY KEY(K)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX VI ON Base(V) PARTITION BY Data
        OPTIONS(distance_type = 'COSINE')
    )sql"}),
              StatusIs(error::VectorIndexPartitionByUnsupported("VI")));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexInvalidTreeDepthError) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(
      CreateSchema({
          R"sql(
      CREATE TABLE Base(
        K INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128),
        Data STRING(MAX),
      ) PRIMARY KEY(K)
    )sql",
          R"sql(
      CREATE VECTOR INDEX VI ON Base(Embeddings) WHERE Embeddings IS NOT NULL
        OPTIONS(tree_depth = 1, distance_type = 'COSINE')
    )sql"}),
      StatusIs(error::OptionsError("vector index tree depth must be 2 or 3.")));

  EXPECT_THAT(
      CreateSchema({
          R"sql(
      CREATE TABLE Base(
        K INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128),
        Data STRING(MAX),
      ) PRIMARY KEY(K)
    )sql",
          R"sql(
      CREATE VECTOR INDEX VI ON Base(Embeddings) WHERE Embeddings IS NOT NULL
        OPTIONS(tree_depth = 4, distance_type = 'COSINE')
    )sql"}),
      StatusIs(error::OptionsError("vector index tree depth must be 2 or 3.")));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexInvalidNonPositiveNumLeavesError) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(
      CreateSchema({
          R"sql(
      CREATE TABLE Base(
        K INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128),
        Data STRING(MAX),
      ) PRIMARY KEY(K)
    )sql",
          R"sql(
      CREATE VECTOR INDEX VI ON Base(Embeddings) WHERE Embeddings IS NOT NULL
        OPTIONS(num_leaves = 0, distance_type = 'COSINE')
    )sql"}),
      StatusIs(error::OptionsError("vector index num_leaves must be > 0.")));

  EXPECT_THAT(
      CreateSchema({
          R"sql(
      CREATE TABLE Base(
        K INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128),
        Data STRING(MAX),
      ) PRIMARY KEY(K)
    )sql",
          R"sql(
      CREATE VECTOR INDEX VI ON Base(Embeddings) WHERE Embeddings IS NOT NULL
        OPTIONS(num_leaves = -10, distance_type = 'COSINE')
    )sql"}),
      StatusIs(error::OptionsError("vector index num_leaves must be > 0.")));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexNonPositiveNumBranchesError) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(
      CreateSchema({
          R"sql(
      CREATE TABLE Base(
        K INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128),
      ) PRIMARY KEY(K)
    )sql",
          R"sql(
      CREATE VECTOR INDEX V1 ON Base(Embeddings) WHERE Embeddings IS NOT NULL
        OPTIONS(num_leaves = 1, num_branches = 0, distance_type = 'EUCLIDEAN')
    )sql"}),
      StatusIs(error::OptionsError("vector index num_branches must be > 0.")));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexInvalidTreeShapeError) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Base(
        K INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128),
      ) PRIMARY KEY(K)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX V1 ON Base(Embeddings) WHERE Embeddings IS NOT NULL
        OPTIONS(num_leaves = 1, num_branches = 2, distance_type = 'EUCLIDEAN')
    )sql"}),
              StatusIs(error::OptionsError(
                  "num_leaves cannot be fewer than num_branches.")));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexInvalidDistanceTypeError) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(
      CreateSchema({
          R"sql(
      CREATE TABLE Base(
        K INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128),
      ) PRIMARY KEY(K)
    )sql",
          R"sql(
      CREATE VECTOR INDEX V1 ON Base(Embeddings) WHERE Embeddings IS NOT NULL
        OPTIONS(distance_type = 'invalid')
    )sql"}),
      StatusIs(error::OptionsError("The distance_type of V1 is invalid.")));
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexInvalidLeafScatterFactorError) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Base(
        K INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128),
      ) PRIMARY KEY(K)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX V1 ON Base(Embeddings) WHERE Embeddings IS NOT NULL
        OPTIONS(leaf_scatter_factor = -1, distance_type = 'EUCLIDEAN')
    )sql"}),
              StatusIs(error::OptionsError(
                  "vector index leaf_scatter_factor must be >= 0.")));
  EXPECT_THAT(CreateSchema({
                  R"sql(
      CREATE TABLE Base(
        K INT64,
        Embeddings ARRAY<FLOAT32>(vector_length=>128),
      ) PRIMARY KEY(K)
    )sql",
                  R"sql(
      CREATE VECTOR INDEX V1 ON Base(Embeddings) WHERE Embeddings IS NOT NULL
        OPTIONS(leaf_scatter_factor = 33, distance_type = 'EUCLIDEAN')
    )sql"}),
              StatusIs(error::OptionsError(
                  "vector index leaf_scatter_factor must be <= 32.")));
}

TEST_P(SchemaUpdaterTest, DropVectorIndex) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE Docs(
        Key STRING(MAX) NOT NULL,
        Val INT64,
        Embedding ARRAY<FLOAT32>(vector_length=>2),
      ) PRIMARY KEY(Key)
    )sql",
                                        R"sql(
      CREATE VECTOR INDEX VectorIndex
      ON Docs(Embedding) WHERE Embedding IS NOT NULL
      OPTIONS(distance_type='DOT_PRODUCT', num_leaves=2)
    )sql",
                                        R"sql(
      CREATE INDEX Index1 ON Docs(Val)
    )sql"}));

  EXPECT_THAT(UpdateSchema(schema.get(),
                           {
                               R"sql(
      DROP VECTOR INDEX VectorIndex2
    )sql"}),
              StatusIs(error::IndexNotFound("VectorIndex2")));
  EXPECT_THAT(UpdateSchema(schema.get(),
                           {
                               R"sql(
      DROP VECTOR INDEX Index1
    )sql"}),
              StatusIs(error::IndexNotFound("Index1")));
  GOOGLESQL_EXPECT_OK(UpdateSchema(schema.get(), {
                                           R"sql(
      DROP VECTOR INDEX IF EXISTS VectorIndex2
    )sql"}));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto new_schema, UpdateSchema(schema.get(), {
                                                                       R"sql(
      DROP INDEX VectorIndex
    )sql"}));
  EXPECT_EQ(new_schema->FindIndex("VectorIndex"), nullptr);
}

TEST_P(SchemaUpdaterTest, AlterVectorIndex) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto schema, CreateSchema({
                                        R"sql(
      CREATE TABLE Base (
        K INT64,
        V INT64 NOT NULL,
        Embeddings ARRAY<FLOAT32>(vector_length=>128),
      ) PRIMARY KEY(K)
    )sql",
                                        R"sql(
      CREATE VECTOR INDEX VI ON Base(Embeddings) WHERE Embeddings IS NOT NULL
        OPTIONS(distance_type = 'EUCLIDEAN')
    )sql",
                                        R"sql(
      ALTER VECTOR INDEX VI ADD STORED COLUMN V
    )sql"}));

  auto t = schema->FindTable("Base");
  auto col = t->FindColumn("Embeddings");
  auto col2 = t->FindColumn("V");
  EXPECT_TRUE(col->GetType()->IsArray());

  auto idx = schema->FindIndex("VI");
  EXPECT_NE(idx, nullptr);
  EXPECT_EQ(idx->key_columns().size(), 1);

  auto idx_data = idx->index_data_table();
  EXPECT_THAT(idx_data->primary_key()[0]->column(), SourceColumnIs(col));
  EXPECT_EQ(idx->stored_columns().size(), 1);
  auto stored_col = idx->stored_columns()[0];
  EXPECT_THAT(stored_col, ColumnIs("V", type_factory_.get_int64()));
  EXPECT_THAT(stored_col, SourceColumnIs(col2));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto new_schema, UpdateSchema(schema.get(), {
                                                                       R"sql(
      ALTER VECTOR INDEX VI DROP STORED COLUMN V
    )sql",
                                                                       R"sql(
      ALTER VECTOR INDEX VI REBUILD
    )sql"}));
  EXPECT_EQ(new_schema->FindIndex("VI")->stored_columns().size(), 0);
}

TEST_P(SchemaUpdaterTest, CreateVectorIndexBasicPg) {
  if (GetParam() != POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::unique_ptr<const Schema> schema,
                       CreateSchema({R"sql(CREATE LOCALITY GROUP lg)sql",
                                     R"sql(
        CREATE TABLE t (
          id bigint PRIMARY KEY,
          v varchar,
          emb1 real[] vector length 128,
          emb2 double precision[] vector length 128 NOT NULL
        )
      )sql",
                                     R"sql(
        CREATE INDEX vi1 ON t USING ScaNN (emb1)
          INCLUDE (v)
          WITH (tree_depth = 2, num_leaves = 100, distance_type = 'cosine')
          LOCALITY GROUP lg
          WHERE emb1 IS NOT NULL
      )sql",
                                     R"sql(
        CREATE INDEX vi2 ON t USING ScaNN (emb2)
          WITH (
            tree_depth = 3,
            num_branches = 10,
            num_leaves = 100,
            distance_type = 'dot_product'
          )
      )sql"},
                                    /*proto_descriptor_bytes=*/"",
                                    /*dialect=*/POSTGRESQL,
                                    /*use_gsql_to_pg_translation=*/false));

  const Table* table = schema->FindTable("t");
  ASSERT_NE(table, nullptr);
  const Column* emb1 = table->FindColumn("emb1");
  ASSERT_NE(emb1, nullptr);
  EXPECT_TRUE(emb1->has_vector_length());
  EXPECT_EQ(emb1->vector_length(), 128);
  const Column* emb2 = table->FindColumn("emb2");
  ASSERT_NE(emb2, nullptr);
  EXPECT_TRUE(emb2->has_vector_length());
  EXPECT_EQ(emb2->vector_length(), 128);

  const Index* vi1 = schema->FindIndex("vi1");
  ASSERT_NE(vi1, nullptr);
  EXPECT_TRUE(vi1->is_vector_index());
  EXPECT_EQ(vi1->indexed_table(), table);
  EXPECT_EQ(vi1->key_columns().size(), 1);
  EXPECT_EQ(vi1->key_columns()[0]->column()->Name(), "emb1");
  EXPECT_EQ(vi1->stored_columns().size(), 1);
  EXPECT_EQ(vi1->stored_columns()[0]->Name(), "v");
  EXPECT_EQ(vi1->null_filtered_columns().size(), 1);
  EXPECT_EQ(vi1->null_filtered_columns()[0]->Name(), "emb1");
  EXPECT_EQ(vi1->vector_index_options().tree_depth(), 2);
  EXPECT_EQ(vi1->vector_index_options().num_leaves(), 100);
  EXPECT_EQ(vi1->vector_index_options().distance_type(), "COSINE");
  EXPECT_EQ(vi1->vector_index_options().locality_group(), "lg");
  ASSERT_NE(vi1->locality_group(), nullptr);
  EXPECT_EQ(vi1->locality_group()->Name(), "lg");
  EXPECT_EQ(vi1->locality_group()->use_count(), 1);

  const Index* vi2 = schema->FindIndex("vi2");
  ASSERT_NE(vi2, nullptr);
  EXPECT_TRUE(vi2->is_vector_index());
  EXPECT_EQ(vi2->vector_index_options().tree_depth(), 3);
  EXPECT_EQ(vi2->vector_index_options().num_branches(), 10);
  EXPECT_EQ(vi2->vector_index_options().num_leaves(), 100);
  EXPECT_EQ(vi2->vector_index_options().distance_type(), "DOT_PRODUCT");
  EXPECT_EQ(vi2->locality_group(), nullptr);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::vector<std::string> ddl_statements,
                       PrintDDLStatements(schema.get()));
  std::string joined_ddl = absl::StrJoin(ddl_statements, "\n");
  EXPECT_THAT(joined_ddl, testing::HasSubstr("real[] VECTOR LENGTH 128"));
  EXPECT_THAT(joined_ddl,
              testing::HasSubstr("double precision[] VECTOR LENGTH 128"));
  EXPECT_THAT(joined_ddl,
              testing::HasSubstr("CREATE INDEX vi1 ON t USING ScaNN"));
  EXPECT_THAT(joined_ddl, testing::HasSubstr("INCLUDE (v)"));
  EXPECT_THAT(
      joined_ddl,
      testing::HasSubstr(
          "WITH (tree_depth = 2, num_leaves = 100, distance_type = 'COSINE')"));
  EXPECT_THAT(joined_ddl, testing::HasSubstr("LOCALITY GROUP lg"));
  EXPECT_THAT(joined_ddl, testing::HasSubstr("WHERE (emb1 IS NOT NULL)"));
}

TEST_P(SchemaUpdaterTest, AlterVectorIndexStoredColumnsPg) {
  if (GetParam() != POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<const Schema> schema,
      CreateSchema({R"sql(
        CREATE TABLE base (
          k bigint PRIMARY KEY,
          v1 bigint,
          v2 varchar,
          emb real[] vector length 128
        )
      )sql",
                    R"sql(
        CREATE INDEX vi ON base USING ScaNN (emb)
          WITH (distance_type = 'euclidean')
          WHERE emb IS NOT NULL
      )sql",
                    R"sql(ALTER INDEX vi ADD INCLUDE COLUMN v1)sql"},
                   /*proto_descriptor_bytes=*/"",
                   /*dialect=*/POSTGRESQL,
                   /*use_gsql_to_pg_translation=*/false));

  const Index* vi = schema->FindIndex("vi");
  ASSERT_NE(vi, nullptr);
  ASSERT_EQ(vi->stored_columns().size(), 1);
  EXPECT_EQ(vi->stored_columns()[0]->Name(), "v1");

  EXPECT_THAT(
      UpdateSchema(schema.get(),
                   {R"sql(ALTER INDEX vi ADD INCLUDE COLUMN nonexistent)sql"},
                   /*proto_descriptor_bytes=*/"",
                   /*dialect=*/POSTGRESQL,
                   /*use_gsql_to_pg_translation=*/false),
      StatusIs(error::VectorIndexStoredColumnNotFound("vi", "nonexistent")));
  EXPECT_THAT(
      UpdateSchema(schema.get(),
                   {R"sql(ALTER INDEX vi ADD INCLUDE COLUMN v1)sql"},
                   /*proto_descriptor_bytes=*/"",
                   /*dialect=*/POSTGRESQL,
                   /*use_gsql_to_pg_translation=*/false),
      StatusIs(error::VectorIndexStoredColumnAlreadyExists("vi", "v1")));
  EXPECT_THAT(UpdateSchema(schema.get(),
                           {R"sql(ALTER INDEX vi ADD INCLUDE COLUMN k)sql"},
                           /*proto_descriptor_bytes=*/"",
                           /*dialect=*/POSTGRESQL,
                           /*use_gsql_to_pg_translation=*/false),
              StatusIs(error::VectorIndexStoredColumnIsKey("vi", "k", "base")));
  EXPECT_THAT(
      UpdateSchema(schema.get(),
                   {R"sql(ALTER INDEX vi ADD INCLUDE COLUMN emb)sql"},
                   /*proto_descriptor_bytes=*/"",
                   /*dialect=*/POSTGRESQL,
                   /*use_gsql_to_pg_translation=*/false),
      StatusIs(error::VectorIndexStoredColumnAlreadyPrimaryKey("vi", "emb")));
  EXPECT_THAT(
      UpdateSchema(schema.get(),
                   {R"sql(ALTER INDEX vi DROP INCLUDE COLUMN nonexistent)sql"},
                   /*proto_descriptor_bytes=*/"",
                   /*dialect=*/POSTGRESQL,
                   /*use_gsql_to_pg_translation=*/false),
      StatusIs(error::ColumnNotFound("vi", "nonexistent")));
  EXPECT_THAT(UpdateSchema(schema.get(),
                           {R"sql(ALTER INDEX vi DROP INCLUDE COLUMN k)sql"},
                           /*proto_descriptor_bytes=*/"",
                           /*dialect=*/POSTGRESQL,
                           /*use_gsql_to_pg_translation=*/false),
              StatusIs(error::ColumnNotFound("vi", "k")));
  EXPECT_THAT(UpdateSchema(schema.get(),
                           {R"sql(ALTER INDEX vi DROP INCLUDE COLUMN emb)sql"},
                           /*proto_descriptor_bytes=*/"",
                           /*dialect=*/POSTGRESQL,
                           /*use_gsql_to_pg_translation=*/false),
              StatusIs(error::VectorIndexNotStoredColumn("vi", "emb")));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<const Schema> updated_schema,
      UpdateSchema(schema.get(),
                   {R"sql(ALTER INDEX vi DROP INCLUDE COLUMN v1)sql"},
                   /*proto_descriptor_bytes=*/"",
                   /*dialect=*/POSTGRESQL,
                   /*use_gsql_to_pg_translation=*/false));
  EXPECT_TRUE(updated_schema->FindIndex("vi")->stored_columns().empty());
}

TEST_P(SchemaUpdaterTest, AlterVectorIndexLocalityGroup) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::unique_ptr<const Schema> schema,
                       CreateSchema({R"sql(CREATE LOCALITY GROUP lg1)sql",
                                     R"sql(CREATE LOCALITY GROUP lg2)sql",
                                     R"sql(
        CREATE TABLE t (
          k INT64,
          emb ARRAY<FLOAT32>(vector_length=>128) NOT NULL,
        ) PRIMARY KEY(k)
      )sql",
                                     R"sql(
        CREATE VECTOR INDEX vi ON t(emb)
          OPTIONS(distance_type = 'COSINE', locality_group = NULL)
      )sql",
                                     R"sql(
        ALTER VECTOR INDEX vi SET OPTIONS (locality_group = 'lg1')
      )sql"}));

  const Index* vi = schema->FindIndex("vi");
  ASSERT_NE(vi, nullptr);
  ASSERT_NE(vi->locality_group(), nullptr);
  EXPECT_EQ(vi->locality_group()->Name(), "lg1");
  EXPECT_EQ(vi->vector_index_options().locality_group(), "lg1");
  EXPECT_EQ(schema->FindLocalityGroup("lg1")->use_count(), 1);
  EXPECT_EQ(schema->FindLocalityGroup("lg2")->use_count(), 0);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::vector<std::string> ddl_with_lg,
                       PrintDDLStatements(schema.get()));
  std::string joined_with_lg = absl::StrJoin(ddl_with_lg, "\n");
  EXPECT_THAT(joined_with_lg, testing::HasSubstr("locality_group = 'lg1'"));

  // Setting to the same locality group does not double-increment use_count.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, UpdateSchema(schema.get(), {R"sql(
        ALTER VECTOR INDEX vi SET OPTIONS (locality_group = 'lg1')
      )sql"}));
  EXPECT_EQ(schema->FindLocalityGroup("lg1")->use_count(), 1);

  // Changing locality group from lg1 to lg2 updates both use counts.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, UpdateSchema(schema.get(), {R"sql(
        ALTER VECTOR INDEX vi SET OPTIONS (locality_group = 'lg2')
      )sql"}));
  EXPECT_EQ(schema->FindLocalityGroup("lg1")->use_count(), 0);
  EXPECT_EQ(schema->FindLocalityGroup("lg2")->use_count(), 1);
  EXPECT_EQ(schema->FindIndex("vi")->locality_group()->Name(), "lg2");
  EXPECT_EQ(schema->FindIndex("vi")->vector_index_options().locality_group(),
            "lg2");

  // Non-existent locality group fails with LocalityGroupNotFound.
  EXPECT_THAT(UpdateSchema(schema.get(), {R"sql(
        ALTER VECTOR INDEX vi SET OPTIONS (locality_group = 'nonexistent_lg')
      )sql"}),
              StatusIs(error::LocalityGroupNotFound("nonexistent_lg")));

  // Resetting locality group clears both pointer and proto option and
  // decrements use_count.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, UpdateSchema(schema.get(), {R"sql(
        ALTER VECTOR INDEX vi SET OPTIONS (locality_group = NULL)
      )sql"}));
  vi = schema->FindIndex("vi");
  ASSERT_NE(vi, nullptr);
  EXPECT_EQ(vi->locality_group(), nullptr);
  EXPECT_FALSE(vi->vector_index_options().has_locality_group());
  EXPECT_EQ(schema->FindLocalityGroup("lg2")->use_count(), 0);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::vector<std::string> ddl_without_lg,
                       PrintDDLStatements(schema.get()));
  for (const std::string& stmt : ddl_without_lg) {
    if (absl::StartsWith(stmt, "CREATE VECTOR INDEX")) {
      EXPECT_THAT(stmt, testing::Not(testing::HasSubstr("locality_group")));
    }
  }
}

TEST_P(SchemaUpdaterTest, AlterVectorIndexLocalityGroupPg) {
  if (GetParam() != POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<const Schema> schema,
      CreateSchema({R"sql(CREATE LOCALITY GROUP lg1)sql",
                    R"sql(CREATE LOCALITY GROUP lg2)sql",
                    R"sql(
        CREATE TABLE t (
          k bigint PRIMARY KEY,
          emb real[] vector length 128 NOT NULL
        )
      )sql",
                    R"sql(
        CREATE INDEX vi ON t USING ScaNN (emb)
          WITH (distance_type = 'cosine') LOCALITY GROUP NULL
      )sql",
                    R"sql(ALTER INDEX vi SET LOCALITY GROUP lg1)sql"},
                   /*proto_descriptor_bytes=*/"",
                   /*dialect=*/POSTGRESQL,
                   /*use_gsql_to_pg_translation=*/false));

  const Index* vi = schema->FindIndex("vi");
  ASSERT_NE(vi, nullptr);
  ASSERT_NE(vi->locality_group(), nullptr);
  EXPECT_EQ(vi->locality_group()->Name(), "lg1");
  EXPECT_EQ(vi->vector_index_options().locality_group(), "lg1");
  EXPECT_EQ(schema->FindLocalityGroup("lg1")->use_count(), 1);
  EXPECT_EQ(schema->FindLocalityGroup("lg2")->use_count(), 0);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::vector<std::string> ddl_with_lg,
                       PrintDDLStatements(schema.get()));
  std::string joined_with_lg = absl::StrJoin(ddl_with_lg, "\n");
  EXPECT_THAT(joined_with_lg, testing::HasSubstr("LOCALITY GROUP lg1"));

  // Setting to the same locality group does not double-increment use_count.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema, UpdateSchema(schema.get(),
                           {R"sql(ALTER INDEX vi SET LOCALITY GROUP lg1)sql"},
                           /*proto_descriptor_bytes=*/"",
                           /*dialect=*/POSTGRESQL,
                           /*use_gsql_to_pg_translation=*/false));
  EXPECT_EQ(schema->FindLocalityGroup("lg1")->use_count(), 1);

  // Changing locality group from lg1 to lg2 updates both use counts.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema, UpdateSchema(schema.get(),
                           {R"sql(ALTER INDEX vi SET LOCALITY GROUP lg2)sql"},
                           /*proto_descriptor_bytes=*/"",
                           /*dialect=*/POSTGRESQL,
                           /*use_gsql_to_pg_translation=*/false));
  EXPECT_EQ(schema->FindLocalityGroup("lg1")->use_count(), 0);
  EXPECT_EQ(schema->FindLocalityGroup("lg2")->use_count(), 1);
  EXPECT_EQ(schema->FindIndex("vi")->locality_group()->Name(), "lg2");
  EXPECT_EQ(schema->FindIndex("vi")->vector_index_options().locality_group(),
            "lg2");

  // Non-existent locality group fails with LocalityGroupNotFound.
  EXPECT_THAT(UpdateSchema(
                  schema.get(),
                  {R"sql(ALTER INDEX vi SET LOCALITY GROUP nonexistent_lg)sql"},
                  /*proto_descriptor_bytes=*/"",
                  /*dialect=*/POSTGRESQL,
                  /*use_gsql_to_pg_translation=*/false),
              StatusIs(error::LocalityGroupNotFound("nonexistent_lg")));

  // Resetting locality group clears both pointer and proto option and
  // decrements use_count.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema, UpdateSchema(schema.get(),
                           {R"sql(ALTER INDEX vi SET LOCALITY GROUP NULL)sql"},
                           /*proto_descriptor_bytes=*/"",
                           /*dialect=*/POSTGRESQL,
                           /*use_gsql_to_pg_translation=*/false));
  vi = schema->FindIndex("vi");
  ASSERT_NE(vi, nullptr);
  EXPECT_EQ(vi->locality_group(), nullptr);
  EXPECT_FALSE(vi->vector_index_options().has_locality_group());
  EXPECT_EQ(schema->FindLocalityGroup("lg2")->use_count(), 0);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::vector<std::string> ddl_without_lg,
                       PrintDDLStatements(schema.get()));
  for (const std::string& stmt : ddl_without_lg) {
    if (absl::StartsWith(stmt, "CREATE INDEX")) {
      EXPECT_THAT(stmt, testing::Not(testing::HasSubstr("LOCALITY GROUP lg2")));
    }
  }
}

TEST_P(SchemaUpdaterTest, AlterVectorIndexRebuild) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<const Schema> schema,
      CreateSchema({R"sql(
          CREATE TABLE Base (
            K INT64,
            V INT64,
            Emb ARRAY<FLOAT32>(vector_length=>128) NOT NULL,
          ) PRIMARY KEY(K)
        )sql",
                    R"sql(
          CREATE VECTOR INDEX VI ON Base(Emb)
            OPTIONS(distance_type = 'COSINE')
        )sql",
                    R"sql(CREATE INDEX NormalIdx ON Base(V))sql"}));

  GOOGLESQL_EXPECT_OK(
      UpdateSchema(schema.get(), {R"sql(ALTER VECTOR INDEX VI REBUILD)sql"}));
  EXPECT_THAT(UpdateSchema(schema.get(),
                           {R"sql(ALTER VECTOR INDEX NormalIdx REBUILD)sql"}),
              StatusIs(error::IndexNotFound("NormalIdx")));
  EXPECT_THAT(UpdateSchema(schema.get(),
                           {R"sql(ALTER VECTOR INDEX NonExistent REBUILD)sql"}),
              StatusIs(error::IndexNotFound("NonExistent")));
}

TEST_P(SchemaUpdaterTest, AlterVectorIndexRebuildPg) {
  if (GetParam() != POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<const Schema> schema,
      CreateSchema({R"sql(
          CREATE TABLE base (
            k bigint PRIMARY KEY,
            v bigint,
            emb real[] vector length 128 NOT NULL
          )
        )sql",
                    R"sql(
          CREATE INDEX vi ON base USING ScaNN (emb)
            WITH (distance_type = 'cosine')
        )sql",
                    R"sql(CREATE INDEX normal_idx ON base (v))sql"},
                   /*proto_descriptor_bytes=*/"",
                   /*dialect=*/POSTGRESQL,
                   /*use_gsql_to_pg_translation=*/false));

  GOOGLESQL_EXPECT_OK(UpdateSchema(schema.get(),
                         {R"sql(REINDEX INDEX CONCURRENTLY vi)sql"},
                         /*proto_descriptor_bytes=*/"",
                         /*dialect=*/POSTGRESQL,
                         /*use_gsql_to_pg_translation=*/false));
  EXPECT_THAT(
      UpdateSchema(schema.get(), {R"sql(REINDEX INDEX vi)sql"},
                   /*proto_descriptor_bytes=*/"",
                   /*dialect=*/POSTGRESQL,
                   /*use_gsql_to_pg_translation=*/false),
      googlesql_base::testing::StatusIs(
          absl::StatusCode::kFailedPrecondition,
          testing::HasSubstr("<REINDEX INDEX> must specify CONCURRENTLY.")));
  EXPECT_THAT(UpdateSchema(schema.get(),
                           {R"sql(REINDEX INDEX CONCURRENTLY normal_idx)sql"},
                           /*proto_descriptor_bytes=*/"",
                           /*dialect=*/POSTGRESQL,
                           /*use_gsql_to_pg_translation=*/false),
              StatusIs(error::IndexNotFound("normal_idx")));
  EXPECT_THAT(UpdateSchema(schema.get(),
                           {R"sql(REINDEX INDEX CONCURRENTLY nonexistent)sql"},
                           /*proto_descriptor_bytes=*/"",
                           /*dialect=*/POSTGRESQL,
                           /*use_gsql_to_pg_translation=*/false),
              StatusIs(error::IndexNotFound("nonexistent")));
}

TEST_P(SchemaUpdaterTest, DropVectorIndexAndIndexWithLocalityGroup) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::unique_ptr<const Schema> schema,
                       CreateSchema({R"sql(CREATE LOCALITY GROUP lg1)sql",
                                     R"sql(CREATE LOCALITY GROUP lg2)sql",
                                     R"sql(
        CREATE TABLE t (
          k INT64,
          v INT64,
          emb ARRAY<FLOAT32>(vector_length=>128) NOT NULL,
        ) PRIMARY KEY(k)
      )sql",
                                     R"sql(
        CREATE VECTOR INDEX vi ON t(emb)
          OPTIONS(distance_type = 'COSINE', locality_group = 'lg1')
      )sql",
                                     R"sql(
        CREATE INDEX idx ON t(v) OPTIONS (locality_group = 'lg2')
      )sql"}));

  EXPECT_EQ(schema->FindLocalityGroup("lg1")->use_count(), 1);
  EXPECT_EQ(schema->FindLocalityGroup("lg2")->use_count(), 1);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema, UpdateSchema(schema.get(), {R"sql(DROP VECTOR INDEX vi)sql",
                                          R"sql(DROP INDEX idx)sql"}));
  EXPECT_EQ(schema->FindLocalityGroup("lg1")->use_count(), 0);
  EXPECT_EQ(schema->FindLocalityGroup("lg2")->use_count(), 0);
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema, UpdateSchema(schema.get(), {R"sql(DROP LOCALITY GROUP lg1)sql",
                                          R"sql(DROP LOCALITY GROUP lg2)sql"}));
  EXPECT_EQ(schema->FindLocalityGroup("lg1"), nullptr);
  EXPECT_EQ(schema->FindLocalityGroup("lg2"), nullptr);
}

TEST_P(SchemaUpdaterTest, DropVectorIndexAndIndexWithLocalityGroupPg) {
  if (GetParam() != POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::unique_ptr<const Schema> schema,
                       CreateSchema({R"sql(CREATE LOCALITY GROUP lg1)sql",
                                     R"sql(CREATE LOCALITY GROUP lg2)sql",
                                     R"sql(
        CREATE TABLE t (
          k bigint PRIMARY KEY,
          v bigint,
          emb real[] vector length 128 NOT NULL
        )
      )sql",
                                     R"sql(
        CREATE INDEX vi ON t USING ScaNN (emb)
          WITH (distance_type = 'cosine')
          LOCALITY GROUP lg1
      )sql",
                                     R"sql(
        CREATE INDEX idx ON t (v) LOCALITY GROUP lg2
      )sql"},
                                    /*proto_descriptor_bytes=*/"",
                                    /*dialect=*/POSTGRESQL,
                                    /*use_gsql_to_pg_translation=*/false));

  EXPECT_EQ(schema->FindLocalityGroup("lg1")->use_count(), 1);
  EXPECT_EQ(schema->FindLocalityGroup("lg2")->use_count(), 1);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema,
      UpdateSchema(schema.get(),
                   {R"sql(DROP INDEX vi)sql", R"sql(DROP INDEX idx)sql"},
                   /*proto_descriptor_bytes=*/"",
                   /*dialect=*/POSTGRESQL,
                   /*use_gsql_to_pg_translation=*/false));
  EXPECT_EQ(schema->FindLocalityGroup("lg1")->use_count(), 0);
  EXPECT_EQ(schema->FindLocalityGroup("lg2")->use_count(), 0);
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema,
                       UpdateSchema(schema.get(),
                                    {R"sql(DROP LOCALITY GROUP lg1)sql",
                                     R"sql(DROP LOCALITY GROUP lg2)sql"},
                                    /*proto_descriptor_bytes=*/"",
                                    /*dialect=*/POSTGRESQL,
                                    /*use_gsql_to_pg_translation=*/false));
  EXPECT_EQ(schema->FindLocalityGroup("lg1"), nullptr);
  EXPECT_EQ(schema->FindLocalityGroup("lg2"), nullptr);
}

TEST_P(SchemaUpdaterTest, CreateSearchIndexWithOptions) {
  std::unique_ptr<const Schema> schema;
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, CreateSchema(
                                     {
                                         R"sql(
        CREATE TABLE T (
          col1 bigint NOT NULL,
          col2 text,
          col3 spanner.tokenlist generated always as (spanner.tokenize_fulltext(col2)) stored hidden,
          PRIMARY KEY (col1))
      )sql",
                                         R"sql(
        CREATE SEARCH INDEX I1 ON T(col3) WITH ( sort_order_sharding = true )
      )sql",
                                         R"sql(
        CREATE SEARCH INDEX I2 ON T(col3) WITH ( sort_order_sharding = false )
      )sql",
                                         R"sql(
        CREATE SEARCH INDEX I3 ON T(col3) WITH ( disable_automatic_uid_column = true )
      )sql",
                                         R"sql(
        CREATE SEARCH INDEX I4 ON T(col3) WITH ( disable_automatic_uid_column = false )
      )sql",
                                         R"sql(
        CREATE SEARCH INDEX I5 ON T(col3) WITH ( sort_order_sharding = true, disable_automatic_uid_column = true )
      )sql",
                                         R"sql(
        CREATE SEARCH INDEX I6 ON T(col3) WITH ( sort_order_sharding = false, disable_automatic_uid_column = false )
      )sql",
                                     },
                                     "", POSTGRESQL, false));
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, CreateSchema({
                                     R"sql(
        CREATE TABLE T (
          col1 INT64 NOT NULL,
          col2 STRING(MAX),
          col3 TOKENLIST AS(TOKENIZE_FULLTEXT(col2)) STORED HIDDEN
        ) PRIMARY KEY (col1)
      )sql",
                                     R"sql(
        CREATE SEARCH INDEX I1 ON T(col3) OPTIONS ( sort_order_sharding = true )
      )sql",
                                     R"sql(
        CREATE SEARCH INDEX I2 ON T(col3) OPTIONS ( sort_order_sharding = false )
      )sql",
                                     R"sql(
        CREATE SEARCH INDEX I3 ON T(col3) OPTIONS ( disable_automatic_uid_column = true )
      )sql",
                                     R"sql(
        CREATE SEARCH INDEX I4 ON T(col3) OPTIONS ( disable_automatic_uid_column = false )
      )sql",
                                     R"sql(
        CREATE SEARCH INDEX I5 ON T(col3) OPTIONS ( sort_order_sharding = true, disable_automatic_uid_column = true )
      )sql",
                                     R"sql(
        CREATE SEARCH INDEX I6 ON T(col3) OPTIONS ( sort_order_sharding = false, disable_automatic_uid_column = false )
      )sql",
                                 }));
  }
  auto i1 = schema->FindIndex("I1");
  EXPECT_NE(i1, nullptr);
  EXPECT_TRUE(i1->search_index_options().sort_order_sharding());
  EXPECT_FALSE(i1->search_index_options().has_disable_automatic_uid_column());

  auto i2 = schema->FindIndex("I2");
  EXPECT_NE(i2, nullptr);
  EXPECT_FALSE(i2->search_index_options().sort_order_sharding());
  EXPECT_FALSE(i2->search_index_options().has_disable_automatic_uid_column());

  auto i3 = schema->FindIndex("I3");
  EXPECT_NE(i3, nullptr);
  EXPECT_FALSE(i3->search_index_options().has_sort_order_sharding());
  EXPECT_TRUE(i3->search_index_options().disable_automatic_uid_column());

  auto i4 = schema->FindIndex("I4");
  EXPECT_NE(i4, nullptr);
  EXPECT_FALSE(i4->search_index_options().has_sort_order_sharding());
  EXPECT_FALSE(i4->search_index_options().disable_automatic_uid_column());

  auto i5 = schema->FindIndex("I5");
  EXPECT_NE(i5, nullptr);
  EXPECT_TRUE(i5->search_index_options().sort_order_sharding());
  EXPECT_TRUE(i5->search_index_options().disable_automatic_uid_column());

  auto i6 = schema->FindIndex("I6");
  EXPECT_NE(i6, nullptr);
  EXPECT_FALSE(i6->search_index_options().sort_order_sharding());
  EXPECT_FALSE(i6->search_index_options().disable_automatic_uid_column());
}

TEST_P(SchemaUpdaterTest, CreateSearchIndexWithInvalidOptions) {
  if (GetParam() == POSTGRESQL) {
    EXPECT_THAT(
        CreateSchema(
            {
                R"sql(
        CREATE TABLE T (
          col1 bigint NOT NULL,
          col2 text,
          col3 spanner.tokenlist generated always as (spanner.tokenize_fulltext(col2)) stored hidden,
          PRIMARY KEY (col1))
      )sql",
                R"sql(
        CREATE SEARCH INDEX I1 ON T(col3) WITH ( invalid_option = true )
      )sql"},
            "", POSTGRESQL, false),
        googlesql_base::testing::StatusIs(
            absl::StatusCode::kInvalidArgument,
            testing::HasSubstr("Invalid search index option 'invalid_option' "
                               "in <CREATE SEARCH INDEX> statement")));
    EXPECT_THAT(
        CreateSchema(
            {
                R"sql(
      CREATE TABLE T (
          col1 bigint NOT NULL,
          col2 text,
          col3 spanner.tokenlist generated always as (spanner.tokenize_fulltext(col2)) stored hidden,
        PRIMARY KEY (col1))
    )sql",
                R"sql(
        CREATE SEARCH INDEX I1 ON T(col3) WITH ( sort_order_sharding = 123 )
      )sql"},
            "", POSTGRESQL, false),
        googlesql_base::testing::StatusIs(
            absl::StatusCode::kInvalidArgument,
            testing::HasSubstr("Failed to provide valid option value for "
                               "'sort_order_sharding' in <CREATE SEARCH INDEX> "
                               "statement")));

  } else {
    EXPECT_THAT(CreateSchema({
                    R"sql(
        CREATE TABLE T (
          col1 INT64 NOT NULL,
          col2 STRING(MAX),
          col3 TOKENLIST AS(TOKENIZE_FULLTEXT(col2)) STORED HIDDEN
        ) PRIMARY KEY (col1)
      )sql",
                    R"sql(
        CREATE SEARCH INDEX I1 ON T(col3) OPTIONS ( invalid_option = true )
      )sql"}),
                googlesql_base::testing::StatusIs(
                    absl::StatusCode::kInvalidArgument,
                    testing::HasSubstr("Option: invalid_option is unknown.")));
    EXPECT_THAT(CreateSchema({
                    R"sql(
      CREATE TABLE T (
        col1 INT64 NOT NULL,
        col2 STRING(MAX),
        col3 TOKENLIST AS(TOKENIZE_FULLTEXT(col2)) STORED HIDDEN
      ) PRIMARY KEY (col1)
    )sql",
                    R"sql(
        CREATE SEARCH INDEX I1 ON T(col3) OPTIONS ( sort_order_sharding = 123 )
      )sql"}),
                googlesql_base::testing::StatusIs(
                    absl::StatusCode::kInvalidArgument,
                    testing::HasSubstr(
                        "Unexpected value for option: sort_order_sharding.")));
  }
}

TEST_P(SchemaUpdaterTest, CreateSearchIndexWithManyTokenKeys) {
  if (GetParam() == POSTGRESQL) {
    EXPECT_THAT(CreateSchema(
                    {
                        R"sql(
        CREATE TABLE T (
          k1 bigint NOT NULL,
          c1 text,
          t1 spanner.tokenlist generated always as (spanner.tokenize_fulltext(c1)) stored hidden,
          t2 spanner.tokenlist generated always as (spanner.tokenize_fulltext(c1)) stored hidden,
          t3 spanner.tokenlist generated always as (spanner.tokenize_fulltext(c1)) stored hidden,
          t4 spanner.tokenlist generated always as (spanner.tokenize_fulltext(c1)) stored hidden,
          t5 spanner.tokenlist generated always as (spanner.tokenize_fulltext(c1)) stored hidden,
          t6 spanner.tokenlist generated always as (spanner.tokenize_fulltext(c1)) stored hidden,
          t7 spanner.tokenlist generated always as (spanner.tokenize_fulltext(c1)) stored hidden,
          t8 spanner.tokenlist generated always as (spanner.tokenize_fulltext(c1)) stored hidden,
          t9 spanner.tokenlist generated always as (spanner.tokenize_fulltext(c1)) stored hidden,
          t10 spanner.tokenlist generated always as (spanner.tokenize_fulltext(c1)) stored hidden,
          t11 spanner.tokenlist generated always as (spanner.tokenize_fulltext(c1)) stored hidden,
          t12 spanner.tokenlist generated always as (spanner.tokenize_fulltext(c1)) stored hidden,
          t13 spanner.tokenlist generated always as (spanner.tokenize_fulltext(c1)) stored hidden,
          t14 spanner.tokenlist generated always as (spanner.tokenize_fulltext(c1)) stored hidden,
          t15 spanner.tokenlist generated always as (spanner.tokenize_fulltext(c1)) stored hidden,
          t16 spanner.tokenlist generated always as (spanner.tokenize_fulltext(c1)) stored hidden,
          t17 spanner.tokenlist generated always as (spanner.tokenize_fulltext(c1)) stored hidden,
          PRIMARY KEY (k1))
      )sql",
                        R"sql(
        CREATE SEARCH INDEX Idx ON T(t1, t2, t3, t4, t5, t6, t7, t8, t9, t10, t11, t12, t13, t14, t15, t16, t17)
      )sql"},
                    "", POSTGRESQL, false),
                StatusIs(absl::OkStatus()));
    return;
  }

  EXPECT_THAT(CreateSchema({
                  R"sql(
        CREATE TABLE T (
          k1 INT64,
          c1 STRING(MAX),
          t1 TOKENLIST AS (TOKENIZE_FULLTEXT(c1)) HIDDEN,
          t2 TOKENLIST AS (TOKENIZE_FULLTEXT(c1)) HIDDEN,
          t3 TOKENLIST AS (TOKENIZE_FULLTEXT(c1)) HIDDEN,
          t4 TOKENLIST AS (TOKENIZE_FULLTEXT(c1)) HIDDEN,
          t5 TOKENLIST AS (TOKENIZE_FULLTEXT(c1)) HIDDEN,
          t6 TOKENLIST AS (TOKENIZE_FULLTEXT(c1)) HIDDEN,
          t7 TOKENLIST AS (TOKENIZE_FULLTEXT(c1)) HIDDEN,
          t8 TOKENLIST AS (TOKENIZE_FULLTEXT(c1)) HIDDEN,
          t9 TOKENLIST AS (TOKENIZE_FULLTEXT(c1)) HIDDEN,
          t10 TOKENLIST AS (TOKENIZE_FULLTEXT(c1)) HIDDEN,
          t11 TOKENLIST AS (TOKENIZE_FULLTEXT(c1)) HIDDEN,
          t12 TOKENLIST AS (TOKENIZE_FULLTEXT(c1)) HIDDEN,
          t13 TOKENLIST AS (TOKENIZE_FULLTEXT(c1)) HIDDEN,
          t14 TOKENLIST AS (TOKENIZE_FULLTEXT(c1)) HIDDEN,
          t15 TOKENLIST AS (TOKENIZE_FULLTEXT(c1)) HIDDEN,
          t16 TOKENLIST AS (TOKENIZE_FULLTEXT(c1)) HIDDEN,
          t17 TOKENLIST AS (TOKENIZE_FULLTEXT(c1)) HIDDEN
        ) PRIMARY KEY (k1)
      )sql",
                  R"sql(
        CREATE SEARCH INDEX Idx ON T(t1, t2, t3, t4, t5, t6, t7, t8, t9, t10,
          t11, t12, t13, t14, t15, t16, t17)
      )sql"}),
              StatusIs(absl::OkStatus()));
}

TEST_P(SchemaUpdaterTest, CreateSearchIndexExceedsMaxKeyColumns) {
  // This will fail because the index has 17 key columns (1 base key column + 10
  // partitionBy columns + 4 orderBy columns + 1 token column + 1 UID column),
  // which is more than the 16 key columns allowed for a search index.
  if (GetParam() == POSTGRESQL) {
    EXPECT_THAT(
        CreateSchema(
            {
                R"sql(
        CREATE TABLE T (
          k1 bigint NOT NULL,
          c1 text,
          t1 spanner.tokenlist generated always as (spanner.tokenize_fulltext(c1)) stored hidden,
          p1 bigint, p2 bigint, p3 bigint, p4 bigint, p5 bigint,
          p6 bigint, p7 bigint, p8 bigint, p9 bigint, p10 bigint,
          o1 bigint NOT NULL,
          o2 bigint NOT NULL,
          o3 bigint NOT NULL,
          o4 bigint NOT NULL,
          PRIMARY KEY (k1))
      )sql",
                R"sql(
        CREATE SEARCH INDEX Idx ON T(t1)
          PARTITION BY p1, p2, p3, p4, p5, p6, p7, p8, p9, p10
          ORDER BY o1, o2, o3, o4
      )sql"},
            "", POSTGRESQL, false),
        googlesql_base::testing::StatusIs(
            absl::StatusCode::kInvalidArgument,
            testing::HasSubstr("has too many keys (17); the limit is 16")));
    return;
  }

  EXPECT_THAT(CreateSchema({
                  R"sql(
        CREATE TABLE T (
          k1 INT64,
          c1 STRING(MAX),
          t1 TOKENLIST AS (TOKENIZE_FULLTEXT(c1)) HIDDEN,
          p1 INT64, p2 INT64, p3 INT64, p4 INT64, p5 INT64,
          p6 INT64, p7 INT64, p8 INT64, p9 INT64, p10 INT64,
          o1 INT64 NOT NULL,
          o2 INT64 NOT NULL,
          o3 INT64 NOT NULL,
          o4 INT64 NOT NULL
        ) PRIMARY KEY (k1)
      )sql",
                  R"sql(
        CREATE SEARCH INDEX Idx ON T(t1)
          PARTITION BY p1, p2, p3, p4, p5, p6, p7, p8, p9, p10
          ORDER BY o1, o2, o3, o4
      )sql"}),
              StatusIs(error::TooManyKeys("Index", "Idx", 17, 16)));
}

TEST_P(SchemaUpdaterTest, GeneratedColumnNonDeterministicFunction) {
  if (GetParam() == POSTGRESQL) {
    EXPECT_THAT(
        CreateSchema(
            {
                R"sql(
  CREATE SEQUENCE Seq BIT_REVERSED_POSITIVE
  )sql",
                R"sql(
  CREATE TABLE T (
    id bigint PRIMARY KEY,
    val bigint GENERATED ALWAYS AS (nextval('seq')) STORED
  )
  )sql"},
            /*proto_descriptor_bytes=*/"",
            /*dialect=*/POSTGRESQL,
            /*use_gsql_to_pg_translation=*/false),
        StatusIs(error::GeneratedColumnDefinitionParseError(
            "t", "val",
            error::NonDeterministicFunctionInColumnExpression(
                "SPANNER:GET_NEXT_SEQUENCE_VALUE", "stored generated columns")
                .message())));
  } else {
    EXPECT_THAT(
        CreateSchema({
            R"sql(
  CREATE SEQUENCE Seq BIT_REVERSED_POSITIVE
  )sql",
            R"sql(
  CREATE TABLE T (
    id INT64,
    val INT64 AS (GET_NEXT_SEQUENCE_VALUE(SEQUENCE Seq)) STORED,
  ) PRIMARY KEY(UserId)
  )sql"}),
        StatusIs(error::GeneratedColumnDefinitionParseError(
            "T", "val",
            error::NonDeterministicFunctionInColumnExpression(
                "SPANNER:GET_NEXT_SEQUENCE_VALUE", "stored generated columns")
                .message())));
  }
}

TEST_P(SchemaUpdaterTest, PrintDDLStatements_ExpressionIndexGoogleSql) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(const std::unique_ptr<const Schema> schema,
                       CreateSchema({
                           R"sql(
            CREATE TABLE T (
              ID STRING(MAX) NOT NULL,
              Note STRING(MAX) NOT NULL,
              CreatedAt TIMESTAMP NOT NULL,
            ) PRIMARY KEY(ID)
          )sql",
                           R"sql(
            CREATE INDEX TByNoteNotEmpty ON T((Note != ""), CreatedAt DESC)
          )sql",
                       }));

  const std::vector<std::string> expected_ddl = {
      R"sql(CREATE TABLE T (
  ID STRING(MAX) NOT NULL,
  Note STRING(MAX) NOT NULL,
  CreatedAt TIMESTAMP NOT NULL,
) PRIMARY KEY(ID))sql",
      R"sql(CREATE INDEX TByNoteNotEmpty ON T((Note != ""), CreatedAt DESC))sql",
  };

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(const std::vector<std::string> ddl_statements,
                       PrintDDLStatements(schema.get()));
  EXPECT_THAT(ddl_statements, testing::ElementsAreArray(expected_ddl));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(const std::unique_ptr<const Schema> round_tripped,
                       CreateSchema(ddl_statements));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(const std::vector<std::string> round_tripped_ddl,
                       PrintDDLStatements(round_tripped.get()));
  EXPECT_THAT(round_tripped_ddl, testing::ElementsAreArray(expected_ddl));
}

TEST_P(SchemaUpdaterTest, PrintDDLStatements_ExpressionIndexMultipleKeys) {
  if (GetParam() == POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::unique_ptr<const Schema> schema, CreateSchema({
                                                                 R"sql(
            CREATE TABLE Users (
              UserId INT64 NOT NULL,
              FirstName STRING(MAX),
              LastName STRING(MAX),
              `Order` INT64,
            ) PRIMARY KEY(UserId)
          )sql",
                                                                 R"sql(
            CREATE INDEX ByExprOnly ON Users((UserId + 1))
          )sql",
                                                                 R"sql(
            CREATE INDEX ByMixed ON Users(
              (UserId + 1), FirstName DESC, UPPER(LastName), `Order` DESC
            )
          )sql",
                                                             }));

  // Apply a subsequent DDL edit to verify cloned expression indexes retain
  // their declared key parts.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      schema,
      UpdateSchema(schema.get(),
                   {R"sql(ALTER TABLE Users ADD COLUMN Age INT64)sql"}));

  const std::vector<std::string> expected_ddl = {
      R"sql(CREATE TABLE Users (
  UserId INT64 NOT NULL,
  FirstName STRING(MAX),
  LastName STRING(MAX),
  `Order` INT64,
  Age INT64,
) PRIMARY KEY(UserId))sql",
      R"sql(CREATE INDEX ByExprOnly ON Users((UserId + 1)))sql",
      R"sql(CREATE INDEX ByMixed ON Users((UserId + 1), FirstName DESC, UPPER(LastName), `Order` DESC))sql",
  };

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(const std::vector<std::string> ddl_statements,
                       PrintDDLStatements(schema.get()));
  EXPECT_THAT(ddl_statements, testing::ElementsAreArray(expected_ddl));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(const std::unique_ptr<const Schema> round_tripped,
                       CreateSchema(ddl_statements));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(const std::vector<std::string> round_tripped_ddl,
                       PrintDDLStatements(round_tripped.get()));
  EXPECT_THAT(round_tripped_ddl, testing::ElementsAreArray(expected_ddl));
}

TEST_P(SchemaUpdaterTest, PrintDDLStatements_ExpressionIndexPostgreSql) {
  if (GetParam() != POSTGRESQL) GTEST_SKIP();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(const std::unique_ptr<const Schema> schema,
                       CreateSchema(
                           {
                               R"sql(
                CREATE TABLE t (
                  id bigint PRIMARY KEY,
                  note varchar NOT NULL,
                  created_at timestamptz NOT NULL
                )
              )sql",
                               R"sql(
                CREATE INDEX t_by_note ON t (
                  (note != ''), created_at DESC, (lower(note)) DESC
                )
              )sql",
                           },
                           /*proto_descriptor_bytes=*/"",
                           /*dialect=*/POSTGRESQL,
                           /*use_gsql_to_pg_translation=*/false));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(const std::vector<std::string> ddl_statements,
                       PrintDDLStatements(schema.get()));
  const std::string joined_ddl = absl::StrJoin(ddl_statements, "\n");
  EXPECT_THAT(joined_ddl,
              testing::Not(testing::HasSubstr("_ExpressionIndex_")));
  EXPECT_THAT(joined_ddl,
              testing::HasSubstr(
                  "CREATE INDEX t_by_note ON t ((note != ''), created_at DESC, "
                  "(lower(note)) DESC)"));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(const std::unique_ptr<const Schema> round_tripped,
                       CreateSchema(ddl_statements,
                                    /*proto_descriptor_bytes=*/"",
                                    /*dialect=*/POSTGRESQL,
                                    /*use_gsql_to_pg_translation=*/false));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(const std::vector<std::string> round_tripped_ddl,
                       PrintDDLStatements(round_tripped.get()));
  EXPECT_THAT(round_tripped_ddl, testing::ElementsAreArray(ddl_statements));
}
}  // namespace

}  // namespace test
}  // namespace backend
}  // namespace emulator
}  // namespace spanner
}  // namespace google
