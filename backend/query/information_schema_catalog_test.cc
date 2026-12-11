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

#include "backend/query/information_schema_catalog.h"

#include <memory>
#include <numeric>
#include <string>
#include <utility>
#include <vector>

#include "googlesql/public/catalog.h"
#include "googlesql/public/evaluator_table_iterator.h"
#include "googlesql/public/types/type_factory.h"
#include "googlesql/public/value.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "backend/query/info_schema_columns_metadata_values.h"
#include "backend/query/spanner_sys_catalog.h"
#include "backend/schema/catalog/schema.h"
#include "tests/common/schema_constructor.h"

namespace google::spanner::emulator::backend {

namespace {

using ::googlesql::values::String;
using ::testing::UnorderedElementsAre;
using ::googlesql_base::testing::IsOkAndHolds;

absl::StatusOr<std::vector<std::vector<googlesql::Value>>>
ReadDatabaseOptionsRows(const Schema& schema, const std::string& catalog_name,
                        const std::string& table_name) {
  SpannerSysCatalog spanner_sys_catalog;
  InformationSchemaCatalog catalog(catalog_name, &schema, &spanner_sys_catalog);
  const googlesql::Table* table = nullptr;
  absl::Status status = catalog.GetTable(table_name, &table);
  if (!status.ok()) {
    return status;
  }
  const int num_columns = table->NumColumns();
  std::vector<int> column_indices(num_columns);
  std::iota(column_indices.begin(), column_indices.end(), 0);
  absl::StatusOr<std::unique_ptr<googlesql::EvaluatorTableIterator>> iterator =
      table->CreateEvaluatorTableIterator(column_indices);
  if (!iterator.ok()) {
    return iterator.status();
  }
  std::vector<std::vector<googlesql::Value>> rows;
  while ((*iterator)->NextRow()) {
    std::vector<googlesql::Value> row;
    row.reserve(num_columns);
    for (int i = 0; i < num_columns; ++i) {
      row.push_back((*iterator)->GetValue(i));
    }
    rows.push_back(std::move(row));
  }
  if (!(*iterator)->Status().ok()) {
    return (*iterator)->Status();
  }
  return rows;
}

TEST(InformationSchemaCatalogTest, ColumnsMetadataCount) {
  Schema schema;
  SpannerSysCatalog spanner_sys_catalog;
  InformationSchemaCatalog catalog(InformationSchemaCatalog::kName, &schema,
                                   &spanner_sys_catalog);
  EXPECT_EQ(ColumnsMetadata().size(), 272);
}

TEST(InformationSchemaCatalogTest, IndexColumnsMetadataCount) {
  Schema schema;
  SpannerSysCatalog spanner_sys_catalog;
  InformationSchemaCatalog catalog(InformationSchemaCatalog::kName, &schema,
                                   &spanner_sys_catalog);
  EXPECT_EQ(IndexColumnsMetadata().size(), 170);
}

TEST(InformationSchemaCatalogTest, SpannerSysColumnsMetadataCount) {
  Schema schema;
  SpannerSysCatalog spanner_sys_catalog;
  InformationSchemaCatalog catalog(InformationSchemaCatalog::kName, &schema,
                                   &spanner_sys_catalog);
  EXPECT_EQ(SpannerSysColumnsMetadata().size(), 450);
}

TEST(InformationSchemaCatalogTest, PGColumnsMetadataCount) {
  Schema schema;
  SpannerSysCatalog spanner_sys_catalog;
  InformationSchemaCatalog catalog(InformationSchemaCatalog::kPGName, &schema,
                                   &spanner_sys_catalog);
  EXPECT_EQ(PGColumnsMetadata().size(), 421);
}

TEST(InformationSchemaCatalogTest, PGIndexColumnsMetadataCount) {
  Schema schema;
  SpannerSysCatalog spanner_sys_catalog;
  InformationSchemaCatalog catalog(InformationSchemaCatalog::kPGName, &schema,
                                   &spanner_sys_catalog);
  EXPECT_EQ(PGIndexColumnsMetadata().size(), 1);
}

TEST(InformationSchemaCatalogTest, PGSpannerSysColumnsMetadataCount) {
  Schema schema;
  SpannerSysCatalog spanner_sys_catalog;
  InformationSchemaCatalog catalog(InformationSchemaCatalog::kPGName, &schema,
                                   &spanner_sys_catalog);
  EXPECT_EQ(SpannerSysColumnsMetadata().size(), 450);
}

TEST(InformationSchemaCatalogTest, DatabaseOptionsScoreVersionGoogleSQL) {
  googlesql::TypeFactory type_factory;
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<const Schema> schema,
      test::CreateSchemaFromDDL(
          {"ALTER DATABASE db SET OPTIONS (score_version = 1)"},
          &type_factory));
  EXPECT_THAT(ReadDatabaseOptionsRows(*schema, InformationSchemaCatalog::kName,
                                      "DATABASE_OPTIONS"),
              IsOkAndHolds(UnorderedElementsAre(
                  std::vector<googlesql::Value>{
                      String(""), String(""), String("database_dialect"),
                      String("STRING"), String("GOOGLE_STANDARD_SQL")},
                  std::vector<googlesql::Value>{
                      String(""), String(""), String("score_version"),
                      String("INT64"), String("1")})));
}

TEST(InformationSchemaCatalogTest, DatabaseOptionsScoreVersionResetGoogleSQL) {
  googlesql::TypeFactory type_factory;
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<const Schema> schema,
      test::CreateSchemaFromDDL(
          {"ALTER DATABASE db SET OPTIONS (score_version = 1)",
           "ALTER DATABASE db SET OPTIONS (score_version = NULL)"},
          &type_factory));
  EXPECT_THAT(ReadDatabaseOptionsRows(*schema, InformationSchemaCatalog::kName,
                                      "DATABASE_OPTIONS"),
              IsOkAndHolds(UnorderedElementsAre(std::vector<googlesql::Value>{
                  String(""), String(""), String("database_dialect"),
                  String("STRING"), String("GOOGLE_STANDARD_SQL")})));
}

}  // namespace
}  // namespace google::spanner::emulator::backend
