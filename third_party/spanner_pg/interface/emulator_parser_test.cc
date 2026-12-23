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

#include "third_party/spanner_pg/interface/emulator_parser.h"

#include <memory>

#include "googlesql/public/analyzer_options.h"
#include "googlesql/public/catalog.h"
#include "googlesql/public/simple_catalog.h"
#include "googlesql/public/types/type_factory.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "backend/query/function_catalog.h"
#include "backend/schema/catalog/proto_bundle.h"
#include "backend/schema/catalog/schema.h"
#include "backend/schema/graph/schema_graph.h"
#include "third_party/spanner_pg/interface/emulator_builtin_function_catalog.h"
#include "third_party/spanner_pg/interface/engine_builtin_function_catalog.h"
#include "third_party/spanner_pg/interface/pg_arena.h"
#include "third_party/spanner_pg/interface/spangres_translator_interface.h"
#include "third_party/spanner_pg/interface/stub_builtin_function_catalog.h"
#include "third_party/spanner_pg/shims/memory_context_pg_arena.h"
#include "third_party/spanner_pg/test_catalog/emulator_catalog.h"

namespace postgres_translator {
namespace spangres {

using ::google::spanner::emulator::backend::
    kCloudSpannerEmulatorFunctionCatalogName;
using ::google::spanner::emulator::backend::FunctionCatalog;
using ::google::spanner::emulator::backend::Schema;

namespace {

class PGEmulatorParserTest : public ::testing::Test {
 protected:
  void SetUp() override {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        extra_arena_,
        MemoryContextPGArena::Init(/*memory_reservation_manager=*/nullptr));
    type_factory_ = std::make_unique<googlesql::TypeFactory>();

    // Create a dummy schema for the emulator catalog with POSTGRESQL dialect.
    // This is required for POSTGRESQL functions to be registered.
    schema_ = std::make_unique<Schema>(
        /*graph=*/
        google::spanner::emulator::backend::SchemaGraph::CreateEmpty(),
        /*proto_bundle=*/
        google::spanner::emulator::backend::ProtoBundle::CreateEmpty(),
        /*dialect=*/
        google::spanner::emulator::backend::database_api::
            DatabaseDialect::POSTGRESQL,
        /*database_id=*/"test_db"
    );
  }

  std::unique_ptr<interfaces::PGArena> extra_arena_ = nullptr;
  std::unique_ptr<googlesql::TypeFactory> type_factory_;
  googlesql::AnalyzerOptions analyzer_options_ =
      test::GetPGEmulatorTestAnalyzerOptions();
  std::unique_ptr<Schema> schema_;
};

TEST_F(PGEmulatorParserTest, ParseAndAnalyzePostgreSQL) {
  std::unique_ptr<googlesql::EnumerableCatalog> catalog =
      test::GetEmulatorCatalog();
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<const googlesql::AnalyzerOutput> output,
      ParseAndAnalyzePostgreSQL(
          "select 1234567890123", catalog.get(), analyzer_options_,
          type_factory_.get(),
          std::make_unique<FunctionCatalog>(
              type_factory_.get(), kCloudSpannerEmulatorFunctionCatalogName,
              schema_.get())));
}

TEST_F(PGEmulatorParserTest, TranslateTableLevelExpression) {
  googlesql::SimpleTable simple_table("T");
  ABSL_CHECK_OK(simple_table.AddColumn(
      new googlesql::SimpleColumn("T", "K", type_factory_->get_int64()), true));

  googlesql::SimpleCatalog catalog("pg simple catalog");
  catalog.AddTable(&simple_table);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      postgres_translator::interfaces::ExpressionTranslateResult result,
      TranslateTableLevelExpression(
          "\"K\" > 0", "T", catalog, analyzer_options_, type_factory_.get(),
          std::make_unique<FunctionCatalog>(
              type_factory_.get(), kCloudSpannerEmulatorFunctionCatalogName,
              schema_.get())));
}

TEST_F(PGEmulatorParserTest, TranslateQueryInView) {
  googlesql::SimpleTable simple_table("T");
  ABSL_CHECK_OK(simple_table.AddColumn(
      new googlesql::SimpleColumn("T", "K", type_factory_->get_int64()),
      /*is_owned=*/true));

  googlesql::SimpleCatalog catalog("pg simple catalog");
  catalog.AddTable(&simple_table);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      postgres_translator::interfaces::ExpressionTranslateResult result,
      TranslateQueryInView(
          R"(SELECT "K" FROM "T")", catalog, analyzer_options_,
          type_factory_.get(),
          std::make_unique<FunctionCatalog>(
              type_factory_.get(), kCloudSpannerEmulatorFunctionCatalogName,
              schema_.get())));
}

TEST_F(PGEmulatorParserTest, TranslateFunctionBody) {
  googlesql::SimpleCatalog catalog("pg simple catalog");

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      postgres_translator::interfaces::ExpressionTranslateResult result,
      TranslateFunctionBody(
          R"(CREATE FUNCTION foo() RETURNS INT RETURN 1)", catalog,
          analyzer_options_, type_factory_.get(),
          std::make_unique<FunctionCatalog>(
              type_factory_.get(), kCloudSpannerEmulatorFunctionCatalogName,
              schema_.get())));
}

TEST_F(PGEmulatorParserTest, UpdateFromUpdatesLatestSchema) {
  auto updated_schema = std::make_unique<Schema>(
      google::spanner::emulator::backend::SchemaGraph::CreateEmpty(),
      google::spanner::emulator::backend::ProtoBundle::CreateEmpty(),
      google::spanner::emulator::backend::database_api::DatabaseDialect::
          POSTGRESQL,
      "updated_db");

  EmulatorBuiltinFunctionCatalog target(std::make_unique<FunctionCatalog>(
      type_factory_.get(), kCloudSpannerEmulatorFunctionCatalogName,
      schema_.get()));
  EmulatorBuiltinFunctionCatalog source(std::make_unique<FunctionCatalog>(
      type_factory_.get(), kCloudSpannerEmulatorFunctionCatalogName,
      updated_schema.get()));

  EXPECT_EQ(target.GetLatestSchema(), schema_.get());
  EngineBuiltinFunctionCatalog& target_base = target;
  target_base.UpdateFrom(source);
  EXPECT_EQ(target.GetLatestSchema(), updated_schema.get());

  // Updating from a non-emulator catalog implementation must be a safe no-op.
  StubBuiltinFunctionCatalog stub_source(analyzer_options_.language());
  target_base.UpdateFrom(stub_source);
  EXPECT_EQ(target.GetLatestSchema(), updated_schema.get());
}

}  // namespace

}  // namespace spangres
}  // namespace postgres_translator

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
