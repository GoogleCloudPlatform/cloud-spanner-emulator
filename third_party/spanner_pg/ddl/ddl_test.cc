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

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "googlesql/base/logging.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "absl/container/flat_hash_set.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "backend/schema/ddl/operations.pb.h"
#include "third_party/spanner_pg/ddl/ddl_test_helper.h"
#include "third_party/spanner_pg/ddl/ddl_translator.h"
#include "third_party/spanner_pg/ddl/spangres_schema_printer.h"
#include "third_party/spanner_pg/ddl/translation_utils.h"
#include "third_party/spanner_pg/interface/parser_interface.h"
#include "third_party/spanner_pg/interface/parser_output.h"
#include "third_party/spanner_pg/interface/pg_arena.h"
#include "third_party/spanner_pg/shims/memory_context_pg_arena.h"
#include "third_party/spanner_pg/src/include/nodes/nodes.h"
#include "third_party/spanner_pg/src/include/nodes/parsenodes.h"
#include "third_party/spanner_pg/src/include/nodes/pg_list.h"
#include "google/protobuf/text_format.h"

namespace postgres_translator::spangres {
namespace {

using ::google::spanner::emulator::backend::ddl::DDLStatementList;
using ::testing::ElementsAre;
using ::testing::SizeIs;
using ::googlesql_base::testing::IsOkAndHolds;
using ::googlesql_base::testing::StatusIs;

class DdlTest : public testing::Test {
 protected:
  DdlTestHelper base_helper_;
};

// Compare identifier quoting done by direct deparser against original PG.
void CheckIdentifierQuoting(const std::string& identifier) {
  std::string quoted = internal::QuoteIdentifier(identifier);
  ABSL_LOG(INFO) << "Quoted identifier <" << identifier << ">=<" << quoted << ">";
  EXPECT_EQ(quoted, quote_identifier(identifier.c_str()))
      << "Identifier quoting is invalid for identifier '" << identifier << "'";
}

// Compare string literal quoting done by direct deparser against original PG.
void CheckStringLiteralQuoting(const std::string& str) {
  StringInfo buf = makeStringInfo();
  simple_quote_literal(buf, str.c_str());
  std::string quoted = internal::QuoteStringLiteral(str);
  ABSL_LOG(INFO) << "Quoted literal <" << str << ">=<" << quoted << ">";
  EXPECT_EQ(quoted, buf->data)
      << "String literal quoting is invalid for literal '" << str << "'";
}

TEST_F(DdlTest, NoStatement) {
  std::string input = " ";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  GOOGLESQL_ASSERT_OK(parsed_statements.global_status());
  ASSERT_EQ(parsed_statements.output().size(), 1);

  EXPECT_THAT(
      base_helper_.Translator()->Translate(parsed_statements),
      StatusIs(absl::StatusCode::kInvalidArgument, "No statement found."));
}

TEST_F(DdlTest, DisabledNullsOrderingInvalidInput) {
  const std::string input =
      "CREATE INDEX nulls_test_idx ON Nulls ("
      "f1 DESC NULLS FIRST,"
      "f2 ASC NULLS LAST"
      ")";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_nulls_ordering = false});

  EXPECT_THAT(
      statements,
      StatusIs(
          absl::StatusCode::kFailedPrecondition,
          "<DESC NULLS FIRST> is not supported in <CREATE INDEX> statement."));
}

TEST_F(DdlTest, DisableDateType) {
  const std::string input =
      "CREATE Table users(id BIGINT PRIMARY KEY, unsupp DATE);";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                          {.enable_date_type = false});

  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                                        "Type <date> is not supported."));
}

TEST_F(DdlTest, DisablePgJsonbType) {
  const std::string input =
      "CREATE Table users(id BIGINT PRIMARY KEY, unsupp JSONB);";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                          {.enable_jsonb_type = false});

  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                                        "Type <jsonb> is not supported."));
}

TEST_F(DdlTest, DisableIntervalType) {
  const std::string input =
      "CREATE Table users(id BIGINT PRIMARY KEY, unsupp INTERVAL);";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_interval_type = false});

  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "Column of type <interval> is not supported."));
}

TEST_F(DdlTest, DisableUUIDType) {
  const std::string input = "CREATE Table users(id UUID PRIMARY KEY);";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_uuid_type = false});

  EXPECT_THAT(statements, StatusIs(absl::StatusCode::kFailedPrecondition,
                                   "Type <uuid> is not supported."));
}

TEST_F(DdlTest, UnsupportedColumnCompression) {
  const std::string input =
      "CREATE TABLE users(id BIGINT PRIMARY KEY, val TEXT COMPRESSION pglz);";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements, {});

  EXPECT_THAT(statements, StatusIs(absl::StatusCode::kInvalidArgument,
                                   "Column compression is not supported."));
}

TEST_F(DdlTest, DisableAnalyze) {
  const std::string input = "ANALYZE;";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_analyze = false});

  EXPECT_THAT(statements, StatusIs(
                              absl::StatusCode::kFailedPrecondition,
                              "<ANALYZE> statement is not supported."));
}

TEST_F(DdlTest, DisableCreateFunction) {
  const std::string input = "CREATE FUNCTION test() RETURNS integer RETURN 1";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);
  ABSL_CHECK_OK(parsed_statements.output().front());

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_create_function = false});

  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "<CREATE FUNCTION> statement is not supported."));
}

TEST_F(DdlTest, DisableCreateView) {
  const std::string input = "CREATE VIEW test AS SELECT 1";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_create_view = false});

  EXPECT_THAT(statements, StatusIs(
                              absl::StatusCode::kFailedPrecondition,
                              "<CREATE VIEW> statement is not supported."));
}

TEST_F(DdlTest, UnsupportedDropTypeDomain) {
  const std::string input = "DROP DOMAIN admin";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_create_view = false});

  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       testing::HasSubstr("<DROP DOMAIN> is not supported.")));
}

// For unsupported by Spangres statements SchemaPrinter should error out
TEST_F(DdlTest, UnsupportedCreateFunctionStatement) {
  google::spanner::emulator::backend::ddl::DDLStatement input;
  auto create_function = input.mutable_create_function();
  create_function->set_function_name("Test");
  create_function->set_function_kind(google::spanner::emulator::backend::ddl::Function::VIEW);
  create_function->set_sql_security(
      google::spanner::emulator::backend::ddl::Function::UNSPECIFIED_SQL_SECURITY);
  EXPECT_THAT(
      base_helper_.SchemaPrinter()->PrintDDLStatement(input),
      StatusIs(absl::StatusCode::kInternal,
               testing::HasSubstr(
                   "Only security_invoker={true,false} are supported.")));
}

// Certain SDL options should be ignored by the schema printer. CREATE DATABASE
// should be printed only when no group settings present.
TEST_F(DdlTest, PrintCreateDatabase) {
  google::spanner::emulator::backend::ddl::DDLStatementList input;
  google::spanner::emulator::backend::ddl::CreateDatabase* create_stmt =
      input.add_statement()->mutable_create_database();

  create_stmt->set_db_name("test_db");
  absl::StatusOr<std::vector<std::string>> result =
      base_helper_.SchemaPrinter()->PrintDDLStatements(input);
  GOOGLESQL_ASSERT_OK(result);
  ASSERT_EQ(result->size(), 1);
  EXPECT_EQ(result->at(0), "CREATE DATABASE test_db");
}

TEST_F(DdlTest, PrintingDefaultOrderedPrimaryKeys) {
  google::spanner::emulator::backend::ddl::DDLStatementList input;
  google::spanner::emulator::backend::ddl::CreateTable* create_stmt =
      input.add_statement()->mutable_create_table();
  google::spanner::emulator::backend::ddl::ColumnDefinition* column = create_stmt->add_column();
  column->set_column_name("id");
  column->set_type(google::spanner::emulator::backend::ddl::ColumnDefinition::INT64);

  google::spanner::emulator::backend::ddl::KeyPartClause* key_part = create_stmt->add_primary_key();
  key_part->set_key_name("id");
  key_part->set_order(google::spanner::emulator::backend::ddl::KeyPartClause::ASC_NULLS_LAST);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::vector<std::string> printed,
                       base_helper_.SchemaPrinter()->PrintDDLStatements(input));
  ASSERT_EQ(printed.size(), 1);
  EXPECT_EQ(printed[0],
            "CREATE TABLE \"\" (\n  id bigint,\n  PRIMARY KEY(id)\n)");
}

// The schema printing is allowing a primary key to have KeyPartClause::DESC.
TEST_F(DdlTest, DISABLED_ErrorPrintingOrderedPrimaryKeys) {
  // clang-format on
  google::spanner::emulator::backend::ddl::DDLStatementList input;
  google::spanner::emulator::backend::ddl::CreateTable* create_stmt =
      input.add_statement()->mutable_create_table();
  google::spanner::emulator::backend::ddl::ColumnDefinition* column = create_stmt->add_column();
  column->set_column_name("id");
  column->set_type(google::spanner::emulator::backend::ddl::ColumnDefinition::INT64);

  google::spanner::emulator::backend::ddl::KeyPartClause* key_part = create_stmt->add_primary_key();
  key_part->set_key_name("id");
  key_part->set_order(google::spanner::emulator::backend::ddl::KeyPartClause::DESC);

  EXPECT_THAT(
      base_helper_.SchemaPrinter()->PrintDDLStatements(input),
      StatusIs(absl::StatusCode::kFailedPrecondition,
               "Non-default ordering is not supported for primary keys."));
}

TEST(TranslationUtilsTest, QuoteIdentifier) {
  // Memory arena is required for PG quote_identifier to allocate against.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::unique_ptr<interfaces::PGArena> arena,
                       MemoryContextPGArena::Init(nullptr));

  CheckIdentifierQuoting("");
  CheckIdentifierQuoting("users");
  CheckIdentifierQuoting("Users");
  CheckIdentifierQuoting("uSers");
  CheckIdentifierQuoting("u\"ser\"s");
  CheckIdentifierQuoting("u\"\"\"ser\"\"s");
  CheckIdentifierQuoting("0users");
  // RESERVED_KEYWORD
  CheckIdentifierQuoting("all");
  // COL_NAME_KEYWORD
  CheckIdentifierQuoting("bigint");
  // TYPE_FUNC_NAME_KEYWORD
  CheckIdentifierQuoting("collation");
  // UNRESERVED_KEYWORD
  CheckIdentifierQuoting("action");
}

TEST(TranslationUtilsTest, QuoteStringLiteral) {
  // Memory arena is required for PG simple_quote_literal to allocate against.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::unique_ptr<interfaces::PGArena> arena,
                       MemoryContextPGArena::Init(nullptr));

  CheckStringLiteralQuoting("");
  CheckStringLiteralQuoting("simple string");
  CheckStringLiteralQuoting("string\nwith\nnewlines");
  CheckStringLiteralQuoting("string\\with\\backslashes");
  CheckStringLiteralQuoting("string'that'needs'escaping");
  CheckStringLiteralQuoting("string\"with\"double\"quotes");
}

// Setting the TTL time parsing is not supported in the emulator.
TEST_F(DdlTest, TTLDayBoundary) {
  const std::string input =
      "CREATE TABLE ttl_table (id bigint PRIMARY KEY) TTL INTERVAL '5 days' "
      "ON id";

  // First make sure things parse OK, which they should
  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  GOOGLESQL_EXPECT_OK(parsed_statements.global_status());
  EXPECT_EQ(parsed_statements.output().size(), 1);

  // Translate the parse tree to an SDL proto, which should work.
  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_create_view = false});
  EXPECT_TRUE(statements.ok());
}

void ArrayJsonbBlockOptionTest(const DdlTestHelper& test_helper,
                               const std::string& input) {
  // First make sure things parse OK, which they should.
  interfaces::ParserBatchOutput parsed_statements =
      test_helper.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  GOOGLESQL_ASSERT_OK(parsed_statements.global_status());
  EXPECT_EQ(parsed_statements.output().size(), 1);

  // When enable_array_jsonb_type is disabled, the translation should fail.
  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      test_helper.Translator()->Translate(
          parsed_statements,
          {.enable_jsonb_type = true, .enable_array_jsonb_type = false});
  EXPECT_THAT(
      statements.status(),
      StatusIs(absl::StatusCode::kFailedPrecondition,
               testing::HasSubstr("Type Array of <jsonb> is not supported")));

  // When enable_array_jsonb_type is enabled, the translation should success.
  statements = test_helper.Translator()->Translate(
      parsed_statements,
      {.enable_jsonb_type = true, .enable_array_jsonb_type = true});
  GOOGLESQL_EXPECT_OK(statements);
}

TEST_F(DdlTest, ArrayJsonbBlock) {
  // <CREATE> and <INSERT> are two kind of statements which require checking
  // the flag to block the accessing of the jsonb[] type if it is not enabled.
  ArrayJsonbBlockOptionTest(
      base_helper_,
      "CREATE TABLE jsonb_table (id bigint PRIMARY KEY, jsonb_v jsonb[])");
  ArrayJsonbBlockOptionTest(
      base_helper_, "Alter TABLE jsonb_teat Add column jsonb_v jsonb[]");
}

TEST_F(DdlTest, DisableCreateChangeStream) {
  const std::string input = "CREATE CHANGE STREAM change_stream FOR table1";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_change_streams = false});

  EXPECT_THAT(statements,
              StatusIs(
                  absl::StatusCode::kFailedPrecondition,
                  "<CREATE CHANGE STREAM> statement is not supported."));
}

TEST_F(DdlTest, DisableChangeStreamModTypeFilter) {
  const std::string input =
      "CREATE CHANGE STREAM change_stream FOR table1 WITH ( exclude_insert = "
      "true, exclude_update = false, exclude_delete = null)";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(
          parsed_statements,
          {.enable_change_streams = true,
           .enable_change_streams_mod_type_filter_options = false});
  EXPECT_THAT(statements, StatusIs(
                              absl::StatusCode::kFailedPrecondition,
                              "Options exclude_insert, exclude_update, and "
                              "exclude_delete are not supported yet."));
}

TEST_F(DdlTest, DisableChangeStreamTtlDeletesFilter) {
  const std::string input =
      "CREATE CHANGE STREAM change_stream FOR table1 WITH ( "
      "exclude_ttl_deletes = true)";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(
          parsed_statements,
          {.enable_change_streams = true,
           .enable_change_streams_ttl_deletes_filter_option = false});
  EXPECT_THAT(statements,
              StatusIs(
                  absl::StatusCode::kFailedPrecondition,
                  "Option exclude_ttl_deletes is not supported yet."));
}

TEST_F(DdlTest, DisableChangeStreamAllowTxnExclusion) {
  const std::string input =
      "CREATE CHANGE STREAM change_stream_txn_exclusion9 FOR table1 WITH ( "
      "allow_txn_exclusion = true)";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(
          parsed_statements,
          {.enable_change_streams = true,
           .enable_change_streams_allow_txn_exclusion_option = false});
  EXPECT_THAT(statements,
              StatusIs(
                  absl::StatusCode::kFailedPrecondition,
                  "Option allow_txn_exclusion is not supported yet."));
}

TEST_F(DdlTest, DisableChangeStreamIfNotExists) {
  const std::string input =
      "CREATE CHANGE STREAM IF NOT EXISTS change_stream FOR table1";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(
          parsed_statements,
          {.enable_change_streams = true,
           .enable_change_streams_if_not_exists = false});
  EXPECT_THAT(statements, StatusIs(absl::StatusCode::kFailedPrecondition,
                                   "<IF NOT EXISTS> clause is not supported in "
                                   "<CREATE CHANGE STREAM> statement."));
}

TEST_F(DdlTest, DisableDropChangeStreamIfExists) {
  const std::string input =
      "DROP CHANGE STREAM IF EXISTS change_stream";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(
          parsed_statements, {.enable_if_not_exists = true,
                              .enable_change_streams = true,
                              .enable_change_streams_if_not_exists = false});
  EXPECT_THAT(statements, StatusIs(absl::StatusCode::kFailedPrecondition,
                                   "<IF EXISTS> clause is not supported by "
                                   "<DROP CHANGE STREAM> statement."));
}

TEST_F(DdlTest, DisableChangeStreamPartitionModeOption) {
  const std::string input =
      "CREATE CHANGE STREAM ChangeStream FOR table1 WITH (partition_mode = "
      "'MUTABLE_KEY_RANGE')";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(
          parsed_statements,
          {.enable_change_streams = true,
           .enable_change_streams_partition_mode_option = false});
  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "Option partition_mode is not supported yet."));
}

TEST_F(DdlTest, DisableChangeStreamPerPlacementTvfOption) {
  const std::string input =
      "CREATE CHANGE STREAM ChangeStream FOR table1 WITH (per_placement_tvf = "
      "true)";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(
          parsed_statements,
          {.enable_change_streams = true,
           .enable_change_streams_per_placement_tvf_option = false});
  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "Option per_placement_tvf is not supported yet."));
}

TEST_F(DdlTest, CreateDatabaseForEmulator) {
  const std::string input = "CREATE DATABASE test_db";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList>
      statements =
          base_helper_.Translator()->TranslateForEmulator(parsed_statements);

  EXPECT_TRUE(statements.ok());
  EXPECT_THAT(statements->statement().size(), 1);
  EXPECT_THAT(statements->statement().at(0).create_database().db_name(),
              "test_db");
}

TEST_F(DdlTest, DisableAlterChangeStream) {
  const std::string input = "ALTER CHANGE STREAM change_stream SET FOR table1";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_change_streams = false});

  EXPECT_THAT(statements,
              StatusIs(
                  absl::StatusCode::kFailedPrecondition,
                  "<ALTER CHANGE STREAM> statement is not supported."));
}

TEST_F(DdlTest, DisableDropChangeStream) {
  const std::string input = "DROP CHANGE STREAM change_stream";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_change_streams = false});

  EXPECT_THAT(statements,
              StatusIs(
                  absl::StatusCode::kFailedPrecondition,
                  "<DROP CHANGE STREAM> statement is not supported."));
}

TEST_F(DdlTest, DisableDropFunction) {
  const std::string input = "DROP FUNCTION foo";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_create_function = false});

  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "<DROP FUNCTION> statement is not supported."));
}

TEST_F(DdlTest, DisableCreatePlacement) {
  const std::string input =
      "CREATE PLACEMENT placement WITH (instance_partition = "
      "'instance_partition')";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_data_placement = false});

  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "<CREATE PLACEMENT> statement is not supported."));
}

TEST_F(DdlTest, DisableAlterPlacement) {
  const std::string input =
      "ALTER PLACEMENT placement SET (instance_partition = "
      "'instance_partition', default_leader = 'default_leader')";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_data_placement = false});

  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "<ALTER PLACEMENT> statement is not supported."));
}

TEST_F(DdlTest, DisableDropPlacement) {
  const std::string input = "DROP PLACEMENT placement";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_data_placement = false});

  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "<DROP PLACEMENT> statement is not supported."));
}

TEST_F(DdlTest, DisablePlacementKeyConstraint) {
  const std::string input =
      "CREATE TABLE Users ("
      "  UserId BIGINT NOT NULL,"
      "  Location TEXT NOT NULL PLACEMENT KEY,"
      "  PRIMARY KEY (UserId))";
  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_data_placement = false});

  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "<PLACEMENT KEY> constraint type is not supported."));
}

TEST_F(DdlTest, DisableHiddenColumnConstraint) {
  const std::string input =
      "CREATE TABLE Users ("
      "  UserId BIGINT NOT NULL,"
      "  Secret TEXT NOT NULL HIDDEN,"
      "  PRIMARY KEY (UserId))";
  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_hidden_column = false});

  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "<HIDDEN> constraint type is not supported."));
}

TEST_F(DdlTest, DisableDatabaseOptionCloudOptInDataplacementPreview) {
  const std::string input =
      "ALTER DATABASE TestDatabase "
      "  SET spanner.opt_in_dataplacement_preview = TRUE";
  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(
          parsed_statements, {.enable_opt_in_dataplacement_preview = false});

  EXPECT_THAT(
      statements,
      StatusIs(absl::StatusCode::kFailedPrecondition,
               "Database option <spanner.opt_in_dataplacement_preview> "
               "is not supported."));
}

TEST_F(DdlTest, DisableDatabaseOptionAutoManagedRootPlacementTableName) {
  const std::string input =
      "ALTER DATABASE TestDatabase "
      "  SET spanner.auto_managed_root_placement_table_name = "
      "'SPANNER_PLACEMENT'";
  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(
          parsed_statements,
          {.enable_auto_managed_root_placement_table_name = false});

  EXPECT_THAT(
      statements,
      StatusIs(
          absl::StatusCode::kFailedPrecondition,
          "Database option <spanner.auto_managed_root_placement_table_name> "
          "is not supported."));
}

TEST_F(DdlTest, DisableDatabaseOptionPerPlacementRoutingMetadata) {
  const std::string input =
      "ALTER DATABASE TestDatabase "
      "  SET spanner.per_placement_routing_metadata = TRUE";
  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(
          parsed_statements,
          {.enable_per_placement_routing_metadata = false});

  EXPECT_THAT(
      statements,
      StatusIs(
          absl::StatusCode::kFailedPrecondition,
          "Database option <spanner.per_placement_routing_metadata> "
          "is not supported."));
}

TEST_F(DdlTest, AlterDatabaseBooleanOptionWithNonStringValueFails) {
  for (const std::string& input : {
           "ALTER DATABASE TestDatabase "
           "  SET spanner.per_placement_routing_metadata = 0",
           "ALTER DATABASE TestDatabase "
           "  SET spanner.per_placement_routing_metadata = 1.5",
           "ALTER DATABASE TestDatabase "
           "  SET spanner.opt_in_dataplacement_preview = 1",
           "ALTER DATABASE TestDatabase "
           "  SET spanner.opt_in_dataplacement_preview = 1.5",
       }) {
    interfaces::ParserBatchOutput parsed_statements =
        base_helper_.Parser()->ParseBatch(
            interfaces::ParserParamsBuilder(input).Build());
    ABSL_CHECK_OK(parsed_statements.global_status());
    ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

    EXPECT_THAT(
        base_helper_.Translator()->Translate(
            parsed_statements,
            {.enable_opt_in_dataplacement_preview = true,
             .enable_per_placement_routing_metadata = true}),
        StatusIs(
            absl::StatusCode::kFailedPrecondition,
            testing::MatchesRegex(
                "Unsupported option value for <.+> in <ALTER DATABASE> "
                "statement\\.")))
        << "input: " << input;
  }
}

TEST_F(DdlTest, DisableCreateSearchIndex) {
  const std::string input =
      "CREATE SEARCH INDEX index_name ON table_name (token_columns)";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_search_index = false});

  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "<CREATE SEARCH INDEX> statement is not supported."));
}

TEST_F(DdlTest, CreateSearchIndexWithExpressionFails) {
  for (const std::string& input : std::vector<std::string>{
           "CREATE SEARCH INDEX index_name ON table_name ((token_columns))",
           "CREATE SEARCH INDEX index_name ON table_name "
           "(lower(token_columns))",
           "CREATE SEARCH INDEX index_name ON table_name (token_columns) "
           "INCLUDE ((col1))",
           "CREATE SEARCH INDEX index_name ON table_name (token_columns) "
           "INCLUDE (lower(col1))",
       }) {
    interfaces::ParserBatchOutput parsed_statements =
        base_helper_.Parser()->ParseBatch(
            interfaces::ParserParamsBuilder(input).Build());
    ABSL_CHECK_OK(parsed_statements.global_status());
    ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

    absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
        base_helper_.Translator()->Translate(parsed_statements,
                                             {.enable_search_index = true});

    EXPECT_THAT(
        statements,
        StatusIs(
            absl::StatusCode::kFailedPrecondition,
            "Expressions are not supported in <CREATE SEARCH INDEX> "
            "statement."))
        << "input: " << input;
  }
}

TEST_F(DdlTest, DisableDropSearchIndex) {
  const std::string input = "DROP SEARCH INDEX index_name";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_search_index = false});

  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "<DROP SEARCH INDEX> statement is not supported."));
}

TEST_F(DdlTest, DisableCreateQueue) {
  const std::string input =
      "CREATE QUEUE q1 (id bigint PRIMARY KEY, \"Payload\" bytea NOT NULL)";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_queue = false});

  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "<CREATE QUEUE> statement is not supported."));
}

TEST_F(DdlTest, DisableDropQueue) {
  const std::string input = "DROP QUEUE q1";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_queue = false});

  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "<DROP QUEUE> statement is not supported."));
}

TEST_F(DdlTest, DisableQueuePerPlacementTvfOption) {
  const std::string input =
      "CREATE QUEUE q1 (id bigint PRIMARY KEY, \"Payload\" bytea NOT NULL) "
      "WITH (per_placement_tvf = true)";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(
          parsed_statements, {.enable_queue = true,
                              .enable_queues_per_placement_tvf_option = false});
  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "Option per_placement_tvf is not supported yet."));
}

TEST_F(DdlTest, DisableAlterQueuePerPlacementTvfOption) {
  const std::string input =
      "ALTER QUEUE q1 SET OPTIONS (per_placement_tvf = true)";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(
          parsed_statements, {.enable_queue = true,
                              .enable_queues_per_placement_tvf_option = false});
  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "Option per_placement_tvf is not supported yet."));
}

TEST_F(DdlTest, DisableQueueTrafficControlOptions) {
  const std::string input =
      "CREATE QUEUE q1 (id bigint PRIMARY KEY, \"Payload\" bytea NOT NULL) "
      "WITH (disable_send = true)";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(
          parsed_statements, {.enable_queue = true,
                              .enable_queue_traffic_control_options = false});
  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "Option disable_send is not supported yet."));
}

TEST_F(DdlTest, DisableAlterQueueTrafficControlOptions) {
  const std::string input =
      "ALTER QUEUE q1 SET OPTIONS (disable_delivery = true)";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(
          parsed_statements, {.enable_queue = true,
                              .enable_queue_traffic_control_options = false});
  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "Option disable_delivery is not supported yet."));
}

TEST_F(DdlTest, RejectAlterQueueIfExist) {
  const std::string input =
      "ALTER QUEUE IF EXISTS q1 SET OPTIONS (per_placement_tvf = true)";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());

  // Since IF EXISTS was removed from gram.y, this should be a syntax error
  // (INVALID_ARGUMENT).
  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_queue = true});
  EXPECT_THAT(
      statements,
      StatusIs(absl::StatusCode::kInvalidArgument,
               testing::HasSubstr("syntax error at or near \"EXISTS\"")));
}

TEST_F(DdlTest, DisableCreateLocalityGroup) {
  const std::string input =
      "CREATE LOCALITY GROUP lg";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_locality_groups = false});

  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "<CREATE LOCALITY GROUP> statement is not supported."));
}

TEST_F(DdlTest, DisableDropLocalityGroup) {
  const std::string input = "DROP LOCALITY GROUP lg";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_locality_groups = false});

  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "<DROP LOCALITY GROUP> statement is not supported."));
}

TEST_F(DdlTest, DisableAlterLocalityGroup) {
  const std::string input = "ALTER LOCALITY GROUP lg STORAGE 'hdd'";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_locality_groups = false});

  EXPECT_THAT(statements,
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "<ALTER LOCALITY GROUP> statement is not supported."));
}

TEST_F(DdlTest, DisableAlterTableSetLocalityGroup) {
  const std::string input = "ALTER TABLE t SET LOCALITY GROUP lg";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_locality_groups = false});

  EXPECT_THAT(
      statements,
      StatusIs(
          absl::StatusCode::kFailedPrecondition,
          "<ALTER TABLE ... SET LOCALITY GROUP> statement is not supported."));
}

TEST_F(DdlTest, DisableAlterColumnSetLocalityGroup) {
  const std::string input =
      "ALTER TABLE t ALTER COLUMN c SET LOCALITY GROUP lg";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_locality_groups = false});

  EXPECT_THAT(
      statements,
      StatusIs(
          absl::StatusCode::kFailedPrecondition,
          "<ALTER TABLE ... SET LOCALITY GROUP> statement is not supported."));
}

TEST_F(DdlTest, DisableTableLevelLocalityGroupOnCreateTable) {
  const std::string input =
      R"sql(
        CREATE TABLE Users (
          id bigint PRIMARY KEY,
          abc varchar NOT NULL
        ) LOCALITY GROUP lg_2
      )sql";
  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_locality_groups = false});

  EXPECT_THAT(
      statements,
      StatusIs(
          absl::StatusCode::kFailedPrecondition,
          "<CREATE TABLE ... SET LOCALITY GROUP> statement is not supported."));
}

TEST_F(DdlTest, DisableColumnLevelLocalityGroupOnCreateTable) {
  const std::string input =
      R"sql(
        CREATE TABLE Users (
          id bigint PRIMARY KEY,
          abc varchar NOT NULL LOCALITY GROUP lg
        )
      )sql";
  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_locality_groups = false});

  EXPECT_THAT(
      statements,
      StatusIs(
          absl::StatusCode::kFailedPrecondition,
          "<CREATE TABLE ... SET LOCALITY GROUP> statement is not supported."));
}

TEST_F(DdlTest, DisableTableLevelColumnarPolicyOnCreateTable) {
  const std::string input =
      R"sql(
        CREATE TABLE Users (
          id bigint PRIMARY KEY,
          abc varchar NOT NULL
        ) COLUMNAR POLICY enabled
      )sql";
  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_columnar_policy = false});

  EXPECT_THAT(statements, StatusIs(absl::StatusCode::kFailedPrecondition,
                                   "<CREATE TABLE ... SET COLUMNAR POLICY> "
                                   "statement is not supported."));
}

TEST_F(DdlTest, DisableAlterTableSetColumnarPolicy) {
  const std::string input = "ALTER TABLE t SET COLUMNAR POLICY enabled";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_columnar_policy = false});

  EXPECT_THAT(
      statements,
      StatusIs(
          absl::StatusCode::kFailedPrecondition,
          "<ALTER TABLE ... SET COLUMNAR POLICY> statement is not supported."));
}

TEST_F(DdlTest, DisableColumnarPolicyOnCreateIndex) {
  const std::string input =
      R"sql(
        CREATE INDEX my_index ON Users (id) COLUMNAR POLICY enabled
      )sql";
  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_columnar_policy = false});

  EXPECT_THAT(statements, StatusIs(absl::StatusCode::kFailedPrecondition,
                                   "<CREATE INDEX ... SET COLUMNAR POLICY> "
                                   "statement is not supported."));
}

TEST_F(DdlTest, PrintDDLStatementForEmulator) {
  google::protobuf::TextFormat::Parser parser;
  google::spanner::emulator::backend::ddl::DDLStatement ddl;
  ASSERT_TRUE(parser.ParseFromString(
      R"pb(
        create_table {
          table_name: "users"
          column { column_name: "user_id" type: INT64 not_null: true }
          column { column_name: "name" type: STRING }
          primary_key { key_name: "user_id" }
        }
      )pb",
      &ddl));

  absl::StatusOr<std::vector<std::string>> result =
      base_helper_.SchemaPrinter()->PrintDDLStatementForEmulator(ddl);
  ASSERT_THAT(result, googlesql_base::testing::IsOkAndHolds(
                          testing::ElementsAre("CREATE TABLE users (\n"
                                               "  user_id bigint NOT NULL,\n"
                                               "  name character varying,\n"
                                               "  PRIMARY KEY(user_id)\n"
                                               ")")));
}

TEST_F(DdlTest, PrintTypeForEmulator) {
  google::protobuf::TextFormat::Parser parser;
  google::spanner::emulator::backend::ddl::ColumnDefinition column;
  ASSERT_TRUE(parser.ParseFromString(
      R"pb(
        column_name: "user_id" type: INT64 not_null: true
      )pb",
      &column));

  absl::StatusOr<std::string> result =
      base_helper_.SchemaPrinter()->PrintTypeForEmulator(column);
  ASSERT_THAT(result, googlesql_base::testing::IsOkAndHolds("bigint"));
}

TEST_F(DdlTest, PrintRowDeletionPolicyForEmulator) {
  google::protobuf::TextFormat::Parser parser;
  google::spanner::emulator::backend::ddl::RowDeletionPolicy policy;
  ASSERT_TRUE(parser.ParseFromString(
      R"pb(
        column_name: "user_id"
        older_than { count: 7 unit: DAYS }
      )pb",
      &policy));

  absl::StatusOr<std::string> result =
      base_helper_.SchemaPrinter()->PrintRowDeletionPolicyForEmulator(policy);
  ASSERT_THAT(result,
              googlesql_base::testing::IsOkAndHolds("INTERVAL '7 DAYS' ON user_id"));
}

TEST_F(DdlTest, DisableDefaultTimeZone) {
  const std::string input =
      "ALTER DATABASE TestDatabase SET spanner.default_time_zone = 'UTC'";
  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  EXPECT_THAT(base_helper_.Translator()->Translate(
                  parsed_statements, {.enable_default_time_zone = false}),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "Database option <spanner.default_time_zone> "
                       "is not supported."));
}

TEST_F(DdlTest, EnableDefaultTimeZone) {
  const std::string input =
      "ALTER DATABASE TestDatabase SET spanner.default_time_zone = 'UTC'";
  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements,
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_default_time_zone = true}));
  ASSERT_THAT(statements->statement(), SizeIs(1));
  ASSERT_THAT(statements->statement(0).alter_database().set_options().options(),
              SizeIs(1));
  EXPECT_EQ(statements->statement(0)
                .alter_database()
                .set_options()
                .options(0)
                .option_name(),
            "spanner.internal.cloud_default_time_zone");
  EXPECT_EQ(statements->statement(0)
                .alter_database()
                .set_options()
                .options(0)
                .string_value(),
            "UTC");
}

TEST_F(DdlTest, InvalidDefaultTimeZone) {
  for (const std::string& input : {
           "ALTER DATABASE TestDatabase SET spanner.default_time_zone = "
           "'invalid_name'",
           "ALTER DATABASE TestDatabase SET spanner.default_time_zone = ''",
           "ALTER DATABASE TestDatabase SET spanner.default_time_zone = "
           "'file:America/Los_Angeles'",
           "ALTER DATABASE TestDatabase SET spanner.default_time_zone = "
           "'America/./Los_Angeles'",
           "ALTER DATABASE TestDatabase SET spanner.default_time_zone = "
           "'/usr/share/zoneinfo/UTC'",
       }) {
    interfaces::ParserBatchOutput parsed_statements =
        base_helper_.Parser()->ParseBatch(
            interfaces::ParserParamsBuilder(input).Build());
    ABSL_CHECK_OK(parsed_statements.global_status());
    ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

    EXPECT_THAT(base_helper_.Translator()->Translate(
                    parsed_statements, {.enable_default_time_zone = true}),
                StatusIs(absl::StatusCode::kFailedPrecondition,
                         "Invalid time zone name."))
        << "input: " << input;
  }
}

TEST_F(DdlTest, DisableCreateVectorIndex) {
  const std::string input =
      "CREATE INDEX vector_index ON base USING ScaNN (embedding_column)";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_vector_index = false});

  EXPECT_THAT(
      statements,
      StatusIs(
          absl::StatusCode::kFailedPrecondition,
          "Vector indexes are not supported in <CREATE INDEX> statement."));
}

TEST_F(DdlTest, DisableDefaultIsolationLevel) {
  const std::string input =
      "ALTER DATABASE TestDatabase SET default_transaction_isolation = "
      "'REPEATABLE READ'";
  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  EXPECT_THAT(base_helper_.Translator()->Translate(
                  parsed_statements,
                  {.enable_default_isolation_level_read_lock_mode = false}),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "Database option <default_transaction_isolation> "
                       "is not supported."));
}

TEST_F(DdlTest, DisableDefaultReadLockMode) {
  const std::string input =
      "ALTER DATABASE TestDatabase SET spanner.default_read_lock_mode = "
      "'pessimistic'";
  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  EXPECT_THAT(base_helper_.Translator()->Translate(
                  parsed_statements,
                  {.enable_default_isolation_level_read_lock_mode = false}),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "Database option <spanner.default_read_lock_mode> "
                       "is not supported."));
}

TEST_F(DdlTest, EnableDefaultIsolationLevel) {
  const std::string input =
      "ALTER DATABASE TestDatabase SET default_transaction_isolation = "
      "'REPEATABLE READ'";
  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements,
      base_helper_.Translator()->Translate(
          parsed_statements,
          {.enable_default_isolation_level_read_lock_mode = true}));
  ASSERT_THAT(statements->statement(), SizeIs(1));
  ASSERT_THAT(statements->statement(0).alter_database().set_options().options(),
              SizeIs(1));
  EXPECT_EQ(statements->statement(0)
                .alter_database()
                .set_options()
                .options(0)
                .option_name(),
            "spanner.internal.cloud_default_isolation_level");
  EXPECT_EQ(statements->statement(0)
                .alter_database()
                .set_options()
                .options(0)
                .string_value(),
            "repeatable read");
}

TEST_F(DdlTest, EnableDefaultReadLockMode) {
  const std::string input =
      "ALTER DATABASE TestDatabase SET spanner.default_read_lock_mode = "
      "'pessimistic'";
  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements,
      base_helper_.Translator()->Translate(
          parsed_statements,
          {.enable_default_isolation_level_read_lock_mode = true}));
  ASSERT_THAT(statements->statement(), SizeIs(1));
  ASSERT_THAT(statements->statement(0).alter_database().set_options().options(),
              SizeIs(1));
  EXPECT_EQ(statements->statement(0)
                .alter_database()
                .set_options()
                .options(0)
                .option_name(),
            "spanner.internal.cloud_default_read_lock_mode");
  EXPECT_EQ(statements->statement(0)
                .alter_database()
                .set_options()
                .options(0)
                .string_value(),
            "pessimistic");
}

TEST_F(DdlTest, AlterTableIfExists) {
  const std::string input = "ALTER TABLE IF EXISTS t ADD COLUMN c bigint";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(
          parsed_statements, {.enable_alter_table_if_exists = true});

  GOOGLESQL_ASSERT_OK(statements);
  ASSERT_EQ(statements->statement_size(), 1);
  EXPECT_TRUE(statements->statement(0).has_alter_table());
  EXPECT_EQ(statements->statement(0).alter_table().existence_modifier(),
            google::spanner::emulator::backend::ddl::IF_EXISTS);
}

TEST_F(DdlTest, AlterTableIfExistsDisabled) {
  const std::string input = "ALTER TABLE IF EXISTS t ADD COLUMN c bigint";

  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  ABSL_CHECK_OK(parsed_statements.global_status());
  ABSL_CHECK_EQ(parsed_statements.output().size(), 1);

  absl::StatusOr<google::spanner::emulator::backend::ddl::DDLStatementList> statements =
      base_helper_.Translator()->Translate(parsed_statements, {});

  EXPECT_THAT(
      statements,
      StatusIs(absl::StatusCode::kFailedPrecondition,
               "<IF [NOT] EXISTS> is not supported in <ALTER> statement."));
}

TEST_F(DdlTest, CreateRemoteFunctionWithLargeAsBody) {
  const std::string large_endpoint =
      absl::StrCat("https://example.com/", std::string(9000, 'a'));
  const std::string input = absl::StrCat(
      "CREATE OR REPLACE FUNCTION remote_udf_large(arg BIGINT) "
      "RETURNS TEXT LANGUAGE REMOTE VOLATILE AS '{\"endpoint\": \"",
      large_endpoint, "\"}'");
  interfaces::ParserBatchOutput parsed_statements =
      base_helper_.Parser()->ParseBatch(
          interfaces::ParserParamsBuilder(input).Build());
  GOOGLESQL_ASSERT_OK(parsed_statements.global_status());
  ASSERT_EQ(parsed_statements.output().size(), 1);

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      google::spanner::emulator::backend::ddl::DDLStatementList statements,
      base_helper_.Translator()->Translate(parsed_statements,
                                           {.enable_create_function = true}));
  ASSERT_EQ(statements.statement_size(), 1);
  EXPECT_EQ(statements.statement(0).create_function().function_name(),
            "remote_udf_large");
}
}  // namespace
}  // namespace postgres_translator::spangres
