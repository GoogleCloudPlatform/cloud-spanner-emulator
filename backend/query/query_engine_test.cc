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

#include "backend/query/query_engine.h"

#include <memory>
#include <optional>
#include <string>
#include <thread>  // NOLINT
#include <utility>
#include <vector>

#include "google/spanner/v1/spanner.pb.h"
#include "googlesql/public/json_value.h"
#include "googlesql/public/type.h"
#include "googlesql/public/types/type_factory.h"
#include "googlesql/public/value.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "absl/cleanup/cleanup.h"
#include "absl/flags/flag.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include "absl/strings/substitute.h"
#include "absl/time/clock.h"
#include "absl/time/time.h"
#include "backend/access/read.h"
#include "backend/access/write.h"
#include "backend/actions/manager.h"
#include "backend/datamodel/key.h"
#include "backend/datamodel/key_set.h"
#include "backend/datamodel/value.h"
#include "backend/query/query_context.h"
#include "backend/query/remote_udf/remote_udf_evaluator.h"
#include "backend/schema/catalog/schema.h"
#include "common/feature_flags.h"
#include "common/limits.h"
#include "tests/common/row_reader.h"
#include "tests/common/schema_constructor.h"
#include "tests/common/scoped_feature_flags_setter.h"
#include "tests/common/test.pb.h"
#include "httplib.h"
#include "third_party/spanner_pg/datatypes/extended/pg_jsonb_type.h"
#include "third_party/spanner_pg/datatypes/extended/pg_numeric_type.h"
#include "google/protobuf/util/message_differencer.h"
#include "googlesql/base/status_macros.h"

namespace google {
namespace spanner {
namespace emulator {
namespace backend {

namespace {

using testing::AllOf;
using testing::ElementsAre;
using testing::Field;
using testing::HasSubstr;
using testing::IsEmpty;
using testing::IsTrue;
using testing::Property;
using testing::Return;
using testing::UnorderedElementsAre;
using googlesql_base::testing::IsOkAndHolds;
using googlesql_base::testing::StatusIs;

using ::emulator::tests::common::Simple;
using ::emulator::tests::common::TestEnum;

using googlesql::values::Array;
using googlesql::values::Bool;
using googlesql::values::Bytes;
using googlesql::values::Date;
using googlesql::values::Enum;
using googlesql::values::Int64;
using googlesql::values::NullInt64;
using googlesql::values::NullTimestamp;
using googlesql::values::Numeric;
using googlesql::values::Proto;
using googlesql::values::String;
using googlesql::values::Timestamp;
using googlesql::values::TimestampFromUnixMicros;

using postgres_translator::spangres::datatypes::GetPgJsonbType;
using postgres_translator::spangres::datatypes::GetPgNumericType;

using database_api::DatabaseDialect::GOOGLE_STANDARD_SQL;
using database_api::DatabaseDialect::POSTGRESQL;

using absl::StatusCode;

inline constexpr char kQueryContainsSubqueryError[] =
    "Query contains subquery.";

inline constexpr char kQueryNotASimpleTableScanError[] =
    "Query is not a simple table scan.";

testing::Matcher<const googlesql::Type*> Int64Type() {
  return Property(&googlesql::Type::IsInt64, IsTrue());
}

testing::Matcher<const googlesql::Type*> StringType() {
  return Property(&googlesql::Type::IsString, IsTrue());
}

testing::Matcher<const googlesql::Type*> BoolType() {
  return Property(&googlesql::Type::IsBool, IsTrue());
}

testing::Matcher<const googlesql::Type*> Float32Type() {
  return Property(&googlesql::Type::IsFloat, IsTrue());
}

testing::Matcher<const googlesql::Type*> Float64Type() {
  return Property(&googlesql::Type::IsDouble, IsTrue());
}

testing::Matcher<const googlesql::Type*> BytesType() {
  return Property(&googlesql::Type::IsBytes, IsTrue());
}

testing::Matcher<const googlesql::Type*> TimestampType() {
  return Property(&googlesql::Type::IsTimestamp, IsTrue());
}

testing::Matcher<const googlesql::Type*> DateType() {
  return Property(&googlesql::Type::IsDate, IsTrue());
}

testing::Matcher<const googlesql::Type*> JsonType() {
  return Property(&googlesql::Type::IsJsonType, IsTrue());
}

testing::Matcher<const googlesql::Type*> NumericType() {
  return Property(&googlesql::Type::IsNumericType, IsTrue());
}

testing::Matcher<const googlesql::Type*> IntervalType() {
  return Property(&googlesql::Type::IsInterval, IsTrue());
}

testing::Matcher<const googlesql::Type*> UuidType() {
  return Property(&googlesql::Type::IsUuid, IsTrue());
}

testing::Matcher<googlesql::Value> UuidV4StringValue() {
  return Property(&googlesql::Value::string_value,
                  testing::MatchesRegex("[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-["
                                        "89ab][0-9a-f]{3}-[0-9a-f]{12}"));
}

std::string ToString(QueryResult& result) {
  std::string result_string;
  RowCursor& cursor = *result.rows;
  for (int i = 0; i < cursor.NumColumns(); ++i) {
    if (i != 0) result_string += ',';
    result_string += cursor.ColumnName(i);
  }
  result_string += '(';
  for (int i = 0; i < cursor.NumColumns(); ++i) {
    if (i != 0) result_string += ',';
    result_string +=
        cursor.ColumnType(i)->ShortTypeName(googlesql::PRODUCT_INTERNAL);
  }
  result_string += ") : ";
  while (cursor.Next()) {
    for (int i = 0; i < cursor.NumColumns(); ++i) {
      result_string += (cursor.ColumnValue(i).ShortDebugString()) + ',';
    }
  }
  return result_string;
}

std::vector<std::string> GetColumnNames(const backend::RowCursor& cursor) {
  std::vector<std::string> names;
  names.reserve(cursor.NumColumns());
  for (int i = 0; i < cursor.NumColumns(); ++i) {
    names.push_back(cursor.ColumnName(i));
  }
  return names;
}

std::vector<const googlesql::Type*> GetColumnTypes(
    const backend::RowCursor& cursor) {
  std::vector<const googlesql::Type*> types;
  types.reserve(cursor.NumColumns());
  for (int i = 0; i < cursor.NumColumns(); ++i) {
    types.push_back(cursor.ColumnType(i));
  }
  return types;
}

absl::StatusOr<std::vector<std::vector<googlesql::Value>>> GetAllColumnValues(
    std::unique_ptr<backend::RowCursor> cursor) {
  std::vector<std::vector<googlesql::Value>> all_values;
  while (cursor->Next()) {
    all_values.emplace_back();
    all_values.back().reserve(cursor->NumColumns());
    for (int i = 0; i < cursor->NumColumns(); ++i) {
      all_values.back().push_back(cursor->ColumnValue(i));
    }
  }
  GOOGLESQL_RETURN_IF_ERROR(cursor->Status());
  return all_values;
}

std::vector<std::string> GetParamNames(const backend::QueryResult& result) {
  std::vector<std::string> names;
  names.reserve(result.parameter_types.size());
  for (const auto& param : result.parameter_types) {
    names.push_back(param.first);
  }
  return names;
}

std::vector<const googlesql::Type*> GetParamTypes(
    const backend::QueryResult& result) {
  std::vector<const googlesql::Type*> types;
  types.reserve(result.parameter_types.size());
  for (const auto& param : result.parameter_types) {
    types.push_back(param.second);
  }
  return types;
}

class MockRowWriter : public RowWriter {
 public:
  MOCK_METHOD(absl::Status, Write, (const Mutation& m), (override));
};

class QueryEngineTestBase : public testing::Test {
 public:
  const Schema* schema() { return schema_.get(); }
  const Schema* multi_table_schema() { return multi_table_schema_.get(); }
  const Schema* views_schema() { return views_schema_.get(); }
  const Schema* change_stream_schema() { return change_stream_schema_.get(); }
  const Schema* model_schema() { return model_schema_.get(); }
  const Schema* remote_udf_schema() { return remote_udf_schema_.get(); }
  const Schema* sequence_schema() { return sequence_schema_.get(); }
  const Schema* gpk_schema() { return gpk_schema_.get(); }
  const Schema* timestamp_date_schema() { return timestamp_date_schema_.get(); }
  const Schema* property_graph_schema() { return property_graph_schema_.get(); }
  const Schema* dynamic_property_graph_schema() {
    return dynamic_property_graph_schema_.get();
  }
  const Schema* queue_schema() { return queue_schema_.get(); }
  RowReader* queue_reader() { return &queue_reader_; }
  // Builds a RECEIVE_<queue> query carrying the streaming metadata supplied by
  // ExecuteStreamingSql; queue receive queries are rejected without it.
  Query QueueReceiveQuery(std::string sql) {
    queue_receive_metadata_ = QueueReceiveMetadata();
    Query query{std::move(sql)};
    query.queue_receive_metadata = &queue_receive_metadata_;
    return query;
  }
  RowReader* change_stream_partition_table_reader() {
    return &change_stream_partition_table_reader_;
  }
  RowReader* change_stream_data_table_reader() {
    return &change_stream_data_table_reader_;
  }
  RowReader* gpk_table_reader() { return &gpk_table_reader_; }
  RowReader* timestamp_date_table_reader() {
    return &timestamp_date_table_reader_;
  }
  RowReader* reader() { return &reader_; }
  RowReader* property_graph_reader() { return &property_graph_reader_; }
  RowReader* dynamic_property_graph_reader() {
    return &dynamic_property_graph_reader_;
  }
  QueryEngine& query_engine() { return *query_engine_; }
  googlesql::TypeFactory* type_factory() { return &type_factory_; }
  const Schema* proto_schema() { return proto_schema_.get(); }
  std::string read_descriptors() {
    google::protobuf::FileDescriptorSet proto_files;
    Simple::descriptor()->file()->CopyTo(proto_files.add_file());
    return proto_files.SerializeAsString();
  }

  absl::StatusOr<const googlesql::ProtoType*> MakeProtoType(
      const Schema* schema, std::string proto_type_fqn) {
    const googlesql::ProtoType* proto_type;
    GOOGLESQL_ASSIGN_OR_RETURN(auto descriptor,
                     schema->proto_bundle()->GetTypeDescriptor(proto_type_fqn));
    GOOGLESQL_RETURN_IF_ERROR(type_factory_.MakeProtoType(descriptor, &proto_type));
    return proto_type;
  }

  absl::StatusOr<const googlesql::EnumType*> MakeEnumType(
      const Schema* schema, std::string proto_type_fqn) {
    const googlesql::EnumType* enum_type;
    GOOGLESQL_ASSIGN_OR_RETURN(
        auto descriptor,
        schema->proto_bundle()->GetEnumTypeDescriptor(proto_type_fqn));
    GOOGLESQL_RETURN_IF_ERROR(type_factory_.MakeEnumType(descriptor, &enum_type));
    return enum_type;
  }
  absl::StatusOr<test::TestRowReader> PopulateProtoReader() {
    GOOGLESQL_ASSIGN_OR_RETURN(
        auto proto_type,
        MakeProtoType(proto_schema(), "emulator.tests.common.Simple"));
    GOOGLESQL_ASSIGN_OR_RETURN(
        auto enum_type,
        MakeEnumType(proto_schema(), "emulator.tests.common.TestEnum"));
    const googlesql::Type* array_proto_type;
    GOOGLESQL_RETURN_IF_ERROR(
        type_factory()->MakeArrayType(proto_type, &array_proto_type));
    const googlesql::Type* array_enum_type;
    GOOGLESQL_RETURN_IF_ERROR(type_factory()->MakeArrayType(enum_type, &array_enum_type));
    Simple simple_proto1;
    Simple simple_proto2;
    Simple simple_proto3;
    simple_proto1.set_field("One");
    simple_proto2.set_field("Two");
    simple_proto3.set_field("Four");

    test::TestRowReader reader{
        {{"test_table",
          {{"int64_col", "proto_col", "enum_col", "array_proto_col",
            "array_enum_col"},
           {googlesql::types::Int64Type(), proto_type, enum_type,
            array_proto_type, array_enum_type},
           {{Int64(1), Proto(proto_type, simple_proto1),
             Enum(enum_type, TestEnum::TEST_ENUM_ONE),
             Array(array_proto_type->AsArray(),
                   {Proto(proto_type, simple_proto1)}),
             Array(array_enum_type->AsArray(),
                   {Enum(enum_type, TestEnum::TEST_ENUM_ONE)})},
            {Int64(2), Proto(proto_type, simple_proto2),
             Enum(enum_type, TestEnum::TEST_ENUM_TWO),
             Array(array_proto_type->AsArray(),
                   {Proto(proto_type, simple_proto2)}),
             Array(array_enum_type->AsArray(),
                   {Enum(enum_type, TestEnum::TEST_ENUM_TWO)})},
            {Int64(4), Proto(proto_type, simple_proto3),
             Enum(enum_type, TestEnum::TEST_ENUM_FOUR),
             Array(array_proto_type->AsArray(),
                   {Proto(proto_type, simple_proto3)}),
             Array(array_enum_type->AsArray(),
                   {Enum(enum_type, TestEnum::TEST_ENUM_FOUR)})}}}}}};
    return reader;
  }

 protected:
  googlesql::TypeFactory type_factory_;
  std::unique_ptr<QueryEngine> query_engine_ = nullptr;
  std::unique_ptr<const Schema> schema_;
  std::unique_ptr<const Schema> multi_table_schema_;
  std::unique_ptr<const Schema> change_stream_schema_;
  std::unique_ptr<const Schema> model_schema_;
  std::unique_ptr<const Schema> remote_udf_schema_;
  std::unique_ptr<const Schema> sequence_schema_;
  std::unique_ptr<const Schema> gpk_schema_;
  std::unique_ptr<const Schema> timestamp_date_schema_;
  std::unique_ptr<const Schema> property_graph_schema_;
  std::unique_ptr<const Schema> dynamic_property_graph_schema_;
  std::unique_ptr<const Schema> queue_schema_;
  std::unique_ptr<const Schema> proto_schema_ =
      test::CreateSchemaWithProtoEnumColumn(&type_factory_, read_descriptors());

 private:
  std::unique_ptr<const Schema> views_schema_ =
      test::CreateSchemaWithView(&type_factory_);
  test::TestRowReader reader_{
      {{"test_table",
        {{"int64_col", "string_col", "date_col", "timestamp_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType(),
          googlesql::types::DateType(), googlesql::types::TimestampType()},
         {{Int64(1), String("one"), Date(1),
           Timestamp(absl::FromUnixSeconds(1))},
          {Int64(2), String("two"), Date(2),
           Timestamp(absl::FromUnixSeconds(2))},
          {Int64(4), String("four"), Date(4),
           Timestamp(absl::FromUnixSeconds(4))}}}}}};

  test::TestRowReader queue_reader_{
      {{"myqueue",
        {{"id", "Payload", "DeliverTime"},
         {googlesql::types::Int64Type(), googlesql::types::BytesType(),
          googlesql::types::TimestampType()},
         {{Int64(1), Bytes("one"), Timestamp(absl::FromUnixSeconds(1))},
          {Int64(2), Bytes("two"), Timestamp(absl::FromUnixSeconds(2))}}}}}};
  QueueReceiveMetadata queue_receive_metadata_;

  test::TestRowReader property_graph_reader_{
      {{"node_table",
        {{"id"},
         {googlesql::types::Int64Type()},
         {{Int64(1)}, {Int64(2)}, {Int64(4)}}}},
       {"edge_table",
        {{"from_id", "to_id"},
         {googlesql::types::Int64Type(), googlesql::types::Int64Type()},
         {{Int64(1), Int64(2)},
          {Int64(2), Int64(4)},
          {Int64(4), Int64(1)},
          {Int64(1), Int64(4)}}}}}};

  test::TestRowReader dynamic_property_graph_reader_{
      {{"node_table",
        {{"id", "label", "properties"},
         {googlesql::types::Int64Type(), googlesql::types::StringType(),
          googlesql::types::JsonType()},
         {
             {Int64(1), String("person"), googlesql::values::NullJson()},
             {Int64(2), String("person"), googlesql::values::NullJson()},
             {Int64(4), String("person"), googlesql::values::NullJson()},
         }}},
       {"edge_table",
        {{"from_id", "to_id", "label", "properties"},
         {googlesql::types::Int64Type(), googlesql::types::Int64Type(),
          googlesql::types::StringType(), googlesql::types::JsonType()},
         {
             {Int64(1), Int64(2), String("knows"),
              googlesql::values::Json(
                  googlesql::JSONValue::ParseJSONString(
                      R"({"location": "US", "active": true})")
                      .value())},
             {Int64(2), Int64(4), String("knows"),
              googlesql::values::Json(
                  googlesql::JSONValue::ParseJSONString(
                      R"({"location": "UK", "active": false})")
                      .value())},
             {Int64(4), Int64(1), String("knows"),
              googlesql::values::NullJson()},
             {Int64(1), Int64(4), String("knows"),
              googlesql::values::NullJson()},
         }}}}};

  test::ScopedEmulatorFeatureFlagsSetter feature_flags_setter_ =
      test::ScopedEmulatorFeatureFlagsSetter(
          {.enable_dml_returning = true,
           .enable_bit_reversed_positive_sequences = true,
           .enable_bit_reversed_positive_sequences_postgresql = true,
           .enable_user_defined_functions = true});
  test::TestRowReader change_stream_partition_table_reader_{
      {{"_change_stream_partition_change_stream_test_table",
        {{"partition_token"}, {googlesql::types::StringType()}}}}};
  test::TestRowReader change_stream_data_table_reader_{
      {{"_change_stream_data_change_stream_test_table",
        {{"partition_token"}, {googlesql::types::StringType()}}}}};
  test::TestRowReader gpk_table_reader_{
      {{"test_table",
        {{"k1_pk", "k2", "k3gen_storedpk", "k4", "k5"},
         {googlesql::types::Int64Type(), googlesql::types::Int64Type(),
          googlesql::types::Int64Type(), googlesql::types::Int64Type(),
          googlesql::types::Int64Type()}}}}};
  test::TestRowReader timestamp_date_table_reader_{
      {{"timestamp_date_table",
        {{"int64_col", "timestamp_col", "date_col"},
         {googlesql::types::Int64Type(), googlesql::types::TimestampType(),
          googlesql::types::DateType()},
         {{Int64(1), Timestamp(absl::FromUnixSeconds(1)), Date(1)}}}}}};
};

struct TestQuery {
  std::string sql;
  std::string result;
  std::string test_name;
};

class ParameterizedSelectProto : public QueryEngineTestBase,
                                 public testing::WithParamInterface<TestQuery> {
 protected:
  void SetUp() override {
    query_engine_ =
        std::make_unique<QueryEngine>(&type_factory_, proto_schema_.get());
  }
};

class QueryEngineTest
    : public QueryEngineTestBase,
      public testing::WithParamInterface<database_api::DatabaseDialect> {
 protected:
  void SetUp() override {
    if (GetParam() == POSTGRESQL) {
      schema_ = test::CreateSchemaWithOneTable(&type_factory_, POSTGRESQL);
      multi_table_schema_ =
          test::CreateSchemaWithMultiTables(&type_factory_, POSTGRESQL);
      change_stream_schema_ = test::CreateSchemaWithOneTableAndOneChangeStream(
          &type_factory_, POSTGRESQL);
      remote_udf_schema_ =
          test::CreateSchemaWithOneRemoteUdf(&type_factory_, POSTGRESQL);
      GOOGLESQL_ASSERT_OK_AND_ASSIGN(gpk_schema_, test::CreateGpkSchemaWithOneTable(
                                            &type_factory_, POSTGRESQL));
      GOOGLESQL_ASSERT_OK_AND_ASSIGN(sequence_schema_, test::CreateSchemaWithOneSequence(
                                                 &type_factory_, POSTGRESQL));
      timestamp_date_schema_ =
          test::CreateSchemaWithTimestampDateTable(&type_factory_, POSTGRESQL);
      queue_schema_ =
          test::CreateSchemaWithOneQueue(&type_factory_, POSTGRESQL);
    } else if (GetParam() == GOOGLE_STANDARD_SQL) {
      schema_ = test::CreateSchemaWithOneTable(&type_factory_);
      multi_table_schema_ = test::CreateSchemaWithMultiTables(&type_factory_);
      change_stream_schema_ =
          test::CreateSchemaWithOneTableAndOneChangeStream(&type_factory_);
      model_schema_ = test::CreateSchemaWithOneModel(&type_factory_);
      remote_udf_schema_ = test::CreateSchemaWithOneRemoteUdf(&type_factory_);
      property_graph_schema_ =
          test::CreateSchemaWithOnePropertyGraph(&type_factory_);
      dynamic_property_graph_schema_ =
          test::CreateSchemaWithDynamicPropertyGraph(&type_factory_);
      GOOGLESQL_ASSERT_OK_AND_ASSIGN(gpk_schema_,
                           test::CreateGpkSchemaWithOneTable(&type_factory_));
      GOOGLESQL_ASSERT_OK_AND_ASSIGN(sequence_schema_,
                           test::CreateSchemaWithOneSequence(&type_factory_));
      timestamp_date_schema_ =
          test::CreateSchemaWithTimestampDateTable(&type_factory_);
      queue_schema_ = test::CreateSchemaWithOneQueue(&type_factory_);
    }
    query_engine_ =
        std::make_unique<QueryEngine>(&type_factory_, sequence_schema_.get());
  }

  void ExecuteAndValidateReturningActionSingleRow(
      std::string sql, MutationOpType op_type, std::vector<std::string> columns,
      std::vector<googlesql::Value> mutation_values,
      std::vector<std::string> returning_columns,
      std::vector<testing::Matcher<const googlesql::Type*>>
          returning_column_types,
      std::vector<googlesql::Value> returning_rows) {
    MockRowWriter writer;
    if (op_type == MutationOpType::kDelete) {
      EXPECT_CALL(
          writer,
          Write(Property(&Mutation::ops,
                         UnorderedElementsAre(AllOf(
                             Field(&MutationOp::type, op_type),
                             Field(&MutationOp::table, "test_table"),
                             Field(&MutationOp::key_set,
                                   Property(&KeySet::keys,
                                            UnorderedElementsAre(Key{
                                                {mutation_values[0]}}))))))))
          .Times(1)
          .WillOnce(Return(absl::OkStatus()));
    } else {
      EXPECT_CALL(
          writer,
          Write(Property(&Mutation::ops,
                         UnorderedElementsAre(AllOf(
                             Field(&MutationOp::type, op_type),
                             Field(&MutationOp::table, "test_table"),
                             Field(&MutationOp::columns, columns),
                             Field(&MutationOp::rows,
                                   UnorderedElementsAre(mutation_values)))))))
          .Times(1)
          .WillOnce(Return(absl::OkStatus()));
    }
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        QueryResult result,
        query_engine().ExecuteSql(Query{sql},
                                  QueryContext{schema(), reader(), &writer}));
    ASSERT_NE(result.rows, nullptr);
    EXPECT_EQ(result.modified_row_count, 1);
    ASSERT_EQ(returning_columns.size(), returning_column_types.size());
    ASSERT_EQ(returning_columns.size(), 3);
    EXPECT_THAT(GetColumnNames(*result.rows),
                ElementsAre(returning_columns[0], returning_columns[1],
                            returning_columns[2]));
    EXPECT_THAT(
        GetColumnTypes(*result.rows),
        ElementsAre(returning_column_types[0], returning_column_types[1],
                    returning_column_types[2]));
    ASSERT_EQ(returning_rows.size(), 3);
    EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
                IsOkAndHolds(UnorderedElementsAre(returning_rows)));
  }
};

INSTANTIATE_TEST_SUITE_P(
    QueryEnginePerDialectTests, QueryEngineTest,
    testing::Values(GOOGLE_STANDARD_SQL, POSTGRESQL),
    [](const testing::TestParamInfo<QueryEngineTest::ParamType>& info) {
      return database_api::DatabaseDialect_Name(info.param);
    });

TEST_P(QueryEngineTest, InsertOnConflictDoUpdateSubqueryCanReferenceExcluded) {
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kUpdate),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"int64_col", "string_col"}),
              Field(&MutationOp::rows, UnorderedElementsAre(ValueList{
                                           Int64(1), String("one-ten")})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{"INSERT INTO test_table (int64_col, string_col) "
                "VALUES(1, 'ten') "
                "ON CONFLICT(int64_col) DO UPDATE SET string_col = "
                "(SELECT CONCAT(t.string_col, '-', excluded.string_col) "
                " FROM test_table t WHERE t.int64_col = 1)"},
          QueryContext{schema(), reader(), &writer}));

  ASSERT_EQ(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 1);
}

TEST_P(QueryEngineTest, DetectsDMLQueries) {
  EXPECT_TRUE(IsDMLQuery("INSERT INTO Users VALUES('John')"));
  EXPECT_TRUE(IsDMLQuery("UPDATE Users SET Name = 'John' WHERE UserId = 1"));
  EXPECT_TRUE(IsDMLQuery("DELETE from Users where UserId = 'John'"));
  EXPECT_FALSE(IsDMLQuery("SELECT * from Users"));
}

TEST_P(QueryEngineTest, RejectUpdateOnQueue) {
  MockRowWriter writer;
  std::string sql =
      GetParam() == POSTGRESQL
          ? "UPDATE myqueue SET \"Payload\" = 'new'::bytea WHERE id = 1"
          : "UPDATE myqueue SET Payload = b'new' WHERE id = 1";
  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{sql}, QueryContext{queue_schema(), queue_reader(), &writer}),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("UPDATE is not supported on Queue myqueue")));

  if (GetParam() == GOOGLE_STANDARD_SQL) {
    EXPECT_THAT(
        query_engine().ExecuteSql(
            Query{"INSERT OR UPDATE INTO myqueue (id, Payload) VALUES (3, "
                  "b'three')"},
            QueryContext{queue_schema(), queue_reader(), &writer}),
        StatusIs(
            absl::StatusCode::kInvalidArgument,
            HasSubstr("Insert mode OR UPDATE is not supported on queues.")));
  }
}

TEST_P(QueryEngineTest, SelectFromQueue) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"SELECT * FROM myqueue ORDER BY id"},
                                QueryContext{queue_schema(), queue_reader()}));

  EXPECT_THAT(
      GetColumnNames(*result.rows),
      ElementsAre("id", "Payload",
                  GetParam() == POSTGRESQL ? "deliver_time" : "DeliverTime"));
  EXPECT_THAT(
      GetAllColumnValues(std::move(result.rows)),
      IsOkAndHolds(ElementsAre(
          std::vector<googlesql::Value>{Int64(1), Bytes("one"),
                                        Timestamp(absl::FromUnixSeconds(1))},
          std::vector<googlesql::Value>{Int64(2), Bytes("two"),
                                        Timestamp(absl::FromUnixSeconds(2))})));

  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        QueryResult camel_result,
        query_engine().ExecuteSql(
            Query{"SELECT \"DeliverTime\" FROM myqueue WHERE \"DeliverTime\" "
                  "IS NOT NULL ORDER BY id"},
            QueryContext{queue_schema(), queue_reader()}));
    EXPECT_THAT(GetColumnNames(*camel_result.rows), ElementsAre("DeliverTime"));
    EXPECT_THAT(
        GetAllColumnValues(std::move(camel_result.rows)),
        IsOkAndHolds(ElementsAre(
            std::vector<googlesql::Value>{Timestamp(absl::FromUnixSeconds(1))},
            std::vector<googlesql::Value>{
                Timestamp(absl::FromUnixSeconds(2))})));
  }
}

TEST_P(QueryEngineTest, InsertIntoQueue) {
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          ElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "myqueue"),
              Field(&MutationOp::columns, ElementsAre("id", "Payload")),
              Field(&MutationOp::rows, UnorderedElementsAre(ValueList{
                                           Int64(3), Bytes("three")})))))))
      .WillOnce(Return(absl::OkStatus()));

  std::string sql =
      GetParam() == POSTGRESQL
          ? "INSERT INTO myqueue (id, \"Payload\") VALUES (3, 'three'::bytea)"
          : "INSERT INTO myqueue (id, Payload) VALUES (3, b'three')";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{sql}, QueryContext{queue_schema(), queue_reader(), &writer}));
  EXPECT_EQ(result.modified_row_count, 1);
}

TEST_P(QueryEngineTest, DeleteFromQueue) {
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(&Mutation::ops,
                     ElementsAre(AllOf(
                         Field(&MutationOp::type, MutationOpType::kDelete),
                         Field(&MutationOp::table, "myqueue"),
                         Field(&MutationOp::key_set,
                               Property(&KeySet::keys, UnorderedElementsAre(Key{
                                                           {Int64(1)}}))))))))
      .WillRepeatedly(Return(absl::OkStatus()));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{"DELETE FROM myqueue WHERE id = 1"},
          QueryContext{queue_schema(), queue_reader(), &writer}));
  EXPECT_EQ(result.modified_row_count, 1);

  if (GetParam() == GOOGLE_STANDARD_SQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        result,
        query_engine().ExecuteSql(
            Query{"DELETE FROM myqueue WHERE id = 1 ASSERT_ROWS_MODIFIED 1"},
            QueryContext{queue_schema(), queue_reader(), &writer}));
    EXPECT_EQ(result.modified_row_count, 1);

    EXPECT_THAT(
        query_engine().ExecuteSql(
            Query{"DELETE FROM myqueue WHERE id = 1 ASSERT_ROWS_MODIFIED 2"},
            QueryContext{queue_schema(), queue_reader(), &writer}),
        StatusIs(absl::StatusCode::kOutOfRange,
                 HasSubstr("ASSERT_ROWS_MODIFIED expected 2 rows modified, but "
                           "found 1")));
  }
}

TEST_P(QueryEngineTest, QueueReceiveTvf) {
  std::string sql =
      GetParam() == POSTGRESQL
          ? "SELECT * FROM spanner.receive_myqueue(10, 1, '10s')"
          : "SELECT * FROM RECEIVE_myqueue("
            "max_batch_size => 10, max_duration => '10s', priority => 1)";

  // Queue receive queries are rejected without the streaming metadata that
  // ExecuteStreamingSql supplies.
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{queue_schema(), queue_reader()}),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("Queue receive queries must be executed via "
                                 "ExecuteStreamingSql.")));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(QueueReceiveQuery(sql),
                                QueryContext{queue_schema(), queue_reader()}));

  if (GetParam() == POSTGRESQL) {
    EXPECT_THAT(
        GetColumnNames(*result.rows),
        ElementsAre("id", "Payload", "deliver_time",
                    "spanner_lease_expiration_timestamp", "spanner_lease_token",
                    "spanner_last_batch_message"));
  } else {
    EXPECT_THAT(GetColumnNames(*result.rows),
                ElementsAre("id", "Payload", "DeliverTime",
                            "SpannerLeaseExpirationTimestamp",
                            "SpannerLeaseToken", "SpannerLastBatchMessage"));
  }

  EXPECT_TRUE(result.rows->Next());
  EXPECT_EQ(result.rows->ColumnValue(0), Int64(1));
  EXPECT_EQ(result.rows->ColumnValue(1), Bytes("one"));
  EXPECT_EQ(result.rows->ColumnValue(2), Timestamp(absl::FromUnixSeconds(1)));
  EXPECT_GT(result.rows->ColumnValue(3).ToUnixPicos().ToAbslTime(),
            result.rows->ColumnValue(2).ToUnixPicos().ToAbslTime());
  EXPECT_EQ(result.rows->ColumnValue(4), String("mock-lease-token-1"));
  EXPECT_EQ(result.rows->ColumnValue(5), Bool(false));

  EXPECT_TRUE(result.rows->Next());
  EXPECT_EQ(result.rows->ColumnValue(0), Int64(2));
  EXPECT_EQ(result.rows->ColumnValue(1), Bytes("two"));
  EXPECT_EQ(result.rows->ColumnValue(2), Timestamp(absl::FromUnixSeconds(2)));
  EXPECT_GT(result.rows->ColumnValue(3).ToUnixPicos().ToAbslTime(),
            result.rows->ColumnValue(2).ToUnixPicos().ToAbslTime());
  EXPECT_EQ(result.rows->ColumnValue(4), String("mock-lease-token-2"));
  EXPECT_EQ(result.rows->ColumnValue(5), Bool(true));

  // Row 3 has future DeliverTime (now + 1h), so it must be filtered out.
  EXPECT_FALSE(result.rows->Next());
}

TEST_P(QueryEngineTest, QueueReceiveTvfWithDeliveryDisabled) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<const Schema> disabled_schema,
      test::CreateSchemaFromDDL(
          GetParam() == POSTGRESQL
              ? std::vector<
                    std::
                        string>{R"(CREATE QUEUE dqueue (id bigint NOT NULL, "Payload" bytea NOT NULL, PRIMARY KEY(id)) WITH (receive_mode = 'PULL', disable_delivery = true))"}
              : std::vector<
                    std::
                        string>{R"(CREATE QUEUE dqueue (id INT64 NOT NULL, Payload BYTES(MAX) NOT NULL) PRIMARY KEY (id), OPTIONS (receive_mode = 'PULL', disable_delivery = true))"},
          type_factory(), /*proto_descriptor_bytes=*/"", GetParam()));
  test::TestRowReader disabled_reader{
      {{"dqueue",
        {{"id", "Payload", "DeliverTime"},
         {googlesql::types::Int64Type(), googlesql::types::BytesType(),
          googlesql::types::TimestampType()},
         {{Int64(1), Bytes("msg"), NullTimestamp()}}}}}};

  // The query is accepted but, with delivery disabled, yields no messages.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          QueueReceiveQuery(GetParam() == POSTGRESQL
                                ? "SELECT id, \"Payload\" FROM "
                                  "spanner.receive_dqueue(NULL, NULL, NULL)"
                                : "SELECT id, Payload FROM RECEIVE_dqueue()"),
          QueryContext{disabled_schema.get(), &disabled_reader}));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(IsEmpty()));
}

TEST_P(QueryEngineTest, QueueRenewLeaseTvf) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult receive_result,
      query_engine().ExecuteSql(
          QueueReceiveQuery(GetParam() == POSTGRESQL
                                ? "SELECT spanner_lease_token FROM "
                                  "spanner.receive_myqueue(NULL, NULL, NULL)"
                                : "SELECT SpannerLeaseToken FROM "
                                  "RECEIVE_myqueue()"),
          QueryContext{queue_schema(), queue_reader()}));
  EXPECT_THAT(
      GetAllColumnValues(std::move(receive_result.rows)),
      IsOkAndHolds(ElementsAre(ElementsAre(String("mock-lease-token-1")),
                               ElementsAre(String("mock-lease-token-2")))));

  // Renewing live tokens rotates them and extends the lease. Tokens that do
  // not identify a live lease are reported with a NULL.
  std::string sql =
      GetParam() == POSTGRESQL
          ? "SELECT * FROM "
            "spanner.renewlease_myqueue(ARRAY['mock-lease-token-1', "
            "'tok2'])"
          : "SELECT * FROM RENEWLEASE_myqueue("
            "lease_tokens => ARRAY['mock-lease-token-1', 'tok2'])";

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{sql},
                                QueryContext{queue_schema(), queue_reader()}));

  if (GetParam() == POSTGRESQL) {
    EXPECT_THAT(
        GetColumnNames(*result.rows),
        ElementsAre("spanner_old_lease_token", "spanner_new_lease_token",
                    "spanner_lease_expiration_timestamp"));
  } else {
    EXPECT_THAT(GetColumnNames(*result.rows),
                ElementsAre("SpannerOldLeaseToken", "SpannerNewLeaseToken",
                            "SpannerLeaseExpirationTimestamp"));
  }

  EXPECT_TRUE(result.rows->Next());
  EXPECT_EQ(result.rows->ColumnValue(0), String("mock-lease-token-1"));
  EXPECT_EQ(result.rows->ColumnValue(1), String("mock-lease-token-3"));
  EXPECT_FALSE(result.rows->ColumnValue(2).is_null());

  EXPECT_TRUE(result.rows->Next());
  EXPECT_EQ(result.rows->ColumnValue(0), String("tok2"));
  EXPECT_TRUE(result.rows->ColumnValue(1).is_null());
  EXPECT_TRUE(result.rows->ColumnValue(2).is_null());

  EXPECT_FALSE(result.rows->Next());

  // Parameterized query with ARRAY[@t1, @t2].
  Query param_query =
      GetParam() == POSTGRESQL
          ? Query{"SELECT * FROM spanner.renewlease_myqueue(ARRAY[$1, $2])",
                  {{"p1", String("mock-lease-token-3")},
                   {"p2", String("mock-lease-token-1")}}}
          : Query{
                "SELECT * FROM RENEWLEASE_myqueue("
                "lease_tokens => ARRAY[@t1, @t2])",
                {{"t1", String("mock-lease-token-3")},
                 {"t2", String("mock-lease-token-1")}}};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult param_result,
      query_engine().ExecuteSql(param_query,
                                QueryContext{queue_schema(), queue_reader()}));
  EXPECT_TRUE(param_result.rows->Next());
  EXPECT_EQ(param_result.rows->ColumnValue(0), String("mock-lease-token-3"));
  EXPECT_EQ(param_result.rows->ColumnValue(1), String("mock-lease-token-4"));
  EXPECT_FALSE(param_result.rows->ColumnValue(2).is_null());
  EXPECT_TRUE(param_result.rows->Next());
  EXPECT_EQ(param_result.rows->ColumnValue(0), String("mock-lease-token-1"));
  EXPECT_TRUE(param_result.rows->ColumnValue(1).is_null());
  EXPECT_TRUE(param_result.rows->ColumnValue(2).is_null());
  EXPECT_FALSE(param_result.rows->Next());

  // NULL token in lease_tokens array fails with INVALID_ARGUMENT.
  std::string null_token_sql =
      GetParam() == POSTGRESQL
          ? "SELECT * FROM spanner.renewlease_myqueue(ARRAY['tok1', NULL])"
          : "SELECT * FROM RENEWLEASE_myqueue("
            "lease_tokens => ARRAY['tok1', NULL])";
  EXPECT_THAT(
      query_engine().ExecuteSql(Query{null_token_sql},
                                QueryContext{queue_schema(), queue_reader()}),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("The request has an invalid lease token.")));
}
TEST_P(QueryEngineTest, QueueTvfValidationAndExtensions) {
  auto pg_recv_sql = [](absl::string_view args, absl::string_view suffix = "") {
    return absl::StrCat("SELECT * FROM spanner.receive_myqueue(", args, ")",
                        suffix);
  };

  // Test DeliverTime > now filtering.
  test::TestRowReader reader_with_future{
      {{"myqueue",
        {{"id", "Payload", "DeliverTime"},
         {googlesql::types::Int64Type(), googlesql::types::BytesType(),
          googlesql::types::TimestampType()},
         {{Int64(1), Bytes("one"), NullTimestamp()},
          {Int64(2), Bytes("future"),
           Timestamp(absl::Now() + absl::Hours(1))}}}}}};
  std::string recv_all_sql = GetParam() == POSTGRESQL
                                 ? pg_recv_sql("NULL, NULL, NULL")
                                 : "SELECT * FROM RECEIVE_myqueue()";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(QueryResult future_res,
                       query_engine().ExecuteSql(
                           QueueReceiveQuery(recv_all_sql),
                           QueryContext{queue_schema(), &reader_with_future}));
  EXPECT_TRUE(future_res.rows->Next());
  EXPECT_EQ(future_res.rows->ColumnValue(0), Int64(1));
  ASSERT_FALSE(future_res.rows->ColumnValue(2).is_null());
  EXPECT_LT(future_res.rows->ColumnValue(2).ToUnixPicos().ToAbslTime(),
            future_res.rows->ColumnValue(3).ToUnixPicos().ToAbslTime());
  EXPECT_EQ(future_res.rows->ColumnValue(5), Bool(true));
  EXPECT_FALSE(future_res.rows->Next());

  // 1. Test max_batch_size = 1 sets SpannerLastBatchMessage = true on the
  //    single returned row. Message 1 is still leased by the receive above (the
  //    lease is tracked per database across queries), so the batch holds the
  //    next deliverable message, 2.
  std::string batch1_sql =
      GetParam() == POSTGRESQL
          ? pg_recv_sql("1, NULL, NULL")
          : "SELECT * FROM RECEIVE_myqueue(max_batch_size => 1)";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult batch1_res,
      query_engine().ExecuteSql(QueueReceiveQuery(batch1_sql),
                                QueryContext{queue_schema(), queue_reader()}));
  EXPECT_TRUE(batch1_res.rows->Next());
  EXPECT_EQ(batch1_res.rows->ColumnValue(0), Int64(2));
  EXPECT_EQ(batch1_res.rows->ColumnValue(5), Bool(true));
  EXPECT_FALSE(batch1_res.rows->Next());

  // 2. Test argument validation errors.
  EXPECT_THAT(
      query_engine().ExecuteSql(
          QueueReceiveQuery(
              GetParam() == POSTGRESQL
                  ? pg_recv_sql("0, NULL, NULL")
                  : "SELECT * FROM RECEIVE_myqueue(max_batch_size => 0)"),
          QueryContext{queue_schema(), queue_reader()}),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("Max batch size 0 for Queue Receive TVF is invalid; "
                         "must be between 1 and 1000.")));

  EXPECT_THAT(query_engine().ExecuteSql(
                  QueueReceiveQuery(
                      GetParam() == POSTGRESQL
                          ? pg_recv_sql("10, 5, NULL")
                          : "SELECT * FROM RECEIVE_myqueue(priority => 5)"),
                  QueryContext{queue_schema(), queue_reader()}),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("Invalid priority for Queue Receive TVF.")));

  EXPECT_THAT(
      query_engine().ExecuteSql(
          QueueReceiveQuery(
              GetParam() == POSTGRESQL
                  ? pg_recv_sql("10, 1, 'invalid'")
                  : "SELECT * FROM RECEIVE_myqueue(max_duration => 'invalid')"),
          QueryContext{queue_schema(), queue_reader()}),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("Invalid max_duration format.")));

  if (GetParam() == GOOGLE_STANDARD_SQL) {
    EXPECT_THAT(
        query_engine().ExecuteSql(
            QueueReceiveQuery(
                "SELECT * FROM RECEIVE_myqueue(max_batch_size => 1 + 1)"),
            QueryContext{queue_schema(), queue_reader()}),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 HasSubstr("Argument 0 is not a literal or parameter. Implicit "
                           "type conversions are not supported.")));
  }

  // 3. Test QueueTVFRule syntax restriction errors (WHERE, ORDER BY, LIMIT).
  for (const std::string& invalid_sql : std::vector<std::string>{
           GetParam() == POSTGRESQL
               ? pg_recv_sql("NULL, NULL, NULL", " WHERE id = 1")
               : "SELECT * FROM RECEIVE_myqueue() WHERE id = 1",
           GetParam() == POSTGRESQL
               ? pg_recv_sql("NULL, NULL, NULL", " ORDER BY id")
               : "SELECT * FROM RECEIVE_myqueue() ORDER BY id",
           GetParam() == POSTGRESQL
               ? pg_recv_sql("NULL, NULL, NULL", " LIMIT 1")
               : "SELECT * FROM RECEIVE_myqueue() LIMIT 1",
           GetParam() == POSTGRESQL
               ? "SELECT * FROM spanner.renewlease_myqueue(ARRAY['t1']) ORDER "
                 "BY 1"
               : "SELECT * FROM RENEWLEASE_myqueue(ARRAY['t1']) ORDER BY 1"}) {
    EXPECT_THAT(
        query_engine().ExecuteSql(QueueReceiveQuery(invalid_sql),
                                  QueryContext{queue_schema(), queue_reader()}),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 HasSubstr("Queue TVF must not be combined with any other SQL "
                           "statements.")));
  }

  // 4. Verify Named Schema Queues are rejected.
  if (GetParam() == GOOGLE_STANDARD_SQL) {
    EXPECT_THAT(
        test::CreateSchemaFromDDL(
            {R"(CREATE SCHEMA myschema)",
             R"(CREATE QUEUE myschema.nsqueue (id INT64 NOT NULL, Payload BYTES(MAX) NOT NULL) PRIMARY KEY (id), OPTIONS (receive_mode = 'PULL'))"},
            type_factory()),
        StatusIs(absl::StatusCode::kUnimplemented,
                 HasSubstr("Queue not yet supported in named schema")));
  }

  // 5. Test Per-Placement Queue TVFs in both dialects.
  if (GetParam() == GOOGLE_STANDARD_SQL
  ) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<const Schema> placement_schema,
        test::CreateSchemaFromDDL(
            GetParam() == POSTGRESQL
                ? std::vector<
                      std::
                          string>{R"(CREATE PLACEMENT p1 WITH (instance_partition = 'part1'))",
                                  R"(CREATE QUEUE pqueue (id bigint NOT NULL, "Payload" bytea NOT NULL, PRIMARY KEY(id)))"}
                : std::vector<
                      std::
                          string>{R"(CREATE PLACEMENT p1 OPTIONS (instance_partition = 'part1'))",
                                  R"(CREATE QUEUE pqueue (id INT64 NOT NULL, Payload BYTES(MAX) NOT NULL) PRIMARY KEY (id), OPTIONS (receive_mode = 'PULL'))"},
            type_factory(), /*proto_descriptor_bytes=*/"", GetParam()));
    test::TestRowReader placement_reader{
        {{"pqueue",
          {{"id", "Payload", "DeliverTime"},
           {googlesql::types::Int64Type(), googlesql::types::BytesType(),
            googlesql::types::TimestampType()},
           {{Int64(42), Bytes("p-msg"), NullTimestamp()}}}}}};

    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        QueryResult placement_res,
        query_engine().ExecuteSql(
            QueueReceiveQuery(
                GetParam() == POSTGRESQL
                    ? "SELECT id, \"Payload\" FROM "
                      "spanner.receive_pqueue_placement_p1(NULL, NULL, NULL)"
                    : "SELECT id, Payload FROM RECEIVE_pqueue_PLACEMENT_p1()"),
            QueryContext{placement_schema.get(), &placement_reader}));
    EXPECT_THAT(
        GetAllColumnValues(std::move(placement_res.rows)),
        IsOkAndHolds(ElementsAre(ElementsAre(Int64(42), Bytes("p-msg")))));
  }

  if (GetParam() == GOOGLE_STANDARD_SQL) {
    // 6. A queue that declares DeliverTime itself must not get a second
    // system-generated deliver time column in the TVF output.
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<const Schema> deliver_time_schema,
        test::CreateSchemaFromDDL(
            {R"(CREATE QUEUE dtqueue (DeliverTime TIMESTAMP NOT NULL, Payload BYTES(MAX) NOT NULL) PRIMARY KEY (DeliverTime), OPTIONS (receive_mode = 'PULL'))"},
            type_factory()));
    test::TestRowReader deliver_time_reader{
        {{"dtqueue",
          {{"DeliverTime", "Payload"},
           {googlesql::types::TimestampType(), googlesql::types::BytesType()},
           {{Timestamp(absl::FromUnixSeconds(7)), Bytes("dt-msg")}}}}}};

    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        QueryResult deliver_time_res,
        query_engine().ExecuteSql(
            QueueReceiveQuery("SELECT * FROM RECEIVE_dtqueue()"),
            QueryContext{deliver_time_schema.get(), &deliver_time_reader}));
    EXPECT_THAT(
        GetColumnNames(*deliver_time_res.rows),
        ElementsAre("DeliverTime", "Payload", "SpannerLeaseExpirationTimestamp",
                    "SpannerLeaseToken", "SpannerLastBatchMessage"));
    EXPECT_TRUE(deliver_time_res.rows->Next());
    EXPECT_EQ(deliver_time_res.rows->ColumnValue(0),
              Timestamp(absl::FromUnixSeconds(7)));
    EXPECT_EQ(deliver_time_res.rows->ColumnValue(1), Bytes("dt-msg"));
    EXPECT_EQ(deliver_time_res.rows->ColumnValue(4), Bool(true));
    EXPECT_FALSE(deliver_time_res.rows->Next());
  }
}

TEST_P(QueryEngineTest, CallCancelQuery) {
  if (GetParam() == POSTGRESQL) {
    // TODO: b/314327062 - Enable for PGSQL once support is added.
    GTEST_SKIP();
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"CALL cancel_query('123')"},
                                QueryContext{schema(), reader()},
                                v1::ExecuteSqlRequest::NORMAL));
  ASSERT_NE(result.rows, nullptr);
}

TEST_P(QueryEngineTest, CallWrongProcedure) {
  if (GetParam() == POSTGRESQL) {
    // This test will be enabled for Psql once the support for
    // query cancellation is in Psql is completed.
    GTEST_SKIP();
  }
  absl::StatusOr<QueryResult> status_or = query_engine().ExecuteSql(
      Query{"CALL wrong_procedure('123')"}, QueryContext{schema(), reader()},
      v1::ExecuteSqlRequest::NORMAL);
  ASSERT_THAT(status_or.status(), StatusIs(StatusCode::kInvalidArgument));
}

TEST_P(QueryEngineTest, ExecuteSqlSelectsOneFromTable) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"SELECT 1 AS one FROM test_table"},
                                QueryContext{schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("one"));
  EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(Int64Type()));
  EXPECT_THAT(
      GetAllColumnValues(std::move(result.rows)),
      IsOkAndHolds(ElementsAre(ElementsAre(Int64(1)), ElementsAre(Int64(1)),
                               ElementsAre(Int64(1)))));
}

TEST_P(QueryEngineTest, ExecuteSqlSelectIsDistinctFrom) {
  std::string sql = GetParam() == POSTGRESQL
                        ? "SELECT 1::bigint IS DISTINCT FROM 2::bigint AS res"
                        : "SELECT 1 IS DISTINCT FROM 2 AS res";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{sql}, QueryContext{schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("res"));
  EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(BoolType()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre(ElementsAre(Bool(true)))));
}

TEST_P(QueryEngineTest, ExecuteSqlSelectIsNotDistinctFrom) {
  std::string sql =
      GetParam() == POSTGRESQL
          ? "SELECT 1::bigint IS NOT DISTINCT FROM 1::bigint AS res"
          : "SELECT 1 IS NOT DISTINCT FROM 1 AS res";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{sql}, QueryContext{schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("res"));
  EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(BoolType()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre(ElementsAre(Bool(true)))));
}

TEST_P(QueryEngineTest, ExecuteSqlSelectIsDistinctFromNull) {
  std::string sql_distinct_null =
      GetParam() == POSTGRESQL
          ? "SELECT NULL::bigint IS DISTINCT FROM NULL AS res"
          : "SELECT NULL IS DISTINCT FROM NULL AS res";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result1,
      query_engine().ExecuteSql(Query{sql_distinct_null},
                                QueryContext{schema(), reader()}));
  ASSERT_NE(result1.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result1.rows)),
              IsOkAndHolds(ElementsAre(ElementsAre(Bool(false)))));

  std::string sql_not_distinct_null =
      GetParam() == POSTGRESQL
          ? "SELECT NULL::bigint IS NOT DISTINCT FROM NULL AS res"
          : "SELECT NULL IS NOT DISTINCT FROM NULL AS res";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result2,
      query_engine().ExecuteSql(Query{sql_not_distinct_null},
                                QueryContext{schema(), reader()}));
  ASSERT_NE(result2.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result2.rows)),
              IsOkAndHolds(ElementsAre(ElementsAre(Bool(true)))));
}

TEST_P(QueryEngineTest, PlanSqlSelectsOneFromTable) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"SELECT 1 AS one FROM test_table"},
                                QueryContext{schema(), reader()},
                                v1::ExecuteSqlRequest::PLAN));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("one"));
  EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(Int64Type()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre()));
}

TEST_P(QueryEngineTest, ExecuteSqlSelectsGenerateUUIDFromTable) {
  // When using the postgres  dialect, generate_uuid() is exposed only via the
  // 'spanner' namespace.
  for (std::string function_call :
       {"GENERATE_UUID()", "SPANNER.GENERATE_UUID()"}) {
    SCOPED_TRACE(absl::StrCat("Using function: ", function_call));
    constexpr absl::string_view sql = "SELECT %s AS uuid FROM test_table";
    absl::StatusOr<QueryResult> status_or =
        query_engine().ExecuteSql(Query{absl::StrFormat(sql, function_call)},
                                  QueryContext{schema(), reader()});

    bool using_pg = GetParam() == POSTGRESQL;
    bool expect_success =
        (!using_pg && function_call == "GENERATE_UUID()") ||
        (using_pg && function_call == "SPANNER.GENERATE_UUID()");
    ASSERT_EQ(status_or.ok(), expect_success) << status_or.status();
    if (expect_success) {
      QueryResult result = std::move(status_or.value());
      ASSERT_NE(result.rows, nullptr);
      EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("uuid"));
      EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(StringType()));

      EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
                  IsOkAndHolds(ElementsAre(ElementsAre(UuidV4StringValue()),
                                           ElementsAre(UuidV4StringValue()),
                                           ElementsAre(UuidV4StringValue()))));
    }
  }
}

TEST_P(QueryEngineTest, ExecuteSqlSelectBitReverse) {
  // When using the postgres dialect, bit_reverse() is exposed only via the
  // 'spanner' namespace.
  for (std::string function_call :
       {"BIT_REVERSE(1, true)", "SPANNER.BIT_REVERSE(1, true)"}) {
    SCOPED_TRACE(absl::StrCat("Using function: ", function_call));
    constexpr absl::string_view sql =
        "SELECT %s AS bit_reverse FROM test_table";
    absl::StatusOr<QueryResult> status_or =
        query_engine().ExecuteSql(Query{absl::StrFormat(sql, function_call)},
                                  QueryContext{schema(), reader()});

    bool using_pg = GetParam() == POSTGRESQL;
    bool expect_success =
        (!using_pg && function_call == "BIT_REVERSE(1, true)") ||
        (using_pg && function_call == "SPANNER.BIT_REVERSE(1, true)");
    ASSERT_EQ(status_or.ok(), expect_success) << status_or.status();
    if (expect_success) {
      QueryResult result = std::move(status_or.value());
      ASSERT_NE(result.rows, nullptr);
      EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("bit_reverse"));
      EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(Int64Type()));

      EXPECT_THAT(
          GetAllColumnValues(std::move(result.rows)),
          IsOkAndHolds(ElementsAre(ElementsAre(Int64(4611686018427387904)),
                                   ElementsAre(Int64(4611686018427387904)),
                                   ElementsAre(Int64(4611686018427387904)))));
    }
  }
}

TEST_P(QueryEngineTest, SelectBitReverseWithDifferentArguments) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }

  constexpr absl::string_view sql = "SELECT BIT_REVERSE(%s)";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{absl::StrFormat(sql, "2, false")},
                                QueryContext{sequence_schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(
      GetAllColumnValues(std::move(result.rows)),
      IsOkAndHolds(ElementsAre(ElementsAre(Int64(4611686018427387904)))));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(result, query_engine().ExecuteSql(
                                   Query{absl::StrFormat(sql, "0, false")},
                                   QueryContext{sequence_schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre(ElementsAre(Int64(0)))));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(result, query_engine().ExecuteSql(
                                   Query{absl::StrFormat(sql, "0, true")},
                                   QueryContext{sequence_schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre(ElementsAre(Int64(0)))));
}

TEST_P(QueryEngineTest, PG_SelectBitReverseWithDifferentArguments) {
  if (GetParam() == GOOGLE_STANDARD_SQL) {
    GTEST_SKIP();
  }

  constexpr absl::string_view sql = "SELECT SPANNER.BIT_REVERSE(%s)";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{absl::StrFormat(sql, "2, false")},
                                QueryContext{sequence_schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(
      GetAllColumnValues(std::move(result.rows)),
      IsOkAndHolds(ElementsAre(ElementsAre(Int64(4611686018427387904)))));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(result, query_engine().ExecuteSql(
                                   Query{absl::StrFormat(sql, "0, false")},
                                   QueryContext{sequence_schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre(ElementsAre(Int64(0)))));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(result, query_engine().ExecuteSql(
                                   Query{absl::StrFormat(sql, "0, true")},
                                   QueryContext{sequence_schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre(ElementsAre(Int64(0)))));
}

TEST_P(QueryEngineTest, ExecuteSqlSelectGetInternalSequenceState) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }
  // When using the postgres dialect, GET_INTERNAL_SEQUENCE_STATE() is exposed
  // only via the 'spanner' namespace.
  for (std::string function_call :
       {"GET_INTERNAL_SEQUENCE_STATE(SEQUENCE myseq)",
        "SPANNER.GET_INTERNAL_SEQUENCE_STATE('myseq')"}) {
    SCOPED_TRACE(absl::StrCat("Using function: ", function_call));
    constexpr absl::string_view sql = "SELECT %s AS state FROM test_table";
    absl::StatusOr<QueryResult> status_or =
        query_engine().ExecuteSql(Query{absl::StrFormat(sql, function_call)},
                                  QueryContext{sequence_schema(), reader()});

    bool using_pg = GetParam() == POSTGRESQL;
    bool expect_success =
        (!using_pg &&
         function_call == "GET_INTERNAL_SEQUENCE_STATE(SEQUENCE myseq)") ||
        (using_pg &&
         function_call == "SPANNER.GET_INTERNAL_SEQUENCE_STATE('myseq')");
    ASSERT_EQ(status_or.ok(), expect_success) << status_or.status();
    if (expect_success) {
      QueryResult result = std::move(status_or.value());
      ASSERT_NE(result.rows, nullptr);
      EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("state"));
      EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(Int64Type()));

      EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
                  IsOkAndHolds(ElementsAre(ElementsAre(NullInt64()),
                                           ElementsAre(NullInt64()),
                                           ElementsAre(NullInt64()))));
    }
  }
}

TEST_P(QueryEngineTest, ExecuteSqlSelectGetInternalSequenceStateInvalidArg) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }

  constexpr absl::string_view sql = "SELECT GET_INTERNAL_SEQUENCE_STATE(%s)";

  // Invalid input: SEQUENCE keyword without the identifier
  EXPECT_THAT(
      query_engine().ExecuteSql(Query{absl::StrFormat(sql, "SEQUENCE")},
                                QueryContext{sequence_schema(), reader()}),
      googlesql_base::testing::StatusIs(
          StatusCode::kInvalidArgument,
          testing::HasSubstr("Unrecognized name: SEQUENCE")));

  // Invalid input: empty argument
  EXPECT_THAT(
      query_engine().ExecuteSql(Query{absl::StrFormat(sql, "")},
                                QueryContext{sequence_schema(), reader()}),
      googlesql_base::testing::StatusIs(
          StatusCode::kInvalidArgument,
          testing::HasSubstr("No matching signature for function")));

  // Invalid input: invalid type
  EXPECT_THAT(
      query_engine().ExecuteSql(Query{absl::StrFormat(sql, "1234")},
                                QueryContext{sequence_schema(), reader()}),
      googlesql_base::testing::StatusIs(
          StatusCode::kInvalidArgument,
          testing::HasSubstr("No matching signature for function")));

  // Invalid input: extra argument
  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{absl::StrFormat(sql, "SEQUENCE myseq, SEQUENCE myseq2")},
          QueryContext{sequence_schema(), reader()}),
      googlesql_base::testing::StatusIs(
          StatusCode::kInvalidArgument,
          testing::HasSubstr("No matching signature for function")));
}

TEST_P(QueryEngineTest, ExecuteSqlSelectGetTableColumnIdentityState) {
  test::ScopedEmulatorFeatureFlagsSetter setter(
      {.enable_identity_columns = true});

  // When using the postgres dialect, GET_TABLE_COLUMN_IDENTITY_STATE() is
  // exposed only via the 'spanner' namespace.
  std::string function_call =
      "GET_TABLE_COLUMN_IDENTITY_STATE('test_id_table.int64_col')";
  if (GetParam() == POSTGRESQL) {
    function_call = absl::StrCat("SPANNER.", function_call);
  }

  // Success case.
  std::string sql = absl::StrFormat("SELECT %s AS state", function_call);
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{sql},
                                QueryContext{sequence_schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("state"));
  EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(Int64Type()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre(ElementsAre(NullInt64()))));

  // Error case.
  std::string invalid_sql =
      "SELECT "
      "INVALID_SCHEMA.GET_TABLE_COLUMN_IDENTITY_STATE('test_id_"
      "table.int64_col') AS state";
  if (GetParam() == POSTGRESQL) {
    EXPECT_THAT(
        query_engine().ExecuteSql(Query{invalid_sql},
                                  QueryContext{sequence_schema(), reader()}),
        StatusIs(StatusCode::kInvalidArgument,
                 HasSubstr("function "
                           "invalid_schema.get_table_column_identity_state("
                           "unknown) does not exist")));
  } else {
    EXPECT_THAT(
        query_engine().ExecuteSql(Query{invalid_sql},
                                  QueryContext{sequence_schema(), reader()}),
        StatusIs(StatusCode::kInvalidArgument,
                 HasSubstr("Function not found")));
  }
}

TEST_P(QueryEngineTest, ExecuteSqlSelectsOneColumnFromTable) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"SELECT string_col FROM test_table"},
                                QueryContext{schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("string_col"));
  EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(StringType()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(String("one")),
                                                ElementsAre(String("two")),
                                                ElementsAre(String("four")))));
}

TEST_P(QueryEngineTest, PlanSqlSelectsOneColumnFromTable) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"SELECT string_col FROM test_table"},
                                QueryContext{schema(), reader()},
                                v1::ExecuteSqlRequest::PLAN));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("string_col"));
  EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(StringType()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre()));
}

TEST_P(QueryEngineTest, PlanSqlRecognizesAllParameterTypes) {
  Query query;
  if (GetParam() == POSTGRESQL) {
    query = Query{
        "SELECT "
        "cast($1 as varchar) as string_param, "
        "cast($2 as bigint) as int64_param, "
        "cast($3 as bool) as bool_param, "
        "cast($4 as bytea) as bytes_param, "
        "cast($5 as float8) as float64_param, "
        "cast($6 as jsonb) as json_param, "
        "cast($7 as numeric) as numeric_param, "
        "cast($8 as timestamptz) as timestamp_param, "
        "cast($9 as date) as date_param"};
  } else {
    query = Query{
        "SELECT "
        "cast(@p1 as string) as string_param, "
        "@p2 as int64_param, "
        "cast(@p3 as bool) as bool_param, "
        "cast(@p4 as bytes) as bytes_param, "
        "cast(@p5 as float64) as float64_param, "
        "cast(@p6 as json) as json_param, "
        "cast(@p7 as numeric) as numeric_param, "
        "cast(@p8 as timestamp) as timestamp_param, "
        "cast(@p9 as date) as date_param"};
  }

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{schema(), reader()},
                                v1::ExecuteSqlRequest::PLAN));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetParamNames(result), ElementsAre("p1", "p2", "p3", "p4", "p5",
                                                 "p6", "p7", "p8", "p9"));
  EXPECT_THAT(
      GetParamTypes(result),
      ElementsAre(
          StringType(), Int64Type(), BoolType(), BytesType(), Float64Type(),
          GetParam() == POSTGRESQL ? testing::Eq(GetPgJsonbType()) : JsonType(),
          GetParam() == POSTGRESQL ? testing::Eq(GetPgNumericType())
                                   : NumericType(),
          TimestampType(), DateType()));
}

TEST_P(QueryEngineTest, PlanSqlRecognizesFloat32Types) {
  Query query;
  if (GetParam() == POSTGRESQL) {
    query = Query{"SELECT cast($1 as float4) as float32_param;"};
  } else {
    query = Query{"SELECT cast(@p1 as float32) as float32_param;"};
  }

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{schema(), reader()},
                                v1::ExecuteSqlRequest::PLAN));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetParamNames(result), ElementsAre("p1"));
  EXPECT_THAT(GetParamTypes(result), ElementsAre(Float32Type()));
}

TEST_P(QueryEngineTest, PlanSqlRecognizesIntervalTypes) {
  Query query;
  if (GetParam() == POSTGRESQL) {
    query = Query{"SELECT cast($1 as INTERVAL) as interval_param;"};
  } else {
    query = Query{"SELECT cast(@p1 as INTERVAL) as interval_param;"};
  }

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{schema(), reader()},
                                v1::ExecuteSqlRequest::PLAN));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetParamNames(result), ElementsAre("p1"));
  EXPECT_THAT(GetParamTypes(result), ElementsAre(IntervalType()));
}

TEST_P(QueryEngineTest, PlanSqlHonorsWireTypingWithPartialInlineCasts) {
  if (GetParam() == GOOGLE_STANDARD_SQL) {
    GTEST_SKIP() << "This test is specific to PostgreSQL dialect.";
  }

  Query query;
  query.sql = "SELECT $1::VARCHAR, $2";
  query.declared_params["2"] = String("hello");

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{schema(), reader()},
                                v1::ExecuteSqlRequest::PLAN));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetParamNames(result), ElementsAre("p1", "p2"));
  EXPECT_THAT(GetParamTypes(result), ElementsAre(StringType(), StringType()));
}

TEST_P(QueryEngineTest, PlanSqlAcceptsIncompleteParameters) {
  Query query;
  if (GetParam() == POSTGRESQL) {
    query = {
        "SELECT string_col FROM test_table "
        "WHERE string_col=$1 and int64_col=$2",
        {{"p2", Int64(1)}}};
  } else {
    query = {
        "SELECT string_col FROM test_table "
        "WHERE string_col=@p1 and int64_col=@p2",
        {{"p2", Int64(1)}}};
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{schema(), reader()},
                                v1::ExecuteSqlRequest::PLAN));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("string_col"));
  EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(StringType()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre()));
  EXPECT_THAT(GetParamNames(result), ElementsAre("p1", "p2"));
  EXPECT_THAT(GetParamTypes(result), ElementsAre(StringType(), Int64Type()));
}

TEST_P(QueryEngineTest, ExecuteSqlRefusesIncompleteParameters) {
  Query query;
  if (GetParam() == POSTGRESQL) {
    query = {"SELECT string_col FROM test_table WHERE string_col=$1"};
  } else {
    query = {"SELECT string_col FROM test_table WHERE string_col=@p1"};
  }
  EXPECT_THAT(query_engine().ExecuteSql(query, QueryContext{schema(), reader()},
                                        v1::ExecuteSqlRequest::NORMAL),
              StatusIs(StatusCode::kInvalidArgument,
                       HasSubstr("Incomplete query parameters")));
}

TEST_P(QueryEngineTest, ExecuteSqlAcceptsNonNullUntypedParameter) {
  Query query;
  google::protobuf::Value p1, p2;
  p1.set_string_value("0001-01-01T00:00:00.00Z");
  p2.set_string_value("0001-01-01");
  if (GetParam() == POSTGRESQL) {
    query = {/*sql=*/
             "SELECT int64_col FROM timestamp_date_table WHERE "
             "timestamp_col=$1 AND date_col=$2",
             /*declared_params=*/{},
             /*undeclared_params=*/{{"p1", p1}, {"p2", p2}}};
  } else {
    query = {/*sql=*/
             "SELECT int64_col FROM timestamp_date_table WHERE "
             "timestamp_col=@p1 AND date_col=@p2",
             /*declared_params=*/{},
             /*undeclared_params=*/{{"p1", p1}, {"p2", p2}}};
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          query,
          QueryContext{timestamp_date_schema(), timestamp_date_table_reader()},
          v1::ExecuteSqlRequest::NORMAL));
  EXPECT_THAT(GetParamNames(result), ElementsAre("p1", "p2"));
  EXPECT_THAT(GetParamTypes(result), ElementsAre(TimestampType(), DateType()));
}

TEST_P(QueryEngineTest, ExecuteSqlSelectsOneColumnFromTableWithForceIndexHint) {
  std::string hint = (GetParam() == POSTGRESQL)
                         ? "/*@ force_index=test_index */"
                         : "@{force_index=test_index}";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{absl::Substitute("SELECT string_col FROM test_table$0", hint)},
          QueryContext{schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("string_col"));
  EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(StringType()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(String("one")),
                                                ElementsAre(String("two")),
                                                ElementsAre(String("four")))));
}

TEST_P(QueryEngineTest,
       ExecuteSqlSelectsOneColumnFromTableWithBaseTableStatementHint) {
  std::string hint = (GetParam() == POSTGRESQL)
                         ? "/*@ force_index=_base_table */"
                         : "@{force_index=_base_table}";
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{absl::Substitute("$0 SELECT string_col FROM test_table", hint)},
          QueryContext{schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("string_col"));
  EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(StringType()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(String("one")),
                                                ElementsAre(String("two")),
                                                ElementsAre(String("four")))));
}

TEST_P(QueryEngineTest, ExecuteSqlSelectsAllColumnsFromTable) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"SELECT * FROM test_table"},
                                QueryContext{schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows),
              ElementsAre("int64_col", "string_col"));
  EXPECT_THAT(GetColumnTypes(*result.rows),
              ElementsAre(Int64Type(), StringType()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(
                  UnorderedElementsAre(ElementsAre(Int64(1), String("one")),
                                       ElementsAre(Int64(2), String("two")),
                                       ElementsAre(Int64(4), String("four")))));
}

TEST_P(QueryEngineTest, ExecuteSqlSelectsParameterValuesFromTable) {
  Query query;
  if (GetParam() == POSTGRESQL) {
    query = {"SELECT $1 AS int64_p, $2 AS string_p FROM test_table",
             {{"p1", Int64(24)}, {"p2", String("bar")}}};
  } else {
    query = {
        "SELECT @int64_p AS int64_p, @string_p AS string_p FROM test_table",
        {{"int64_p", Int64(24)}, {"string_p", String("bar")}}};
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("int64_p", "string_p"));
  EXPECT_THAT(GetColumnTypes(*result.rows),
              ElementsAre(Int64Type(), StringType()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(
                  UnorderedElementsAre(ElementsAre(Int64(24), String("bar")),
                                       ElementsAre(Int64(24), String("bar")),
                                       ElementsAre(Int64(24), String("bar")))));
}

TEST_P(QueryEngineTest, ExecuteSqlSelectsCountFromTable) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(QueryResult result,
                       query_engine().ExecuteSql(
                           Query{"SELECT COUNT(*) AS count FROM test_table"},
                           QueryContext{schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("count"));
  EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(Int64Type()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre(ElementsAre(Int64(3)))));
}

TEST_P(QueryEngineTest, ExecuteSqlSelectSoundex) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }

  struct SoundexFunctionTestCase {
    std::string input;
    std::string expected;
  };
  // SOUNDEX is a GoogleSQL built-in functions and we have compliance
  // tests to cover their correctness already. This test is a quick sanity check
  // to confirm that these functions are callable from emulator interface.
  std::vector<SoundexFunctionTestCase> test_cases = {
      {"Ashcraft", "A261"},
      {"Raven", "R150"},
      {"Ribbon", "R150"},
      {"apple", "a140"},
      {"Hello world!", "H464"},
      {"H3##!@llo w00orld!", "H464"},
      {"#1", ""},
  };

  constexpr absl::string_view sql = "SELECT SOUNDEX('%s');";
  for (const auto& test_case : test_cases) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        QueryResult result,
        query_engine().ExecuteSql(Query{absl::StrFormat(sql, test_case.input)},
                                  QueryContext{schema(), reader()}));
    ASSERT_NE(result.rows, nullptr);
    EXPECT_THAT(
        GetAllColumnValues(std::move(result.rows)),
        IsOkAndHolds(ElementsAre(ElementsAre(String(test_case.expected)))));
  }
}

TEST_P(QueryEngineTest, ExecuteSqlQueryStringTooLong) {
  std::string long_str = std::string(limits::kMaxQueryStringSize + 1, 'a');
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{absl::Substitute("SELECT '$0'", long_str)},
                  QueryContext{schema(), reader()}),
              StatusIs(StatusCode::kInvalidArgument,
                       HasSubstr("exceeds maximum allowed length")));
}

TEST_P(QueryEngineTest, PartitionableSimpleScan) {
  Query query{"SELECT string_col FROM test_table"};
  GOOGLESQL_ASSERT_OK(query_engine().IsPartitionable(
      query, QueryContext{multi_table_schema(), reader()}));
}

TEST_P(QueryEngineTest, PartitionableSimpleScanFilter) {
  Query query{"SELECT string_col FROM test_table WHERE string_col = 'a'"};
  GOOGLESQL_ASSERT_OK(query_engine().IsPartitionable(
      query, QueryContext{multi_table_schema(), reader()}));
}

TEST_P(QueryEngineTest, PartitionableSimpleScanSubqueryColumn) {
  StatusCode error_code = StatusCode::kInvalidArgument;
  std::string error_msg = kQueryContainsSubqueryError;
  Query query{
      "SELECT string_col, ARRAY(SELECT child_key from child_table) FROM "
      "test_table"};
  EXPECT_THAT(query_engine().IsPartitionable(
                  query, QueryContext{multi_table_schema(), reader()}),
              StatusIs(error_code, HasSubstr(error_msg)));
}

TEST_P(QueryEngineTest, PartitionableSimpleScanNoTable) {
  Query query{"SELECT a FROM UNNEST(ARRAY[1, 2, 3]) AS a"};
  GOOGLESQL_ASSERT_OK(query_engine().IsPartitionable(
      query, QueryContext{multi_table_schema(), reader()}));
}

TEST_P(QueryEngineTest, PartitionableSimpleScanFilterNoTable) {
  Query query{"SELECT a FROM UNNEST(ARRAY[1, 2, 3]) AS a WHERE a = 1"};
  GOOGLESQL_ASSERT_OK(query_engine().IsPartitionable(
      query, QueryContext{multi_table_schema(), reader()}));
}

TEST_P(QueryEngineTest, PartitionableExecuteSqlSimpleScanFilterSubquery) {
  Query query{
      "SELECT string_col FROM test_table WHERE string_col = 'a' AND EXISTS "
      "(SELECT child_key FROM child_table)"};
  EXPECT_THAT(query_engine().IsPartitionable(
                  query, QueryContext{multi_table_schema(), reader()}),
              StatusIs(StatusCode::kInvalidArgument,
                       HasSubstr(kQueryContainsSubqueryError)));
}

TEST_P(QueryEngineTest, PartitionableSimpleScanFilterSubqueryInExpr) {
  Query query{
      "SELECT string_col FROM test_table WHERE int64_col IN "
      "(SELECT child_key FROM child_table)"};
  EXPECT_THAT(query_engine().IsPartitionable(
                  query, QueryContext{multi_table_schema(), reader()}),
              StatusIs(StatusCode::kInvalidArgument,
                       HasSubstr(kQueryContainsSubqueryError)));
}

TEST_P(QueryEngineTest, NonPartitionableSelectsFromTwoTable) {
  Query query{"SELECT t1.string_col FROM test_table AS t1, test_table2 AS t2"};
  EXPECT_THAT(query_engine().IsPartitionable(
                  query, QueryContext{multi_table_schema(), reader()}),
              StatusIs(StatusCode::kInvalidArgument,
                       HasSubstr(kQueryNotASimpleTableScanError)));
}

// TODO: turn on test once parent child join implemented.
TEST_P(QueryEngineTest, DISABLED_PartitionableParentChildTable) {
  Query query{
      "SELECT t1.string_col FROM test_table AS t1, child_table AS t2 WHERE "
      "t1.int64_col = t2.int64_col"};
  GOOGLESQL_ASSERT_OK(query_engine().IsPartitionable(
      query, QueryContext{multi_table_schema(), reader()}));
}

TEST_P(QueryEngineTest, InsertOrIgnoreDmlFlagDisabled) {
  test::ScopedEmulatorFeatureFlagsSetter setter(
      {.enable_upsert_queries = false});
  MockRowWriter writer;
  if (GetParam() == GOOGLE_STANDARD_SQL) {
    EXPECT_THAT(
        query_engine().ExecuteSql(
            Query{"INSERT OR IGNORE INTO test_table (int64_col) VALUES(1)"},
            QueryContext{schema(), reader(), &writer}),
        StatusIs(
            StatusCode::kUnimplemented,
            HasSubstr(
                "Insert or ignore statement is not supported in Emulator")));
  } else {
    EXPECT_THAT(
        query_engine().ExecuteSql(
            Query{"INSERT INTO test_table (int64_col) VALUES(1) "
                  "ON CONFLICT(int64_col) DO NOTHING"},
            QueryContext{schema(), reader(), &writer}),
        StatusIs(
            StatusCode::kUnimplemented,
            HasSubstr(
                "Insert or ignore statement is not supported in Emulator")));
  }
}

TEST_P(QueryEngineTest, InsertOnConflictDmlDoNothingFeatureFlagDisabled) {
  test::ScopedEmulatorFeatureFlagsSetter setter(
      {.enable_insert_on_conflict_dml = false});

  if (GetParam() == GOOGLE_STANDARD_SQL) {
    MockRowWriter writer;
    EXPECT_THAT(query_engine().ExecuteSql(
                    Query{"INSERT INTO test_table (int64_col) VALUES(1) "
                          "ON CONFLICT(int64_col) DO NOTHING"},
                    QueryContext{schema(), reader(), &writer}),
                StatusIs(StatusCode::kInvalidArgument,
                         HasSubstr("ON CONFLICT is not supported")));
  } else if (GetParam() == POSTGRESQL) {
    // ON CONFLICT is already supported in PG., so the query should be executed
    // successfully.
    MockRowWriter writer;
    GOOGLESQL_EXPECT_OK(query_engine().ExecuteSql(
        Query{"INSERT INTO test_table (int64_col) VALUES(1) "
              "ON CONFLICT(int64_col) DO NOTHING"},
        QueryContext{schema(), reader(), &writer}));
  }
}

TEST_P(QueryEngineTest,
       InsertOnConflictDmlDoNothingOnUniqueIndexFeatureFlagDisabled) {
  test::ScopedEmulatorFeatureFlagsSetter setter(
      {.enable_insert_on_conflict_dml = false});

  // Conflict target is a `string_col` which is a UNIQUE index key column.
  // PG and GSQL return different error messages for this case.
  Query query{
      "INSERT INTO test_table (int64_col) VALUES(1) "
      "ON CONFLICT(string_col) DO NOTHING"};
  MockRowWriter writer;
  if (GetParam() == POSTGRESQL) {
    EXPECT_THAT(
        query_engine().ExecuteSql(query,
                                  QueryContext{schema(), reader(), &writer}),
        StatusIs(StatusCode::kUnimplemented,
                 HasSubstr(
                     "Column 'string_col' is not a key column. "
                     "Columns other than primary key columns are not supported "
                     "as ON CONFLICT targets")));
  } else {
    EXPECT_THAT(query_engine().ExecuteSql(
                    query, QueryContext{schema(), reader(), &writer}),
                StatusIs(StatusCode::kInvalidArgument,
                         HasSubstr("ON CONFLICT is not supported")));
  }
}

TEST_P(QueryEngineTest, InsertOnConflictDmlDoUpdateDisabled) {
  test::ScopedEmulatorFeatureFlagsSetter setter(
      {.enable_insert_on_conflict_dml = false});

  Query query{
      "INSERT INTO test_table (int64_col) VALUES(1) "
      "ON CONFLICT(int64_col) DO UPDATE "
      "SET int64_col = 10"};
  MockRowWriter writer;
  if (GetParam() == POSTGRESQL) {
    EXPECT_THAT(
        query_engine().ExecuteSql(query,
                                  QueryContext{schema(), reader(), &writer}),
        StatusIs(StatusCode::kUnimplemented,
                 HasSubstr("Column 'int64_col' must be set to the insert value "
                           "in the statement using excluded.int64_col in the "
                           "ON CONFLICT DO UPDATE SET clause")));
  } else {
    EXPECT_THAT(query_engine().ExecuteSql(
                    query, QueryContext{schema(), reader(), &writer}),
                StatusIs(StatusCode::kInvalidArgument,
                         HasSubstr("ON CONFLICT is not supported")));
  }
}

TEST_P(QueryEngineTest, InsertOnConflictNullFilteredIndex) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<const Schema> schema,
      test::CreateSchemaFromDDL(
          {
              R"(CREATE TABLE test_table (
                int64_col INT64, string_col STRING(MAX), bool_col BOOL)
                PRIMARY KEY (string_col))",
              R"(CREATE UNIQUE NULL_FILTERED INDEX test_index1
              ON test_table (int64_col))",
              R"(CREATE UNIQUE INDEX test_index2 ON test_table (bool_col)
              WHERE bool_col IS NOT NULL)",
          },
          type_factory(),
          /*proto_descriptor_bytes=*/""));

  test::TestRowReader reader{
      {{"test_table",
        {{"int64_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType()},
         {{Int64(1), String("one")},
          {Int64(2), String("two")},
          {Int64(3), String("three")}}}}}};
  QueryResult result;

  MockRowWriter writer;
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{R"(INSERT INTO test_table (int64_col, string_col)
                        VALUES (1, 'one') ON CONFLICT(int64_col)
                        DO UPDATE SET int64_col = excluded.int64_col)"},
                  QueryContext{schema.get(), &reader, &writer}),
              StatusIs(StatusCode::kUnimplemented,
                       HasSubstr("Null filtered index as conflict target "
                                 "is not supported: test_index1")));
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{R"(INSERT INTO test_table (int64_col, string_col)
                        VALUES (1, 'one') ON CONFLICT(bool_col)
                        DO UPDATE SET int64_col = excluded.int64_col)"},
                  QueryContext{schema.get(), &reader, &writer}),
              StatusIs(StatusCode::kUnimplemented,
                       HasSubstr("Null filtered index as conflict target is "
                                 "not supported: test_index2")));
}

TEST_P(QueryEngineTest, InsertOrIgnoreDmlWithReturningFlagDisabled) {
  test::ScopedEmulatorFeatureFlagsSetter setter(
      {.enable_upsert_queries_with_returning = false,
       .enable_insert_on_conflict_dml = false});
  MockRowWriter writer;
  if (GetParam() == GOOGLE_STANDARD_SQL) {
    EXPECT_THAT(
        query_engine().ExecuteSql(
            Query{"INSERT OR IGNORE INTO test_table (int64_col) VALUES(1) "
                  "THEN RETURN *"},
            QueryContext{schema(), reader(), &writer}),
        StatusIs(
            StatusCode::kUnimplemented,
            HasSubstr("Returning clause in Insert or ignore statement is not "
                      "supported in Emulator")));
  } else {
    EXPECT_THAT(
        query_engine().ExecuteSql(
            Query{"INSERT INTO test_table (int64_col) VALUES(1) "
                  "ON CONFLICT(int64_col) DO NOTHING RETURNING *"},
            QueryContext{schema(), reader(), &writer}),
        StatusIs(
            StatusCode::kUnimplemented,
            HasSubstr("Returning clause in Insert or ignore statement is not "
                      "supported in Emulator")));
  }
}

TEST_P(QueryEngineTest, InsertOrUpdateDmlFlagDisabled) {
  test::ScopedEmulatorFeatureFlagsSetter setter(
      {.enable_upsert_queries = false, .enable_insert_on_conflict_dml = false});
  MockRowWriter writer;
  if (GetParam() == GOOGLE_STANDARD_SQL) {
    EXPECT_THAT(
        query_engine().ExecuteSql(
            Query{"INSERT OR UPDATE INTO test_table (int64_col) VALUES(1)"},
            QueryContext{schema(), reader(), &writer}),
        StatusIs(
            StatusCode::kUnimplemented,
            HasSubstr(
                "Insert or update statement is not supported in Emulator")));
  } else {
    EXPECT_THAT(
        query_engine().ExecuteSql(
            Query{"INSERT INTO test_table (int64_col) VALUES(1) "
                  "ON CONFLICT(int64_col) DO UPDATE "
                  "SET int64_col = excluded.int64_col"},
            QueryContext{schema(), reader(), &writer}),
        StatusIs(
            StatusCode::kUnimplemented,
            HasSubstr(
                "Insert or update statement is not supported in Emulator")));
  }
}

TEST_P(QueryEngineTest, InsertOrUpdateDmlWithReturningFlagDisabled) {
  test::ScopedEmulatorFeatureFlagsSetter setter(
      {.enable_upsert_queries_with_returning = false,
       .enable_insert_on_conflict_dml = false});
  MockRowWriter writer;
  if (GetParam() == GOOGLE_STANDARD_SQL) {
    EXPECT_THAT(
        query_engine().ExecuteSql(
            Query{"INSERT OR UPDATE INTO test_table (int64_col) VALUES(1) "
                  "THEN RETURN *"},
            QueryContext{schema(), reader(), &writer}),
        StatusIs(
            StatusCode::kUnimplemented,
            HasSubstr("Returning clause in Insert or update statement is not "
                      "supported in Emulator")));
  } else {
    EXPECT_THAT(
        query_engine().ExecuteSql(
            Query{"INSERT INTO test_table (int64_col) VALUES(1) "
                  "ON CONFLICT(int64_col) DO UPDATE "
                  "SET int64_col = excluded.int64_col RETURNING *"},
            QueryContext{schema(), reader(), &writer}),
        StatusIs(
            StatusCode::kUnimplemented,
            HasSubstr("Returning clause in Insert or update statement is not "
                      "supported in Emulator")));
  }
}

TEST_P(QueryEngineTest, ExecuteInsertsTwoRows) {
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(
              AllOf(Field(&MutationOp::type, MutationOpType::kInsert),
                    Field(&MutationOp::table, "test_table"),
                    Field(&MutationOp::columns,
                          std::vector<std::string>{"int64_col", "string_col"}),
                    Field(&MutationOp::rows,
                          UnorderedElementsAre(
                              ValueList{Int64(3), String("three")},
                              ValueList{Int64(5), String("five")})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{"INSERT INTO test_table (int64_col, string_col) "
                "VALUES(5, 'five'), (3, 'three')"},
          QueryContext{schema(), reader(), &writer}));
  EXPECT_EQ(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);
}

TEST_P(QueryEngineTest, ExecuteInsertsTwoRowsIntoSequenceTable) {
  std::string returning =
      (GetParam() == POSTGRESQL) ? "RETURNING" : "THEN RETURN";
  MockRowWriter writer;
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{absl::StrCat("INSERT INTO test_table (string_col) VALUES "
                             "('one'), ('two') ",
                             returning, " int64_col as col")},
          QueryContext{sequence_schema(), reader(), &writer}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);
  EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(Int64Type()));
}

TEST_P(QueryEngineTest, ExecuteSqlDeleteRows) {
  MockRowWriter writer;
  EXPECT_CALL(writer,
              Write(Property(
                  &Mutation::ops,
                  UnorderedElementsAre(AllOf(
                      Field(&MutationOp::type, MutationOpType::kDelete),
                      Field(&MutationOp::table, "test_table"),
                      Field(&MutationOp::key_set,
                            Property(&KeySet::keys, UnorderedElementsAre(
                                                        Key{{Int64(2)}},
                                                        Key{{Int64(4)}}))))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"DELETE FROM test_table "
                                      "WHERE int64_col > 1"},
                                QueryContext{schema(), reader(), &writer}));
  EXPECT_EQ(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);
}

TEST_P(QueryEngineTest, ExecuteSqlUpdatesRows) {
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kUpdate),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"int64_col", "string_col"}),
              Field(
                  &MutationOp::rows,
                  UnorderedElementsAre(ValueList{Int64(2), String("foo")},
                                       ValueList{Int64(4), String("foo")})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(QueryResult result,
                       query_engine().ExecuteSql(
                           Query{"UPDATE test_table "
                                 "SET string_col = 'foo' WHERE int64_col > 1"},
                           QueryContext{schema(), reader(), &writer}));
  EXPECT_EQ(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);
}

TEST_P(QueryEngineTest, CannotInsertDuplicateValuesForPrimaryKey) {
  MockRowWriter writer;
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{"INSERT INTO test_table (int64_col, string_col) "
                        "VALUES(2, 'another two')"},
                  QueryContext{schema(), reader(), &writer}),
              StatusIs(StatusCode::kAlreadyExists));
}

TEST_P(QueryEngineTest, CanInsertZeroRowsWithSelectStatement) {
  std::string select = (GetParam() == POSTGRESQL)
                           ? "SELECT 2::bigint, 'another_two'::varchar\n"
                             "FROM (SELECT 1::bigint) t\n"
                             "WHERE NOT EXISTS (\n"
                             "  SELECT int64_col\n"
                             "  FROM test_table\n"
                             "  WHERE int64_col=2::bigint\n"
                             ")"
                           : "SELECT 2, 'another_two'\n"
                             "FROM UNNEST([1])\n"
                             "WHERE NOT EXISTS (\n"
                             "  SELECT int64_col\n"
                             "  FROM test_table\n"
                             "  WHERE int64_col=2\n"
                             ")";

  MockRowWriter writer;
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{"INSERT INTO test_table (int64_col, string_col) " + select},
          QueryContext{schema(), reader(), &writer}));
  EXPECT_EQ(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 0);
}

TEST_P(QueryEngineTest, ConnotUpdatePrimaryKey) {
  MockRowWriter writer;
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{"UPDATE test_table SET int64_col=2 WHERE int64_col=2"},
                  QueryContext{schema(), reader(), &writer}),
              StatusIs(StatusCode::kInvalidArgument));
}

TEST_P(QueryEngineTest, InsertOnConflictNonexistentConflictTarget) {
  MockRowWriter writer;
  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{"INSERT INTO test_table (int64_col, string_col) "
                "VALUES(10, 'ten') "
                "ON CONFLICT(int64_col, string_col) DO NOTHING"},
          QueryContext{schema(), reader(), &writer}),
      StatusIs(StatusCode::kFailedPrecondition,
               HasSubstr("There is no unique constraint matching the ON "
                         "CONFLICT specification")));
}

TEST_P(QueryEngineTest, InsertOnConflictDoNothingEmptyConflictTarget) {
  MockRowWriter writer;
  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{"INSERT INTO test_table (int64_col, string_col) "
                "VALUES(10, 'ten') ON CONFLICT DO NOTHING"},
          QueryContext{schema(), reader(), &writer}),
      StatusIs(StatusCode::kUnimplemented,
               HasSubstr("ON CONFLICT clause with empty conflict target in "
                         "INSERT statement is not supported in Emulator")));
}

TEST_P(QueryEngineTest, InsertOnConflictDoNothingDml) {
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(
              AllOf(Field(&MutationOp::type, MutationOpType::kInsert),
                    Field(&MutationOp::table, "test_table"),
                    Field(&MutationOp::columns,
                          std::vector<std::string>{"int64_col", "string_col"}),
                    Field(&MutationOp::rows,
                          UnorderedElementsAre(
                              ValueList{Int64(10), String("ten")},
                              ValueList{Int64(3), String("three")})))))))
      .Times(2)
      .WillOnce(Return(absl::OkStatus()));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{"INSERT INTO test_table (int64_col, string_col) "
                "VALUES(10, 'ten'), (1, 'one'), (10, 'ten'), (3, 'three') "
                "ON CONFLICT(int64_col) DO NOTHING"},
          QueryContext{schema(), reader(), &writer}));

  ASSERT_EQ(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);

  // Test same input with INSERT...SELECT
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      result, query_engine().ExecuteSql(
                  Query{"INSERT INTO test_table (int64_col, string_col) "
                        "(SELECT 10, 'ten' UNION ALL SELECT 1, 'one' UNION ALL "
                        " SELECT 10, 'ten' UNION ALL SELECT 3, 'three') "
                        "ON CONFLICT(int64_col) DO NOTHING"},
                  QueryContext{schema(), reader(), &writer}));

  ASSERT_EQ(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);
}

TEST_P(QueryEngineTest, InsertOnConflictDoNothingDmlWithReturning) {
  std::string returning =
      (GetParam() == POSTGRESQL) ? "RETURNING" : "THEN RETURN";
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(
              AllOf(Field(&MutationOp::type, MutationOpType::kInsert),
                    Field(&MutationOp::table, "test_table"),
                    Field(&MutationOp::columns,
                          std::vector<std::string>{"int64_col", "string_col"}),
                    Field(&MutationOp::rows,
                          UnorderedElementsAre(
                              ValueList{Int64(10), String("ten")},
                              ValueList{Int64(3), String("three")})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{absl::StrCat(
              "INSERT INTO test_table (int64_col, string_col) "
              "VALUES(10, 'ten'), (1, 'one'), (10, 'ten'), (3, 'three') "
              "ON CONFLICT(int64_col) DO NOTHING ",
              returning, " int64_col + 1 AS new_col1, string_col AS new_col")},
          QueryContext{schema(), reader(), &writer}));

  EXPECT_EQ(result.modified_row_count, 2);
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("new_col1", "new_col"));
  EXPECT_THAT(GetColumnTypes(*result.rows),
              ElementsAre(Int64Type(), StringType()));
  EXPECT_THAT(
      GetAllColumnValues(std::move(result.rows)),
      IsOkAndHolds(UnorderedElementsAre(ValueList{Int64(11), String("ten")},
                                        ValueList{Int64(4), String("three")})));
}

TEST_P(QueryEngineTest,
       InsertOnConflictDoNothingDmlConflictTargetUniqueIndexGsql) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP() << "Index is null filtered in PostgreSQL by default that is "
                    "not supported in Spanner yet.";
  }
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"int64_col", "string_col"}),
              Field(&MutationOp::rows, UnorderedElementsAre(ValueList{
                                           Int64(3), String("three")})))))))
      .Times(2)
      .WillOnce(Return(absl::OkStatus()));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{"INSERT INTO test_table (int64_col, string_col) "
                "VALUES (1, 'one'), (3, 'three'), (40, 'four') "
                "ON CONFLICT(string_col) DO NOTHING"},
          QueryContext{schema(), reader(), &writer}));

  ASSERT_EQ(result.rows, nullptr);
  // No rows are modified.
  EXPECT_EQ(result.modified_row_count, 1);

  // Re-run the query using ON UNIQUE CONSTRAINT syntax to specify the
  // conflict target. Expect same result as above query.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result2,
      query_engine().ExecuteSql(
          Query{"INSERT INTO test_table (int64_col, string_col) "
                "VALUES (1, 'one'), (3, 'three'), (40, 'four') "
                "ON CONFLICT ON UNIQUE CONSTRAINT test_index DO NOTHING "},
          QueryContext{schema(), reader(), &writer}));

  ASSERT_EQ(result2.rows, nullptr);
  // No rows are modified.
  EXPECT_EQ(result2.modified_row_count, 1);
}

TEST_P(QueryEngineTest,
       InsertOnConflictDoNothingDmlUnlistedUniqueIndexKeyColumn) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP() << "Index is null filtered in PostgreSQL by default that is "
                    "not supported in Spanner yet.";
  }

  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(&Mutation::ops,
                     UnorderedElementsAre(AllOf(
                         Field(&MutationOp::type, MutationOpType::kInsert),
                         Field(&MutationOp::table, "test_table"),
                         Field(&MutationOp::columns,
                               std::vector<std::string>{"int64_col"}),
                         Field(&MutationOp::rows,
                               UnorderedElementsAre(ValueList{Int64(40)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));

  // The unique index `string_col` is the conflict target. The DML inserts
  // int64_col:40 because its 1st in the insert row list. Since its a
  // non-existent primary key, the DML succeeds.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{"INSERT INTO test_table (int64_col) VALUES (40), (5) "
                "ON CONFLICT(string_col) DO NOTHING"},
          QueryContext{schema(), reader(), &writer}));
  ASSERT_EQ(result.rows, nullptr);
  // No rows are modified.
  EXPECT_EQ(result.modified_row_count, 1);
}

TEST_P(QueryEngineTest,
       InsertOnConflictDoNothingConflictTargetUniqueIndexViolatesPrimaryKey) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP() << "Index is null filtered in PostgreSQL by default that is "
                    "not supported in Spanner yet.";
  }

  MockRowWriter writer;
  // The unique index `string_col` is the conflict target. The DML inserts
  // int64_col:1 because its 1st in the insert row list. However, int64_col:1
  // violates the primary key constraint, so the DML fails.
  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{"INSERT INTO test_table (int64_col) VALUES (1), (3), (40) "
                "ON CONFLICT(string_col) DO NOTHING"},
          QueryContext{schema(), reader(), &writer}),
      StatusIs(StatusCode::kAlreadyExists,
               HasSubstr("Failed to insert row with primary key "
                         "({pk#int64_col:1}) due to previously existing row")));
}

TEST_P(QueryEngineTest, InsertOnConflictDmlMixedCase) {
  MockRowWriter writer;
  GOOGLESQL_EXPECT_OK(query_engine().ExecuteSql(
      Query{"insert into test_table (int64_col, string_col) "
            "VALUES(10, 'ten') "
            "On Conflict(int64_col) DO UPDATE set string_col = 'newrow'"},
      QueryContext{schema(), reader(), &writer}));
}

TEST_P(QueryEngineTest, InsertOnConflictDoUpdateDml) {
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"int64_col", "string_col"}),
              Field(&MutationOp::rows, UnorderedElementsAre(ValueList{
                                           Int64(10), String("newrow")})))))))
      .Times(2)
      .WillOnce(Return(absl::OkStatus()));

  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(
              AllOf(Field(&MutationOp::type, MutationOpType::kUpdate),
                    Field(&MutationOp::table, "test_table"),
                    Field(&MutationOp::columns,
                          std::vector<std::string>{"int64_col", "string_col"}),
                    Field(&MutationOp::rows,
                          UnorderedElementsAre(ValueList{
                              Int64(1), String("ten==tenhundred==one")})))))))
      .Times(2)
      .WillOnce(Return(absl::OkStatus()));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{"INSERT INTO test_table (int64_col, string_col) "
                "VALUES(1, 'ten'), (10, 'newrow') "
                "ON CONFLICT(int64_col) DO UPDATE SET string_col = "
                "concat(excluded.string_col, '==', 'tenhundred', '==', "
                "test_table.string_col) "
                "WHERE test_table.int64_col = 1"},
          QueryContext{schema(), reader(), &writer}));

  ASSERT_EQ(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);

  // Test same input with INSERT...SELECT
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      result, query_engine().ExecuteSql(
                  Query{"INSERT INTO test_table (int64_col, string_col) "
                        "(SELECT 1 , 'ten' UNION ALL SELECT 10, 'newrow') "
                        "ON CONFLICT(int64_col) DO UPDATE SET string_col = "
                        "concat(excluded.string_col, '==', 'tenhundred', '==', "
                        "test_table.string_col) "
                        "WHERE test_table.int64_col = 1"},
                  QueryContext{schema(), reader(), &writer}));

  ASSERT_EQ(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);
}

TEST_P(QueryEngineTest, InsertOnConflictDoUpdateDmlWithReturning) {
  std::string returning =
      (GetParam() == POSTGRESQL) ? "RETURNING" : "THEN RETURN WITH ACTION";
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"int64_col", "string_col"}),
              Field(&MutationOp::rows, UnorderedElementsAre(ValueList{
                                           Int64(10), String("newrow")})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));

  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(
              AllOf(Field(&MutationOp::type, MutationOpType::kUpdate),
                    Field(&MutationOp::table, "test_table"),
                    Field(&MutationOp::columns,
                          std::vector<std::string>{"int64_col", "string_col"}),
                    Field(&MutationOp::rows,
                          UnorderedElementsAre(ValueList{
                              Int64(1), String("ten==tenhundred==one")})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{absl::StrCat(
              "INSERT INTO test_table (int64_col, string_col) "
              "VALUES(1, 'ten'), (10, 'newrow') "
              "ON CONFLICT(int64_col) DO UPDATE SET string_col = "
              "concat(excluded.string_col, '==', 'tenhundred', '==', "
              "test_table.string_col) "
              "WHERE test_table.int64_col = 1 ",
              returning, " test_table.*")},
          QueryContext{schema(), reader(), &writer}));

  EXPECT_EQ(result.modified_row_count, 2);
  ASSERT_NE(result.rows, nullptr);
  // PG returning rows does not have ACTION column.
  if (GetParam() == POSTGRESQL) {
    EXPECT_THAT(GetColumnNames(*result.rows),
                ElementsAre("int64_col", "string_col"));
    EXPECT_THAT(GetColumnTypes(*result.rows),
                ElementsAre(Int64Type(), StringType()));
    EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
                IsOkAndHolds(UnorderedElementsAre(
                    ValueList{Int64(10), String("newrow")},
                    ValueList{Int64(1), String("ten==tenhundred==one")})));
  }

  // GoogleSQL returning rows have ACTION column.
  if (GetParam() == GOOGLE_STANDARD_SQL) {
    EXPECT_THAT(GetColumnNames(*result.rows),
                ElementsAre("int64_col", "string_col", "ACTION"));
    EXPECT_THAT(GetColumnTypes(*result.rows),
                ElementsAre(Int64Type(), StringType(), StringType()));
    EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
                IsOkAndHolds(UnorderedElementsAre(
                    ValueList{Int64(10), String("newrow"), String("INSERT")},
                    ValueList{Int64(1), String("ten==tenhundred==one"),
                              String("UPDATE")})));
  }
}

TEST_P(QueryEngineTest, InsertOnConflictDoUpdateDmlCannotUpdatePrimaryKey) {
  MockRowWriter writer;
  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{"INSERT INTO test_table (int64_col, string_col) "
                "VALUES(1, 'ten'), (10, 'newrow') "
                "ON CONFLICT(int64_col) "
                "DO UPDATE SET int64_col = excluded.int64_col "},
          QueryContext{schema(), reader(), &writer}),
      StatusIs(StatusCode::kInvalidArgument,
               HasSubstr("Cannot modify a primary key column with UPDATE")));
}

TEST_P(QueryEngineTest, InsertOnConflictDoUpdateDmlConflictTargetUniqueIndex) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP() << "Index is null filtered in PostgreSQL by default that is "
                    "not supported in Spanner yet.";
  }
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"int64_col", "string_col"}),
              Field(&MutationOp::rows, UnorderedElementsAre(ValueList{
                                           Int64(10), String("newrow")})))))))
      .Times(2)
      .WillOnce(Return(absl::OkStatus()));

  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(
              AllOf(Field(&MutationOp::type, MutationOpType::kUpdate),
                    Field(&MutationOp::table, "test_table"),
                    Field(&MutationOp::columns,
                          std::vector<std::string>{"int64_col", "string_col"}),
                    Field(&MutationOp::rows,
                          UnorderedElementsAre(ValueList{
                              Int64(1), String("one==tenhundred==one")})))))))
      .Times(2)
      .WillOnce(Return(absl::OkStatus()));

  // The unique index `string_col` is the conflict target.
  // A row with `string_col:one` in the 1st insert row already exists in the
  // table. That row (with int64_col:1) is updated to
  // `string_col:one==tenhundred==one` based on UPDATE SET statement.
  // The row with `string_col:newrow` in a the 2nd insert row is inserted
  // because no row with that `string_col` value exists in the table. Since
  // (int64_val:10) is a new primary key, the insert succeeds.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{"INSERT INTO test_table (int64_col, string_col) "
                "VALUES(10, 'one'), (10, 'newrow') "
                "ON CONFLICT(string_col) DO UPDATE SET string_col = "
                "concat(excluded.string_col, '==', 'tenhundred', '==', "
                "test_table.string_col)"},
          QueryContext{schema(), reader(), &writer}));

  ASSERT_EQ(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);

  // Re-run the query using ON UNIQUE CONSTRAINT syntax to specify the
  // conflict target. Expect same result as above query.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result2,
      query_engine().ExecuteSql(
          Query{"INSERT INTO test_table (int64_col, string_col) "
                "VALUES(10, 'one'), (10, 'newrow') "
                "ON CONFLICT(string_col) DO UPDATE SET string_col = "
                "concat(excluded.string_col, '==', 'tenhundred', '==', "
                "test_table.string_col)"},
          QueryContext{schema(), reader(), &writer}));

  ASSERT_EQ(result2.rows, nullptr);
  EXPECT_EQ(result2.modified_row_count, 2);
}

TEST_P(QueryEngineTest, InsertOnConflictDoNothingSkipsDuplicateInputRows) {
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"int64_col", "string_col"}),
              Field(&MutationOp::rows, UnorderedElementsAre(ValueList{
                                           Int64(10), String("ten")})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  // Spanner does not allow duplicate insert rows with same key.
  // The insert statement inserts 2 rows with same key (int64_col:10).
  std::string sql =
      "INSERT INTO test_table (int64_col, string_col) "
      "VALUES(10, 'ten'), (1, 'one updated'), (10, 'ten') "
      "ON CONFLICT(int64_col) DO NOTHING";

  GOOGLESQL_EXPECT_OK(query_engine().ExecuteSql(
      Query{sql}, QueryContext{schema(), reader(), &writer}));
}

TEST_P(QueryEngineTest, InsertOnConflictDoUpdateDuplicateInputRowsReturnError) {
  // Spanner does not allow duplicate insert rows with same key.
  // The insert statement inserts 2 rows with same key (int64_col:10).
  std::string sql =
      "INSERT INTO test_table (int64_col, string_col) "
      "VALUES(10, 'ten'), (1, 'one updated'), (10, 'ten') "
      "ON CONFLICT(int64_col) DO UPDATE SET "
      "int64_col = 10 + excluded.int64_col";
  MockRowWriter writer;

  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              StatusIs(StatusCode::kInvalidArgument,
                       HasSubstr("Cannot affect a row second time for key: "
                                 "{Int64(10)}")));
}

TEST_P(QueryEngineTest, InsertOnConflictDoNothingNamedSchema) {
  std::unique_ptr<const Schema> schema;
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        schema,
        test::CreateSchemaFromDDL(
            {R"(CREATE SCHEMA test_schema)",
             R"(CREATE TABLE test_schema.test_table (int64_col bigint primary key,
            string_col varchar))",
             R"(CREATE UNIQUE INDEX test_index ON
           test_schema.test_table (string_col))"},
            type_factory(), /*proto_descriptor_bytes=*/"",
            /*dialect=*/POSTGRESQL));
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        schema, test::CreateSchemaFromDDL(
                    {R"(CREATE SCHEMA test_schema)",
                     R"(CREATE TABLE test_schema.test_table (int64_col INT64,
              string_col STRING(MAX)) PRIMARY KEY (int64_col))",
                     R"(CREATE UNIQUE INDEX test_schema.test_index ON
              test_schema.test_table (string_col))"},
                    type_factory(), /*proto_descriptor_bytes=*/""));
  }
  test::TestRowReader reader{
      {{"test_schema.test_table",
        {{"int64_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType()},
         {}}}}};

  MockRowWriter writer;
  QueryResult result;
  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{"INSERT INTO test_schema.test_table (int64_col, string_col) "
                "VALUES (1, 'one'), (2, 'two'), (4, 'four') "
                "ON CONFLICT (int64_col) DO NOTHING"},
          QueryContext{schema.get(), &reader, &writer}),
      IsOkAndHolds(Field(&QueryResult::modified_row_count, 3)));

  if (GetParam() == GOOGLE_STANDARD_SQL) {
    EXPECT_THAT(
        query_engine().ExecuteSql(
            Query{"INSERT INTO test_schema.test_table (int64_col, string_col) "
                  "VALUES (1, 'one'), (2, 'two'), (3, 'three') "
                  "ON CONFLICT (string_col) DO NOTHING"},
            QueryContext{schema.get(), &reader, &writer}),
        IsOkAndHolds(Field(&QueryResult::modified_row_count, 3)));
  } else {
    EXPECT_THAT(
        query_engine().ExecuteSql(
            Query{"INSERT INTO test_schema.test_table (int64_col, string_col) "
                  "VALUES (1, 'one'), (2, 'two'), (3, 'three') "
                  "ON CONFLICT (string_col) DO NOTHING"},
            QueryContext{schema.get(), &reader, &writer}),
        StatusIs(StatusCode::kUnimplemented,
                 HasSubstr(
                     "Null filtered index as conflict target is not supported: "
                     "test_schema.test_index")));
  }

  // ON UNIQUE CONSTRAINT syntax is only supported in GSQL dialect.
  if (GetParam() == GOOGLE_STANDARD_SQL) {
    EXPECT_THAT(
        query_engine().ExecuteSql(
            Query{"INSERT INTO test_schema.test_table "
                  "(int64_col, string_col) VALUES (5, 'five') "
                  "ON CONFLICT ON UNIQUE CONSTRAINT test_index DO NOTHING"},
            QueryContext{schema.get(), &reader, &writer}),
        IsOkAndHolds(Field(&QueryResult::modified_row_count, 1)));
  }
}

TEST_P(QueryEngineTest, InsertOnConflictDoUpdateNamedSchema) {
  std::unique_ptr<const Schema> schema;
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        schema,
        test::CreateSchemaFromDDL(
            {R"(CREATE SCHEMA test_schema)",
             R"(CREATE TABLE test_schema.test_table(int64_col bigint primary key,
            string_col varchar))",
             R"(CREATE UNIQUE INDEX test_index
            ON test_schema.test_table (string_col))"},
            type_factory(), /*proto_descriptor_bytes=*/"",
            /*dialect=*/POSTGRESQL));
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        schema, test::CreateSchemaFromDDL(
                    {R"(CREATE SCHEMA test_schema)",
                     R"(CREATE TABLE test_schema.test_table (int64_col INT64,
            string_col STRING(MAX)) PRIMARY KEY (int64_col))",
                     R"(CREATE UNIQUE INDEX test_schema.test_index
            ON test_schema.test_table (string_col))"},
                    type_factory(), /*proto_descriptor_bytes=*/""));
  }
  test::TestRowReader reader{
      {{"test_schema.test_table",
        {{"int64_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType()},
         {}}}}};

  MockRowWriter writer;
  QueryResult result;
  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{"INSERT INTO test_schema.test_table (int64_col, string_col) "
                "VALUES (1, 'one'), (2, 'two'), (4, 'four') "
                "ON CONFLICT (int64_col) DO UPDATE SET string_col = 'updated'"},
          QueryContext{schema.get(), &reader, &writer}),
      IsOkAndHolds(Field(&QueryResult::modified_row_count, 3)));

  if (GetParam() == GOOGLE_STANDARD_SQL) {
    EXPECT_THAT(
        query_engine().ExecuteSql(
            Query{"INSERT INTO test_schema.test_table (int64_col, string_col) "
                  "VALUES (1, 'one'), (2, 'two'), (3, 'three') "
                  "ON CONFLICT (string_col) "
                  "DO UPDATE SET string_col = 'updated'"},
            QueryContext{schema.get(), &reader, &writer}),
        IsOkAndHolds(Field(&QueryResult::modified_row_count, 3)));

    EXPECT_THAT(query_engine().ExecuteSql(
                    Query{"INSERT INTO test_schema.test_table "
                          "(int64_col, string_col) VALUES (5, 'five') "
                          "ON CONFLICT ON UNIQUE CONSTRAINT test_index "
                          "DO UPDATE SET string_col = 'updated'"},
                    QueryContext{schema.get(), &reader, &writer}),
                IsOkAndHolds(Field(&QueryResult::modified_row_count, 1)));
  }
}

TEST_P(QueryEngineTest, TestGetValidChangeStreamMetadataFromChangeStreamQuery) {
  Query query;
  absl::Time start_time = absl::Now();
  absl::Time end_time = start_time + absl::Minutes(1);
  std::string tvf_name = GetParam() == POSTGRESQL
                             ? "read_json_change_stream_test_table"
                             : "READ_change_stream_test_table";
  if (GetParam() == POSTGRESQL) {
    query = {absl::Substitute(
        "SELECT * FROM "
        "spanner.read_json_change_stream_test_table ('$0'::timestamptz, "
        "'$1'::timestamptz, 'test_token'::text, 1000, NULL::text[] )",
        start_time, end_time)};
  } else {
    query = {
        absl::Substitute("SELECT * FROM "
                         "READ_change_stream_test_table ('$0', "
                         "'$1', 'test_token', 1000 )",
                         start_time, end_time)};
  }

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto metadata, query_engine().TryGetChangeStreamMetadata(
                                          query, change_stream_schema()));
  EXPECT_EQ(metadata.change_stream_name, "change_stream_test_table");
  EXPECT_EQ(metadata.heartbeat_milliseconds, 1000);
  EXPECT_EQ(metadata.partition_token.value(), "test_token");
  // absl::Time have different precision with timestamptz in pg
  // dialect, thus we only compare them up to microseconds precision.
  EXPECT_EQ(absl::FormatTime("%Y-%m-%dT%H:%M:%S.%fZ", metadata.start_timestamp,
                             absl::LocalTimeZone()),
            absl::FormatTime("%Y-%m-%dT%H:%M:%S.%fZ", start_time,
                             absl::LocalTimeZone()));
  EXPECT_EQ(
      absl::FormatTime("%Y-%m-%dT%H:%M:%S.%fZ", metadata.end_timestamp.value(),
                       absl::LocalTimeZone()),
      absl::FormatTime("%Y-%m-%dT%H:%M:%S.%fZ", end_time,
                       absl::LocalTimeZone()));
  EXPECT_EQ(metadata.tvf_name, tvf_name);
  EXPECT_EQ(metadata.partition_table,
            "_change_stream_partition_change_stream_test_table");
  EXPECT_EQ(metadata.data_table,
            "_change_stream_data_change_stream_test_table");
  EXPECT_EQ(metadata.is_pg, GetParam() == POSTGRESQL);
  ASSERT_TRUE(metadata.is_change_stream_query);
}

TEST_P(QueryEngineTest,
       TestCannotGetChangeStreamMetadataFromInvalidChangeStreamQuery) {
  Query query;
  absl::Time start_time = absl::Now();
  absl::Time end_time = start_time + absl::Minutes(1);
  if (GetParam() == POSTGRESQL) {
    query = {absl::Substitute(
        "SELECT * FROM "
        "spanner.read_json_change_stream_test_table ('$0'::timestamptz, "
        "'$1'::timestamptz, 'test_token'::text, NULL, NULL::text[] )",
        start_time, end_time)};
  } else {
    query = {
        absl::Substitute("SELECT * FROM "
                         "READ_change_stream_test_table ('$0', "
                         "'$1', 'test_token', NULL )",
                         start_time, end_time)};
  }
  EXPECT_THAT(
      query_engine().TryGetChangeStreamMetadata(query, change_stream_schema()),
      StatusIs(StatusCode::kInvalidArgument));
}

TEST_P(QueryEngineTest, TestGetEmptyChangeStreamMetadataFromNormalQuery) {
  Query query{"SELECT * FROM test_table"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto metadata, query_engine().TryGetChangeStreamMetadata(
                                          query, change_stream_schema()));
  ASSERT_FALSE(metadata.is_change_stream_query);
}

TEST_P(QueryEngineTest,
       TestPreventChanegStreamQueriesFromGenericExecuteSqlAPI) {
  Query query;
  absl::Time start_time = absl::Now();
  absl::Time end_time = start_time + absl::Minutes(1);
  if (GetParam() == POSTGRESQL) {
    query = {absl::Substitute(
        "SELECT * FROM "
        "spanner.read_json_change_stream_test_table ('$0'::timestamptz, "
        "'$1'::timestamptz, 'test_token'::text, 1000, NULL::text[] )",
        start_time, end_time)};
  } else {
    query = {
        absl::Substitute("SELECT * FROM "
                         "READ_change_stream_test_table ('$0', "
                         "'$1', 'test_token', 1000 )",
                         start_time, end_time)};
  }
  EXPECT_THAT(query_engine().ExecuteSql(
                  query, QueryContext{change_stream_schema(), reader()}),
              StatusIs(StatusCode::kInvalidArgument,
                       HasSubstr("Change stream queries are not "
                                 "supported for the ExecuteSql API.")));
}

TEST_P(QueryEngineTest, TestCanQueryChangeStreamPartitionTableInternally) {
  Query query{
      "SELECT partition_token FROM "
      "_change_stream_partition_change_stream_test_table"};
  query.change_stream_internal_lookup = "change_stream_test_table";

  GOOGLESQL_ASSERT_OK(query_engine().ExecuteSql(
      query, QueryContext{change_stream_schema(),
                          change_stream_partition_table_reader()}));
}

TEST_P(QueryEngineTest, TestCannotQueryChangeStreamPartitionTableExternally) {
  Query query{
      "SELECT partition_token FROM "
      "_change_stream_partition_change_stream_test_table"};
  EXPECT_THAT(query_engine().ExecuteSql(
                  query, QueryContext{change_stream_schema(),
                                      change_stream_partition_table_reader()}),
              StatusIs(StatusCode::kInvalidArgument));
}

TEST_P(QueryEngineTest, TestCanQueryChangeStreamDataTableInternally) {
  Query query{
      "SELECT partition_token FROM "
      "_change_stream_data_change_stream_test_table"};
  query.change_stream_internal_lookup = "change_stream_test_table";
  GOOGLESQL_ASSERT_OK(query_engine().ExecuteSql(
      query,
      QueryContext{change_stream_schema(), change_stream_data_table_reader()}));
}

TEST_P(QueryEngineTest, TestCannotQueryChangeStreamDataTableExternally) {
  Query query{
      "SELECT partition_token FROM "
      "_change_stream_data_change_stream_test_table"};
  EXPECT_THAT(query_engine().ExecuteSql(
                  query, QueryContext{change_stream_schema(),
                                      change_stream_data_table_reader()}),
              StatusIs(StatusCode::kInvalidArgument));
}

TEST_P(QueryEngineTest, TestMlQuery) {
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        QueryResult result,
        query_engine().ExecuteSql(Query{R"sql(
                  SELECT spanner.ml_predict_row(
                    'test'::text,
                    '{"instances" : [{"string_col":"foo"}]}'::jsonb))sql"},
                                  QueryContext{schema(), reader()}));
    ASSERT_NE(result.rows, nullptr);
    EXPECT_EQ(
        ToString(result),
        R"(ml_predict_row(PG.JSONB) : {"predictions": [{"Outcome": false}]},)");
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        QueryResult result,
        query_engine().ExecuteSql(Query{R"sql(
                SELECT int64_col, Outcome
                FROM ML.PREDICT(MODEL test_model, TABLE test_table))sql"},
                                  QueryContext{model_schema(), reader()}));
    ASSERT_NE(result.rows, nullptr);
    EXPECT_EQ(ToString(result),
              R"(int64_col,Outcome(INT64,BOOL) : 1,false,2,false,4,true,)");
  }
}
TEST_P(QueryEngineTest, TestAiIf) {
  Query query{R"sql(SELECT AI.IF('Is this a test?') AS result)sql"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{schema(), reader()}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(ToString(result), R"(result(BOOL) : true,)");
}

TEST_P(QueryEngineTest, TestAiScore) {
  Query query{R"sql(SELECT AI.SCORE('Is this a test?') AS result)sql"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{schema(), reader()}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(ToString(result), R"(result(DOUBLE) : -250,)");
}

TEST_P(QueryEngineTest, TestAiClassify) {
  std::string query;
  if (GetParam() == POSTGRESQL) {
    query =
        R"sql(SELECT AI.CLASSIFY('Is this a test?', ARRAY['yes', 'no']::text[]) AS result)sql";
  } else {
    query =
        R"sql(SELECT AI.CLASSIFY('Is this a test?', ARRAY['yes', 'no']) AS result)sql";
  }

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(QueryResult result,
                       query_engine().ExecuteSql(
                           Query{query}, QueryContext{schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(ToString(result), R"(result(STRING) : "yes",)");
}

TEST_P(QueryEngineTest, TestAiClassify_WithStructs) {
  if (GetParam() == POSTGRESQL) {
    Query query{R"sql(
      SELECT AI.CLASSIFY(
        'Is this a test?',
        '[{"label": "yes", "description": "is a test"}, {"label": "no", "description": "is not a test"}]'::jsonb) AS result
        )sql"};
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        QueryResult result,
        query_engine().ExecuteSql(query, QueryContext{schema(), reader()}));
    ASSERT_NE(result.rows, nullptr);
    EXPECT_EQ(ToString(result), R"(result(STRING) : "yes",)");

  } else {
    Query query{R"sql(
      SELECT AI.CLASSIFY(
        'Is this a test?', [('yes', 'is a test'), ('no', 'is not a test')]) AS result
        )sql"};
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        QueryResult result,
        query_engine().ExecuteSql(query, QueryContext{schema(), reader()}));
    ASSERT_NE(result.rows, nullptr);
    EXPECT_EQ(ToString(result), R"(result(STRING) : "yes",)");
  }
}

TEST_P(QueryEngineTest, TestMlQuery_Http) {
  absl::StatusOr<googlesql::JSONValue> last_request_body;

  {
    httplib::Server svr;
    svr.Post("/", [&last_request_body](const httplib::Request& req,
                                       httplib::Response& res) {
      last_request_body = googlesql::JSONValue::ParseJSONString(req.body);
      res.set_content(R"({"replies": [{"outcome": true}]})",
                      "application/json");
    });

    int port = svr.bind_to_any_port("localhost");
    std::thread server_thread([&svr]() { svr.listen_after_bind(); });
    svr.wait_until_ready();

    absl::Cleanup cleanup = [&svr, &server_thread] {
      svr.stop();
      server_thread.join();
    };

    absl::SetFlag(&FLAGS_remote_functions_host_port,
                  "localhost:" + std::to_string(port));

    if (GetParam() == POSTGRESQL) {
      GOOGLESQL_ASSERT_OK_AND_ASSIGN(
          QueryResult result,
          query_engine().ExecuteSql(Query{R"sql(
                  SELECT spanner.ml_predict_row(
                    'test'::text,
                    '{"instances" : [{"string_col":"four"}]}'::jsonb))sql"},
                                    QueryContext{schema(), reader()}));
      ASSERT_NE(result.rows, nullptr);
      EXPECT_EQ(
          ToString(result),
          R"(ml_predict_row(PG.JSONB) : {"predictions": [{"outcome": true}]},)");
    } else {
      GOOGLESQL_ASSERT_OK_AND_ASSIGN(
          QueryResult result,
          query_engine().ExecuteSql(Query{R"sql(
                SELECT int64_col, Outcome
                FROM ML.PREDICT(MODEL test_model, TABLE test_table))sql"},
                                    QueryContext{model_schema(), reader()}));
      ASSERT_NE(result.rows, nullptr);
      EXPECT_EQ(ToString(result),
                R"(int64_col,Outcome(INT64,BOOL) : 1,true,2,true,4,true,)");
    }
  }

  googlesql::JSONValue expected_request_body;

  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(expected_request_body,
                         googlesql::JSONValue::ParseJSONString(R"({
    "_spanner_schema_object":"",
    "_spanner_endpoint":"test",
    "caller":"",
    "sessionUser":"",
    "userDefinedContext":{},
    "requestId":"00000000-0000-0000-0000-000000000000",
    "calls":[[{"string_col":"four"}, {}]]
  })"));
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(expected_request_body,
                         googlesql::JSONValue::ParseJSONString(R"({
    "_spanner_schema_object":"test_model",
    "_spanner_endpoint":"test",
    "caller":"",
    "sessionUser":"",
    "userDefinedContext":{},
    "requestId":"00000000-0000-0000-0000-000000000000",
    "calls":[[{"string_col":"four"}, {}]]
  })"));
  }

  GOOGLESQL_ASSERT_OK(last_request_body);
  EXPECT_EQ(last_request_body->GetConstRef().ToString(),
            expected_request_body.GetConstRef().ToString());
}

TEST_P(QueryEngineTest, TestRemoteUDF) {
  Query query{R"sql(SELECT my_remote_udf(1) AS result)sql"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(QueryResult result,
                       query_engine().ExecuteSql(
                           query, QueryContext{remote_udf_schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(ToString(result), R"(result(INT64) : -9142586270102516767,)");
}

TEST_P(QueryEngineTest, TestRemoteUDF_Http) {
  absl::StatusOr<googlesql::JSONValue> last_request_body;

  {
    httplib::Server svr;
    svr.Post("/", [&last_request_body](const httplib::Request& req,
                                       httplib::Response& res) {
      last_request_body = googlesql::JSONValue::ParseJSONString(req.body);
      res.set_content(R"({"replies": [1]})", "application/json");
    });

    int port = svr.bind_to_any_port("localhost");
    std::thread server_thread([&svr]() { svr.listen_after_bind(); });
    svr.wait_until_ready();

    absl::Cleanup cleanup = [&svr, &server_thread] {
      svr.stop();
      server_thread.join();
    };

    absl::SetFlag(&FLAGS_remote_functions_host_port,
                  "localhost:" + std::to_string(port));

    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        QueryResult result,
        query_engine().ExecuteSql(
            Query{R"sql(SELECT my_remote_udf(1) AS result)sql"},
            QueryContext{remote_udf_schema(), reader()}));
    ASSERT_NE(result.rows, nullptr);
    EXPECT_EQ(ToString(result), R"(result(INT64) : 1,)");
  }

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::JSONValue expected_request_body,
                       googlesql::JSONValue::ParseJSONString(R"({
    "_spanner_schema_object":"my_remote_udf",
    "_spanner_endpoint":"test",
    "caller":"",
    "sessionUser":"",
    "userDefinedContext":{},
    "requestId":"00000000-0000-0000-0000-000000000000",
    "calls":[[1]]
  })"));
  GOOGLESQL_ASSERT_OK(last_request_body);
  EXPECT_EQ(last_request_body->GetConstRef().ToString(),
            expected_request_body.GetConstRef().ToString());
}

TEST_P(QueryEngineTest, TestMlQuery_WithParameters) {
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        QueryResult result,
        query_engine().ExecuteSql(Query{R"sql(
          SELECT spanner.ml_predict_row(
            'test'::text,
            '{"instances" : [{"string_col":"foo"}], "parameters" : {"p": 123}}'::jsonb)
          )sql"},
                                  QueryContext{schema(), reader()}));
    ASSERT_NE(result.rows, nullptr);
    EXPECT_EQ(
        ToString(result),
        R"(ml_predict_row(PG.JSONB) : {"predictions": [{"Outcome": false}]},)");
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        QueryResult result,
        query_engine().ExecuteSql(Query{R"sql(
          SELECT int64_col, Outcome
          FROM ML.PREDICT(
            MODEL test_model,
            TABLE test_table,
            STRUCT(123 AS p))
          )sql"},
                                  QueryContext{model_schema(), reader()}));
    ASSERT_NE(result.rows, nullptr);
    EXPECT_EQ(ToString(result),
              R"(int64_col,Outcome(INT64,BOOL) : 1,false,2,false,4,true,)");
  }
}

TEST_P(QueryEngineTest, TestPropertyGraphBasicQuery) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      "GRAPH test_graph "
      "MATCH (a) "
      "RETURN a.id AS node_id"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(2)),
                                                ElementsAre(Int64(1)),
                                                ElementsAre(Int64(4)))));
}

TEST_P(QueryEngineTest, TestSafeToJsonWithGraphNode) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      "GRAPH test_graph "
      "MATCH (a) "
      "RETURN JSON_VALUE(SAFE_TO_JSON(a), '$.properties.id') AS id"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(String("1")),
                                                ElementsAre(String("2")),
                                                ElementsAre(String("4")))));
}

TEST_P(QueryEngineTest, TestSafeToJsonWithGraphEdge) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      "GRAPH test_graph "
      "MATCH (a)-[e]->(b) "
      "RETURN JSON_VALUE(SAFE_TO_JSON(e), '$.properties.from_id') AS from_id"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(
                  ElementsAre(String("1")), ElementsAre(String("2")),
                  ElementsAre(String("4")), ElementsAre(String("1")))));
}

TEST_P(QueryEngineTest, TestPropertyGraphWithDistinct) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      "GRAPH test_graph "
      "MATCH (a)-[]->(b) "
      "WITH DISTINCT a "
      "RETURN a.id AS node_id"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(1)),
                                                ElementsAre(Int64(2)),
                                                ElementsAre(Int64(4)))));
}

TEST_P(QueryEngineTest, TestPropertyGraphBasicQueryWithDynamicLabel) {
  // Property graphs are not supported in PostgreSQL.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      "GRAPH test_graph "
      "MATCH (a:Person)-[:KNOWS]->(b:Person) "
      "RETURN a.id AS node_id"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query,
                                QueryContext{dynamic_property_graph_schema(),
                                             dynamic_property_graph_reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(
                  ElementsAre(Int64(2)), ElementsAre(Int64(1)),
                  ElementsAre(Int64(4)), ElementsAre(Int64(1)))));
}

TEST_P(QueryEngineTest,
       TestPropertyGraphBasicQueryWithDynamicLabelAndProperties) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      "GRAPH test_graph "
      "MATCH (a:Person)-[:KNOWS {active:false, location:'UK'}]->(b:Person) "
      "RETURN a.id AS node_id"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query,
                                QueryContext{dynamic_property_graph_schema(),
                                             dynamic_property_graph_reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(ToString(result), R"(node_id(INT64) : 2,)");
}

TEST_P(QueryEngineTest, TestSQLPGQBasicQuery) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      "SELECT * "
      "FROM "
      "GRAPH_TABLE("
      "  test_graph "
      "  MATCH (a) "
      "  RETURN a.id AS node_id)"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(2)),
                                                ElementsAre(Int64(1)),
                                                ElementsAre(Int64(4)))));
}

TEST_P(QueryEngineTest, TestPropertyGraphPathAggQuery) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      "GRAPH test_graph "
      "MATCH (a)-[e]->(b) "
      "RETURN a.id AS start_node, COUNT(e.from_id) AS paths_from_start "
      "GROUP BY start_node"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(
      GetAllColumnValues(std::move(result.rows)),
      IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(2), Int64(1)),
                                        ElementsAre(Int64(1), Int64(2)),
                                        ElementsAre(Int64(4), Int64(1)))));
}

TEST_P(QueryEngineTest, TestPropertyGraphPathFilterQuery) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      "GRAPH test_graph "
      "MATCH (a)-[e]->(b WHERE b.id > 1) "
      "WHERE a.id < b.id "
      "RETURN a.id AS start_node"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(1)),
                                                ElementsAre(Int64(1)),
                                                ElementsAre(Int64(2)))));
}

TEST_P(QueryEngineTest,
       TestPropertyGraphQuantifiedPathQueryWithGroupVariables) {
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      "GRAPH test_graph "
      "MATCH (x:Test)((a)-[]->(b)){2}(z:Test) "
      "RETURN x.id AS start_node, ARRAY_LENGTH(a) AS paths_from_start"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(
      GetAllColumnValues(std::move(result.rows)),
      IsOkAndHolds(UnorderedElementsAre(
          ElementsAre(Int64(2), Int64(2)), ElementsAre(Int64(1), Int64(2)),
          ElementsAre(Int64(4), Int64(2)), ElementsAre(Int64(1), Int64(2)),
          ElementsAre(Int64(4), Int64(2)))));
}

TEST_P(QueryEngineTest, TestGraphQuantifiedTraversalSingleBound) {
  // Graph is not supported in PostgreSQL dialect.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      "GRAPH test_graph "
      "MATCH (src)((a)-[e]->(b) WHERE a != b){2}(n)"
      "RETURN n.id AS id ORDER BY id DESC"};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(ToString(result), R"(id(INT64) : 4,1,4,2,1,)");
}

TEST_P(QueryEngineTest, TestGraphQuantifiedTraversalSameBounds) {
  // Graph is not supported in PostgreSQL dialect.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      "GRAPH test_graph "
      "MATCH (src)((a)-[e]->(b) WHERE a != b){1,1}(n)"
      "RETURN n.id AS id ORDER BY id DESC"};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(ToString(result), R"(id(INT64) : 4,1,4,2,)");
}

TEST_P(QueryEngineTest, TestGraphQuantifiedTraversalLowerAndUpperBounds) {
  // Graph is not supported in PostgreSQL dialect.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      "GRAPH test_graph "
      "MATCH (src)((a)-[e]->(b) WHERE a != b){1,3}(n)"
      "RETURN n.id AS id ORDER BY id DESC"};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(ToString(result),
            R"(id(INT64) : 4,4,4,2,2,1,1,1,4,4,4,4,2,2,1,1,)");
}

TEST_P(QueryEngineTest, TestGraphQuantifiedAnyTraversalSingleBound) {
  // Graph is not supported in PostgreSQL dialect.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      "GRAPH test_graph "
      "MATCH ANY (src)((a)-[e]->(b) WHERE a != b){2}(n)"
      "RETURN n.id AS id ORDER BY id DESC"};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(ToString(result), R"(id(INT64) : 4,1,4,2,1,)");
}

TEST_P(QueryEngineTest, TestGraphQuantifiedAnyTraversalSameBounds) {
  // Graph is not supported in PostgreSQL dialect.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      "GRAPH test_graph "
      "MATCH ANY (src)((a)-[e]->(b) WHERE a != b){1,1}(n)"
      "RETURN n.id AS id ORDER BY id DESC"};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(ToString(result), R"(id(INT64) : 4,1,4,2,)");
}

TEST_P(QueryEngineTest, TestGraphQuantifiedAnyTraversalLowerAndUpperBounds) {
  // Graph is not supported in PostgreSQL dialect.
  if (GetParam() == database_api::DatabaseDialect::POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      "GRAPH test_graph "
      "MATCH ANY (src)((a)-[e]->(b) WHERE a != b){1,3}(n)"
      "RETURN n.id AS id ORDER BY id DESC"};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(ToString(result), R"(id(INT64) : 4,2,2,1,4,4,2,1,1,)");
}

TEST_P(QueryEngineTest, TestJsonbArrayElements) {
  if (GetParam() != POSTGRESQL) {
    GTEST_SKIP();
  }

  MockRowWriter writer;
  // Should not return any rows
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(QueryResult result,
                       query_engine().ExecuteSql(
                           Query{"SELECT * from jsonb_array_elements(null)"},
                           QueryContext{schema(), reader(), &writer}));
  EXPECT_NE(result.rows, nullptr);
  EXPECT_FALSE(result.rows->Next());
  GOOGLESQL_EXPECT_OK(result.rows->Status());

  // Should not return any rows.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      result, query_engine().ExecuteSql(
                  Query{"SELECT * from jsonb_array_elements('[]'::jsonb)"},
                  QueryContext{schema(), reader(), &writer}));
  EXPECT_NE(result.rows, nullptr);
  EXPECT_FALSE(result.rows->Next());
  GOOGLESQL_EXPECT_OK(result.rows->Status());

  // Should return one row per element, but the results may not be ordered.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      result, query_engine().ExecuteSql(
                  Query{"SELECT jsonb_array_elements::int from "
                        "jsonb_array_elements('[1, 2, 3]'::jsonb) ORDER BY 1"},
                  QueryContext{schema(), reader(), &writer}));
  EXPECT_NE(result.rows, nullptr);
  EXPECT_EQ(ToString(result), "jsonb_array_elements(INT64) : 1,2,3,");

  // Aggregate the results.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(result,
                       query_engine().ExecuteSql(
                           Query{"SELECT array(SELECT * from "
                                 "jsonb_array_elements('[1, 2, 3]'::jsonb))"},
                           QueryContext{schema(), reader(), &writer}));
  EXPECT_NE(result.rows, nullptr);
  EXPECT_EQ(ToString(result), "array(ARRAY<PG.JSONB>) : [1, 2, 3],");

  // Accepts subqueries as input.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      result, query_engine().ExecuteSql(
                  Query{"SELECT array(SELECT * from "
                        "jsonb_array_elements((select '[1, 2, 3]'::jsonb)))"},
                  QueryContext{schema(), reader(), &writer}));
  EXPECT_NE(result.rows, nullptr);
  EXPECT_EQ(ToString(result), "array(ARRAY<PG.JSONB>) : [1, 2, 3],");

  // Accepts functions as input
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      result,
      query_engine().ExecuteSql(
          Query{"SELECT array(SELECT * from "
                "jsonb_array_elements(to_jsonb(array[4.5::numeric, 5, 6])))"},
          QueryContext{schema(), reader(), &writer}));
  EXPECT_NE(result.rows, nullptr);
  EXPECT_EQ(ToString(result), "array(ARRAY<PG.JSONB>) : [4.5, 5, 6],");
}

TEST_P(QueryEngineTest, TestJsonbContainmentAndExistenceFunctions) {
  if (GetParam() != POSTGRESQL) {
    GTEST_SKIP();
  }

  MockRowWriter writer;
  // Containment functions.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result1,
      query_engine().ExecuteSql(Query{R"sql(
        SELECT '[1,2]'::jsonb @> '2'::jsonb AND
               '[1,2]'::jsonb <@ '[1,2]'::jsonb
               AS result_true,
               '{"k1": 1, "k2": 2}'::jsonb @> '1'::jsonb OR
               '"k1"'::jsonb <@ '{"k1": 1}'::jsonb
               AS result_false)sql"},
                                QueryContext{schema(), reader(), &writer}));
  EXPECT_NE(result1.rows, nullptr);
  EXPECT_EQ(ToString(result1),
            "result_true,result_false(BOOL,BOOL) : true,false,");

  // Existence functions.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result2,
      query_engine().ExecuteSql(Query{R"sql(
        SELECT '[1,"2"]'::jsonb ? '2' AND
               '{"k1": "v1", "k2": "v2"}'::jsonb ? 'k2' AND
               '{"k1": "v1", "k2": "v2"}'::jsonb ?& array['k1', 'k2'] AND
               '{"k1": "v1", "k2": "v2"}'::jsonb ?| array['k2', 'k3']
               AS result_true,
               '[1,"2"]'::jsonb ? '3' OR
               '{"k1": "v1", "k2": "v2"}'::jsonb ? 'k3' OR
               '{"k1": "v1", "k2": "v2"}'::jsonb ?& array['k1', 'k3'] OR
               '{"k1": "v1", "k2": "v2"}'::jsonb ?| array['k0', 'k3']
               AS result_false)sql"},
                                QueryContext{schema(), reader(), &writer}));
  EXPECT_NE(result2.rows, nullptr);
  EXPECT_EQ(ToString(result2),
            "result_true,result_false(BOOL,BOOL) : true,false,");
}

INSTANTIATE_TEST_SUITE_P(
    ParameterizedSelectProto, ParameterizedSelectProto,
    testing::ValuesIn<TestQuery>({
        {R"sql(SELECT proto_col.field FROM test_table)sql",
         "field(STRING) : \"One\",\"Two\",\"Four\",", "proto"},
        {R"sql(SELECT enum_col FROM test_table)sql",
         "enum_col(emulator.tests.common.TestEnum) : "
         "TEST_ENUM_TWO,TEST_ENUM_ONE,TEST_ENUM_FOUR,",
         "enum"},
        {R"sql(SELECT array_enum_col FROM test_table)sql",
         "array_enum_col(ARRAY<emulator.tests.common.TestEnum>) : "
         "[TEST_ENUM_TWO],[TEST_ENUM_ONE],[TEST_ENUM_FOUR],",
         "array_enum"},
        {R"sql(SELECT REPLACE_FIELDS(new emulator.tests.common.Simple {
          field : "test1"
        }, "test3" AS field).field)sql",
         "field(STRING) : \"test3\",", "replace_fields"},
    }),
    [](const testing::TestParamInfo<ParameterizedSelectProto::ParamType>&
           info) { return info.param.test_name; });

TEST_P(ParameterizedSelectProto, ExecuteSqlSelectsProtoAndEnumColumnFromTable) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto reader, PopulateProtoReader());
  TestQuery test_query = GetParam();

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{test_query.sql},
                                QueryContext{proto_schema(), &reader}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(ToString(result), test_query.result);
}

TEST_F(ParameterizedSelectProto, ExecuteSqlSelectsArrayProtoColumnFromTable) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto reader, PopulateProtoReader());

  google::protobuf::util::MessageDifferencer differencer;
  std::vector<Simple> expected_results = {
      Simple(),
      Simple(),
      Simple(),
  };
  expected_results[0].set_field("Two");
  expected_results[1].set_field("One");
  expected_results[2].set_field("Four");

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{R"sql(SELECT array_proto_col FROM test_table)sql"},
          QueryContext{proto_schema(), &reader}));
  ASSERT_NE(result.rows, nullptr);
  RowCursor& cursor = *result.rows;
  int row_index = 0;
  while (cursor.Next()) {
    ASSERT_EQ(cursor.NumColumns(), 1);
    ASSERT_EQ(cursor.ColumnType(0)->kind(), googlesql::TYPE_ARRAY);
    auto array_value = cursor.ColumnValue(0);
    ASSERT_EQ(array_value.num_elements(), 1);
    EXPECT_EQ(array_value.element(0).type_kind(), googlesql::TYPE_PROTO);
    EXPECT_EQ(array_value.element(0).type()->CapitalizedName(),
              "Proto<emulator.tests.common.Simple>");
    Simple simple_proto;
    ASSERT_TRUE(
        simple_proto.ParseFromString(array_value.element(0).proto_value()));
    ASSERT_TRUE(row_index < expected_results.size());
    EXPECT_TRUE(
        differencer.Compare(simple_proto, expected_results[row_index++]));
  }
  EXPECT_EQ(row_index, expected_results.size());
}

TEST_F(ParameterizedSelectProto, ExecuteSqlSelectsBracedProtoConstructor) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto reader, PopulateProtoReader());

  google::protobuf::util::MessageDifferencer differencer;
  Simple expected_result;
  expected_result.set_field("test1");

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(QueryResult result,
                       query_engine().ExecuteSql(
                           Query{R"sql(SELECT new emulator.tests.common.Simple {
            field : "test1"
          })sql"},
                           QueryContext{proto_schema(), &reader}));
  ASSERT_NE(result.rows, nullptr);
  RowCursor& cursor = *result.rows;
  while (cursor.Next()) {
    ASSERT_EQ(cursor.NumColumns(), 1);
    ASSERT_EQ(cursor.ColumnType(0)->kind(), googlesql::TYPE_PROTO);
    auto proto_value = cursor.ColumnValue(0);
    EXPECT_EQ(proto_value.type()->CapitalizedName(),
              "Proto<emulator.tests.common.Simple>");
    Simple simple_proto;
    ASSERT_TRUE(simple_proto.ParseFromString(proto_value.proto_value()));
    EXPECT_TRUE(differencer.Compare(simple_proto, expected_result));
  }
}

TEST_P(QueryEngineTest, ExecuteSqlSelectsInvalidProtoField) {
  if (GetParam() == POSTGRESQL) {
    // Protos are unsupported in the PG dialect.
    return;
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto reader, PopulateProtoReader());
  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{R"sql(SELECT proto_col.invalid_field FROM test_table)sql"},
          QueryContext{proto_schema(), &reader}),
      StatusIs(StatusCode::kInvalidArgument,
               HasSubstr("does not have a field called invalid_field")));
}

TEST_P(QueryEngineTest, ExecuteInsertsTwoProtoAndEnumRows) {
  if (GetParam() == POSTGRESQL) {
    // Protos are unsupported in the PG dialect.
    return;
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto reader, PopulateProtoReader());
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto proto_type,
      MakeProtoType(proto_schema(), "emulator.tests.common.Simple"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto enum_type,
      MakeEnumType(proto_schema(), "emulator.tests.common.TestEnum"));
  const googlesql::Type* array_proto_type;
  GOOGLESQL_ASSERT_OK(type_factory()->MakeArrayType(proto_type, &array_proto_type));
  const googlesql::Type* array_enum_type;
  GOOGLESQL_ASSERT_OK(type_factory()->MakeArrayType(enum_type, &array_enum_type));
  Simple simple_proto2;
  Simple simple_proto3;
  simple_proto2.set_field("Two");
  simple_proto3.set_field("Four");

  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"int64_col", "proto_col",
                                             "enum_col", "array_proto_col",
                                             "array_enum_col"}),
              Field(
                  &MutationOp::rows,
                  UnorderedElementsAre(
                      ValueList{
                          Int64(7), Proto(proto_type, simple_proto2),
                          Enum(enum_type, TestEnum::TEST_ENUM_TWO),
                          Array(array_proto_type->AsArray(),
                                {Proto(proto_type, simple_proto2)}),
                          Array(array_enum_type->AsArray(),
                                {Enum(enum_type, TestEnum::TEST_ENUM_TWO)})},
                      ValueList{Int64(8), Proto(proto_type, simple_proto3),
                                Enum(enum_type, TestEnum::TEST_ENUM_FOUR),
                                Array(array_proto_type->AsArray(),
                                      {Proto(proto_type, simple_proto3)}),
                                Array(array_enum_type->AsArray(),
                                      {Enum(enum_type,
                                            TestEnum::TEST_ENUM_FOUR)})})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{
              R"sql(INSERT INTO test_table (int64_col, proto_col,enum_col,
                                          array_proto_col,array_enum_col)
              VALUES(8, 'field: "Four"','TEST_ENUM_FOUR',
              ARRAY<emulator.tests.common.Simple>['field: "Four"'],
              ARRAY<emulator.tests.common.TestEnum>['TEST_ENUM_FOUR']),
              (7, 'field: "Two"','TEST_ENUM_TWO',
              ARRAY<emulator.tests.common.Simple>['field: "Two"'],
              ARRAY<emulator.tests.common.TestEnum>['TEST_ENUM_TWO']))sql"},
          QueryContext{proto_schema(), &reader, &writer}),
      IsOkAndHolds(Field(&QueryResult::modified_row_count, 2)));
}

TEST_P(QueryEngineTest, ExecuteSqlInsertsInvalidProtoEnumField) {
  if (GetParam() == POSTGRESQL) {
    // Protos are unsupported in the PG dialect.
    return;
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto reader, PopulateProtoReader());
  MockRowWriter writer;

  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{R"sql(INSERT into test_table(int64_col,proto_col,enum_col)
                      VALUES(5,'invalid_field:"Four"','TEST_ENUM_FOUR'))sql"},
          QueryContext{proto_schema(), &reader, &writer}),
      StatusIs(StatusCode::kInvalidArgument,
               HasSubstr("Error parsing proto:")));
  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{R"sql(INSERT into test_table(int64_col,proto_col,enum_col)
                      VALUES(8,'field:"Eight"','TEST_ENUM_EIGHT'))sql"},
          QueryContext{proto_schema(), &reader, &writer}),
      StatusIs(StatusCode::kInvalidArgument,
               HasSubstr("Could not cast literal")));
}

TEST_P(QueryEngineTest, ExecuteSqlDeleteProtoAndEnumColumnFromTable) {
  if (GetParam() == POSTGRESQL) {
    // Protos are unsupported in the PG dialect.
    return;
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto reader, PopulateProtoReader());

  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(&Mutation::ops,
                     UnorderedElementsAre(AllOf(
                         Field(&MutationOp::type, MutationOpType::kDelete),
                         Field(&MutationOp::table, "test_table"),
                         Field(&MutationOp::key_set,
                               Property(&KeySet::keys, UnorderedElementsAre(Key{
                                                           {Int64(4)}}))))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(
      query_engine().ExecuteSql(Query{R"sql(DELETE FROM test_table
                                WHERE proto_col.field = "Four")sql"},
                                QueryContext{proto_schema(), &reader, &writer}),
      IsOkAndHolds(Field(&QueryResult::modified_row_count, 1)));

  EXPECT_CALL(
      writer,
      Write(Property(&Mutation::ops,
                     UnorderedElementsAre(AllOf(
                         Field(&MutationOp::type, MutationOpType::kDelete),
                         Field(&MutationOp::table, "test_table"),
                         Field(&MutationOp::key_set,
                               Property(&KeySet::keys, UnorderedElementsAre(Key{
                                                           {Int64(2)}}))))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(
      query_engine().ExecuteSql(Query{R"sql(DELETE FROM test_table
                        WHERE enum_col = 'TEST_ENUM_TWO')sql"},
                                QueryContext{proto_schema(), &reader, &writer}),
      IsOkAndHolds(Field(&QueryResult::modified_row_count, 1)));
}

TEST_P(QueryEngineTest, ExecuteSqlDeleteArrayProtoAndArrayEnumColumnFromTable) {
  if (GetParam() == POSTGRESQL) {
    // Protos are unsupported in the PG dialect.
    return;
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto reader, PopulateProtoReader());

  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(&Mutation::ops,
                     UnorderedElementsAre(AllOf(
                         Field(&MutationOp::type, MutationOpType::kDelete),
                         Field(&MutationOp::table, "test_table"),
                         Field(&MutationOp::key_set,
                               Property(&KeySet::keys, UnorderedElementsAre(Key{
                                                           {Int64(4)}}))))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(
      query_engine().ExecuteSql(Query{R"sql(DELETE FROM test_table
                                WHERE
                                array_proto_col[OFFSET(0)].field = "Four")sql"},
                                QueryContext{proto_schema(), &reader, &writer}),
      IsOkAndHolds(Field(&QueryResult::modified_row_count, 1)));

  EXPECT_CALL(
      writer,
      Write(Property(&Mutation::ops,
                     UnorderedElementsAre(AllOf(
                         Field(&MutationOp::type, MutationOpType::kDelete),
                         Field(&MutationOp::table, "test_table"),
                         Field(&MutationOp::key_set,
                               Property(&KeySet::keys, UnorderedElementsAre(Key{
                                                           {Int64(2)}}))))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(
      query_engine().ExecuteSql(Query{R"sql(DELETE FROM test_table
                WHERE array_enum_col[OFFSET(0)] = 'TEST_ENUM_TWO')sql"},
                                QueryContext{proto_schema(), &reader, &writer}),
      IsOkAndHolds(Field(&QueryResult::modified_row_count, 1)));
}

TEST_P(QueryEngineTest, ExecuteSqlDeleteInvalidProtoAndEnumColumnFromTable) {
  if (GetParam() == POSTGRESQL) {
    // Protos are unsupported in the PG dialect.
    return;
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto reader, PopulateProtoReader());

  MockRowWriter writer;
  EXPECT_THAT(
      query_engine().ExecuteSql(Query{R"sql(DELETE FROM test_table
                                WHERE proto_col.invalid_field = "Four")sql"},
                                QueryContext{proto_schema(), &reader, &writer}),
      StatusIs(StatusCode::kInvalidArgument,
               HasSubstr("does not have a field called invalid_field")));

  EXPECT_THAT(
      query_engine().ExecuteSql(Query{R"sql(DELETE FROM test_table
                WHERE enum_col = 'TEST_ENUM_EIGHT')sql"},
                                QueryContext{proto_schema(), &reader, &writer}),
      StatusIs(StatusCode::kInvalidArgument,
               HasSubstr("Could not cast literal")));
}

TEST_P(QueryEngineTest, ExecuteSqlUpdateProtoWithEnumColumnInTable) {
  if (GetParam() == POSTGRESQL) {
    // Protos are unsupported in the PG dialect.
    return;
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto reader, PopulateProtoReader());
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto proto_type,
      MakeProtoType(proto_schema(), "emulator.tests.common.Simple"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto enum_type,
      MakeEnumType(proto_schema(), "emulator.tests.common.TestEnum"));
  const googlesql::Type* array_proto_type;
  GOOGLESQL_ASSERT_OK(type_factory()->MakeArrayType(proto_type, &array_proto_type));
  const googlesql::Type* array_enum_type;
  GOOGLESQL_ASSERT_OK(type_factory()->MakeArrayType(enum_type, &array_enum_type));
  MockRowWriter writer;

  Simple simple_proto2;
  simple_proto2.set_field("Two");

  Simple simple_proto_updated;
  simple_proto_updated.set_field("Updated");
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kUpdate),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"int64_col", "proto_col",
                                             "enum_col", "array_proto_col",
                                             "array_enum_col"}),
              Field(
                  &MutationOp::rows,
                  UnorderedElementsAre(ValueList{
                      Int64(2), Proto(proto_type, simple_proto_updated),
                      Enum(enum_type, TestEnum::TEST_ENUM_TWO),
                      Array(array_proto_type->AsArray(),
                            {Proto(proto_type, simple_proto2)}),
                      Array(array_enum_type->AsArray(),
                            {Enum(enum_type, TestEnum::TEST_ENUM_TWO)})})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(
      query_engine().ExecuteSql(Query{R"sql(UPDATE test_table
                        SET proto_col = 'field: "Updated"'
                        WHERE enum_col = 'TEST_ENUM_TWO')sql"},
                                QueryContext{proto_schema(), &reader, &writer}),
      IsOkAndHolds(Field(&QueryResult::modified_row_count, 1)));

  Simple simple_proto3;
  simple_proto3.set_field("Four");
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kUpdate),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"int64_col", "proto_col",
                                             "enum_col", "array_proto_col",
                                             "array_enum_col"}),
              Field(
                  &MutationOp::rows,
                  UnorderedElementsAre(ValueList{
                      Int64(4), Proto(proto_type, simple_proto3),
                      Enum(enum_type, TestEnum::TEST_ENUM_ONE),
                      Array(array_proto_type->AsArray(),
                            {Proto(proto_type, simple_proto3)}),
                      Array(array_enum_type->AsArray(),
                            {Enum(enum_type, TestEnum::TEST_ENUM_FOUR)})})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{
                      R"sql(UPDATE test_table
              SET enum_col='TEST_ENUM_ONE'
               WHERE proto_col.field = 'Four')sql"},
                  QueryContext{proto_schema(), &reader, &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 1)));
}

TEST_P(QueryEngineTest, ExecuteSqlUpdateInvalidProtoWithEnumColumnInTable) {
  if (GetParam() == POSTGRESQL) {
    // Protos are unsupported in the PG dialect.
    return;
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto reader, PopulateProtoReader());
  MockRowWriter writer;
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{R"sql(UPDATE test_table )sql"
                        R"sql(SET proto_col = 'invalid_field: "Updated"'
                WHERE enum_col = 'TEST_ENUM_TWO')sql"},
                  QueryContext{proto_schema(), &reader, &writer}),
              StatusIs(StatusCode::kInvalidArgument,
                       HasSubstr("Could not cast literal")));
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{
                      R"sql(UPDATE test_table
              SET enum_col='TEST_ENUM_EIGHT'
              WHERE proto_col.field = 'Four')sql"},
                  QueryContext{proto_schema(), &reader, &writer}),
              StatusIs(StatusCode::kInvalidArgument,
                       HasSubstr("Could not cast literal")));
}

TEST_P(QueryEngineTest, ExecuteSqlUpdateArrayProtoWithArrayEnumColumnInTable) {
  if (GetParam() == POSTGRESQL) {
    // Protos are unsupported in the PG dialect.
    return;
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto reader, PopulateProtoReader());
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto proto_type,
      MakeProtoType(proto_schema(), "emulator.tests.common.Simple"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto enum_type,
      MakeEnumType(proto_schema(), "emulator.tests.common.TestEnum"));
  const googlesql::Type* array_proto_type;
  GOOGLESQL_ASSERT_OK(type_factory()->MakeArrayType(proto_type, &array_proto_type));
  const googlesql::Type* array_enum_type;
  GOOGLESQL_ASSERT_OK(type_factory()->MakeArrayType(enum_type, &array_enum_type));
  Simple simple_proto2;
  simple_proto2.set_field("Two");

  Simple simple_proto_updated;
  simple_proto_updated.set_field("Updated");
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kUpdate),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"int64_col", "proto_col",
                                             "enum_col", "array_proto_col",
                                             "array_enum_col"}),
              Field(
                  &MutationOp::rows,
                  UnorderedElementsAre(ValueList{
                      Int64(2), Proto(proto_type, simple_proto2),
                      Enum(enum_type, TestEnum::TEST_ENUM_TWO),
                      Array(array_proto_type->AsArray(),
                            {Proto(proto_type, simple_proto_updated)}),
                      Array(array_enum_type->AsArray(),
                            {Enum(enum_type, TestEnum::TEST_ENUM_TWO)})})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));

  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{
                      R"sql(UPDATE test_table
              SET array_proto_col = ARRAY<emulator.tests.common.Simple>['field: "Updated"']
              WHERE array_enum_col[OFFSET(0)] = 'TEST_ENUM_TWO')sql"},
                  QueryContext{proto_schema(), &reader, &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 1)));
  Simple simple_proto3;
  simple_proto3.set_field("Four");
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kUpdate),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"int64_col", "proto_col",
                                             "enum_col", "array_proto_col",
                                             "array_enum_col"}),
              Field(
                  &MutationOp::rows,
                  UnorderedElementsAre(ValueList{
                      Int64(4), Proto(proto_type, simple_proto3),
                      Enum(enum_type, TestEnum::TEST_ENUM_FOUR),
                      Array(array_proto_type->AsArray(),
                            {Proto(proto_type, simple_proto3)}),
                      Array(array_enum_type->AsArray(),
                            {Enum(enum_type, TestEnum::TEST_ENUM_ONE)})})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));

  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{
                      R"sql(UPDATE test_table
              SET array_enum_col = ARRAY<emulator.tests.common.TestEnum>['TEST_ENUM_ONE']
              WHERE array_proto_col[OFFSET(0)].field = 'Four')sql"},
                  QueryContext{proto_schema(), &reader, &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 1)));
}

TEST_P(QueryEngineTest, ParameterProtoField) {
  if (GetParam() == POSTGRESQL) {
    // Protos are unsupported in the PG dialect.
    return;
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto reader, PopulateProtoReader());
  Query query{
      R"sql(Select int64_col from test_table WHERE proto_col.field=@param)sql",
      {{"param", String("One")}}};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{proto_schema(), &reader}));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(1)))));
}

TEST_P(QueryEngineTest, ParameterEnums) {
  if (GetParam() == POSTGRESQL) {
    // Protos are unsupported in the PG dialect.
    return;
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(auto reader, PopulateProtoReader());
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      auto enum_type,
      MakeEnumType(proto_schema(), "emulator.tests.common.TestEnum"));
  Query query{R"sql(Select int64_col from test_table WHERE enum_col=@param)sql",
              {{"param", Enum(enum_type, TestEnum::TEST_ENUM_TWO)}}};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{proto_schema(), &reader}));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(2)))));
}
// Tests for @{parameter_sensitive=always|never|auto} query hint.
struct ParameterSensitiveHintInfo {
  // Value of @{parameter_sensitive} hint.
  std::string hint_value;
  // A flag to indicate whether the value is supported or not.
  bool is_valid;
  database_api::DatabaseDialect dialect = GOOGLE_STANDARD_SQL;
  static std::vector<ParameterSensitiveHintInfo> TestCases() {
    std::vector<ParameterSensitiveHintInfo> test_cases = {
        {.hint_value = "auto", .is_valid = true},
        {.hint_value = "never", .is_valid = true},
        {.hint_value = "always", .is_valid = true},
        {.hint_value = "abc", .is_valid = false},
        {.hint_value = "12", .is_valid = false},
    };

    int num_tests = test_cases.size();
    test_cases.reserve(num_tests * 2);
    for (int i = 0; i < num_tests; ++i) {
      ParameterSensitiveHintInfo pg_test_case = test_cases[i];
      pg_test_case.dialect = POSTGRESQL;
      test_cases.emplace_back(pg_test_case);
    }

    return test_cases;
  }
};

class ParameterSensitiveHintTests
    : public QueryEngineTestBase,
      public ::testing::WithParamInterface<ParameterSensitiveHintInfo> {
  void SetUp() override {
    const ParameterSensitiveHintInfo& test_params = GetParam();
    if (test_params.dialect == POSTGRESQL) {
      schema_ = test::CreateSchemaWithOneTable(&type_factory_, POSTGRESQL);
      multi_table_schema_ =
          test::CreateSchemaWithMultiTables(&type_factory_, POSTGRESQL);
    } else if (test_params.dialect == GOOGLE_STANDARD_SQL) {
      schema_ = test::CreateSchemaWithOneTable(&type_factory_);
      multi_table_schema_ = test::CreateSchemaWithMultiTables(&type_factory_);
    }
    query_engine_ =
        std::make_unique<QueryEngine>(&type_factory_, schema_.get());
  }
};

TEST_P(ParameterSensitiveHintTests, TestParameterSensitiveHint) {
  const ParameterSensitiveHintInfo& test_params = GetParam();
  std::string hint =
      absl::Substitute("@{parameter_sensitive=$0} ", test_params.hint_value);
  if (test_params.dialect == POSTGRESQL) {
    hint = absl::Substitute("/*@ parameter_sensitive=$0 */ ",
                            test_params.hint_value);
  }
  SCOPED_TRACE(absl::StrCat("hint=", test_params.hint_value));

  const auto query = absl::StrCat(hint, "SELECT string_col FROM test_table");
  if (test_params.is_valid) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(QueryResult result,
                         query_engine().ExecuteSql(
                             Query{query}, QueryContext{schema(), reader()}));
    ASSERT_NE(result.rows, nullptr);
    EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("string_col"));
    EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(StringType()));
    EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
                IsOkAndHolds(UnorderedElementsAre(
                    ElementsAre(String("one")), ElementsAre(String("two")),
                    ElementsAre(String("four")))));
  } else {
    EXPECT_THAT(
        query_engine().ExecuteSql(Query{query},
                                  QueryContext{schema(), reader()}),
        StatusIs(
            StatusCode::kInvalidArgument,
            HasSubstr("Invalid hint value for: parameter_sensitive hint")));
  }
}

INSTANTIATE_TEST_SUITE_P(
    RunParameterSensitiveHintTests, ParameterSensitiveHintTests,
    testing::ValuesIn(ParameterSensitiveHintInfo::TestCases()));

TEST_P(QueryEngineTest, ExecuteSqlInsertReturning) {
  std::string returning =
      (GetParam() == POSTGRESQL) ? "RETURNING" : "THEN RETURN";
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(
              AllOf(Field(&MutationOp::type, MutationOpType::kInsert),
                    Field(&MutationOp::table, "test_table"),
                    Field(&MutationOp::columns,
                          std::vector<std::string>{"int64_col", "string_col"}),
                    Field(&MutationOp::rows,
                          UnorderedElementsAre(
                              ValueList{Int64(3), String("three")},
                              ValueList{Int64(5), String("five")})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{absl::StrCat(
              "INSERT INTO test_table (int64_col, string_col) "
              "VALUES(5, 'five'), (3, 'three') ",
              returning, " int64_col + 1 AS new_col1, string_col AS new_col")},
          QueryContext{schema(), reader(), &writer}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("new_col1", "new_col"));
  EXPECT_THAT(GetColumnTypes(*result.rows),
              ElementsAre(Int64Type(), StringType()));
  EXPECT_THAT(
      GetAllColumnValues(std::move(result.rows)),
      IsOkAndHolds(UnorderedElementsAre(ValueList{Int64(4), String("three")},
                                        ValueList{Int64(6), String("five")})));
}

TEST_P(QueryEngineTest, ExecuteSqlDeleteReturning) {
  std::string returning =
      (GetParam() == POSTGRESQL) ? "RETURNING" : "THEN RETURN";
  MockRowWriter writer;
  EXPECT_CALL(writer,
              Write(Property(
                  &Mutation::ops,
                  UnorderedElementsAre(AllOf(
                      Field(&MutationOp::type, MutationOpType::kDelete),
                      Field(&MutationOp::table, "test_table"),
                      Field(&MutationOp::key_set,
                            Property(&KeySet::keys, UnorderedElementsAre(
                                                        Key{{Int64(2)}},
                                                        Key{{Int64(4)}}))))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{absl::StrCat("DELETE FROM test_table WHERE int64_col > 1 ",
                             returning, " *")},
          QueryContext{schema(), reader(), &writer}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);
  EXPECT_THAT(GetColumnNames(*result.rows),
              ElementsAre("int64_col", "string_col"));
  EXPECT_THAT(GetColumnTypes(*result.rows),
              ElementsAre(Int64Type(), StringType()));
  EXPECT_THAT(
      GetAllColumnValues(std::move(result.rows)),
      IsOkAndHolds(UnorderedElementsAre(ValueList{Int64(2), String("two")},
                                        ValueList{Int64(4), String("four")})));
}

TEST_P(QueryEngineTest, ExecuteSqlDeleteAssertRowsModified) {
  if (GetParam() == POSTGRESQL) {
    // TODO: Enable for PG once ASSERT_ROWS_MODIFIED is
    // exported in Spangres OSS.
    GTEST_SKIP();
  }
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(&Mutation::ops,
                     ElementsAre(AllOf(
                         Field(&MutationOp::type, MutationOpType::kDelete),
                         Field(&MutationOp::table, "test_table"),
                         Field(&MutationOp::key_set,
                               Property(&KeySet::keys, UnorderedElementsAre(Key{
                                                           {Int64(1)}}))))))))
      .WillOnce(Return(absl::OkStatus()));

  // Matching row count succeeds.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"DELETE FROM test_table WHERE int64_col "
                                      "= 1 ASSERT_ROWS_MODIFIED 1"},
                                QueryContext{schema(), reader(), &writer}));
  EXPECT_EQ(result.modified_row_count, 1);

  // Mismatching row count fails with OutOfRange error.
  EXPECT_THAT(
      query_engine().ExecuteSql(Query{"DELETE FROM test_table WHERE int64_col "
                                      "= 1 ASSERT_ROWS_MODIFIED 2"},
                                QueryContext{schema(), reader(), &writer}),
      StatusIs(
          absl::StatusCode::kOutOfRange,
          HasSubstr(
              "ASSERT_ROWS_MODIFIED expected 2 rows modified, but found 1")));
}

TEST_P(QueryEngineTest, ExecuteSqlUpdatesReturning) {
  std::string returning =
      (GetParam() == POSTGRESQL) ? "RETURNING" : "THEN RETURN";
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kUpdate),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"int64_col", "string_col"}),
              Field(
                  &MutationOp::rows,
                  UnorderedElementsAre(ValueList{Int64(2), String("foo")},
                                       ValueList{Int64(4), String("foo")})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{absl::StrCat("UPDATE test_table SET string_col = 'foo' WHERE "
                             "int64_col > 1 ",
                             returning, " *")},
          QueryContext{schema(), reader(), &writer}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);
  EXPECT_THAT(GetColumnNames(*result.rows),
              ElementsAre("int64_col", "string_col"));
  EXPECT_THAT(GetColumnTypes(*result.rows),
              ElementsAre(Int64Type(), StringType()));
  EXPECT_THAT(
      GetAllColumnValues(std::move(result.rows)),
      IsOkAndHolds(UnorderedElementsAre(ValueList{Int64(2), String("foo")},
                                        ValueList{Int64(4), String("foo")})));
}

TEST_P(QueryEngineTest, JsonConverterFunctionsForGsql) {
  if (GetParam() == POSTGRESQL) {
    return;
  }

  struct JsonFunctionTestCase {
    std::string name;
    std::string function_call;
  };
  // All these functions are GoogleSQL build-in functions and we have compliance
  // tests to cover their correctness already. In this test, we only need to
  // confirm that these functions are callable from emulator interface.
  std::vector<JsonFunctionTestCase> test_cases = {
      // Converter functions.
      {"int64", R"(SELECT INT64(JSON '10'))"},
      {"float64", R"(SELECT FLOAT64(JSON '10'))"},
      {"float32", R"(SELECT FLOAT32(JSON '10'))"},
      {"bool", R"(SELECT BOOL(JSON 'true'))"},
      {"string", R"(SELECT STRING(JSON '"string_value"'))"},
      // Array converter functions.
      {"int64_array", R"(SELECT INT64_ARRAY(JSON '[10]'))"},
      {"float64_array", R"(SELECT FLOAT64_ARRAY(JSON '[10]'))"},
      {"float32_array", R"(SELECT FLOAT32_ARRAY(JSON '[10]'))"},
      {"bool_array", R"(SELECT BOOL_ARRAY(JSON '[true]'))"},
      {"string_array", R"(SELECT STRING_ARRAY(JSON '["string_value"]'))"},
      // JSON type functions.
      {"json_type", R"(SELECT JSON_TYPE(JSON '10'))"},
      // LAX converter functions.
      {"lax_int64", R"(SELECT LAX_INT64(JSON '10'))"},
      {"lax_float64", R"(SELECT LAX_FLOAT64(JSON '10'))"},
      {"lax_bool", R"(SELECT LAX_BOOL(JSON 'true'))"},
      {"lax_string", R"(SELECT LAX_STRING(JSON '"string_value"'))"},
      // SAFE versions of these functions.
      {"safe.int64", R"(SELECT SAFE.INT64(JSON '"10"'))"},
      {"safe.float64", R"(SELECT SAFE.FLOAT64(JSON '"10"'))"},
      {"safe.float32", R"(SELECT SAFE.FLOAT32(JSON '10'))"},
      {"safe.bool", R"(SELECT SAFE.BOOL(JSON '"TRUE"'))"},
      {"safe.string", R"(SELECT SAFE.STRING(JSON '1'))"},
      // Safe array converter functions.
      {"safe.int64_array", R"(SELECT SAFE.INT64_ARRAY(JSON '[10]'))"},
      {"safe.float64_array", R"(SELECT SAFE.FLOAT64_ARRAY(JSON '[10]'))"},
      {"safe.float32_array", R"(SELECT SAFE.FLOAT32_ARRAY(JSON '[10]'))"},
      {"safe.bool_array", R"(SELECT SAFE.BOOL_ARRAY(JSON '[true]'))"},
      {"safe.string_array",
       R"(SELECT SAFE.STRING_ARRAY(JSON '["string_value"]'))"},
      {"safe.json_type", R"(SELECT SAFE.JSON_TYPE(JSON '[10]'))"},
      {"safe.lax_int64", R"(SELECT SAFE.LAX_INT64(JSON '"10"'))"},
      {"safe.lax_float64", R"(SELECT SAFE.LAX_FLOAT64(JSON '"10"'))"},
      {"safe.lax_bool", R"(SELECT SAFE.LAX_BOOL(JSON '"True"'))"},
      {
          "safe.lax_string",
          R"(SELECT SAFE.LAX_STRING(JSON '1'))",
      },
      // JSON_CONTAINS function.
      {"json_contains", R"(SELECT JSON_CONTAINS(JSON '1', JSON '1'))"},
      // --- JSON_SET ---
      {"JSON_SET: Insert New Key & Update Existing",
       "SELECT JSON_SET(JSON '{\"a\": 1}', '$.b', 2, '$.a', 10)"},
      {"JSON_SET: Nested Path Insert",
       "SELECT JSON_SET(JSON '{\"a\": {}}', '$.a.b', \"test\")"},

      // --- JSON_ARRAY_APPEND ---
      {"APPEND: Single value to root array",
       "SELECT JSON_ARRAY_APPEND(JSON '[1, 2]', '$', 3)"},
      {"APPEND: Array elements individually to nested",
       "SELECT JSON_ARRAY_APPEND(JSON '{\"a\": [1]}', '$.a', [2, 3])"},

      // --- JSON_ARRAY_INSERT ---
      {"INSERT: In middle of nested array",
       "SELECT JSON_ARRAY_INSERT(JSON '{\"a\": [1, 3]}', '$.a[1]', 2)"},
      {"INSERT: Out of bounds (pads null)",
       "SELECT JSON_ARRAY_INSERT(JSON '[\"a\"]', '$[2]', \"x\")"},

      // --- JSON_REMOVE ---
      {"REMOVE: Key from nested object",
       "SELECT JSON_REMOVE(JSON '{\"a\": {\"b\": 1, \"c\": 2}}', '$.a.c')"},
      {"REMOVE: Element from array index",
       "SELECT JSON_REMOVE(JSON '[1, 2, 3]', '$[1]')"},

      // --- JSON_STRIP_NULLS ---
      {"STRIP_NULLS: Nested objects/arrays and string 'null'",
       "SELECT JSON_STRIP_NULLS(JSON '{\"a\": [1, null, {\"b\": null, \"c\": "
       "3, \"d\": \"null\"}], \"e\": null, \"f\": {}}')"},
      {"STRIP_NULLS: Removal leading to empty structures",
       "SELECT JSON_STRIP_NULLS(JSON '{\"a\": {\"b\": null}, \"c\": [null, "
       "null]}')"},

      // --- SAFE_TO_JSON ---
      {"1", "SELECT SAFE_TO_JSON(1) AS one"},

      // --- JSON_KEYS ---
      {"json_keys", R"(SELECT JSON_KEYS(JSON '{"a":1, "b":2}'))"},
  };

  for (const auto& test_case : test_cases) {
    auto result = query_engine().ExecuteSql(Query{test_case.function_call},
                                            QueryContext{schema(), reader()});
    GOOGLESQL_EXPECT_OK(result) << test_case.name << " failed with function call "
                      << test_case.function_call
                      << " with status: " << result.status();
  }
}

TEST_P(QueryEngineTest, JsonbFunctions) {
  if (GetParam() == GOOGLE_STANDARD_SQL) {
    return;
  }
  struct JsonbFunctionTestCase {
    std::string name;
    std::string function_call;
  };

  std::vector<JsonbFunctionTestCase> test_cases = {
      {"jsonb_contains",
       R"(SELECT '{"a":1, "b":2}'::jsonb @> '{"b":2}'::jsonb)"},
      {"jsonb_contained",
       R"(SELECT '{"b":2}'::jsonb <@ '{"a":1, "b":2}'::jsonb)"},
      {"jsonb_exists", R"(SELECT '{"a":1, "b":2}'::jsonb ? 'b')"},
      {"jsonb_exists_any",
       R"(SELECT '{"a":1, "b":2, "c":3}'::jsonb ?| array['b', 'd'])"},
      {"jsonb_exists_all",
       R"(SELECT '["a", "b", "c"]'::jsonb ?& array['a', 'b'])"},
  };

  for (const auto& test_case : test_cases) {
    GOOGLESQL_ASSERT_OK(query_engine().ExecuteSql(Query{test_case.function_call},
                                        QueryContext{schema(), reader()}))
        << test_case.name
        << " failed with function call: " << test_case.function_call;
  }
}

// Reproduce b/469669667.
TEST_P(QueryEngineTest, CastJsonbToTimestamp) {
  if (GetParam() == GOOGLE_STANDARD_SQL) {
    return;
  }
  QueryResult result;
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      result, query_engine().ExecuteSql(Query{"SELECT '{}'::jsonb ->>'ts';"},
                                        QueryContext{schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(
      GetAllColumnValues(std::move(result.rows)),
      IsOkAndHolds(ElementsAre(ElementsAre(googlesql::values::NullString()))));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      result,
      query_engine().ExecuteSql(
          Query{"SELECT CAST('{}'::jsonb ->>'ts' AS TIMESTAMP WITH TIME ZONE)"},
          QueryContext{schema(), reader()}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre(
                  ElementsAre(googlesql::values::NullTimestamp()))));
}

TEST_P(QueryEngineTest, QueryingOnViews) {
  test::ScopedEmulatorFeatureFlagsSetter setter({.enable_views = true});
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"SELECT * FROM test_view"},
                                QueryContext{views_schema(), reader()}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 0);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("vcol", "col"));
  EXPECT_THAT(GetColumnTypes(*result.rows),
              ElementsAre(Int64Type(), StringType()));
  EXPECT_THAT(
      GetAllColumnValues(std::move(result.rows)),
      IsOkAndHolds(UnorderedElementsAre(ValueList{Int64(3), String("aone")},
                                        ValueList{Int64(5), String("atwo")},
                                        ValueList{Int64(9), String("afour")})));
}

TEST_P(QueryEngineTest, QueryingSelectedViewColumns) {
  test::ScopedEmulatorFeatureFlagsSetter setter({.enable_views = true});
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"SELECT col FROM test_view"},
                                QueryContext{views_schema(), reader()}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 0);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("col"));
  EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(StringType()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ValueList{String("aone")},
                                                ValueList{String("atwo")},
                                                ValueList{String("afour")})));
}

TEST_P(QueryEngineTest, ViewsInsideDML) {
  test::ScopedEmulatorFeatureFlagsSetter setter({.enable_views = true});
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(
              AllOf(Field(&MutationOp::type, MutationOpType::kInsert),
                    Field(&MutationOp::table, "test_table"),
                    Field(&MutationOp::columns,
                          std::vector<std::string>{"int64_col", "string_col"}),
                    Field(&MutationOp::rows,
                          UnorderedElementsAre(
                              ValueList{Int64(3), String("aone")},
                              ValueList{Int64(5), String("atwo")},
                              ValueList{Int64(9), String("afour")})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{"INSERT INTO test_table (int64_col, string_col) "
                "SELECT v.vcol, v.col FROM test_view v"},
          QueryContext{views_schema(), reader(), &writer}));

  EXPECT_EQ(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 3);
}

TEST_P(QueryEngineTest, InsertOrIgnoreDmlInsertsNewRows) {
  std::string sql;
  // The insert statement inserts 2 new rows and ignores the existing row with
  // primary key (int64_col:1)
  if (GetParam() == POSTGRESQL) {
    sql =
        "INSERT INTO test_table (int64_col, string_col) "
        "VALUES(10, 'ten'), (1, 'one'), (10, 'ten'), (3, 'three') "
        "ON CONFLICT(int64_col) DO NOTHING";
  } else {
    sql =
        "INSERT OR IGNORE INTO test_table (int64_col, string_col) "
        "VALUES(10, 'ten'), (1, 'one'), (10, 'ten'), (3, 'three')";
  }
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(
              AllOf(Field(&MutationOp::type, MutationOpType::kInsert),
                    Field(&MutationOp::table, "test_table"),
                    Field(&MutationOp::columns,
                          std::vector<std::string>{"int64_col", "string_col"}),
                    Field(&MutationOp::rows,
                          UnorderedElementsAre(
                              ValueList{Int64(10), String("ten")},
                              ValueList{Int64(3), String("three")})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{sql},
                                QueryContext{schema(), reader(), &writer}));

  ASSERT_EQ(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);
}

TEST_P(QueryEngineTest, InsertOrIgnoreDmlInsertsWithReturning) {
  std::string sql;
  // The insert statement inserts 2 new rows and ignores the existing row with
  // primary key (int64_col:1)
  if (GetParam() == POSTGRESQL) {
    sql =
        "INSERT INTO test_table (int64_col, string_col) "
        "VALUES(10, 'ten'), (1, 'one'), (10, 'ten'), (3, 'three') "
        "ON CONFLICT(int64_col) DO NOTHING "
        "RETURNING *, int64_col + 10 AS col";
  } else {
    sql =
        "INSERT OR IGNORE INTO test_table (int64_col, string_col) "
        "VALUES(10, 'ten'), (1, 'one'), (10, 'ten'), (3, 'three') "
        "THEN RETURN *, int64_col + 10 AS col";
  }
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(
              AllOf(Field(&MutationOp::type, MutationOpType::kInsert),
                    Field(&MutationOp::table, "test_table"),
                    Field(&MutationOp::columns,
                          std::vector<std::string>{"int64_col", "string_col"}),
                    Field(&MutationOp::rows,
                          UnorderedElementsAre(
                              ValueList{Int64(10), String("ten")},
                              ValueList{Int64(3), String("three")})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{sql},
                                QueryContext{schema(), reader(), &writer}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);
  EXPECT_THAT(GetColumnNames(*result.rows),
              ElementsAre("int64_col", "string_col", "col"));
  EXPECT_THAT(GetColumnTypes(*result.rows),
              ElementsAre(Int64Type(), StringType(), Int64Type()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(
                  ValueList{Int64(10), String("ten"), Int64(20)},
                  ValueList{Int64(3), String("three"), Int64(13)})));
}

TEST_P(QueryEngineTest, InsertOrUpdateDmlInsertsNewRows) {
  std::string sql;
  // The insert statement inserts 2 new rows and updates the existing row with
  // primary key (int64_col:1).
  if (GetParam() == POSTGRESQL) {
    sql =
        "INSERT INTO test_table (int64_col, string_col) "
        "VALUES(10, 'ten'), (1, 'one updated'), (3, 'three updated') "
        "ON CONFLICT(int64_col) DO UPDATE SET "
        "int64_col = excluded.int64_col, string_col = excluded.string_col";
  } else {
    sql =
        "INSERT OR UPDATE INTO test_table (int64_col, string_col) "
        "VALUES(10, 'ten'), (1, 'one updated'), (3, 'three updated')";
  }
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsertOrUpdate),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"int64_col", "string_col"}),
              Field(&MutationOp::rows,
                    UnorderedElementsAre(
                        ValueList{Int64(10), String("ten")},
                        ValueList{Int64(1), String("one updated")},
                        ValueList{Int64(3), String("three updated")})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{sql},
                                QueryContext{schema(), reader(), &writer}));

  ASSERT_EQ(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 3);
}

TEST_P(QueryEngineTest, InsertOrUpdateDmlInsertsWithReturning) {
  std::string sql;
  // The insert statement inserts 2 new rows and updates the existing row with
  // primary key (int64_col:1).
  if (GetParam() == POSTGRESQL) {
    sql =
        "INSERT INTO test_table (int64_col, string_col) "
        "VALUES(10, 'ten'), (1, 'one updated'), (3, 'three updated') "
        "ON CONFLICT(int64_col) DO UPDATE SET "
        "int64_col = excluded.int64_col, string_col = excluded.string_col "
        "RETURNING *, int64_col + 10 AS col";
  } else {
    sql =
        "INSERT OR UPDATE INTO test_table (int64_col, string_col) "
        "VALUES(10, 'ten'), (1, 'one updated'), (3, 'three updated') "
        "THEN RETURN *, int64_col + 10 AS col";
  }
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsertOrUpdate),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"int64_col", "string_col"}),
              Field(&MutationOp::rows,
                    UnorderedElementsAre(
                        ValueList{Int64(10), String("ten")},
                        ValueList{Int64(1), String("one updated")},
                        ValueList{Int64(3), String("three updated")})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{sql},
                                QueryContext{schema(), reader(), &writer}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 3);
  EXPECT_THAT(GetColumnNames(*result.rows),
              ElementsAre("int64_col", "string_col", "col"));
  EXPECT_THAT(GetColumnTypes(*result.rows),
              ElementsAre(Int64Type(), StringType(), Int64Type()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(
                  ValueList{Int64(10), String("ten"), Int64(20)},
                  ValueList{Int64(1), String("one updated"), Int64(11)},
                  ValueList{Int64(3), String("three updated"), Int64(13)})));
}

TEST_P(QueryEngineTest, InsertOrUpdateDuplicateInputRowsReturnError) {
  std::string sql;
  // Spanner does not allow duplicate insert rows with same key.
  // The insert statement inserts 2 rows with same key (int64_col:10).
  if (GetParam() == POSTGRESQL) {
    sql =
        "INSERT INTO test_table (int64_col, string_col) "
        "VALUES(10, 'ten'), (1, 'one updated'), (10, 'ten') "
        "ON CONFLICT(int64_col) DO UPDATE SET "
        "int64_col = excluded.int64_col, string_col = excluded.string_col";
  } else {
    sql =
        "INSERT OR UPDATE INTO test_table (int64_col, string_col) "
        "VALUES(10, 'ten'), (1, 'one updated'), (10, 'ten')";
  }
  MockRowWriter writer;

  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              StatusIs(StatusCode::kInvalidArgument,
                       HasSubstr("Cannot affect a row second time for key: "
                                 "{Int64(10)}")));
}

TEST_P(QueryEngineTest, InsertDMLWithReturningAction) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }

  ExecuteAndValidateReturningActionSingleRow(
      absl::StrCat(
          "INSERT INTO test_table (int64_col, string_col) ",
          "VALUES(10, 'ten') ",
          "THEN RETURN WITH ACTION as int64_col int64_col, string_col"),
      MutationOpType::kInsert,
      /*columns=*/{"int64_col", "string_col"},
      /*mutation_values=*/{ValueList{Int64(10), String("ten")}},
      /*returning_columns=*/{"int64_col", "string_col", "int64_col"},
      /*returning_column_types=*/{Int64Type(), StringType(), StringType()},
      /*returning_rows=*/
      {ValueList{Int64(10), String("ten"), String("INSERT")}});
}

TEST_P(QueryEngineTest, UpdateDMLWithReturningAction) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }

  ExecuteAndValidateReturningActionSingleRow(
      absl::StrCat(
          "UPDATE test_table SET string_col = 'one updated' ",
          "WHERE int64_col = 1 ",
          "THEN RETURN WITH ACTION as int64_col int64_col, string_col"),
      MutationOpType::kUpdate,
      /*columns=*/{"int64_col", "string_col"},
      /*mutation_values=*/{ValueList{Int64(1), String("one updated")}},
      /*returning_columns=*/{"int64_col", "string_col", "int64_col"},
      /*returning_column_types=*/{Int64Type(), StringType(), StringType()},
      /*returning_rows=*/
      {ValueList{Int64(1), String("one updated"), String("UPDATE")}});
}

TEST_P(QueryEngineTest, DeleteDMLWithReturningAction) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }

  ExecuteAndValidateReturningActionSingleRow(
      absl::StrCat(
          "DELETE FROM test_table WHERE int64_col = 1 ",
          "THEN RETURN WITH ACTION as int64_col int64_col, string_col"),
      MutationOpType::kDelete,
      /*columns=*/{"int64_col"}, /*mutation_values=*/{ValueList{Int64(1)}},
      /*returning_columns=*/{"int64_col", "string_col", "int64_col"},
      /*returning_column_types=*/{Int64Type(), StringType(), StringType()},
      /*returning_rows=*/
      {ValueList{Int64(1), String("one"), String("DELETE")}});
}

TEST_P(QueryEngineTest, UpsertDMLWithReturningAction) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }

  std::string sql = absl::StrCat(
      "INSERT OR UPDATE INTO test_table (int64_col, string_col) ",
      "VALUES(1, 'one updated'), (10, 'ten') ",
      "THEN RETURN WITH ACTION as int64_col int64_col, string_col");
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(
              AllOf(Field(&MutationOp::type, MutationOpType::kInsertOrUpdate),
                    Field(&MutationOp::table, "test_table"),
                    Field(&MutationOp::columns,
                          std::vector<std::string>{"int64_col", "string_col"}),
                    Field(&MutationOp::rows,
                          UnorderedElementsAre(
                              ValueList{Int64(1), String("one updated")},
                              ValueList{Int64(10), String("ten")})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{sql},
                                QueryContext{schema(), reader(), &writer}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);
  EXPECT_THAT(GetColumnNames(*result.rows),
              ElementsAre("int64_col", "string_col", "int64_col"));
  EXPECT_THAT(GetColumnTypes(*result.rows),
              ElementsAre(Int64Type(), StringType(), StringType()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(
                  ValueList{Int64(1), String("one updated"), String("UPDATE")},
                  ValueList{Int64(10), String("ten"), String("INSERT")})));
}

TEST_P(QueryEngineTest, BitReverseUnsupportedWhenFlagIsOff) {
  std::string spanner_prefix = "";
  if (GetParam() == POSTGRESQL) {
    spanner_prefix = "spanner.";
  }
  test::ScopedEmulatorFeatureFlagsSetter setter(
      {.enable_bit_reversed_positive_sequences = false});

  Query query{absl::StrCat("SELECT ", spanner_prefix, "BIT_REVERSE(1, true)")};
  EXPECT_THAT(
      query_engine().ExecuteSql(query, QueryContext{schema(), reader()}),
      StatusIs(StatusCode::kUnimplemented));
}

TEST_P(QueryEngineTest, GetInternalSequenceStateUnsupportedWhenFlagIsOff) {
  std::string spanner_prefix = "";
  std::string sequence_name = "SEQUENCE myseq";
  StatusCode code = StatusCode::kUnimplemented;
  if (GetParam() == POSTGRESQL) {
    spanner_prefix = "spanner.";
    sequence_name = "'myseq'";
  }
  test::ScopedEmulatorFeatureFlagsSetter setter(
      {.enable_bit_reversed_positive_sequences = false});

  Query query{absl::StrCat("SELECT ", spanner_prefix,
                           "get_internal_sequence_state(", sequence_name, ")")};
  EXPECT_THAT(query_engine().ExecuteSql(
                  query, QueryContext{sequence_schema(), reader()}),
              StatusIs(code));
}

TEST_P(QueryEngineTest, GetNextSequenceValueUnsupportedWhenFlagIsOff) {
  MockRowWriter writer;
  test::ScopedEmulatorFeatureFlagsSetter setter(
      {.enable_bit_reversed_positive_sequences = false});

  Query query{"INSERT INTO test_table (string_col) VALUES ('abc')"};
  EXPECT_THAT(query_engine().ExecuteSql(
                  query, QueryContext{sequence_schema(), reader(), &writer}),
              StatusIs(StatusCode::kUnimplemented));
}

TEST_P(QueryEngineTest, ExecuteSqlSelectsFromNamedSchemaTable) {
  std::unique_ptr<const Schema> schema;
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        schema,
        test::CreateSchemaFromDDL(
            {R"(CREATE SCHEMA test_schema)",
             R"(CREATE TABLE test_schema.test_table (int64_col bigint primary key,
             string_col varchar))"},
            type_factory(),
            /*proto_descriptor_bytes=*/"",
            /*dialect=*/POSTGRESQL));
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        schema,
        test::CreateSchemaFromDDL(
            {R"(CREATE SCHEMA test_schema)",
             R"(CREATE TABLE test_schema.test_table (int64_col INT64, string_col
             STRING(MAX)) PRIMARY KEY (int64_col))"},
            type_factory(),
            /*proto_descriptor_bytes=*/""));
  }
  test::TestRowReader reader{
      {{"test_schema.test_table",
        {{"int64_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType()},
         {{Int64(1), String("one")},
          {Int64(2), String("two")},
          {Int64(4), String("four")}}}}}};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{"SELECT int64_col FROM test_schema.test_table"},
          QueryContext{schema.get(), &reader}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("int64_col"));
  EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(Int64Type()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(1)),
                                                ElementsAre(Int64(2)),
                                                ElementsAre(Int64(4)))));
}

TEST_P(QueryEngineTest, ExecuteSqlSelectsFromNamedSchemaTableWithSynonym) {
  std::unique_ptr<const Schema> schema;
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        schema,
        test::CreateSchemaFromDDL(
            {R"(CREATE SCHEMA test_schema)",
             R"(CREATE TABLE test_schema.test_table (int64_col bigint primary key,
             string_col varchar))",
             R"(ALTER TABLE test_schema.test_table ADD SYNONYM syn)"},
            type_factory(),
            /*proto_descriptor_bytes=*/"",
            /*dialect=*/POSTGRESQL));
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        schema,
        test::CreateSchemaFromDDL(
            {R"(CREATE SCHEMA test_schema)",
             R"(CREATE TABLE test_schema.test_table (int64_col INT64, string_col
             STRING(MAX)) PRIMARY KEY (int64_col))",
             R"(ALTER TABLE test_schema.test_table ADD SYNONYM syn)"},
            type_factory(),
            /*proto_descriptor_bytes=*/""));
  }
  test::TestRowReader reader{
      {{"syn",
        {{"int64_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType()},
         {{Int64(1), String("one")},
          {Int64(2), String("two")},
          {Int64(4), String("four")}}}}}};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"SELECT int64_col FROM syn"},
                                QueryContext{schema.get(), &reader}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("int64_col"));
  EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(Int64Type()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(1)),
                                                ElementsAre(Int64(2)),
                                                ElementsAre(Int64(4)))));
}

TEST_P(QueryEngineTest, PlanSqlSelectsFromNamedSchemaTable) {
  std::unique_ptr<const Schema> schema;
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        schema,
        test::CreateSchemaFromDDL(
            {R"(CREATE SCHEMA test_schema)",
             R"(CREATE TABLE test_schema.test_table (int64_col bigint primary key,
             string_col varchar))"},
            type_factory(),
            /*proto_descriptor_bytes=*/"",
            /*dialect=*/POSTGRESQL));
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        schema, test::CreateSchemaFromDDL(
                    {R"(CREATE SCHEMA test_schema)",
                     R"(CREATE TABLE test_schema.test_table (int64_col INT64,
             string_col STRING(MAX)) PRIMARY KEY (int64_col))"},
                    type_factory(),
                    /*proto_descriptor_bytes=*/""));
  }
  test::TestRowReader reader{
      {{"test_schema.test_table",
        {{"int64_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType()},
         {{Int64(1), String("one")},
          {Int64(2), String("two")},
          {Int64(4), String("four")}}}}}};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{"SELECT int64_col FROM test_schema.test_table"},
          QueryContext{schema.get(), &reader}, v1::ExecuteSqlRequest::PLAN));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("int64_col"));
  EXPECT_THAT(GetColumnTypes(*result.rows), ElementsAre(Int64Type()));
}

TEST_P(QueryEngineTest, ExecuteSqlInsertsToNamedSchemaTable) {
  std::unique_ptr<const Schema> schema;
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        schema,
        test::CreateSchemaFromDDL(
            {R"(CREATE SCHEMA test_schema)",
             R"(CREATE TABLE test_schema.test_table (int64_col bigint primary key,
              string_col varchar))"},
            type_factory(),
            /*proto_descriptor_bytes=*/"",
            /*dialect=*/POSTGRESQL));
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        schema, test::CreateSchemaFromDDL(
                    {R"(CREATE SCHEMA test_schema)",
                     R"(CREATE TABLE test_schema.test_table (int64_col INT64,
              string_col STRING(MAX)) PRIMARY KEY (int64_col))"},
                    type_factory(),
                    /*proto_descriptor_bytes=*/""));
  }
  test::TestRowReader reader{
      {{"test_schema.test_table",
        {{"int64_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType()},
         {}}}}};

  MockRowWriter writer;
  QueryResult result;
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        result,
        query_engine().ExecuteSql(
            Query{"INSERT INTO test_schema.test_table (int64_col, string_col) "
                  "VALUES (1, 'one'), (2, 'two'), (4, 'four')"},
            QueryContext{schema.get(), &reader, &writer}));
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        result,
        query_engine().ExecuteSql(
            Query{"INSERT INTO test_schema.test_table (int64_col, string_col) "
                  "VALUES (1, 'one'), (2, 'two'), (4, 'four')"},
            QueryContext{schema.get(), &reader, &writer}));
  }

  ASSERT_EQ(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 3);
}

TEST_P(QueryEngineTest, ExecuteSqlInsertsToNamedSchemaTableWithReturns) {
  std::unique_ptr<const Schema> schema;
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, test::CreateSchemaFromDDL(
                                     {R"(CREATE SCHEMA test_schema)",
                                      R"(CREATE TABLE test_schema.test_table (
              int64_col bigint primary key, string_col varchar))"},
                                     type_factory(),
                                     /*proto_descriptor_bytes=*/"",
                                     /*dialect=*/POSTGRESQL));
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema, test::CreateSchemaFromDDL(
                                     {R"(CREATE SCHEMA test_schema)",
                                      R"(CREATE TABLE test_schema.test_table (
             int64_col INT64, string_col STRING(MAX)) PRIMARY KEY (int64_col))"},
                                     type_factory(),
                                     /*proto_descriptor_bytes=*/""));
  }
  test::TestRowReader reader{
      {{"test_schema.test_table",
        {{"int64_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType()},
         {}}}}};

  MockRowWriter writer;
  QueryResult result;

  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        result,
        query_engine().ExecuteSql(
            Query{"INSERT INTO test_schema.test_table (int64_col, string_col) "
                  "VALUES (5, 'five') RETURNING *"},
            QueryContext{schema.get(), &reader, &writer}));
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        result,
        query_engine().ExecuteSql(
            Query{"INSERT INTO test_schema.test_table (int64_col, string_col) "
                  "VALUES (5, 'five') THEN RETURN *"},
            QueryContext{schema.get(), &reader, &writer}));
  }
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows),
              ElementsAre("int64_col", "string_col"));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(
                  UnorderedElementsAre(ElementsAre(Int64(5), String("five")))));
}

TEST_P(QueryEngineTest, ExecuteSqlSelectsFromNamedSchemaView) {
  std::unique_ptr<const Schema> schema;
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        schema,
        test::CreateSchemaFromDDL(
            {R"(CREATE SCHEMA test_schema)",
             R"(CREATE TABLE test_schema.test_table (int64_col bigint primary key,
              string_col varchar))",
             R"(CREATE VIEW test_schema.test_view SQL SECURITY INVOKER AS SELECT
              test_table.int64_col FROM test_schema.test_table)"},
            type_factory(),
            /*proto_descriptor_bytes=*/"",
            /*dialect=*/POSTGRESQL));
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        schema,
        test::CreateSchemaFromDDL(
            {R"(CREATE SCHEMA test_schema)",
             R"(CREATE TABLE test_schema.test_table (int64_col INT64, string_col
              STRING(MAX)) PRIMARY KEY (int64_col))",
             R"(CREATE VIEW test_schema.test_view SQL SECURITY INVOKER AS SELECT
              test_table.int64_col FROM test_schema.test_table)"},
            type_factory(),
            /*proto_descriptor_bytes=*/""));
  }
  test::TestRowReader reader{
      {{"test_schema.test_table",
        {{"int64_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType()},
         {{Int64(1), String("one")},
          {Int64(2), String("two")},
          {Int64(4), String("four")}}}}}};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"SELECT * FROM test_schema.test_view"},
                                QueryContext{schema.get(), &reader}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(1)),
                                                ElementsAre(Int64(2)),
                                                ElementsAre(Int64(4)))));
}

TEST_P(QueryEngineTest, ExecuteSqlInsertWithNamedSchemaSequence) {
  test::ScopedEmulatorFeatureFlagsSetter setter({
      .enable_bit_reversed_positive_sequences = true,
      .enable_bit_reversed_positive_sequences_postgresql = true,
  });
  std::unique_ptr<const Schema> schema;
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        schema,
        test::CreateSchemaFromDDL(
            {R"(CREATE SCHEMA test_schema)",
             R"(CREATE SEQUENCE test_schema.test_sequence BIT_REVERSED_POSITIVE)",
             R"(CREATE TABLE test_schema.test_table (int64_col bigint DEFAULT
                nextval('test_schema.test_sequence'), string_col varchar,
                PRIMARY KEY (int64_col)))"},
            type_factory(),
            /*proto_descriptor_bytes=*/"",
            /*dialect=*/POSTGRESQL));
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        schema, test::CreateSchemaFromDDL(
                    {R"(CREATE SCHEMA test_schema)",
                     R"(CREATE SEQUENCE test_schema.test_sequence OPTIONS
              (sequence_kind = "bit_reversed_positive"))",
                     R"(CREATE TABLE test_schema.test_table (
                int64_col INT64 NOT NULL DEFAULT
                (GET_NEXT_SEQUENCE_VALUE (SEQUENCE test_schema.test_sequence)),
                string_col STRING(MAX),
             ) PRIMARY KEY (int64_col))"},
                    type_factory(),
                    /*proto_descriptor_bytes=*/""));
  }
  query_engine().SetLatestSchemaForFunctionCatalog(schema.get());
  test::TestRowReader reader{
      {{"test_schema.test_table",
        {{"int64_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType()},
         {}}}}};

  MockRowWriter writer;
  QueryResult result;
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      result, query_engine().ExecuteSql(
                  Query{"INSERT INTO test_schema.test_table (string_col) "
                        "VALUES ('one'), ('two'), ('four')"},
                  QueryContext{schema.get(), &reader, &writer}));

  EXPECT_EQ(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 3);
}

TEST_P(QueryEngineTest,
       ExecuteSqlSelectsFromNamedSchemaTableWithForceIndexHint) {
  std::unique_ptr<const Schema> schema;
  std::string hint;
  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        schema, test::CreateSchemaFromDDL(
                    {R"(CREATE SCHEMA test_schema)",
                     R"(CREATE TABLE test_schema.test_table (
               int64_col bigint primary key, string_col varchar
              ))",
                     R"(CREATE UNIQUE INDEX test_index ON test_schema.test_table
             (string_col DESC))"},
                    type_factory(),
                    /*proto_descriptor_bytes=*/"",
                    /*dialect=*/POSTGRESQL));
    hint = "/*@ force_index=\"test_index\" */";
  } else {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema,
                         test::CreateSchemaFromDDL(
                             {R"(CREATE SCHEMA test_schema)",
                              R"(CREATE TABLE test_schema.test_table (
                int64_col INT64,
                string_col STRING(MAX),
             ) PRIMARY KEY (int64_col))",
                              R"(CREATE UNIQUE INDEX test_schema.test_index ON
             test_schema.test_table (string_col DESC))"},
                             type_factory(),
                             /*proto_descriptor_bytes=*/""));
    hint = "@{force_index=\"test_schema.test_index\"}";
  }
  test::TestRowReader reader{
      {{"test_schema.test_table",
        {{"int64_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType()},
         {{Int64(1), String("one")},
          {Int64(2), String("two")},
          {Int64(4), String("four")}}}}}};

  QueryResult result;
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(result,
                       query_engine().ExecuteSql(
                           Query{absl::Substitute(
                               "SELECT * FROM test_schema.test_table$0", hint)},
                           QueryContext{schema.get(), &reader}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows),
              ElementsAre("int64_col", "string_col"));
  EXPECT_THAT(GetColumnTypes(*result.rows),
              ElementsAre(googlesql::types::Int64Type(),
                          googlesql::types::StringType()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre(ElementsAre(Int64(2), String("two")),
                                       ElementsAre(Int64(1), String("one")),
                                       ElementsAre(Int64(4), String("four")))));
}

TEST_P(QueryEngineTest, ExecuteColumnExpressionUDF) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<const Schema> schema,
      test::CreateSchemaFromDDL(
          {R"(CREATE TABLE test_table (int64_col INT64, string_col STRING(MAX))
            PRIMARY KEY (int64_col))",
           R"(CREATE FUNCTION test_udf(x INT64) RETURNS INT64 SQL SECURITY
            INVOKER AS (x+1))",
           R"(CREATE VIEW test_view SQL SECURITY INVOKER AS SELECT
            test_udf(test_table.int64_col) AS int64_col FROM test_table)"},
          type_factory(),
          /*proto_descriptor_bytes=*/""));

  test::TestRowReader reader{
      {{"test_table",
        {{"int64_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType()},
         {{Int64(1), String("one")},
          {Int64(2), String("two")},
          {Int64(4), String("four")}}}}}};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"SELECT * FROM test_view"},
                                QueryContext{schema.get(), &reader}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(2)),
                                                ElementsAre(Int64(3)),
                                                ElementsAre(Int64(5)))));
}

TEST_P(QueryEngineTest, ExecuteUDFWithDefault) {
  std::string ddl;
  if (GetParam() == POSTGRESQL) {
    ddl =
        R"(CREATE FUNCTION test_udf(x bigint DEFAULT 1) RETURNS bigint IMMUTABLE
          RETURN (x+1))";
  } else {
    ddl =
        R"(CREATE FUNCTION test_udf(x INT64 DEFAULT 1) RETURNS INT64 SQL SECURITY
          INVOKER AS (x+1))";
  }

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::unique_ptr<const Schema> schema,
                       test::CreateSchemaFromDDL({ddl}, type_factory(),
                                                 /*proto_descriptor_bytes=*/"",
                                                 /*dialect=*/GetParam()));

  test::TestRowReader reader{
      {{"test_table",
        {{"int64_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType()},
         {{Int64(1), String("one")},
          {Int64(2), String("two")},
          {Int64(4), String("four")}}}}}};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"SELECT test_udf()"},
                                QueryContext{schema.get(), &reader}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(2)))));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      result, query_engine().ExecuteSql(Query{"SELECT test_udf(3)"},
                                        QueryContext{schema.get(), &reader}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(4)))));

  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        result, query_engine().ExecuteSql(Query{"SELECT test_udf(x => 5)"},
                                          QueryContext{schema.get(), &reader}));
    ASSERT_NE(result.rows, nullptr);
    EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
                IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(6)))));
  }
}

TEST_P(QueryEngineTest, ExecuteUDFWithMultipleArgumentsAndDefaults) {
  std::string ddl;
  if (GetParam() == POSTGRESQL) {
    ddl =
        R"(CREATE FUNCTION pg_add_values(x bigint, y bigint DEFAULT 10) RETURNS bigint IMMUTABLE
          RETURN (x+y))";
  } else {
    ddl =
        R"(CREATE FUNCTION pg_add_values(x INT64, y INT64 DEFAULT 10) RETURNS INT64 SQL SECURITY
          INVOKER AS (x+y))";
  }

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::unique_ptr<const Schema> schema,
                       test::CreateSchemaFromDDL({ddl}, type_factory(),
                                                 /*proto_descriptor_bytes=*/"",
                                                 /*dialect=*/GetParam()));

  test::TestRowReader reader{{}};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"SELECT pg_add_values(5)"},
                                QueryContext{schema.get(), &reader}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(15)))));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      result, query_engine().ExecuteSql(Query{"SELECT pg_add_values(5, 20)"},
                                        QueryContext{schema.get(), &reader}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(25)))));

  if (GetParam() == POSTGRESQL) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        result, query_engine().ExecuteSql(Query{"SELECT pg_add_values(x => 5)"},
                                          QueryContext{schema.get(), &reader}));
    ASSERT_NE(result.rows, nullptr);
    EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
                IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(15)))));

    GOOGLESQL_ASSERT_OK_AND_ASSIGN(result,
                         query_engine().ExecuteSql(
                             Query{"SELECT pg_add_values(x => 5, y => 20)"},
                             QueryContext{schema.get(), &reader}));
    ASSERT_NE(result.rows, nullptr);
    EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
                IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(25)))));

    GOOGLESQL_ASSERT_OK_AND_ASSIGN(result,
                         query_engine().ExecuteSql(
                             Query{"SELECT pg_add_values(y => 20, x => 5)"},
                             QueryContext{schema.get(), &reader}));
    ASSERT_NE(result.rows, nullptr);
    EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
                IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(25)))));
  }
}

TEST_P(QueryEngineTest, ExecuteScalarSubqueryUDF) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<const Schema> schema,
      test::CreateSchemaFromDDL(
          {R"(CREATE TABLE test_table (int64_col INT64, string_col STRING(MAX))
            PRIMARY KEY (int64_col))",
           R"(CREATE FUNCTION test_udf(x INT64) RETURNS INT64 SQL SECURITY
            INVOKER AS (x + (SELECT MAX(test_table.int64_col) FROM test_table)))",
           R"(CREATE VIEW test_view SQL SECURITY INVOKER AS SELECT
              test_udf(test_table.int64_col) AS int64_col FROM test_table)"},
          type_factory(),
          /*proto_descriptor_bytes=*/""));

  test::TestRowReader reader{
      {{"test_table",
        {{"int64_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType()},
         {{Int64(1), String("one")},
          {Int64(2), String("two")},
          {Int64(4), String("four")}}}}}};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"SELECT * FROM test_view"},
                                QueryContext{schema.get(), &reader}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(5)),
                                                ElementsAre(Int64(6)),
                                                ElementsAre(Int64(8)))));
}

TEST_P(QueryEngineTest, UsingArrayUnnestingWithUDF) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<const Schema> schema,
      test::CreateSchemaFromDDL(
          {R"(CREATE FUNCTION udf_1(x INT64) RETURNS INT64 SQL SECURITY
              INVOKER AS (x+1))",
           R"(CREATE TABLE T (
                K INT64,
                V ARRAY<INT64>,
              ) PRIMARY KEY (K))"},
          type_factory(),
          /*proto_descriptor_bytes=*/""));

  test::TestRowReader reader{
      {{"T",
        {{"K", "V"},
         {googlesql::types::Int64Type(), googlesql::types::Int64ArrayType()},
         {{Int64(1), Array(googlesql::types::Int64ArrayType(),
                           {Int64(1), Int64(2), Int64(3)})}}}}}};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{
              R"(SELECT T.K, element, udf_1(element) AS element_plus_1
             FROM T, UNNEST(V) AS element
             ORDER BY T.K, element)"},
          QueryContext{schema.get(), &reader}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(
                  ElementsAre(Int64(1), Int64(1), Int64(2)),
                  ElementsAre(Int64(1), Int64(2), Int64(3)),
                  ElementsAre(Int64(1), Int64(3), Int64(4)))));
}

TEST_P(QueryEngineTest, ExecuteChainedUDFs) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<const Schema> schema,
      test::CreateSchemaFromDDL(
          {R"(CREATE FUNCTION udf_1(x INT64) RETURNS INT64 SQL SECURITY
              INVOKER AS (x + 1))",
           R"(CREATE FUNCTION udf_2(x INT64) RETURNS INT64 SQL SECURITY
              INVOKER AS (udf_1(x) * 2))",
           R"(CREATE TABLE test_table (
                int64_col INT64,
                string_col STRING(MAX),
              ) PRIMARY KEY (int64_col))"},
          type_factory(),
          /*proto_descriptor_bytes=*/""));

  test::TestRowReader reader{
      {{"test_table",
        {{"int64_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType()},
         {{Int64(1), String("one")},
          {Int64(2), String("two")},
          {Int64(3), String("three")}}}}}};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(
          Query{
              R"(SELECT int64_col, udf_2(int64_col) AS calculated_value
             FROM test_table
             ORDER BY int64_col)"},
          QueryContext{schema.get(), &reader}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(
      GetAllColumnValues(std::move(result.rows)),
      IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(1), Int64(4)),
                                        ElementsAre(Int64(2), Int64(6)),
                                        ElementsAre(Int64(3), Int64(8)))));
}

TEST_P(QueryEngineTest, UDFOnViewCallingAnotherUDF) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<const Schema> schema,
      test::CreateSchemaFromDDL(
          {R"(CREATE TABLE test_table (int64_col INT64, string_col STRING(MAX))
            PRIMARY KEY (int64_col))",
           R"(CREATE FUNCTION udf_1(x INT64) RETURNS INT64 SQL SECURITY
            INVOKER AS (x + 1))",
           R"(CREATE FUNCTION udf_2(x INT64) RETURNS INT64 SQL SECURITY
            INVOKER AS (udf_1(x) * 2))",
           R"(CREATE VIEW test_view SQL SECURITY INVOKER AS SELECT
            udf_2(test_table.int64_col) AS int64_col FROM test_table)"},
          type_factory(),
          /*proto_descriptor_bytes=*/""));

  test::TestRowReader reader{
      {{"test_table",
        {{"int64_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType()},
         {{Int64(1), String("one")},
          {Int64(2), String("two")},
          {Int64(3), String("three")}}}}}};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"SELECT * FROM test_view"},
                                QueryContext{schema.get(), &reader}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(ElementsAre(Int64(4)),
                                                ElementsAre(Int64(6)),
                                                ElementsAre(Int64(8)))));
}

TEST_P(QueryEngineTest, UDFCallingSequenceInsert) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }
  test::ScopedEmulatorFeatureFlagsSetter setter({
      .enable_bit_reversed_positive_sequences = true,
      .enable_user_defined_functions = true,
  });

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<const Schema> schema,
      test::CreateSchemaFromDDL(
          {R"(CREATE SEQUENCE seq OPTIONS(sequence_kind="bit_reversed_positive"))",
           R"(CREATE FUNCTION udf_1() RETURNS INT64 SQL SECURITY
              INVOKER AS (CAST(get_internal_sequence_state(SEQUENCE seq) AS INT64)))",
           R"(CREATE TABLE test_table (int64_col INT64 NOT NULL DEFAULT
              (GET_NEXT_SEQUENCE_VALUE (SEQUENCE seq)), string_col STRING(MAX))
              PRIMARY KEY (int64_col))"},
          type_factory(),
          /*proto_descriptor_bytes=*/""));
  query_engine().SetLatestSchemaForFunctionCatalog(schema.get());

  test::TestRowReader reader{
      {{"test_table",
        {{"int64_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType()},
         {}}}}};

  MockRowWriter writer;
  QueryResult result;
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      result,
      query_engine().ExecuteSql(Query{"INSERT INTO test_table (string_col) "
                                      "VALUES ('one'), ('two'), ('three')"},
                                QueryContext{schema.get(), &reader, &writer}));

  EXPECT_EQ(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 3);
}

TEST_P(QueryEngineTest, UDFUsingIndexInScalarSubquery) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<const Schema> schema,
      test::CreateSchemaFromDDL(
          {
              R"(CREATE TABLE test_table (int64_col INT64, string_col STRING(MAX))
                PRIMARY KEY (string_col))",
              R"(CREATE UNIQUE INDEX test_index ON test_table (int64_col DESC))",
              R"(CREATE FUNCTION udf_with_index() RETURNS INT64 SQL SECURITY INVOKER
                AS ((SELECT MAX(test_table.int64_col) FROM
                test_table@{FORCE_INDEX=test_index})))"},
          type_factory(),
          /*proto_descriptor_bytes=*/""));

  test::TestRowReader reader{
      {{"test_table",
        {{"int64_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::StringType()},
         {{Int64(1), String("one")},
          {Int64(2), String("two")},
          {Int64(3), String("three")}}}}}};
  QueryResult result;

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(result,
                       query_engine().ExecuteSql(
                           Query{R"(SELECT udf_with_index() AS result_value)"},
                           QueryContext{schema.get(), &reader}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows), ElementsAre("result_value"));
  EXPECT_THAT(GetColumnTypes(*result.rows),
              ElementsAre(googlesql::types::Int64Type()));

  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre(ElementsAre(Int64(3)))));
}

TEST_P(QueryEngineTest, IndexUsingUDF) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<const Schema> schema,
      test::CreateSchemaFromDDL(
          {R"(CREATE FUNCTION udf_1(x INT64) RETURNS INT64 SQL SECURITY INVOKER
              AS (CASE WHEN x > 10 THEN NULL ELSE x + 1 END))",
           R"(CREATE TABLE test_table (int64_col INT64 NOT NULL, udf_col INT64
              AS (udf_1(int64_col)), string_col STRING(MAX)) PRIMARY KEY (int64_col))",
           R"(CREATE INDEX test_index ON test_table(udf_col) WHERE int64_col
              IS NOT NULL)"},
          type_factory(),
          /*proto_descriptor_bytes=*/""));

  test::TestRowReader reader{
      {{"test_table",
        {{"int64_col", "udf_col", "string_col"},
         {googlesql::types::Int64Type(), googlesql::types::Int64Type(),
          googlesql::types::StringType()},
         {{Int64(1), Int64(2), String("one")},
          {Int64(5), Int64(6), String("five")},
          {Int64(11), NullInt64(), String("eleven")}}}}}};

  QueryResult result;
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(result,
                       query_engine().ExecuteSql(
                           Query{R"(SELECT int64_col, udf_col FROM test_table
                                    WHERE udf_col IS NOT NULL ORDER BY udf_col ASC)"},
                           QueryContext{schema.get(), &reader}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_THAT(GetColumnNames(*result.rows),
              ElementsAre("int64_col", "udf_col"));
  EXPECT_THAT(GetColumnTypes(*result.rows),
              ElementsAre(googlesql::types::Int64Type(),
                          googlesql::types::Int64Type()));

  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre(ElementsAre(Int64(1), Int64(2)),
                                       ElementsAre(Int64(5), Int64(6)))));
}

TEST_P(QueryEngineTest, ForUpdateQueriesValid) {
  GOOGLESQL_EXPECT_OK(query_engine().ExecuteSql(
      Query{"SELECT string_col FROM test_table FOR UPDATE"},
      QueryContext{
          .schema = schema(), .reader = reader(), .is_read_only_txn = false}));
  GOOGLESQL_EXPECT_OK(query_engine().ExecuteSql(
      Query{"SELECT string_col FROM test_table WHERE int64_col = 1 FOR UPDATE"},
      QueryContext{
          .schema = schema(), .reader = reader(), .is_read_only_txn = false}));
}

TEST_P(QueryEngineTest, ForUpdateQueriesInvalid) {
  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{"SELECT string_col FROM test_table FOR UPDATE"},
          QueryContext{.schema = schema(),
                       .reader = reader(),
                       .is_read_only_txn = true}),
      StatusIs(
          StatusCode::kInvalidArgument,
          HasSubstr("FOR UPDATE is not supported in this transaction type")));

  std::string lock_hint =
      GetParam() == database_api::DatabaseDialect::POSTGRESQL
          ? "/*@lock_scanned_ranges=exclusive*/"
          : "@{lock_scanned_ranges=EXCLUSIVE}";
  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{absl::Substitute(
              "$0SELECT string_col FROM test_table FOR UPDATE", lock_hint)},
          QueryContext{.schema = schema(),
                       .reader = reader(),
                       .is_read_only_txn = false}),
      StatusIs(StatusCode::kInvalidArgument,
               HasSubstr("FOR UPDATE cannot be combined with statement-level "
                         "lock hints")));
}

TEST_P(QueryEngineTest, QueriesWithLockScannedRanges) {
  std::string lock_hint =
      GetParam() == database_api::DatabaseDialect::POSTGRESQL
          ? "/*@lock_scanned_ranges=exclusive*/"
          : "@{lock_scanned_ranges=EXCLUSIVE}";
  GOOGLESQL_EXPECT_OK(query_engine().ExecuteSql(
      Query{absl::Substitute("$0SELECT string_col FROM test_table", lock_hint)},
      QueryContext{
          .schema = schema(), .reader = reader(), .is_read_only_txn = false}));
}

TEST_P(QueryEngineTest, DMLWithLockScannedRanges) {
  MockRowWriter writer;
  std::string lock_hint =
      GetParam() == database_api::DatabaseDialect::POSTGRESQL
          ? "/*@lock_scanned_ranges=exclusive*/"
          : "@{lock_scanned_ranges=EXCLUSIVE}";
  GOOGLESQL_EXPECT_OK(query_engine().ExecuteSql(
      Query{absl::Substitute(
          R"($0INSERT INTO test_table (int64_col, string_col)
                 VALUES (1991, 'year'))",
          lock_hint)},
      QueryContext{.schema = schema(),
                   .reader = reader(),
                   .writer = &writer,
                   .is_read_only_txn = false}));
  GOOGLESQL_EXPECT_OK(query_engine().ExecuteSql(Query{absl::Substitute(
                                          R"($0UPDATE test_table
                 SET string_col = 'new year'
                 WHERE int64_col = 1991)",
                                          lock_hint)},
                                      QueryContext{.schema = schema(),
                                                   .reader = reader(),
                                                   .writer = &writer,
                                                   .is_read_only_txn = false}));
  GOOGLESQL_EXPECT_OK(query_engine().ExecuteSql(Query{absl::Substitute(
                                          R"($0DELETE FROM test_table
                 WHERE int64_col = 1991)",
                                          lock_hint)},
                                      QueryContext{.schema = schema(),
                                                   .reader = reader(),
                                                   .writer = &writer,
                                                   .is_read_only_txn = false}));
}

class DefaultValuesTest : public QueryEngineTest {
 public:
  const Schema* schema() { return dvschema_.get(); }
  RowReader* reader() { return &reader_; }
  void SetUp() override {
    action_manager_ = std::make_unique<ActionManager>();
    action_manager_->AddActionsForSchema(schema(),
                                         /*function_catalog=*/nullptr,
                                         type_factory());
    query_engine_ = std::make_unique<QueryEngine>(type_factory(), schema());
  }

 private:
  std::unique_ptr<const Schema> dvschema_ =
      test::CreateSimpleDefaultValuesSchema(type_factory());
  test::TestRowReader reader_{
      {{"players",
        {{"player_id", "account_balance"},
         {googlesql::types::Int64Type(), googlesql::types::NumericType()},
         {{Int64(1), Numeric(1.0)}}}}}};
  std::unique_ptr<ActionManager> action_manager_;
};

TEST_F(DefaultValuesTest, ExecuteInsertsNonKeyDefaultValuesIfNotProvided) {
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "players"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"player_id", "account_balance"}),
              Field(&MutationOp::rows,
                    UnorderedElementsAre(ValueList{Int64(2), Numeric(0)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(
      query_engine().ExecuteSql(Query{"INSERT INTO players (player_id) "
                                      "VALUES (2)"},
                                QueryContext{schema(), reader(), &writer}),
      IsOkAndHolds(Field(&QueryResult::modified_row_count, 1)));
}

TEST_F(DefaultValuesTest, InsertOrUpdateDefaultValues) {
  // The insert statement inserts 2 new rows. The existing row with primary
  // key (player_id:1) is updated from the previously inserted value of 1.0 to
  // the new value of `account_balance`.
  std::string sql =
      "INSERT OR UPDATE INTO players (player_id, account_balance) "
      "VALUES(10, 10.0), (1, 100.0), (3, 3.0)";
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsertOrUpdate),
              Field(&MutationOp::table, "players"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"player_id", "account_balance"}),
              Field(
                  &MutationOp::rows,
                  UnorderedElementsAre(ValueList{Int64(10), Numeric(10.0)},
                                       ValueList{Int64(1), Numeric(100.0)},
                                       ValueList{Int64(3), Numeric(3.0)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 3)));
}

TEST_F(DefaultValuesTest, InsertOrIgnoreDefaultValues) {
  // The insert statement inserts 2 new rows and the existing row with primary
  // key (player_id:1) is ignored. The default column is excluded.
  std::string sql =
      "INSERT OR IGNORE INTO players (player_id) "
      "VALUES(10), (1), (3)";
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "players"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"player_id", "account_balance"}),
              Field(&MutationOp::rows,
                    UnorderedElementsAre(ValueList{Int64(10), Numeric(0)},
                                         ValueList{Int64(3), Numeric(0)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 2)));
}

class DefaultKeyTest
    : public QueryEngineTestBase,
      public testing::WithParamInterface<database_api::DatabaseDialect> {
 public:
  const Schema* schema() { return dkschema_.get(); }
  RowReader* reader() { return &reader_; }
  void SetUp() override {
    if (GetParam() == POSTGRESQL) {
      dkschema_ =
          test::CreateSimpleDefaultKeySchema(type_factory(), POSTGRESQL);
    } else {
      dkschema_ = test::CreateSimpleDefaultKeySchema(type_factory(),
                                                     GOOGLE_STANDARD_SQL);
    }
    query_engine_ =
        std::make_unique<QueryEngine>(type_factory(), dkschema_.get());
    action_manager_ = std::make_unique<ActionManager>();
    action_manager_->AddActionsForSchema(schema(),
                                         /*function_catalog=*/nullptr,
                                         type_factory());
  }

 private:
  std::unique_ptr<const Schema> dkschema_;
  test::TestRowReader reader_{
      {{"players_default_key",
        {{"prefix", "player_id", "balance", "account_id"},
         {googlesql::types::Int64Type(), googlesql::types::Int64Type(),
          googlesql::types::Int64Type(), googlesql::types::Int64Type()},
         {{Int64(100), Int64(1), Int64(100), Int64(0)},
          {Int64(1), Int64(1), Int64(1), Int64(1)},
          {Int64(2), Int64(2), Int64(2), NullInt64()}}}}}};
  std::unique_ptr<ActionManager> action_manager_;
};

INSTANTIATE_TEST_SUITE_P(
    DefaultKeyPerDialectTests, DefaultKeyTest,
    testing::Values(GOOGLE_STANDARD_SQL, POSTGRESQL),
    [](const testing::TestParamInfo<DefaultKeyTest::ParamType>& info) {
      return database_api::DatabaseDialect_Name(info.param);
    });

TEST_P(DefaultKeyTest, InsertOrUpdateDefaultKey) {
  // The insert statement inserts 1 new row. The existing row with
  // default primary key (prefix: 100, player_id:1) is updated to from previous
  // value of 1 to the new value of `balance`.
  std::string sql;
  if (GetParam() == GOOGLE_STANDARD_SQL) {
    sql =
        "INSERT OR UPDATE INTO players_default_key (player_id, balance) "
        "VALUES(1, 1000), (2, 2000)";
  } else {
    sql =
        "INSERT INTO players_default_key (player_id, balance) "
        "VALUES(1, 1000), (2, 2000) ON CONFLICT (prefix, player_id) "
        "DO UPDATE SET player_id = excluded.player_id, balance = "
        "excluded.balance";
  }
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsertOrUpdate),
              Field(&MutationOp::table, "players_default_key"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"prefix", "player_id", "balance"}),
              Field(&MutationOp::rows,
                    UnorderedElementsAre(
                        ValueList{Int64(100), Int64(1), Int64(1000)},
                        ValueList{Int64(100), Int64(2), Int64(2000)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 2)));
}

TEST_P(DefaultKeyTest, InsertOrIgnoreDmlDefaultKey) {
  // The insert statement inserts 2 new rows and the existing row with primary
  // key (prefix: 100, player_id:1) is ignored.
  std::string sql;
  if (GetParam() == GOOGLE_STANDARD_SQL) {
    sql =
        "INSERT OR IGNORE INTO players_default_key (player_id, balance) "
        "VALUES (3, 30), (1, 10), (2, 20)";
  } else {
    sql =
        "INSERT INTO players_default_key (player_id, balance) "
        "VALUES (3, 30), (1, 10), (2, 20) "
        "ON CONFLICT (prefix, player_id) DO NOTHING";
  }
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "players_default_key"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"prefix", "player_id", "balance",
                                             "account_id"}),
              Field(&MutationOp::rows,
                    UnorderedElementsAre(
                        ValueList{Int64(100), Int64(3), Int64(30), Int64(0)},
                        ValueList{Int64(100), Int64(2), Int64(20),
                                  Int64(0)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 2)));
}

TEST_P(DefaultKeyTest, InsertOrUpdateDuplicateInputRowsReturnError) {
  // Spanner does not allow duplicate insert rows with same key.
  // The insert statement inserts 2 rows with same key
  // (prefix: 100, player_id:1).
  std::string sql;
  if (GetParam() == GOOGLE_STANDARD_SQL) {
    sql =
        "INSERT OR UPDATE INTO players_default_key (player_id, balance) "
        "VALUES(1, 20), (1, 200)";
  } else {
    sql =
        "INSERT INTO players_default_key (player_id, balance) "
        "VALUES(1, 20), (1, 200) ON CONFLICT (prefix, player_id) "
        "DO UPDATE SET player_id = excluded.player_id, balance = "
        "excluded.balance";
  }
  MockRowWriter writer;

  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              StatusIs(StatusCode::kInvalidArgument,
                       HasSubstr("Cannot affect a row second time for key: "
                                 "{Int64(100), Int64(1)}")));
}

TEST_P(DefaultKeyTest, InsertOnConflictDoNothingDmlDefaultKey) {
  // The insert statement inserts 2 new rows and the existing row with primary
  // key (prefix: 100, player_id:1) is ignored.
  std::string sql =
      "INSERT INTO players_default_key (balance, player_id) "
      "VALUES (30, 3), (10, 1), (20, 2) "
      "ON CONFLICT (prefix, player_id) DO NOTHING";
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "players_default_key"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"prefix", "player_id", "balance",
                                             "account_id"}),
              Field(&MutationOp::rows,
                    UnorderedElementsAre(
                        ValueList{Int64(100), Int64(3), Int64(30), Int64(0)},
                        ValueList{Int64(100), Int64(2), Int64(20),
                                  Int64(0)})))))))
      .Times(2)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 2)));

  // Test same input with INSERT...SELECT
  sql =
      "INSERT INTO players_default_key (balance, player_id) "
      "(SELECT 30, 3 UNION ALL SELECT 10, 1 UNION ALL SELECT 20, 2) "
      "ON CONFLICT (prefix, player_id) DO NOTHING";
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 2)));
}

TEST_P(DefaultKeyTest, InsertOnConflictDoUpdateDmlDefaultKey) {
  // The insert statement inserts 2 new rows and the existing row with primary
  // key (prefix: 100, player_id:1) is updated.
  std::string sql =
      "INSERT INTO players_default_key (player_id, balance) "
      "VALUES (3, 30), (1, 10), (2, 20) "
      "ON CONFLICT (prefix, player_id) "
      "DO UPDATE SET "
      "balance = (excluded.balance + excluded.prefix + "
      "players_default_key.prefix) * 10";
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "players_default_key"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"prefix", "player_id", "balance",
                                             "account_id"}),
              Field(&MutationOp::rows,
                    UnorderedElementsAre(
                        ValueList{Int64(100), Int64(3), Int64(30), Int64(0)},
                        ValueList{Int64(100), Int64(2), Int64(20),
                                  Int64(0)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));

  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kUpdate),
              Field(&MutationOp::table, "players_default_key"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"prefix", "player_id", "balance",
                                             "account_id"}),
              Field(&MutationOp::rows,
                    // (excluded.balance + excluded.prefix + "
                    // "players_default_key.prefix) * 10 =
                    // (10 + 100 + 100) * 10 = 2100
                    UnorderedElementsAre(ValueList{Int64(100), Int64(1),
                                                   Int64(2100), Int64(0)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 3)));
}

TEST_P(DefaultKeyTest, InsertOnConflictDoUpdateDmlWithParams) {
  // This query updates the existing row with primary key (prefix: 1,
  // player_id:1).
  std::string sql;
  if (GetParam() == GOOGLE_STANDARD_SQL) {
    sql =
        "INSERT INTO players_default_key "
        "(prefix, player_id, balance, account_id) "
        "VALUES (@p1, @p2, @p3, @p4) "
        "ON CONFLICT (prefix, player_id) "
        "DO UPDATE SET balance = @p5";
  } else {
    sql =
        "INSERT INTO players_default_key "
        "(prefix, player_id, balance, account_id) "
        "VALUES ($1, $2, $3, $4) "
        "ON CONFLICT (prefix, player_id) "
        "DO UPDATE SET balance = $5";
  }
  MockRowWriter writer;
  EXPECT_CALL(writer,
              Write(Property(
                  &Mutation::ops,
                  UnorderedElementsAre(AllOf(
                      Field(&MutationOp::type, MutationOpType::kUpdate),
                      Field(&MutationOp::table, "players_default_key"),
                      Field(&MutationOp::columns,
                            std::vector<std::string>{"prefix", "player_id",
                                                     "balance", "account_id"}),
                      Field(&MutationOp::rows,
                            UnorderedElementsAre(ValueList{
                                Int64(1), Int64(1), Int64(50), Int64(1)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{sql,
                                      {{"p1", Int64(1)},
                                       {"p2", Int64(1)},
                                       {"p3", Int64(1)},
                                       {"p4", Int64(1)},
                                       {"p5", Int64(50)}}},
                                QueryContext{schema(), reader(), &writer}));
  EXPECT_EQ(result.modified_row_count, 1);
}

TEST_P(DefaultKeyTest, InsertOnConflictDoUpdateDmlDefaultKeyNullKeys) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP() << "Index is null filtered in PostgreSQL by default that is "
                    "not supported in Spanner yet.";
  }
  // Both rows trigger update action as rows with conflict target key
  // `account_id` value `NULL` and `1` already exist.
  // The test confirms that `NULL` key value is handled correctly as the key
  // join predicate. The existing row is found and writes the Update mutation
  // as expected.
  std::string sql =
      "INSERT INTO players_default_key (balance, account_id) "
      "VALUES (3, NULL), (3, 1) "
      "ON CONFLICT (account_id) "
      "DO UPDATE SET "
      "balance = (excluded.balance + excluded.prefix + "
      "players_default_key.prefix) * 10";
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kUpdate),
              Field(&MutationOp::table, "players_default_key"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"prefix", "player_id", "balance",
                                             "account_id"}),
              Field(&MutationOp::rows,
                    UnorderedElementsAre(
                        // SET balance = (excluded.balance + excluded.prefix +
                        //  players_default_key.prefix) * 10 =
                        // (3 + 100 + 2) * 10 = 1050
                        ValueList{Int64(2), Int64(2), Int64(1050), NullInt64()},
                        // SET balance = (excluded.balance + excluded.prefix +
                        //  players_default_key.prefix) * 10 =
                        // (3 + 100 + 1) * 10 = 1040
                        ValueList{Int64(1), Int64(1), Int64(1040),
                                  Int64(1)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{sql},
                                QueryContext{schema(), reader(), &writer}));
  EXPECT_EQ(result.modified_row_count, 2);
}

TEST_P(DefaultKeyTest, InsertOnConflictDoNothingDmlDefaultKeyUniqueIndex) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP() << "Index is null filtered in PostgreSQL by default that is "
                    "not supported in Spanner yet.";
  }
  // The insert statement inserts 2 new rows and the existing row with primary
  // key (prefix: 100, player_id:1) is ignored.
  std::string sql =
      "INSERT INTO players_default_key (player_id, account_id) "
      "VALUES (3, DEFAULT), (1, DEFAULT), (5, 50) "
      "ON CONFLICT (account_id) DO NOTHING";
  MockRowWriter writer;
  EXPECT_CALL(writer,
              Write(Property(
                  &Mutation::ops,
                  UnorderedElementsAre(AllOf(
                      Field(&MutationOp::type, MutationOpType::kInsert),
                      Field(&MutationOp::table, "players_default_key"),
                      Field(&MutationOp::columns,
                            std::vector<std::string>{"prefix", "player_id",
                                                     "balance", "account_id"}),
                      Field(&MutationOp::rows, UnorderedElementsAre(ValueList{
                                                   Int64(100), Int64(5),
                                                   Int64(1), Int64(50)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 1)));
}

TEST_P(DefaultKeyTest, InsertOnConflictDoUpdateDmlDefaultKeyUniqueIndex) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP() << "Index is null filtered in PostgreSQL by default that is "
                    "not supported in Spanner yet.";
  }
  // The insert statement inserts 1 new row and the existing row with unique
  // index key (account_id: 0) is updated.
  std::string sql =
      "INSERT INTO players_default_key (player_id, account_id) "
      "VALUES (3, DEFAULT), (5, 2) "
      "ON CONFLICT (account_id) "
      "DO UPDATE SET "
      "balance = (excluded.balance + excluded.prefix + "
      "players_default_key.prefix) * 10";
  MockRowWriter writer;
  EXPECT_CALL(writer,
              Write(Property(
                  &Mutation::ops,
                  UnorderedElementsAre(AllOf(
                      Field(&MutationOp::type, MutationOpType::kInsert),
                      Field(&MutationOp::table, "players_default_key"),
                      Field(&MutationOp::columns,
                            std::vector<std::string>{"prefix", "player_id",
                                                     "balance", "account_id"}),
                      Field(&MutationOp::rows,
                            UnorderedElementsAre(ValueList{
                                Int64(100), Int64(5), Int64(1), Int64(2)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));

  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kUpdate),
              Field(&MutationOp::table, "players_default_key"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"prefix", "player_id", "balance",
                                             "account_id"}),
              Field(&MutationOp::rows,
                    // balance = (excluded.balance + excluded.prefix + "
                    // "players_default_key.prefix) * 10 =
                    // (1 + 100 + 100) * 10 = 2010
                    UnorderedElementsAre(ValueList{Int64(100), Int64(1),
                                                   Int64(2010), Int64(0)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 2)));
}

TEST_P(DefaultKeyTest, InsertOnConflictDoUpdateDuplicateInputRowsReturnError) {
  // Spanner does not allow duplicate insert rows with same key.
  // The insert statement inserts 2 rows with same key
  // (prefix: 100, player_id:1).
  std::string sql =
      "INSERT INTO players_default_key (player_id, balance) "
      "VALUES(1, 20), (1, 200) ON CONFLICT (prefix, player_id) "
      "DO UPDATE SET balance = excluded.balance*10";
  MockRowWriter writer;

  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              StatusIs(StatusCode::kInvalidArgument,
                       HasSubstr("Cannot affect a row second time for key: "
                                 "{Int64(100), Int64(1)}")));
}

TEST_P(DefaultKeyTest,
       InsertOnConflictDoUpdateUniqueIndexDuplicateInputRowsReturnError) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP() << "Index is null filtered in PostgreSQL by default that is "
                    "not supported in Spanner yet.";
  }
  // Spanner does not allow duplicate insert rows with same key.
  // The insert statement inserts 3 rows with same conflict target key
  // (account_id: 0) i.e. the DEFAULT value for account column.
  std::string sql =
      "INSERT INTO players_default_key (player_id) "
      "VALUES (3), (1), (2) "
      "ON CONFLICT ON UNIQUE CONSTRAINT players_index "
      "DO UPDATE SET "
      "balance = (excluded.balance + excluded.prefix + "
      "players_default_key.prefix) * 10";
  MockRowWriter writer;
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              StatusIs(StatusCode::kInvalidArgument,
                       HasSubstr("Cannot affect a row second time for key: "
                                 "{Int64(0)}")));
}

class GeneratedPrimaryKeyTest : public QueryEngineTest {
 public:
  const Schema* schema() { return gpkschema_.get(); }
  RowReader* reader() { return &reader_; }
  void SetUp() override {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(gpkschema_,
                         test::CreateGpkSchemaWithOneTable(
                             type_factory(), /* dialect */ GetParam()));
    query_engine_ =
        std::make_unique<QueryEngine>(type_factory(), gpkschema_.get());
    action_manager_ = std::make_unique<ActionManager>();
    action_manager_->AddActionsForSchema(
        schema(), query_engine().function_catalog(), type_factory());
  }

 private:
  test::ScopedEmulatorFeatureFlagsSetter feature_flags_setter_ =
      test::ScopedEmulatorFeatureFlagsSetter({.enable_generated_pk = true});
  std::unique_ptr<const Schema> gpkschema_;
  test::TestRowReader reader_{
      {{"test_table",
        {{"k1_pk", "k2", "k3gen_storedpk", "k4", "k5", "k6gen_nonstored"},
         {googlesql::types::Int64Type(), googlesql::types::Int64Type(),
          googlesql::types::Int64Type(), googlesql::types::Int64Type(),
          googlesql::types::Int64Type(), googlesql::types::Int64Type()},
         {{Int64(1), Int64(1), Int64(1), Int64(1), Int64(2), Int64(3)},
          {Int64(2), Int64(2), Int64(2), Int64(2), Int64(3), Int64(4)},
          {Int64(4), Int64(4), Int64(4), Int64(4), Int64(5), Int64(6)}}}}}};
  std::unique_ptr<ActionManager> action_manager_;
};

INSTANTIATE_TEST_SUITE_P(
    GeneratedPrimaryKeyPerDialectTests, GeneratedPrimaryKeyTest,
    testing::Values(GOOGLE_STANDARD_SQL, POSTGRESQL),
    [](const testing::TestParamInfo<QueryEngineTest::ParamType>& info) {
      return database_api::DatabaseDialect_Name(info.param);
    });

TEST_P(GeneratedPrimaryKeyTest, ExecuteInsertsTwoRows) {
  MockRowWriter writer;
  EXPECT_CALL(writer,
              Write(Property(
                  &Mutation::ops,
                  UnorderedElementsAre(AllOf(
                      Field(&MutationOp::type, MutationOpType::kInsert),
                      Field(&MutationOp::table, "test_table"),
                      Field(&MutationOp::columns,
                            std::vector<std::string>{"k1_pk", "k2", "k4"}),
                      Field(&MutationOp::rows,
                            UnorderedElementsAre(
                                ValueList{Int64(3), Int64(3), Int64(5)},
                                ValueList{Int64(3), Int64(4), Int64(5)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{"INSERT INTO test_table (k1_pk,k2,k4) "
                                      "VALUES(3,3,5), (3,4,5)"},
                                QueryContext{schema(), reader(), &writer}));
  EXPECT_EQ(result.modified_row_count, 2);
}

TEST_P(GeneratedPrimaryKeyTest, FailsExecuteInsertsTwoRowsIfGpkDisabled) {
  test::ScopedEmulatorFeatureFlagsSetter setter({.enable_generated_pk = false});
  MockRowWriter writer;
  EXPECT_THAT(
      query_engine().ExecuteSql(Query{"INSERT INTO test_table (k1_pk,k2,k4) "
                                      "VALUES(3,3,5), (3,4,5)"},
                                QueryContext{schema(), reader(), &writer}),
      StatusIs(StatusCode::kAlreadyExists,
               HasSubstr("Failed to insert row with primary key "
                         "({pk#k1_pk:3, pk#k3gen_storedpk:NULL})")));
}

TEST_P(GeneratedPrimaryKeyTest, ExecuteSqlDeleteRows) {
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(&Mutation::ops,
                     UnorderedElementsAre(AllOf(
                         Field(&MutationOp::type, MutationOpType::kDelete),
                         Field(&MutationOp::table, "test_table"),
                         Field(&MutationOp::key_set,
                               Property(&KeySet::keys,
                                        UnorderedElementsAre(
                                            Key{{Int64(2), Int64(2)}},
                                            Key{{Int64(4), Int64(4)}}))))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(
      query_engine().ExecuteSql(Query{"DELETE FROM test_table "
                                      "WHERE k3gen_storedpk > 1"},
                                QueryContext{schema(), reader(), &writer}),
      IsOkAndHolds(Field(&QueryResult::modified_row_count, 2)));
}

TEST_P(GeneratedPrimaryKeyTest, ExecuteSqlUpdatesRows) {
  MockRowWriter writer;
  EXPECT_CALL(writer,
              Write(Property(
                  &Mutation::ops,
                  UnorderedElementsAre(AllOf(
                      Field(&MutationOp::type, MutationOpType::kUpdate),
                      Field(&MutationOp::table, "test_table"),
                      Field(&MutationOp::columns,
                            std::vector<std::string>{"k1_pk", "k2", "k4"}),
                      Field(&MutationOp::rows,
                            UnorderedElementsAre(
                                ValueList{Int64(2), Int64(2), Int64(8)},
                                ValueList{Int64(4), Int64(4), Int64(8)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(
      query_engine().ExecuteSql(Query{"UPDATE test_table "
                                      "SET k4 = 8 WHERE k3gen_storedpk > 1"},
                                QueryContext{schema(), reader(), &writer}),
      IsOkAndHolds(Field(&QueryResult::modified_row_count, 2)));
}

TEST_P(GeneratedPrimaryKeyTest, CannotInsertDuplicateValuesForPrimaryKey) {
  MockRowWriter writer;
  EXPECT_THAT(
      query_engine().ExecuteSql(Query{"INSERT INTO test_table (k1_pk,k2,k4) "
                                      "VALUES(2,2,8)"},
                                QueryContext{schema(), reader(), &writer}),
      StatusIs(StatusCode::kAlreadyExists,
               HasSubstr("Failed to insert row with primary key "
                         "({pk#k1_pk:2, pk#k3gen_storedpk:2})")));
}

TEST_P(GeneratedPrimaryKeyTest, CannotUpdatePrimaryKey) {
  MockRowWriter writer;
  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{
              "UPDATE test_table SET k3gen_storedpk=5 WHERE k3gen_storedpk=2"},
          QueryContext{schema(), reader(), &writer}),
      StatusIs(StatusCode::kInvalidArgument,
               HasSubstr("Cannot UPDATE value on non-writable column")));
}

TEST_P(GeneratedPrimaryKeyTest, ExecuteInsertWithReturning) {
  MockRowWriter writer;
  EXPECT_CALL(writer,
              Write(Property(
                  &Mutation::ops,
                  UnorderedElementsAre(AllOf(
                      Field(&MutationOp::type, MutationOpType::kInsert),
                      Field(&MutationOp::table, "test_table"),
                      Field(&MutationOp::columns,
                            std::vector<std::string>{"k1_pk", "k2", "k4"}),
                      Field(&MutationOp::rows,
                            UnorderedElementsAre(
                                ValueList{Int64(3), Int64(3), Int64(4)},
                                ValueList{Int64(3), Int64(4), Int64(5)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));

  Query query{
      absl::StrCat("INSERT INTO test_table (k1_pk,k2,k4) "
                   "VALUES(3,3,4), (3,4,5) ",
                   GetParam() == POSTGRESQL ? "RETURNING" : "THEN RETURN",
                   " k2, k3gen_storedpk, k5")};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(QueryResult result,
                       query_engine().ExecuteSql(
                           query, QueryContext{schema(), reader(), &writer}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);
  EXPECT_THAT(GetColumnNames(*result.rows),
              ElementsAre("k2", "k3gen_storedpk", "k5"));
  EXPECT_THAT(GetColumnTypes(*result.rows),
              ElementsAre(Int64Type(), Int64Type(), Int64Type()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(
                  ValueList{Int64(3), Int64(3), Int64(5)},
                  ValueList{Int64(4), Int64(4), Int64(6)})));
}

TEST_P(GeneratedPrimaryKeyTest, ExecuteUpdateWithReturning) {
  MockRowWriter writer;
  EXPECT_CALL(writer,
              Write(Property(
                  &Mutation::ops,
                  UnorderedElementsAre(AllOf(
                      Field(&MutationOp::type, MutationOpType::kUpdate),
                      Field(&MutationOp::table, "test_table"),
                      Field(&MutationOp::columns,
                            std::vector<std::string>{"k1_pk", "k2", "k4"}),
                      Field(&MutationOp::rows,
                            UnorderedElementsAre(
                                ValueList{Int64(2), Int64(2), Int64(8)},
                                ValueList{Int64(4), Int64(4), Int64(8)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  Query query{
      absl::StrCat("UPDATE test_table "
                   "SET k4 = 8 WHERE k3gen_storedpk > 1 ",
                   GetParam() == POSTGRESQL ? "RETURNING" : "THEN RETURN",
                   " k2, k3gen_storedpk, k5")};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(QueryResult result,
                       query_engine().ExecuteSql(
                           query, QueryContext{schema(), reader(), &writer}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);
  EXPECT_THAT(GetColumnNames(*result.rows),
              ElementsAre("k2", "k3gen_storedpk", "k5"));
  EXPECT_THAT(GetColumnTypes(*result.rows),
              ElementsAre(Int64Type(), Int64Type(), Int64Type()));

  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(
                  ValueList{Int64(2), Int64(2), Int64(9)},
                  ValueList{Int64(4), Int64(4), Int64(9)})));
}

TEST_P(GeneratedPrimaryKeyTest, ExecuteDeleteWithReturning) {
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(&Mutation::ops,
                     UnorderedElementsAre(AllOf(
                         Field(&MutationOp::type, MutationOpType::kDelete),
                         Field(&MutationOp::table, "test_table"),
                         Field(&MutationOp::key_set,
                               Property(&KeySet::keys,
                                        UnorderedElementsAre(
                                            Key{{Int64(2), Int64(2)}},
                                            Key{{Int64(4), Int64(4)}}))))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));

  Query query{
      absl::StrCat("DELETE FROM test_table "
                   "WHERE k3gen_storedpk > 1 ",
                   GetParam() == POSTGRESQL ? "RETURNING" : "THEN RETURN",
                   " k2, k3gen_storedpk, k5")};

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(QueryResult result,
                       query_engine().ExecuteSql(
                           query, QueryContext{schema(), reader(), &writer}));

  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);
  EXPECT_THAT(GetColumnNames(*result.rows),
              ElementsAre("k2", "k3gen_storedpk", "k5"));
  EXPECT_THAT(GetColumnTypes(*result.rows),
              ElementsAre(Int64Type(), Int64Type(), Int64Type()));

  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(
                  ValueList{Int64(2), Int64(2), Int64(3)},
                  ValueList{Int64(4), Int64(4), Int64(5)})));
}

TEST_P(GeneratedPrimaryKeyTest, InsertOrIgnoreGPK) {
  // The insert statement inserts 1 new row and ignored the existing row with
  // primary key (k1_pk: 2, k3gen_storedpk:2).
  std::string sql = GetParam() == POSTGRESQL
                        ? "INSERT INTO test_table (k1_pk, k2, k4) "
                          "VALUES (2, 2, 8), (3, 3, 12) "
                          "ON CONFLICT (k1_pk, k3gen_storedpk) DO NOTHING"
                        : "INSERT OR IGNORE INTO test_table (k1_pk, k2, k4) "
                          "VALUES (2, 2, 8), (3, 3, 12)";
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"k1_pk", "k2", "k4"}),
              Field(&MutationOp::rows, UnorderedElementsAre(ValueList{
                                           Int64(3), Int64(3), Int64(12)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 1)));
}

TEST_P(GeneratedPrimaryKeyTest, InsertOnConflictDoNothingGPK) {
  // The insert statement inserts 1 new row and ignores the existing row with
  // primary key (k1_pk: 2, k3gen_storedpk:2).
  std::string sql =
      "INSERT INTO test_table (k1_pk, k2, k4) VALUES (2, 2, 8), (3, 3, 12) "
      "ON CONFLICT (k1_pk, k3gen_storedpk) DO NOTHING";
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"k1_pk", "k2", "k4"}),
              Field(&MutationOp::rows, UnorderedElementsAre(ValueList{
                                           Int64(3), Int64(3), Int64(12)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 1)));
}

TEST_P(GeneratedPrimaryKeyTest, InsertOnConflictDoUpdateGPKReadsStoredGPK) {
  // The insert statement inserts 1 new row and updates the existing row with
  // primary key (k1_pk:2, k3gen_storedpk:2).
  int expected_write_count = GetParam() == POSTGRESQL ? 1 : 2;

  std::string sql =
      "INSERT INTO test_table (k1_pk, k2, k4) VALUES (2, 2, 10), (3, 3, 12) "
      "ON CONFLICT(k1_pk, k3gen_storedpk) "
      "DO UPDATE SET k4 = excluded.k3gen_storedpk + 1000";
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"k1_pk", "k2", "k4"}),
              Field(&MutationOp::rows, UnorderedElementsAre(ValueList{
                                           Int64(3), Int64(3), Int64(12)})))))))
      .Times(expected_write_count)
      .WillOnce(Return(absl::OkStatus()));

  EXPECT_CALL(
      writer,
      Write(Property(&Mutation::ops,
                     UnorderedElementsAre(AllOf(
                         Field(&MutationOp::type, MutationOpType::kUpdate),
                         Field(&MutationOp::table, "test_table"),
                         Field(&MutationOp::columns,
                               std::vector<std::string>{"k1_pk", "k2", "k4"}),
                         Field(&MutationOp::rows,
                               UnorderedElementsAre(ValueList{
                                   Int64(2), Int64(2), Int64(1002)})))))))
      .Times(expected_write_count)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 2)));

  if (GetParam() == POSTGRESQL) {
    // PostgreSQL dialect does not support STRUCTs which are used in the
    // INSERT...SELECT statement below.
    return;
  }
  // Test same input with INSERT...SELECT
  sql =
      "INSERT INTO test_table (k1_pk, k2, k4) "
      "(SELECT * from UNNEST([STRUCT(2, 2, 10), STRUCT(3, 3, 12)])) "
      "ON CONFLICT(k1_pk, k3gen_storedpk) "
      "DO UPDATE SET k4 = excluded.k3gen_storedpk + 1000";
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 2)));
}

TEST_P(GeneratedPrimaryKeyTest, InsertOnConflictDoUpdateGPKReadsNonStoredGPK) {
  // The insert statement inserts 1 new row and ignores the existing row with
  // primary key (k1_pk: 2, k3gen_storedpk:2).
  std::string sql =
      "INSERT INTO test_table (k1_pk, k2, k4) VALUES (2, 2, 8), (3, 3, 12) "
      "ON CONFLICT (k1_pk, k3gen_storedpk) "
      "DO UPDATE "
      "SET k4 = excluded.k6gen_nonstored + excluded.k4 + "
      "test_table.k6gen_nonstored";
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"k1_pk", "k2", "k4"}),
              Field(&MutationOp::rows, UnorderedElementsAre(ValueList{
                                           Int64(3), Int64(3), Int64(12)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kUpdate),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"k1_pk", "k2", "k4"}),
              // k4 = (excluded.k6gen_nonstored + excluded.k4 +
              // test_table.k6gen_nonstored) = (10 + 8 + 4) = 22  // NOLINT
              Field(&MutationOp::rows, UnorderedElementsAre(ValueList{
                                           Int64(2), Int64(2), Int64(22)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 2)));
}

TEST_P(GeneratedPrimaryKeyTest,
       InsertOnConflictDoUpdateUniqueIndexAsConflictTarget) {
  // The insert statement inserts 1 new row (3, 3, 12) and updates an existing
  // row since k4:1 already exists in the table.
  std::string sql =
      "INSERT INTO test_table (k1_pk, k2, k4) VALUES (2, 2, 1), (3, 3, 12) "
      "ON CONFLICT (k5) "
      "DO UPDATE SET k2 = excluded.k2 + test_table.k2";

  MockRowWriter writer;
  if (GetParam() == POSTGRESQL) {
    EXPECT_THAT(query_engine().ExecuteSql(
                    Query{sql}, QueryContext{schema(), reader(), &writer}),
                StatusIs(StatusCode::kUnimplemented,
                         HasSubstr("Null filtered index as conflict target is "
                                   "not supported")));
    return;
  }

  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"k1_pk", "k2", "k4"}),
              Field(&MutationOp::rows, UnorderedElementsAre(ValueList{
                                           Int64(3), Int64(3), Int64(12)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kUpdate),
              Field(&MutationOp::table, "test_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"k1_pk", "k2", "k4"}),
              // k2 = (excluded.k2 + test_table.k2) = (2 + 1)
              Field(&MutationOp::rows, UnorderedElementsAre(ValueList{
                                           Int64(1), Int64(3), Int64(1)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 2)));
}

TEST_P(GeneratedPrimaryKeyTest, InsertOrIgnoreGPKWithReturning) {
  // The insert statement inserts 2 new row. Ignores the existing row with
  // primary key (k1_pk: 2, k3gen_storedpk:2) and the 2nd insert row
  // with the duplicate key of (k1_pk:3, kggen_storedpk:3).
  std::string sql =
      GetParam() == POSTGRESQL
          ? "INSERT INTO test_table (k1_pk, k2, k4) "
            "VALUES (2, 2, 8), (3, 3, 12), (5, 5, 20), (3, 3, 12) "
            "ON CONFLICT(k1_pk, k3gen_storedpk) "
            "DO NOTHING "
            "RETURNING k2, k3gen_storedpk, k5"
          : "INSERT OR IGNORE INTO test_table (k1_pk, k2, k4) "
            "VALUES (2, 2, 8), (3, 3, 12), (5, 5, 20), (3, 3, 12) "
            "THEN RETURN k2, k3gen_storedpk, k5";
  MockRowWriter writer;
  EXPECT_CALL(writer,
              Write(Property(
                  &Mutation::ops,
                  UnorderedElementsAre(AllOf(
                      Field(&MutationOp::type, MutationOpType::kInsert),
                      Field(&MutationOp::table, "test_table"),
                      Field(&MutationOp::columns,
                            std::vector<std::string>{"k1_pk", "k2", "k4"}),
                      Field(&MutationOp::rows,
                            UnorderedElementsAre(
                                ValueList{Int64(3), Int64(3), Int64(12)},
                                ValueList{Int64(5), Int64(5), Int64(20)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{sql},
                                QueryContext{schema(), reader(), &writer}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);
  EXPECT_THAT(GetColumnNames(*result.rows),
              ElementsAre("k2", "k3gen_storedpk", "k5"));
  EXPECT_THAT(GetColumnTypes(*result.rows),
              ElementsAre(Int64Type(), Int64Type(), Int64Type()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(
                  ValueList{Int64(3), Int64(3), Int64(13)},
                  ValueList{Int64(5), Int64(5), Int64(21)})));
}

TEST_P(GeneratedPrimaryKeyTest, InsertOrUpdateGPK) {
  // The insert statement inserts 1 new row and updates the existing row with
  // primary key (k1_pk:2, k3gen_storedpk:2).
  std::string sql =
      GetParam() == POSTGRESQL
          ? "INSERT INTO test_table (k1_pk, k2, k4) "
            "VALUES (2, 2, 10), (3, 3, 12) "
            "ON CONFLICT(k1_pk, k3gen_storedpk) "
            "DO UPDATE "
            "SET k1_pk = excluded.k1_pk, k2 = excluded.k2, k4 = excluded.k4"
          : "INSERT OR UPDATE INTO test_table (k1_pk, k2, k4) "
            "VALUES (2, 2, 10), (3, 3, 12)";
  MockRowWriter writer;
  EXPECT_CALL(writer,
              Write(Property(
                  &Mutation::ops,
                  UnorderedElementsAre(AllOf(
                      Field(&MutationOp::type, MutationOpType::kInsertOrUpdate),
                      Field(&MutationOp::table, "test_table"),
                      Field(&MutationOp::columns,
                            std::vector<std::string>{"k1_pk", "k2", "k4"}),
                      Field(&MutationOp::rows,
                            UnorderedElementsAre(
                                ValueList{Int64(2), Int64(2), Int64(10)},
                                ValueList{Int64(3), Int64(3), Int64(12)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 2)));
}

TEST_P(GeneratedPrimaryKeyTest, InsertOrUpdateGPKWithReturning) {
  // The insert statement inserts 2 new row. Updates the existing row with
  // primary key (k1_pk: 2, k3gen_storedpk:2).
  std::string sql =
      GetParam() == POSTGRESQL
          ? "INSERT INTO test_table (k1_pk, k2, k4) "
            "VALUES (2, 2, 8), (3, 3, 12) "
            "ON CONFLICT(k1_pk, k3gen_storedpk) "
            "DO UPDATE "
            "SET k1_pk = excluded.k1_pk, k2 = excluded.k2, k4 = excluded.k4 "
            "RETURNING k2, k3gen_storedpk, k4, k5"
          : "INSERT OR UPDATE INTO test_table (k1_pk, k2, k4) "
            "VALUES (2, 2, 8), (3, 3, 12) "
            "THEN RETURN k2, k3gen_storedpk, k4, k5";
  MockRowWriter writer;
  EXPECT_CALL(writer,
              Write(Property(
                  &Mutation::ops,
                  UnorderedElementsAre(AllOf(
                      Field(&MutationOp::type, MutationOpType::kInsertOrUpdate),
                      Field(&MutationOp::table, "test_table"),
                      Field(&MutationOp::columns,
                            std::vector<std::string>{"k1_pk", "k2", "k4"}),
                      Field(&MutationOp::rows,
                            UnorderedElementsAre(
                                ValueList{Int64(2), Int64(2), Int64(8)},
                                ValueList{Int64(3), Int64(3), Int64(12)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(Query{sql},
                                QueryContext{schema(), reader(), &writer}));
  ASSERT_NE(result.rows, nullptr);
  EXPECT_EQ(result.modified_row_count, 2);
  EXPECT_THAT(GetColumnNames(*result.rows),
              ElementsAre("k2", "k3gen_storedpk", "k4", "k5"));
  EXPECT_THAT(GetColumnTypes(*result.rows),
              ElementsAre(Int64Type(), Int64Type(), Int64Type(), Int64Type()));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(UnorderedElementsAre(
                  ValueList{Int64(2), Int64(2), Int64(8), Int64(9)},
                  ValueList{Int64(3), Int64(3), Int64(12), Int64(13)})));
}

TEST_P(GeneratedPrimaryKeyTest, InsertOrUpdateDuplicateInputRowsReturnError) {
  // Spanner does not allow duplicate insert rows with same key.
  // The insert statement inserts 2 rows with same key
  // (k1_pk:2, k3gen_storedpk:5).
  std::string sql =
      GetParam() == POSTGRESQL
          ? "INSERT INTO test_table (k1_pk, k2, k4) "
            "VALUES (2, 5, 10), (2, 5, 100) "
            "ON CONFLICT(k1_pk, k3gen_storedpk) "
            "DO UPDATE "
            "SET k1_pk = excluded.k1_pk, k2 = excluded.k2, k4 = excluded.k4"
          : "INSERT OR UPDATE INTO test_table (k1_pk, k2, k4) "
            "VALUES (2, 5, 10), (2, 5, 100)";
  MockRowWriter writer;

  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              StatusIs(StatusCode::kInvalidArgument,
                       HasSubstr("Cannot affect a row second time for key: "
                                 "{Int64(2), Int64(5)}")));
}

class TimestampKeyTest
    : public QueryEngineTestBase,
      public testing::WithParamInterface<database_api::DatabaseDialect> {
 public:
  const Schema* schema() { return tsschema_.get(); }
  RowReader* reader() { return &reader_; }
  void SetUp() override {
    if (GetParam() == GOOGLE_STANDARD_SQL) {
      tsschema_ = test::CreateSimpleTimestampKeySchema(type_factory(),
                                                       GOOGLE_STANDARD_SQL);
    } else {
      tsschema_ =
          test::CreateSimpleTimestampKeySchema(type_factory(), POSTGRESQL);
    }
    query_engine_ =
        std::make_unique<QueryEngine>(type_factory(), tsschema_.get());
    action_manager_ = std::make_unique<ActionManager>();
    action_manager_->AddActionsForSchema(schema(),
                                         /*function_catalog=*/nullptr,
                                         type_factory());
  }

 private:
  std::unique_ptr<const Schema> tsschema_;
  test::TestRowReader reader_{
      {{"timestamp_key_table",
        {{"k", "ts", "val", "ts_val"},
         {googlesql::types::Int64Type(), googlesql::types::TimestampType(),
          googlesql::types::Int64Type(), googlesql::types::Int64Type()},
         {{Int64(1), TimestampFromUnixMicros(1), Int64(1),
           TimestampFromUnixMicros(1)},
          {Int64(2), TimestampFromUnixMicros(2), Int64(2),
           TimestampFromUnixMicros(2)},
          {Int64(1), googlesql::Value::NullTimestamp(), Int64(1),
           TimestampFromUnixMicros(1)}}}}}};
  std::unique_ptr<ActionManager> action_manager_;
};

INSTANTIATE_TEST_SUITE_P(
    TimestampKeyPerDialectTests, TimestampKeyTest,
    testing::Values(GOOGLE_STANDARD_SQL, POSTGRESQL),
    [](const testing::TestParamInfo<TimestampKeyTest::ParamType>& info) {
      return database_api::DatabaseDialect_Name(info.param);
    });

TEST_P(TimestampKeyTest, InsertOrIgnoreTimestampKey) {
  EmulatorFeatureFlags::Flags flags;
  flags.enable_insert_on_conflict_dml = false;
  emulator::test::ScopedEmulatorFeatureFlagsSetter setter(flags);
  // The insert statement inserts the 2 new row with one key column k:1 and
  // pending_commit_timestamp in the `ts` in key column.
  std::string sql;
  if (GetParam() == GOOGLE_STANDARD_SQL) {
    sql =
        "INSERT OR IGNORE INTO timestamp_key_table (k, ts, val) "
        "VALUES (1, PENDING_COMMIT_TIMESTAMP(), 1), "
        "(1, PENDING_COMMIT_TIMESTAMP(), 2), (2, PENDING_COMMIT_TIMESTAMP(), "
        "2)";
  } else {
    sql =
        "INSERT INTO timestamp_key_table (k, ts, val) "
        "VALUES (1, SPANNER.PENDING_COMMIT_TIMESTAMP(), 1), "
        "(1, SPANNER.PENDING_COMMIT_TIMESTAMP(), 2), "
        "(2, SPANNER.PENDING_COMMIT_TIMESTAMP(), 2) "
        "ON CONFLICT(k, ts) DO NOTHING";
  }
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "timestamp_key_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"k", "ts", "val"}),
              Field(
                  &MutationOp::rows,
                  UnorderedElementsAre(
                      ValueList{Int64(1), String("spanner.commit_timestamp()"),
                                Int64(1)},
                      ValueList{Int64(2), String("spanner.commit_timestamp()"),
                                Int64(2)})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  EXPECT_THAT(query_engine().ExecuteSql(
                  Query{sql}, QueryContext{schema(), reader(), &writer}),
              IsOkAndHolds(Field(&QueryResult::modified_row_count, 2)));
}

TEST_P(TimestampKeyTest, InsertOrUpdateDuplicateInputRowsReturnError) {
  // Spanner does not allow duplicate insert rows with same key.
  // The insert statement inserts 2 rows with same key
  // (k:1, ts:commit_timestamp).
  std::string sql;
  if (GetParam() == GOOGLE_STANDARD_SQL) {
    sql =
        "INSERT OR UPDATE INTO timestamp_key_table (k, ts, val) "
        "VALUES (1, PENDING_COMMIT_TIMESTAMP(), 1), "
        "(1, PENDING_COMMIT_TIMESTAMP(), 2), (2, PENDING_COMMIT_TIMESTAMP(), "
        "2)";
  } else {
    sql =
        "INSERT INTO timestamp_key_table (k, ts, val) "
        "VALUES (1, SPANNER.PENDING_COMMIT_TIMESTAMP(), 1), "
        "(1, SPANNER.PENDING_COMMIT_TIMESTAMP(), 2), "
        "(2, SPANNER.PENDING_COMMIT_TIMESTAMP(), 2) "
        "ON CONFLICT(k, ts) DO UPDATE SET k = excluded.k, ts = excluded.ts, "
        "val = excluded.val";
  }
  MockRowWriter writer;

  EXPECT_THAT(
      query_engine().ExecuteSql(Query{sql},
                                QueryContext{schema(), reader(), &writer}),
      StatusIs(
          StatusCode::kInvalidArgument,
          HasSubstr("Cannot affect a row second time for key: "
                    "{Int64(1), String(\"spanner.commit_timestamp()\")}")));
}

TEST_P(TimestampKeyTest, OnConflictDoNothingWithPendingCommitTimestampKey) {
  std::string pct_function =
      GetParam() == database_api::DatabaseDialect::POSTGRESQL
          ? "SPANNER.PENDING_COMMIT_TIMESTAMP"
          : "PENDING_COMMIT_TIMESTAMP";
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "timestamp_key_table"),
              Field(&MutationOp::columns, std::vector<std::string>{"k", "ts"}),
              Field(
                  &MutationOp::rows,
                  UnorderedElementsAre(
                      ValueList{Int64(1), String("spanner.commit_timestamp()")},
                      ValueList{Int64(2),
                                String("spanner.commit_timestamp()")})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  GOOGLESQL_EXPECT_OK(query_engine().ExecuteSql(
      Query{absl::Substitute("INSERT INTO timestamp_key_table (k, ts) "
                             "VALUES(1, $0()), (2, $0()) "
                             "ON CONFLICT(k, ts) DO NOTHING",
                             pct_function)},
      QueryContext{schema(), reader(), &writer}));
}

TEST_P(TimestampKeyTest, OnConflictDoUpdateWithPendingCommitTimestampKey) {
  std::string pct_function =
      GetParam() == database_api::DatabaseDialect::POSTGRESQL
          ? "SPANNER.PENDING_COMMIT_TIMESTAMP"
          : "PENDING_COMMIT_TIMESTAMP";
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kInsert),
              Field(&MutationOp::table, "timestamp_key_table"),
              Field(&MutationOp::columns, std::vector<std::string>{"k", "ts"}),
              Field(
                  &MutationOp::rows,
                  UnorderedElementsAre(
                      ValueList{Int64(1), String("spanner.commit_timestamp()")},
                      ValueList{Int64(2),
                                String("spanner.commit_timestamp()")})))))))
      .Times(1)
      .WillOnce(Return(absl::OkStatus()));
  GOOGLESQL_EXPECT_OK(query_engine().ExecuteSql(
      Query{absl::Substitute("INSERT INTO timestamp_key_table (k, ts) "
                             "VALUES(1, $0()), (2, $0()) "
                             "ON CONFLICT(k, ts) DO UPDATE "
                             "SET ts = excluded.ts",
                             pct_function)},
      QueryContext{schema(), reader(), &writer}));
}

TEST_P(TimestampKeyTest, OnConflictDoUpdateCannotReadCommitTimestampValue) {
  std::string pct_function =
      GetParam() == database_api::DatabaseDialect::POSTGRESQL
          ? "SPANNER.PENDING_COMMIT_TIMESTAMP"
          : "PENDING_COMMIT_TIMESTAMP";
  std::string timestamp_add_interval =
      GetParam() == database_api::DatabaseDialect::POSTGRESQL
          ? "excluded.ts_val + INTERVAL '1 SECOND'"
          : "TIMESTAMP_ADD(excluded.ts_val, INTERVAL 1 SECOND)";
  std::string timestamp_pct_add_interval =
      GetParam() == database_api::DatabaseDialect::POSTGRESQL
          ? "SPANNER.PENDING_COMMIT_TIMESTAMP() + INTERVAL '1 SECOND'"
          : "TIMESTAMP_ADD(PENDING_COMMIT_TIMESTAMP(), INTERVAL 1 SECOND)";
  MockRowWriter writer;
  // Cannot reference the commit timestamp value in expressions in SET clause.
  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{absl::Substitute("INSERT INTO timestamp_key_table (k, ts_val) "
                                 "VALUES(1, $0()) "
                                 "ON CONFLICT(k, ts) "
                                 "DO UPDATE "
                                 "SET ts_val = $1",
                                 pct_function, timestamp_add_interval)},
          QueryContext{schema(), reader(), &writer}),
      StatusIs(
          StatusCode::kInvalidArgument,
          HasSubstr(
              "The PENDING_COMMIT_TIMESTAMP() function may only be used as a "
              "value for INSERT or UPDATE of an appropriately typed column. It "
              "cannot be used in SELECT, or as the input to any other scalar "
              "expression.")));

  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{absl::Substitute("UPDATE timestamp_key_table SET ts_val = $0 "
                                 "WHERE k = 1",
                                 timestamp_pct_add_interval)},
          QueryContext{schema(), reader(), &writer}),
      StatusIs(
          StatusCode::kInvalidArgument,
          HasSubstr(
              "The PENDING_COMMIT_TIMESTAMP() function may only be used as a "
              "value for INSERT or UPDATE of an appropriately typed column. It "
              "cannot be used in SELECT, or as the input to any other scalar "
              "expression.")));

  // Cannot reference the commit timestamp value in WHERE clause.
  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{absl::Substitute("INSERT INTO timestamp_key_table (k, ts_val) "
                                 "VALUES(1, $0()) "
                                 "ON CONFLICT(k, ts) "
                                 "DO UPDATE "
                                 "SET ts_val = '2025-01-01' "
                                 "WHERE excluded.ts_val IS NOT NULL",
                                 pct_function)},
          QueryContext{schema(), reader(), &writer}),
      StatusIs(
          StatusCode::kInvalidArgument,
          HasSubstr(
              "The PENDING_COMMIT_TIMESTAMP() function may only be used as a "
              "value for INSERT or UPDATE of an appropriately typed column. It "
              "cannot be used in SELECT, or as the input to any other scalar "
              "expression.")));

  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{absl::Substitute("UPDATE timestamp_key_table SET ts_val = $0() "
                                 "WHERE ts_val <> $0()",
                                 pct_function)},
          QueryContext{schema(), reader(), &writer}),
      StatusIs(
          StatusCode::kInvalidArgument,
          HasSubstr(
              "The PENDING_COMMIT_TIMESTAMP() function may only be used as a "
              "value for INSERT or UPDATE of an appropriately typed column. It "
              "cannot be used in SELECT, or as the input to any other scalar "
              "expression.")));
}

TEST_P(TimestampKeyTest, OnConflictDoUpdateSetPCTValueIsAllowed) {
  std::string pct_function =
      GetParam() == database_api::DatabaseDialect::POSTGRESQL
          ? "SPANNER.PENDING_COMMIT_TIMESTAMP"
          : "PENDING_COMMIT_TIMESTAMP";
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(
              AllOf(Field(&MutationOp::type, MutationOpType::kUpdate),
                    Field(&MutationOp::table, "timestamp_key_table"),
                    Field(&MutationOp::columns,
                          std::vector<std::string>{"k", "ts", "val", "ts_val"}),
                    Field(&MutationOp::rows,
                          UnorderedElementsAre(ValueList{
                              Int64(1), NullTimestamp(), Int64(1),
                              String("spanner.commit_timestamp()")})))))))
      .Times(2)
      .WillOnce(Return(absl::OkStatus()));

  // Set commit timestamp value by PENDING_COMMIT_TIMESTAMP() function call.
  {
    EXPECT_THAT(query_engine().ExecuteSql(
                    Query{absl::Substitute(
                        "INSERT INTO timestamp_key_table (k, ts, ts_val) "
                        "VALUES(1, NULL, $0()) "
                        "ON CONFLICT(k, ts) DO UPDATE "
                        "SET ts_val = $1()",
                        pct_function, pct_function)},
                    QueryContext{schema(), reader(), &writer}),
                IsOkAndHolds(Field(&QueryResult::modified_row_count, 1)));
  }

  // Set commit timestamp value using column reference from excluded alias
  // i.e. from insert row such as `excluded.<>`.
  {
    EXPECT_THAT(query_engine().ExecuteSql(
                    Query{absl::Substitute(
                        "INSERT INTO timestamp_key_table (k, ts, ts_val) "
                        "VALUES(1, NULL, $0()) "
                        "ON CONFLICT(k, ts) DO UPDATE "
                        "SET ts_val = excluded.ts_val",
                        pct_function)},
                    QueryContext{schema(), reader(), &writer}),
                IsOkAndHolds(Field(&QueryResult::modified_row_count, 1)));
  }
}

TEST_P(TimestampKeyTest, OnConflictDoUpdateWithReadNonPCTValues) {
  std::string pct_function =
      GetParam() == database_api::DatabaseDialect::POSTGRESQL
          ? "SPANNER.PENDING_COMMIT_TIMESTAMP"
          : "PENDING_COMMIT_TIMESTAMP";
  MockRowWriter writer;
  EXPECT_CALL(
      writer,
      Write(Property(
          &Mutation::ops,
          UnorderedElementsAre(AllOf(
              Field(&MutationOp::type, MutationOpType::kUpdate),
              Field(&MutationOp::table, "timestamp_key_table"),
              Field(&MutationOp::columns,
                    std::vector<std::string>{"k", "ts", "val", "ts_val"}),
              Field(&MutationOp::rows, UnorderedElementsAre(ValueList{
                                           Int64(1), NullTimestamp(), Int64(1),
                                           TimestampFromUnixMicros(1)})))))))
      .Times(2)
      .WillOnce(Return(absl::OkStatus()));
  {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(QueryResult result,
                         query_engine().ExecuteSql(
                             Query{absl::Substitute(
                                 "INSERT INTO timestamp_key_table (k, ts_val) "
                                 "VALUES(1, $0()) "
                                 "ON CONFLICT(k, ts) "
                                 "DO UPDATE "
                                 "SET ts_val = '1970-01-01 00:00:00.000001+00'",
                                 pct_function)},
                             QueryContext{schema(), reader(), &writer}));
    EXPECT_EQ(result.modified_row_count, 1);
  }
  {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(QueryResult result,
                         query_engine().ExecuteSql(
                             Query{absl::Substitute(
                                 "INSERT INTO timestamp_key_table (k, ts_val) "
                                 "VALUES(1, $0()) "
                                 "ON CONFLICT(k, ts) "
                                 "DO UPDATE "
                                 "SET ts_val = timestamp_key_table.ts_val",
                                 pct_function)},
                             QueryContext{schema(), reader(), &writer}));
    EXPECT_EQ(result.modified_row_count, 1);
  }
}

TEST_P(TimestampKeyTest, OnConflictReturningCommitTimestampValueIsNotAllowed) {
  std::string pct_function =
      GetParam() == database_api::DatabaseDialect::POSTGRESQL
          ? "SPANNER.PENDING_COMMIT_TIMESTAMP"
          : "PENDING_COMMIT_TIMESTAMP";
  std::string return_clause =
      GetParam() == database_api::DatabaseDialect::POSTGRESQL ? "RETURNING"
                                                              : "THEN RETURN";

  // Returning column with pending commit timestamp value is not allowed.
  MockRowWriter writer;
  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{absl::Substitute("INSERT INTO timestamp_key_table (k, ts) "
                                 "VALUES(1, $0()), (2, $0()) "
                                 "ON CONFLICT(k, ts) DO NOTHING "
                                 "$1 ts",
                                 pct_function, return_clause)},
          QueryContext{schema(), reader(), &writer}),
      StatusIs(
          StatusCode::kInvalidArgument,
          HasSubstr(
              "The PENDING_COMMIT_TIMESTAMP() function may only be used as a "
              "value for INSERT or UPDATE of an appropriately typed column. It "
              "cannot be used in SELECT, or as the input to any other scalar "
              "expression.")));

  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{absl::Substitute("INSERT INTO timestamp_key_table (k, ts_val) "
                                 "VALUES(1, $0()) "
                                 "ON CONFLICT(k, ts) "
                                 "DO UPDATE "
                                 "SET ts_val = excluded.ts_val "
                                 "$1 ts_val",
                                 pct_function, return_clause)},
          QueryContext{schema(), reader(), &writer}),
      StatusIs(
          StatusCode::kInvalidArgument,
          HasSubstr(
              "The PENDING_COMMIT_TIMESTAMP() function may only be used as a "
              "value for INSERT or UPDATE of an appropriately typed column. It "
              "cannot be used in SELECT, or as the input to any other scalar "
              "expression.")));

  EXPECT_THAT(
      query_engine().ExecuteSql(
          Query{absl::Substitute("INSERT INTO timestamp_key_table (k, ts_val) "
                                 "VALUES(1, $0()) "
                                 "ON CONFLICT(k, ts) "
                                 "DO UPDATE "
                                 "SET ts_val = timestamp_key_table.ts_val "
                                 "$1 ts_val",
                                 pct_function, return_clause)},
          QueryContext{schema(), reader(), &writer}),
      StatusIs(
          StatusCode::kInvalidArgument,
          HasSubstr(
              "The PENDING_COMMIT_TIMESTAMP() function may only be used as a "
              "value for INSERT or UPDATE of an appropriately typed column. It "
              "cannot be used in SELECT, or as the input to any other scalar "
              "expression.")));
}

TEST_P(QueryEngineTest, TestMockGraphAlgoPageRank) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }

  Query query{R"sql(EXPORT DATA OPTIONS (
  uri = "gs://my-bucket-name/my-output.csv",
  format = "csv"
) AS
GRAPH test_graph
CALL PageRank() YIELD node, score
RETURN node, score)sql"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre()));
}

TEST_P(QueryEngineTest, TestMockGraphAlgoWeaklyConnectedComponents) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }

  Query query{R"sql(EXPORT DATA OPTIONS (
  uri = "gs://my-bucket-name/my-output.csv",
  format = "csv"
) AS
GRAPH test_graph
CALL WeaklyConnectedComponents() YIELD node, component
RETURN node, component)sql"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre()));
}

TEST_P(QueryEngineTest, TestMockGraphAlgoShortestPath) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }

  Query query{R"sql(EXPORT DATA OPTIONS (
  format = "CLOUD_SPANNER",
  table = "Account",
  write_mode = "update_ignore_all"
) AS
GRAPH test_graph
CALL ShortestPath() YIELD source_node, target_node, distance
RETURN source_node, target_node, distance)sql"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre()));
}

TEST_P(QueryEngineTest, TestMockGraphAlgoBetweennessCentrality) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      R"sql(EXPORT DATA OPTIONS (format = "csv", uri = "gs://foo") AS GRAPH test_graph CALL BetweennessCentrality() YIELD node, score RETURN node, score)sql"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre()));
}

TEST_P(QueryEngineTest, TestMockGraphAlgoClosenessCentrality) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      R"sql(EXPORT DATA OPTIONS (format = "csv", uri = "gs://foo") AS GRAPH test_graph CALL ClosenessCentrality() YIELD node, score RETURN node, score)sql"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre()));
}

TEST_P(QueryEngineTest, TestMockGraphAlgoModularityClustering) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      R"sql(EXPORT DATA OPTIONS (format = "csv", uri = "gs://foo") AS GRAPH test_graph CALL ModularityClustering() YIELD node, cluster RETURN node, cluster)sql"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre()));
}

TEST_P(QueryEngineTest, TestMockGraphAlgoCorrelationClustering) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      R"sql(EXPORT DATA OPTIONS (format = "csv", uri = "gs://foo") AS GRAPH test_graph CALL CorrelationClustering() YIELD node, cluster RETURN node, cluster)sql"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre()));
}

TEST_P(QueryEngineTest, TestMockGraphAlgoLabelPropagation) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      R"sql(EXPORT DATA OPTIONS (format = "csv", uri = "gs://foo") AS GRAPH test_graph CALL LabelPropagation() YIELD node, cluster RETURN node, cluster)sql"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre()));
}

TEST_P(QueryEngineTest, TestMockGraphAlgoCliqueFinding) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      R"sql(EXPORT DATA OPTIONS (format = "csv", uri = "gs://foo") AS GRAPH test_graph CALL CliqueFinding() YIELD node, clique RETURN node, clique)sql"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre()));
}

TEST_P(QueryEngineTest, TestMockGraphAlgoJaccardSimilarity) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      R"sql(EXPORT DATA OPTIONS (format = "csv", uri = "gs://foo") AS GRAPH test_graph CALL JaccardSimilarity() YIELD source_node, target_node, similarity RETURN source_node, target_node, similarity)sql"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre()));
}

TEST_P(QueryEngineTest, TestMockGraphAlgoCosineSimilarity) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      R"sql(EXPORT DATA OPTIONS (format = "csv", uri = "gs://foo") AS GRAPH test_graph CALL CosineSimilarity() YIELD source_node, target_node, similarity RETURN source_node, target_node, similarity)sql"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre()));
}

TEST_P(QueryEngineTest, TestMockGraphAlgoCommonNeighborsSimilarity) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      R"sql(EXPORT DATA OPTIONS (format = "csv", uri = "gs://foo") AS GRAPH test_graph CALL CommonNeighborsSimilarity() YIELD source_node, target_node, similarity RETURN source_node, target_node, similarity)sql"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre()));
}

TEST_P(QueryEngineTest, TestMockGraphAlgoTotalNeighborsSimilarity) {
  if (GetParam() == POSTGRESQL) {
    GTEST_SKIP();
  }
  Query query{
      R"sql(EXPORT DATA OPTIONS (format = "csv", uri = "gs://foo") AS GRAPH test_graph CALL TotalNeighborsSimilarity() YIELD source_node, target_node, similarity RETURN source_node, target_node, similarity)sql"};
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      QueryResult result,
      query_engine().ExecuteSql(query, QueryContext{property_graph_schema(),
                                                    property_graph_reader()}));
  EXPECT_THAT(GetAllColumnValues(std::move(result.rows)),
              IsOkAndHolds(ElementsAre()));
}

// Reads from a TestRowReader and counts the reads of each table: a table is
// read once for each time a scan of it is evaluated.
class ReadCountingRowReader : public RowReader {
 public:
  explicit ReadCountingRowReader(
      CaseInsensitiveStringMap<test::TestRowReader::Table> tables)
      : reader_(std::move(tables)) {}

  absl::Status Read(const ReadArg& read_arg,
                    std::unique_ptr<RowCursor>* cursor) override {
    ++reads_[read_arg.table];
    return reader_.Read(read_arg, cursor);
  }

  int reads(const std::string& table) const {
    auto it = reads_.find(table);
    return it == reads_.end() ? 0 : it->second;
  }

 private:
  test::TestRowReader reader_;
  CaseInsensitiveStringMap<int> reads_;
};

// Items 1 to 20, the odd ones tagged 'a', each linked to the next. The WITH
// entry over `tags` is the only scan of that table, so its reads count how
// often the entry is evaluated.
class WithEntryEvaluationTest : public QueryEngineTestBase {
 protected:
  WithEntryEvaluationTest() {
    std::vector<std::vector<googlesql::Value>> items, tags, links;
    for (int64_t id = 1; id <= 20; ++id) {
      items.push_back({Int64(id)});
      if (id % 2 == 1) tags.push_back({Int64(id), String("a")});
      if (id < 20) links.push_back({Int64(id), Int64(id + 1)});
    }
    reader_ = std::make_unique<ReadCountingRowReader>(
        CaseInsensitiveStringMap<test::TestRowReader::Table>{
            {"items", {{"id"}, {googlesql::types::Int64Type()}, items}},
            {"tags",
             {{"id", "tag"},
              {googlesql::types::Int64Type(), googlesql::types::StringType()},
              tags}},
            {"links",
             {{"src", "dst"},
              {googlesql::types::Int64Type(), googlesql::types::Int64Type()},
              links}}});
  }

  void SetUp() override {
    query_engine_ =
        std::make_unique<QueryEngine>(type_factory(), with_schema_.get());
  }

  absl::StatusOr<std::vector<std::vector<googlesql::Value>>> Run(
      const std::string& sql) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        QueryResult result,
        query_engine().ExecuteSql(
            Query{sql}, QueryContext{with_schema_.get(), reader_.get()}));
    return GetAllColumnValues(std::move(result.rows));
  }

  int TagsReads() const { return reader_->reads("tags"); }

  // The ids 2, 4, ..., 20, one per row.
  static std::vector<std::vector<googlesql::Value>> EvenIds() {
    std::vector<std::vector<googlesql::Value>> rows;
    for (int64_t id = 2; id <= 20; id += 2) {
      rows.push_back({Int64(id)});
    }
    return rows;
  }

 private:
  std::unique_ptr<const Schema> with_schema_ =
      test::CreateSchemaFromDDL(
          {
              "CREATE TABLE items (id INT64 NOT NULL) PRIMARY KEY (id)",
              "CREATE TABLE tags (id INT64 NOT NULL, tag STRING(MAX)) "
              "PRIMARY KEY (id)",
              "CREATE TABLE links (src INT64 NOT NULL, dst INT64 NOT NULL) "
              "PRIMARY KEY (src, dst)",
          },
          type_factory())
          .value();
  std::unique_ptr<ReadCountingRowReader> reader_;
};

// Each entry is referenced once, from inside the IN subquery of the next.
// Inlined there, an entry is evaluated again for every row of the query around
// it, and the innermost once for every row of every level above it.
TEST_F(WithEntryEvaluationTest, AnEntryReferencedFromASubqueryIsEvaluatedOnce) {
  EXPECT_THAT(Run(R"sql(
      WITH a AS (SELECT id FROM tags WHERE tag = 'a'),
           b AS (SELECT DISTINCT id FROM items WHERE id IN (SELECT id FROM a)),
           c AS (SELECT DISTINCT l.dst AS id
                 FROM links l JOIN items base ON l.src = base.id
                 WHERE base.id IN (SELECT id FROM b)),
           d AS (SELECT DISTINCT id FROM c)
      SELECT x.id FROM items x WHERE x.id IN (SELECT id FROM d)
      ORDER BY x.id)sql"),
              IsOkAndHolds(EvenIds()));
  EXPECT_EQ(TagsReads(), 1);
}

TEST_F(WithEntryEvaluationTest, AnEntryInACorrelatedSubqueryIsEvaluatedOnce) {
  EXPECT_THAT(Run(R"sql(
      WITH a AS (SELECT id FROM tags WHERE tag = 'a')
      SELECT x.id FROM items x
      WHERE EXISTS (SELECT 1 FROM a WHERE a.id = x.id - 1)
      ORDER BY x.id)sql"),
              IsOkAndHolds(EvenIds()));
  EXPECT_EQ(TagsReads(), 1);
}

}  // namespace

}  // namespace backend
}  // namespace emulator
}  // namespace spanner
}  // namespace google
