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

#include "backend/query/ml/model_evaluator.h"

#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <thread>  // NOLINT
#include <utility>
#include <vector>

#include "googlesql/public/json_value.h"
#include "googlesql/public/numeric_value.h"
#include "googlesql/public/type.h"
#include "googlesql/public/types/struct_type.h"
#include "googlesql/public/types/type_factory.h"
#include "googlesql/public/value.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "absl/flags/flag.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "backend/common/case.h"
#include "backend/query/queryable_model.h"
#include "backend/query/remote_udf/remote_udf_evaluator.h"
#include "backend/schema/catalog/model.h"
#include "backend/schema/catalog/schema.h"
#include "tests/common/schema_constructor.h"
#include "httplib.h"
#include "googlesql/base/status_macros.h"

using ::testing::HasSubstr;
using ::googlesql_base::testing::IsOkAndHolds;
using ::googlesql_base::testing::StatusIs;

namespace google::spanner::emulator::backend {
namespace {

absl::StatusOr<std::unique_ptr<const Schema>> CreateModelSchema() {
  googlesql::TypeFactory type_factory;
  return test::CreateSchemaFromDDL({R"(
        CREATE MODEL test_model
        INPUT (
          in_a INT64,
          in_b STRING(MAX) OPTIONS (required = false)
        )
        OUTPUT (
          out_c INT64,
          out_d STRING(MAX)
        )
        REMOTE OPTIONS (
          endpoint = 'test_endpoint'
        )
      )"},
                                   &type_factory);
}

class ModelEvaluatorTest : public testing::Test {
 public:
  void SetUp() override {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema_, CreateModelSchema());
    model_ = schema_->FindModel("test_model");
    ASSERT_NE(model_, nullptr);
    queryable_model_ = std::make_unique<QueryableModel>(model_);

    model_inputs_ = {{"in_a", &in_a_val_}, {"in_b", &in_b_val_}};
    model_params_ = {{"p", &param_val_}};
    model_outputs_ = {{"out_c", &out_c_val_}, {"out_d", &out_d_val_}};
  }

 protected:
  googlesql::TypeFactory type_factory_;
  std::unique_ptr<const Schema> schema_;
  const backend::Model* model_;
  std::unique_ptr<QueryableModel> queryable_model_;

  googlesql::Value in_a_val_ = googlesql::Value::Int64(123);
  googlesql::Value in_b_val_ = googlesql::Value::String("test");
  googlesql::Value out_c_val_;
  googlesql::Value out_d_val_;
  googlesql::Value param_val_ = googlesql::Value::Int64(456);

  CaseInsensitiveStringMap<const googlesql::Value*> model_inputs_;
  CaseInsensitiveStringMap<const googlesql::Value*> model_params_;
  CaseInsensitiveStringMap<googlesql::Value*> model_outputs_;
};  // namespace

TEST_F(ModelEvaluatorTest, DefaultPredict) {
  absl::SetFlag(&FLAGS_remote_functions_host_port, "");

  GOOGLESQL_EXPECT_OK(ModelEvaluator::Predict(queryable_model_.get(), model_inputs_,
                                    model_params_, model_outputs_));
  EXPECT_EQ(out_c_val_, googlesql::Value::Int64(5358801431164909821ULL));
  EXPECT_EQ(out_d_val_, googlesql::Value::String("5358801431164909821"));
}

TEST_F(ModelEvaluatorTest, RemotePredictSuccess) {
  absl::StatusOr<googlesql::JSONValue> request_body;
  httplib::Server svr;
  svr.Post("/", [&request_body](const httplib::Request& req,
                                httplib::Response& res) {
    request_body = googlesql::JSONValue::ParseJSONString(req.body);
    res.set_content(R"({"replies": [{"out_c": 456, "out_d": "result"}]})",
                    "application/json");
  });
  int port = svr.bind_to_any_port("localhost");
  std::thread server_thread([&svr]() { svr.listen_after_bind(); });
  svr.wait_until_ready();

  absl::SetFlag(&FLAGS_remote_functions_host_port,
                "localhost:" + std::to_string(port));

  GOOGLESQL_EXPECT_OK(ModelEvaluator::Predict(queryable_model_.get(), model_inputs_,
                                    model_params_, model_outputs_));
  EXPECT_EQ(out_c_val_, googlesql::Value::Int64(456));
  EXPECT_EQ(out_d_val_, googlesql::Value::String("result"));

  svr.stop();
  server_thread.join();

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::JSONValue expected_request_body,
                       googlesql::JSONValue::ParseJSONString(R"json({
    "_spanner_schema_object":"test_model",
    "_spanner_endpoint":"test_endpoint",
    "caller":"",
    "sessionUser":"",
    "userDefinedContext":{},
    "requestId":"00000000-0000-0000-0000-000000000000",
    "calls":[[{"in_a":123,"in_b":"test"}, {"p": 456}]]
  })json"));

  GOOGLESQL_ASSERT_OK(request_body);
  EXPECT_EQ(request_body->GetConstRef().ToString(),
            expected_request_body.GetConstRef().ToString());
}

TEST_F(ModelEvaluatorTest, RemotePredictFailure) {
  httplib::Server svr;
  svr.Post("/", [](const httplib::Request& req, httplib::Response& res) {
    res.set_content(R"({"errorMessage": "Prediction failed"})",
                    "application/json");
  });

  int port = svr.bind_to_any_port("localhost");
  std::thread server_thread([&svr]() { svr.listen_after_bind(); });
  svr.wait_until_ready();

  absl::SetFlag(&FLAGS_remote_functions_host_port,
                "localhost:" + std::to_string(port));

  EXPECT_THAT(ModelEvaluator::Predict(queryable_model_.get(), model_inputs_,
                                      model_params_, model_outputs_),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       HasSubstr("Prediction failed")));

  svr.stop();
  server_thread.join();
}

TEST_F(ModelEvaluatorTest, PredictMissingRequiredInput) {
  model_inputs_.erase("in_a");
  EXPECT_THAT(ModelEvaluator::Predict(queryable_model_.get(), model_inputs_,
                                      model_params_, model_outputs_),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       HasSubstr("Missing input column: in_a")));
}

TEST_F(ModelEvaluatorTest, PredictMissingOptionalInput) {
  model_inputs_.erase("in_b");
  GOOGLESQL_EXPECT_OK(ModelEvaluator::Predict(queryable_model_.get(), model_inputs_,
                                    model_params_, model_outputs_));
  EXPECT_EQ(out_c_val_, googlesql::Value::Int64(-3222588021317909685LL));
  EXPECT_EQ(out_d_val_, googlesql::Value::String("15224156052391641931"));
}

TEST_F(ModelEvaluatorTest, PgPredictDefault) {
  absl::SetFlag(&FLAGS_remote_functions_host_port, "");

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      googlesql::JSONValue instance,
      googlesql::JSONValue::ParseJSONString(R"({"in_a": 123})"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::JSONValue parameters,
                       googlesql::JSONValue::ParseJSONString(R"({})"));
  googlesql::JSONValue prediction;

  GOOGLESQL_EXPECT_OK(ModelEvaluator::PgPredict("test_endpoint", instance.GetConstRef(),
                                      parameters.GetConstRef(),
                                      prediction.GetRef()));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      googlesql::JSONValue expected_prediction,
      googlesql::JSONValue::ParseJSONString(R"({"Outcome": true})"));
  EXPECT_EQ(prediction.GetConstRef().ToString(),
            expected_prediction.GetConstRef().ToString());
}

TEST_F(ModelEvaluatorTest, PgPredictRemote) {
  httplib::Server svr;

  absl::StatusOr<googlesql::JSONValue> request_body;
  svr.Post("/", [&request_body](const httplib::Request& req,
                                httplib::Response& res) {
    request_body = googlesql::JSONValue::ParseJSONString(req.body);
    res.set_content(R"({"replies": [{"Outcome": true}]})", "application/json");
  });

  int port = svr.bind_to_any_port("localhost");
  std::thread server_thread([&svr]() { svr.listen_after_bind(); });
  svr.wait_until_ready();

  absl::SetFlag(&FLAGS_remote_functions_host_port,
                "localhost:" + std::to_string(port));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      googlesql::JSONValue instance,
      googlesql::JSONValue::ParseJSONString(R"({"in_a": 123})"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::JSONValue parameters,
                       googlesql::JSONValue::ParseJSONString(R"({})"));
  googlesql::JSONValue prediction;

  GOOGLESQL_EXPECT_OK(ModelEvaluator::PgPredict("test_endpoint", instance.GetConstRef(),
                                      parameters.GetConstRef(),
                                      prediction.GetRef()));

  EXPECT_TRUE(prediction.GetConstRef().IsObject());
  EXPECT_TRUE(prediction.GetConstRef().HasMember("Outcome"));
  EXPECT_TRUE(prediction.GetConstRef().GetMember("Outcome").GetBoolean());

  svr.stop();
  server_thread.join();

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::JSONValue expected_request_body,
                       googlesql::JSONValue::ParseJSONString(R"({
    "_spanner_schema_object":"",
    "_spanner_endpoint":"test_endpoint",
    "caller":"",
    "sessionUser":"",
    "userDefinedContext":{},
    "requestId":"00000000-0000-0000-0000-000000000000",
    "calls":[[{"in_a":123}, {}]]
  })"));

  GOOGLESQL_ASSERT_OK(request_body);
  EXPECT_EQ(request_body->GetConstRef().ToString(),
            expected_request_body.GetConstRef().ToString());
}

constexpr int kDefaultDimension = 2;

absl::StatusOr<std::unique_ptr<const Schema>> CreateEmbedModelSchema(
    googlesql::TypeFactory* type_factory) {
  return test::CreateSchemaFromDDL(
      {
          R"(CREATE MODEL embed_a INPUT (x STRING(MAX)) OUTPUT (y STRING(MAX))
             REMOTE OPTIONS (endpoint = 'endpoint_a'))",
          R"(CREATE MODEL embed_b INPUT (x STRING(MAX)) OUTPUT (y STRING(MAX))
             REMOTE OPTIONS (endpoint = 'endpoint_b'))",
          R"(CREATE MODEL embed_failover INPUT (x STRING(MAX))
             OUTPUT (y STRING(MAX))
             REMOTE OPTIONS (endpoints = ['endpoint_a', 'endpoint_b']))",
      },
      type_factory);
}

class ModelEvaluatorEmbedTest : public testing::Test {
 protected:
  using Fields = std::vector<std::pair<std::string, googlesql::Value>>;

  void SetUp() override {
    // Use the local fake regardless of what earlier tests set.
    absl::SetFlag(&FLAGS_remote_functions_host_port, "");
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(schema_, CreateEmbedModelSchema(&type_factory_));
  }

  // Calls ModelEvaluator::Embed on the schema model named model_name.
  absl::StatusOr<googlesql::Value> Embed(
      absl::string_view model_name, absl::string_view content,
      const googlesql::Value& model_params = googlesql::Value()) {
    const backend::Model* model = schema_->FindModel(std::string(model_name));
    if (model == nullptr) {
      return absl::NotFoundError(absl::StrCat("Model not found: ", model_name));
    }
    QueryableModel queryable_model(model);
    return ModelEvaluator::Embed(&queryable_model, content, model_params);
  }

  // Builds a STRUCT value with the given fields, in order.
  absl::StatusOr<googlesql::Value> MakeModelParams(const Fields& fields) {
    std::vector<googlesql::StructType::StructField> struct_fields;
    std::vector<googlesql::Value> values;
    for (const auto& [name, value] : fields) {
      struct_fields.emplace_back(name, value.type());
      values.push_back(value);
    }
    const googlesql::StructType* type = nullptr;
    GOOGLESQL_RETURN_IF_ERROR(type_factory_.MakeStructType(struct_fields, &type));
    return googlesql::Value::MakeStruct(type, std::move(values));
  }

  // Embeds content with "embed_a" and a model_params STRUCT built from fields.
  absl::StatusOr<googlesql::Value> EmbedWith(
      const Fields& fields, absl::string_view content = "hello") {
    GOOGLESQL_ASSIGN_OR_RETURN(googlesql::Value model_params, MakeModelParams(fields));
    return Embed("embed_a", content, model_params);
  }

  // Embeds content with output_dimensionality = dimension.
  absl::StatusOr<googlesql::Value> EmbedWithDimension(
      const googlesql::Value& dimension, absl::string_view content = "hello") {
    return EmbedWith({{"output_dimensionality", dimension}}, content);
  }

  // Returns the embedding length for output_dimensionality = dimension.
  absl::StatusOr<int> LengthWithDimension(const googlesql::Value& dimension) {
    GOOGLESQL_ASSIGN_OR_RETURN(googlesql::Value embedding, EmbedWithDimension(dimension));
    return embedding.num_elements();
  }

  googlesql::TypeFactory type_factory_;
  std::unique_ptr<const Schema> schema_;
};

TEST_F(ModelEvaluatorEmbedTest, DefaultDimension) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value embedding, Embed("embed_a", "hello"));
  EXPECT_TRUE(embedding.type()->Equals(googlesql::types::FloatArrayType()));
  EXPECT_EQ(embedding.num_elements(), kDefaultDimension);
}

TEST_F(ModelEvaluatorEmbedTest, NullModelParams) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      googlesql::Value model_params,
      MakeModelParams({{"output_dimensionality", googlesql::Value::Int64(4)}}));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      googlesql::Value embedding,
      Embed("embed_a", "hello", googlesql::Value::Null(model_params.type())));
  EXPECT_EQ(embedding.num_elements(), kDefaultDimension);
}

TEST_F(ModelEvaluatorEmbedTest, Deterministic) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value first, Embed("embed_a", "hello"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value second, Embed("embed_a", "hello"));
  EXPECT_EQ(first, second);
}

TEST_F(ModelEvaluatorEmbedTest, DifferentContent) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value hello, Embed("embed_a", "hello"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value world, Embed("embed_a", "world"));
  EXPECT_NE(hello, world);
}

// The fake depends only on the content, as in Spanner's test fake.
TEST_F(ModelEvaluatorEmbedTest, IndependentOfModel) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value a, Embed("embed_a", "hello"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value b, Embed("embed_b", "hello"));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value failover,
                       Embed("embed_failover", "hello"));
  EXPECT_EQ(a, b);
  EXPECT_EQ(a, failover);
}

TEST_F(ModelEvaluatorEmbedTest, EmptyContent) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value first, Embed("embed_a", ""));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value second, Embed("embed_a", ""));
  EXPECT_EQ(first.num_elements(), kDefaultDimension);
  EXPECT_EQ(first, second);
}

// Values are integers in [1, 100], and each value is one more than the
// previous one, wrapping from 100 to 1.
TEST_F(ModelEvaluatorEmbedTest, ConsecutiveValuesInRange) {
  for (absl::string_view content : {"", "hello", "world", "a longer text"}) {
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(
        googlesql::Value embedding,
        EmbedWithDimension(googlesql::Value::Int64(250), content));
    ASSERT_EQ(embedding.num_elements(), 250);
    for (int i = 0; i < embedding.num_elements(); ++i) {
      const float v = embedding.element(i).float_value();
      EXPECT_GE(v, 1.0f) << content << " " << i;
      EXPECT_LE(v, 100.0f) << content << " " << i;
      EXPECT_EQ(v, std::trunc(v)) << content << " " << i;
      if (i > 0) {
        const float previous = embedding.element(i - 1).float_value();
        EXPECT_EQ(v, previous == 100.0f ? 1.0f : previous + 1.0f)
            << content << " " << i;
      }
    }
  }
}

TEST_F(ModelEvaluatorEmbedTest, PrefixProperty) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value prefix,
                       EmbedWithDimension(googlesql::Value::Int64(4)));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value full,
                       EmbedWithDimension(googlesql::Value::Int64(8)));
  ASSERT_EQ(prefix.num_elements(), 4);
  ASSERT_EQ(full.num_elements(), 8);
  for (int i = 0; i < 4; ++i) {
    EXPECT_EQ(prefix.element(i), full.element(i));
  }
}

TEST_F(ModelEvaluatorEmbedTest, DimensionAccepted) {
  EXPECT_THAT(LengthWithDimension(googlesql::Value::Int64(1)), IsOkAndHolds(1));
  EXPECT_THAT(LengthWithDimension(googlesql::Value::Int64(128)),
              IsOkAndHolds(128));
  // There is no upper bound; the model endpoint decides what it supports.
  EXPECT_THAT(LengthWithDimension(googlesql::Value::Int64(4096)),
              IsOkAndHolds(4096));
}

TEST_F(ModelEvaluatorEmbedTest, DimensionConverted) {
  EXPECT_THAT(LengthWithDimension(googlesql::Value::String("16")),
              IsOkAndHolds(16));
  EXPECT_THAT(LengthWithDimension(googlesql::Value::String(" 16 ")),
              IsOkAndHolds(16));
  EXPECT_THAT(LengthWithDimension(googlesql::Value::Float(4.0f)),
              IsOkAndHolds(4));
  EXPECT_THAT(LengthWithDimension(googlesql::Value::Double(8.0)),
              IsOkAndHolds(8));
  EXPECT_THAT(LengthWithDimension(googlesql::Value::Numeric(
                  googlesql::NumericValue(int64_t{5}))),
              IsOkAndHolds(5));
}

// Non-positive values select the default, as in Spanner's test fake.
TEST_F(ModelEvaluatorEmbedTest, NonPositiveDimensionUsesDefault) {
  for (const googlesql::Value& dimension : {
           googlesql::Value::Int64(0),
           googlesql::Value::Int64(-1),
           googlesql::Value::Int64(std::numeric_limits<int32_t>::min()),
           googlesql::Value::Double(0.0),
           googlesql::Value::Double(-3.0),
           googlesql::Value::String("0"),
           googlesql::Value::String("-5"),
       }) {
    EXPECT_THAT(LengthWithDimension(dimension), IsOkAndHolds(kDefaultDimension))
        << dimension.DebugString();
  }
}

// A NULL of any type means unset, as in production.
TEST_F(ModelEvaluatorEmbedTest, DimensionNullField) {
  EXPECT_THAT(LengthWithDimension(googlesql::Value::NullInt64()),
              IsOkAndHolds(kDefaultDimension));
  EXPECT_THAT(LengthWithDimension(googlesql::Value::NullString()),
              IsOkAndHolds(kDefaultDimension));
}

TEST_F(ModelEvaluatorEmbedTest, EmptyModelParams) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value embedding, EmbedWith({}));
  EXPECT_EQ(embedding.num_elements(), kDefaultDimension);
}

// Unknown fields are ignored, as in production.
TEST_F(ModelEvaluatorEmbedTest, UnknownFieldIgnored) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      googlesql::Value embedding,
      EmbedWith({{"unknown_parameter", googlesql::Value::Int64(4)}}));
  EXPECT_EQ(embedding.num_elements(), kDefaultDimension);
}

TEST_F(ModelEvaluatorEmbedTest, DimensionNotAnInteger) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      googlesql::Value array,
      googlesql::Value::MakeArray(googlesql::types::Int64ArrayType(),
                                  {googlesql::Value::Int64(1)}));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(googlesql::Value nested,
                       MakeModelParams({{"x", googlesql::Value::Int64(1)}}));
  for (const googlesql::Value& dimension : {
           googlesql::Value::String("abc"),
           googlesql::Value::String("2.5"),
           googlesql::Value::String(""),
           googlesql::Value::String("2147483648"),
           googlesql::Value::Int64(
               int64_t{std::numeric_limits<int32_t>::max()} + 1),
           googlesql::Value::Double(2.5),
           googlesql::Value::Double(2147483648.0),
           googlesql::Value::Double(std::numeric_limits<double>::infinity()),
           googlesql::Value::Double(std::numeric_limits<double>::quiet_NaN()),
           googlesql::Value::Numeric(
               googlesql::NumericValue::FromScaledValue(2500000000)),  // 2.5
           googlesql::Value::Bool(true),
           googlesql::Value::Bytes("1"),
           array,
           nested,
       }) {
    EXPECT_THAT(LengthWithDimension(dimension),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         "Field 'output_dimensionality' must be an integer"))
        << dimension.DebugString();
  }
}

// Unknown fields are ignored even if their value is not an integer.
TEST_F(ModelEvaluatorEmbedTest, UnknownNonIntegerFieldIgnored) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      googlesql::Value embedding,
      EmbedWith({{"other", googlesql::Value::Bool(true)},
                 {"output_dimensionality", googlesql::Value::Int64(3)}}));
  EXPECT_EQ(embedding.num_elements(), 3);
}

// If the field is repeated, the first occurrence wins, as in production.
TEST_F(ModelEvaluatorEmbedTest, DuplicateFieldFirstWins) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      googlesql::Value embedding,
      EmbedWith({{"output_dimensionality", googlesql::Value::Int64(3)},
                 {"output_dimensionality", googlesql::Value::Int64(5)}}));
  EXPECT_EQ(embedding.num_elements(), 3);
}

TEST_F(ModelEvaluatorEmbedTest, FieldNameCaseSensitive) {
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      googlesql::Value embedding,
      EmbedWith({{"Output_Dimensionality", googlesql::Value::Int64(4)}}));
  EXPECT_EQ(embedding.num_elements(), kDefaultDimension);
}

}  // namespace
}  // namespace google::spanner::emulator::backend
