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
#include <vector>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "tests/common/proto_matchers.h"
#include "absl/status/status.h"
#include "absl/strings/str_join.h"
#include "common/errors.h"
#include "tests/conformance/common/database_test_base.h"
#include "googlesql/base/status_macros.h"

namespace google {
namespace spanner {
namespace emulator {
namespace test {

namespace {

using testing::HasSubstr;
using googlesql_base::testing::StatusIs;

// Each vector index is backfilled serially through several schema change
// steps, which is slow in test environments even on an empty table. To keep
// test run times low, each fixture only creates the vector indexes its tests
// actually need. The full schema with all indexes together is still covered by
// the file-based schema change tests (ann.test).
constexpr char kBaseTable[] = R"sql(
  CREATE TABLE Base (
    MyKey INT64 NOT NULL,
    MyData STRING(MAX),
    Embedding ARRAY<FLOAT32>(vector_length=>2),
    Embedding2 ARRAY<FLOAT32>(vector_length=>2),
    Embedding3 ARRAY<FLOAT64>(vector_length=>2),
  ) PRIMARY KEY(MyKey)
)sql";

constexpr char kNonVectorIndex[] = R"sql(
  CREATE INDEX index2 ON Base(MyData)
)sql";

constexpr char kCosineVectorIndex[] = R"sql(
  CREATE VECTOR INDEX vec_index ON Base(Embedding)
  WHERE Embedding IS NOT NULL
  OPTIONS(distance_type = 'COSINE', tree_depth = 2)
)sql";

constexpr char kDotProductVectorIndex[] = R"sql(
  CREATE VECTOR INDEX vec_index_dot_product ON Base(Embedding)
  WHERE Embedding IS NOT NULL
  OPTIONS(distance_type = 'DOT_PRODUCT', tree_depth = 3)
)sql";

constexpr char kEuclideanVectorIndex[] = R"sql(
  CREATE VECTOR INDEX vec_index_euclidean ON Base(Embedding2)
  WHERE Embedding2 IS NOT NULL
  OPTIONS(distance_type = 'EUCLIDEAN', tree_depth = 2)
)sql";

constexpr char kStoringVectorIndex[] = R"sql(
  CREATE VECTOR INDEX vec_index_store ON Base(Embedding)
  STORING (MyData)
  WHERE Embedding IS NOT NULL
  OPTIONS(distance_type = 'COSINE', tree_depth = 2)
)sql";

constexpr char kDoubleVectorIndex[] = R"sql(
  CREATE VECTOR INDEX vec_index_double ON Base(Embedding3)
  WHERE Embedding3 IS NOT NULL
  OPTIONS(distance_type = 'COSINE', tree_depth = 2)
)sql";

// Base fixture: creates the `Base` table, the `index2` non-vector index and the
// `vec_index` cosine vector index.
class ANNTest : public DatabaseTest {
 public:
  absl::Status SetUpDatabase() override {
    std::vector<std::string> schema = {kBaseTable, kNonVectorIndex,
                                       kCosineVectorIndex};
    for (const std::string& statement : AdditionalSchema()) {
      schema.push_back(statement);
    }
    GOOGLESQL_RETURN_IF_ERROR(SetSchema(schema));
    return PopulateDatabase();
  }

 protected:
  // Additional DDL statements to apply together with the base schema.
  virtual std::vector<std::string> AdditionalSchema() const { return {}; }

  absl::Status PopulateDatabase() {
    GOOGLESQL_RETURN_IF_ERROR(
        MultiInsert(
            "Base",
            {"MyKey", "MyData", "Embedding", "Embedding2", "Embedding3"},
            {{1, "datastr", std::vector<float>{1.0, 0.8},
              std::vector<float>{1.0, 0.8}, std::vector<double>{1.0, 0.8}},
             {2, "datastr", std::vector<float>{0.1, 1.0},
              std::vector<float>{0.1, 1.0}, std::vector<double>{0.1, 1.0}}})
            .status());
    return absl::OkStatus();
  }
};

// Additionally creates `vec_index_dot_product` on `Embedding`.
class ANNDotProductIndexTest : public ANNTest {
 protected:
  std::vector<std::string> AdditionalSchema() const override {
    return {kDotProductVectorIndex};
  }
};

// Additionally creates `vec_index_euclidean` on `Embedding2`.
class ANNEuclideanIndexTest : public ANNTest {
 protected:
  std::vector<std::string> AdditionalSchema() const override {
    return {kEuclideanVectorIndex};
  }
};

// Additionally creates `vec_index_store`, which stores `MyData`.
class ANNStoringIndexTest : public ANNTest {
 protected:
  std::vector<std::string> AdditionalSchema() const override {
    return {kStoringVectorIndex};
  }
};

// Additionally creates `vec_index_double` on the FLOAT64 column `Embedding3`.
class ANNDoubleIndexTest : public ANNTest {
 protected:
  std::vector<std::string> AdditionalSchema() const override {
    return {kDoubleVectorIndex};
  }
};

TEST_F(ANNTest, BasicANNQuery) {
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
              IsOkAndHoldsRows({{1}, {2}}));
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            ARRAY<FLOAT32>[1.0, 0.1], b.Embedding,
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
              IsOkAndHoldsRows({{1}, {2}}));
}

TEST_F(ANNDoubleIndexTest, BasicANNQueryWithParams) {
  EXPECT_THAT(QueryWithParams(
                  R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index_double} b
          WHERE b.Embedding3 IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            @embedding, b.Embedding3,
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql",
                  {{"embedding", Value(std::vector<double>{1.0, 0.1})}}),
              IsOkAndHoldsRows({{1}, {2}}));
  EXPECT_THAT(QueryWithParams(
                  R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index_double} b
          WHERE b.Embedding3 IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding3, @embedding,
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql",
                  {{"embedding", Value(std::vector<double>{1.0, 0.1})}}),
              IsOkAndHoldsRows({{1}, {2}}));
}

TEST_F(ANNDotProductIndexTest, ANNQueryNoForceIndex) {
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey FROM Base b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_DOT_PRODUCT(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
              IsOkAndHoldsRows({{2}, {1}}));
}

TEST_F(ANNEuclideanIndexTest, ANNQueryNoForceIndexDifferentColumn) {
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey FROM Base b
          WHERE b.Embedding2 IS NOT NULL
          ORDER BY APPROX_EUCLIDEAN_DISTANCE(
            b.Embedding2, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
              IsOkAndHoldsRows({{1}, {2}}));
}

TEST_F(ANNTest, ANNQueryWrongDistanceType) {
  EXPECT_THAT(
      Query(
          R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_EUCLIDEAN_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
      error::VectorIndexesUnusableForceIndexWrongDistanceType(
          "vec_index", "COSINE", "APPROX_EUCLIDEAN_DISTANCE", "Embedding"));
  EXPECT_THAT(
      Query(
          R"sql(
          SELECT b.MyKey FROM Base b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_EUCLIDEAN_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
      StatusIs(absl::StatusCode::kInvalidArgument,
               testing::HasSubstr(
                   "No usable vector index can be found for this query")));
  EXPECT_THAT(
      Query(
          R"sql(
          SELECT b.MyKey FROM Base b
          WHERE b.Embedding2 IS NOT NULL
          ORDER BY APPROX_DOT_PRODUCT(
            b.Embedding2, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
      StatusIs(absl::StatusCode::kInvalidArgument,
               testing::HasSubstr(
                   "No usable vector index can be found for this query")));
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=index2} b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_EUCLIDEAN_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
              error::NotVectorIndexes("index2"));
}

TEST_F(ANNTest, ANNQueryWrongColumn) {
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.Embedding2 IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding2, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
              error::VectorIndexesUnusableForceIndexWrongColumn(
                  "vec_index", "APPROX_COSINE_DISTANCE", "Embedding2"));
}

TEST_F(ANNTest, ANNQueryNoOptions) {
  EXPECT_THAT(
      Query(
          R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1])
          LIMIT 2)sql"),
      error::ApproxDistanceFunctionOptionsRequired("approx_cosine_distance"));
}

TEST_F(ANNTest, ANNQueryWrongOptions) {
  EXPECT_THAT(
      Query(
          R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves": 1}')
          LIMIT 2)sql"),
      StatusIs(absl::StatusCode::kInvalidArgument,
               testing::ContainsRegex(
                   "Argument `options` of function APPROX_COSINE_DISTANCE is "
                   "invalid.")));
}

TEST_F(ANNTest, ANNQueryInvalidNumLeavesToSearch) {
  EXPECT_THAT(
      Query(
          R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": "abc"}')
          LIMIT 2)sql"),
      StatusIs(absl::StatusCode::kInvalidArgument,
               testing::ContainsRegex(
                   "Argument `options` of function APPROX_COSINE_DISTANCE is "
                   "invalid.")));
}

TEST_F(ANNTest, ANNQueryNegativeNumLeavesToSearch) {
  EXPECT_THAT(
      Query(
          R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": -1}')
          LIMIT 2)sql"),
      StatusIs(absl::StatusCode::kInvalidArgument,
               testing::ContainsRegex(
                   "Argument `options` of function APPROX_COSINE_DISTANCE is "
                   "invalid.")));
}

TEST_F(ANNTest, ANNQueryNoOrderBy) {
  EXPECT_THAT(Query(
                  R"sql(
          SELECT APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.Embedding IS NOT NULL
          LIMIT 2)sql"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("The use of function APPROX_COSINE_DISTANCE "
                                 "is not supported in this query")));
}

TEST_F(ANNTest, ANNQueryMustUnderOrderBy) {
  EXPECT_THAT(Query(
                  R"sql(
          SELECT APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.Embedding IS NOT NULL
          ORDER BY b.MyKey
          LIMIT 2)sql"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("The use of function APPROX_COSINE_DISTANCE "
                                 "is not supported in this query")));
}

TEST_F(ANNTest, ANNQueryNoJoin) {
  GOOGLESQL_EXPECT_OK(SetSchema({
      R"sql(
          CREATE TABLE Base2 (
            MyKey INT64 NOT NULL,
            MyData STRING(MAX),
            Embedding ARRAY<FLOAT32>(vector_length=>2),
          ) PRIMARY KEY(MyKey)
        )sql"}));
  GOOGLESQL_EXPECT_OK(MultiInsert("Base2", {"MyKey", "MyData", "Embedding"},
                        {{1, "datastr2", std::vector<float>{1.0, 0.8}},
                         {2, "datastr2", std::vector<float>{0.0, 1.0}}})
                .status());
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey, b2.MyData FROM Base@{FORCE_INDEX=vec_index} b
          JOIN Base2 b2 ON b.MyKey = b2.MyKey
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("The use of function APPROX_COSINE_DISTANCE "
                                 "is not supported in this query")));
}

TEST_F(ANNTest, ANNQueryOrderByNoOtherColumns) {
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}'),
            b.MyKey
          LIMIT 2)sql"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("The use of function APPROX_COSINE_DISTANCE "
                                 "is not supported in this query")));
}

TEST_F(ANNTest, ANNQueryComplexJoins) {
  EXPECT_THAT(Query(
                  R"sql(
          SELECT MyKey FROM Base@{FORCE_INDEX=index2}
          JOIN
          (
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2
          ) USING (MyKey)
          )sql"),
              IsOkAndHoldsRows({{1}, {2}}));
  EXPECT_THAT(Query(
                  R"sql(
          SELECT MyKey FROM
          (
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2
          )
          JOIN
          (
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2
          ) USING (MyKey)
          ORDER BY MyKey ASC
          )sql"),
              IsOkAndHoldsRows({{1}, {2}}));
}

TEST_F(ANNTest, ANNQueryMultipleWhere) {
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.MyKey != 1 AND b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
              IsOkAndHoldsRows({{2}}));
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          WHERE (b.Embedding2 IS NULL OR b.MyData IS NOT NULL) AND b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
              IsOkAndHoldsRows({{1}, {2}}));
}

TEST_F(ANNTest, BasicANNQueryNoWhere) {
  EXPECT_THAT(
      Query(
          R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
      error::VectorIndexesUnusableNotNullFiltered("vec_index", "Embedding"));
}

TEST_F(ANNTest, BasicANNQueryWrongWhere) {
  EXPECT_THAT(
      Query(
          R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.Embedding2 IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
      error::VectorIndexesUnusableNotNullFiltered("vec_index", "Embedding"));
  EXPECT_THAT(
      Query(
          R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.Embedding IS NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
      error::VectorIndexesUnusableNotNullFiltered("vec_index", "Embedding"));
  EXPECT_THAT(
      Query(
          R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.Embedding2 IS NOT NULL AND b.Embedding IS NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
      error::VectorIndexesUnusableNotNullFiltered("vec_index", "Embedding"));
}

TEST_F(ANNTest, ANNQueryOffset) {
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=vec_index} b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2 OFFSET 1)sql"),
              IsOkAndHoldsRows({{2}}));
}

TEST_F(ANNStoringIndexTest, ANNQueryStoreColumn) {
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyData FROM Base@{FORCE_INDEX=vec_index_store} b
          WHERE b.Embedding IS NOT NULL AND b.MyData IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
              IsOkAndHoldsRows({{"datastr"}, {"datastr"}}));
}

TEST_F(ANNTest, ANNQueryWrongInput) {
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey FROM Base b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<INT64>[1, 0],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("No matching signature for function "
                                 "APPROX_COSINE_DISTANCE")));
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey FROM Base b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            ARRAY<INT64>[1, 0], ARRAY<INT64>[1, 0],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("No matching signature for function "
                                 "APPROX_COSINE_DISTANCE")));
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey FROM Base b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT64>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("No matching signature for function "
                                 "APPROX_COSINE_DISTANCE")));
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey FROM Base b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            (SELECT 1), b.Embedding,
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("No matching signature for function "
                                 "APPROX_COSINE_DISTANCE")));
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey FROM Base b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, b.Embedding,
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("The use of function APPROX_COSINE_DISTANCE "
                                 "is not supported in this query")));
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey FROM Base b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, b.Embedding2,
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("The use of function APPROX_COSINE_DISTANCE "
                                 "is not supported in this query")));
  EXPECT_THAT(
      Query(
          R"sql(
          SELECT b.MyKey FROM Base b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[0.0, 0.0],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
      StatusIs(
          absl::StatusCode::kInvalidArgument,
          HasSubstr("Cannot compute cosine distance against zero vector")));
}

TEST_F(ANNTest, ANNQueryNoLimit) {
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey FROM Base b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          )sql"),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("The use of function APPROX_COSINE_DISTANCE "
                                 "is not supported in this query")));
}

class AlterDropVectorIndexTest : public DatabaseTest {
 public:
  absl::Status SetUpDatabase() override {
    GOOGLESQL_RETURN_IF_ERROR(SetSchema({
        R"sql(
        CREATE TABLE Base (
          MyKey INT64 NOT NULL,
          MyData STRING(MAX),
          Embedding ARRAY<FLOAT32>(vector_length=>2),
          Embedding2 ARRAY<FLOAT32>(vector_length=>2),
          Embedding3 ARRAY<FLOAT64>(vector_length=>2)
        ) PRIMARY KEY(MyKey)
      )sql",
        R"sql(
        CREATE INDEX index2 ON Base(MyKey)
      )sql"}));
    return PopulateDatabase();
  }

 protected:
  absl::Status PopulateDatabase() {
    GOOGLESQL_RETURN_IF_ERROR(
        MultiInsert(
            "Base",
            {"MyKey", "MyData", "Embedding", "Embedding2", "Embedding3"},
            {{1, "datastr", std::vector<float>{1.0, 0.8},
              std::vector<float>{1.0, 0.8}, std::vector<double>{1.0, 0.8}},
             {2, "datastr", std::vector<float>{0.1, 1.0},
              std::vector<float>{0.1, 1.0}, std::vector<double>{0.1, 1.0}}})
            .status());
    return absl::OkStatus();
  }
};

TEST_F(AlterDropVectorIndexTest, AlterVectorIndex) {
  GOOGLESQL_EXPECT_OK(SetSchema({
      R"sql(
      CREATE VECTOR INDEX VI_alter ON Base(Embedding) WHERE Embedding IS NOT NULL
        OPTIONS(distance_type = 'EUCLIDEAN')
    )sql"}));
  GOOGLESQL_EXPECT_OK(SetSchema({
      R"sql(
      ALTER VECTOR INDEX VI_alter ADD STORED COLUMN MyData
    )sql"}));
  EXPECT_THAT(SetSchema({
                  R"sql(
      ALTER VECTOR INDEX VI_alter ADD STORED COLUMN NonExistent
    )sql"}),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       HasSubstr(error::VectorIndexStoredColumnNotFound(
                                     "VI_alter", "NonExistent")
                                     .message())));
  EXPECT_THAT(SetSchema({
                  R"sql(
      ALTER VECTOR INDEX VI_alter ADD STORED COLUMN MyData
    )sql"}),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr(error::VectorIndexStoredColumnAlreadyExists(
                                     "VI_alter", "MyData")
                                     .message())));
  EXPECT_THAT(SetSchema({
                  R"sql(
      ALTER VECTOR INDEX VI_alter ADD STORED COLUMN MyKey
    )sql"}),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       HasSubstr(error::VectorIndexStoredColumnIsKey(
                                     "VI_alter", "MyKey", "Base")
                                     .message())));
  EXPECT_THAT(
      SetSchema({
          R"sql(
      ALTER VECTOR INDEX VI_alter DROP STORED COLUMN NonExistent
    )sql"}),
      StatusIs(
          absl::StatusCode::kNotFound,
          HasSubstr(
              error::ColumnNotFound("VI_alter", "NonExistent").message())));
  EXPECT_THAT(
      SetSchema({
          R"sql(
      ALTER VECTOR INDEX VI_alter DROP STORED COLUMN MyKey
    )sql"}),
      StatusIs(
          absl::StatusCode::kNotFound,
          HasSubstr(error::ColumnNotFound("VI_alter", "MyKey").message())));
  EXPECT_THAT(SetSchema({
                  R"sql(
      ALTER VECTOR INDEX VI_alter DROP STORED COLUMN Embedding
    )sql"}),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr(error::VectorIndexNotStoredColumn("VI_alter",
                                                                   "Embedding")
                                     .message())));
  GOOGLESQL_EXPECT_OK(SetSchema({
      R"sql(
      ALTER VECTOR INDEX VI_alter DROP STORED COLUMN MyData
    )sql"}));
}

TEST_F(AlterDropVectorIndexTest, DropVectorIndex) {
  EXPECT_THAT(SetSchema({
                  R"sql(
      DROP VECTOR INDEX VI_drop
    )sql"}),
              StatusIs(absl::StatusCode::kNotFound,
                       HasSubstr(error::IndexNotFound("VI_drop").message())));
  EXPECT_THAT(SetSchema({
                  R"sql(
      DROP VECTOR INDEX index2
    )sql"}),
              StatusIs(absl::StatusCode::kNotFound,
                       HasSubstr(error::IndexNotFound("index2").message())));
  GOOGLESQL_EXPECT_OK(SetSchema({
      R"sql(
      CREATE VECTOR INDEX VI_drop ON Base(Embedding) WHERE Embedding IS NOT NULL
        OPTIONS(distance_type = 'EUCLIDEAN')
    )sql"}));
  GOOGLESQL_EXPECT_OK(SetSchema({
      R"sql(
      DROP VECTOR INDEX VI_drop
    )sql"}));
}

TEST_F(AlterDropVectorIndexTest, CreateVectorIndexWithMultipleKeyColumns) {
  GOOGLESQL_EXPECT_OK(SetSchema({
      R"sql(
      CREATE VECTOR INDEX VI_multi ON Base(Embedding, MyData) WHERE Embedding IS NOT NULL
        OPTIONS(distance_type = 'COSINE')
    )sql"}));
  EXPECT_THAT(Query(
                  R"sql(
          SELECT b.MyKey FROM Base@{FORCE_INDEX=VI_multi} b
          WHERE b.Embedding IS NOT NULL
          ORDER BY APPROX_COSINE_DISTANCE(
            b.Embedding, ARRAY<FLOAT32>[1.0, 0.1],
            options => JSON '{"num_leaves_to_search": 1}')
          LIMIT 2)sql"),
              IsOkAndHoldsRows({{1}, {2}}));
  GOOGLESQL_EXPECT_OK(SetSchema({
      R"sql(
      DROP VECTOR INDEX VI_multi
    )sql"}));
}

class PGANNTest : public DatabaseTest {
 public:
  void SetUp() override {
    dialect_ = database_api::DatabaseDialect::POSTGRESQL;
    DatabaseTest::SetUp();
  }

  absl::Status SetUpDatabase() override { return absl::OkStatus(); }
};

TEST_F(PGANNTest, CreateInsertSelectAndDropVectorIndex) {
  GOOGLESQL_ASSERT_OK(SetSchema({
      R"sql(
      CREATE TABLE base (
        id bigint PRIMARY KEY,
        title varchar(100),
        emb_f32 real[] vector length 3,
        emb_f64 double precision[] vector length 3 NOT NULL
      )
    )sql",
      R"sql(
      CREATE INDEX vec_f32 ON base USING ScaNN (emb_f32)
        INCLUDE (title)
        WITH (tree_depth = 2, num_leaves = 2, distance_type = 'cosine')
        WHERE emb_f32 IS NOT NULL
    )sql",
      R"sql(
      CREATE INDEX vec_f64 ON base USING ScaNN (emb_f64)
        WITH (tree_depth = 3, num_branches = 2, num_leaves = 4, distance_type = 'dot_product')
    )sql"}));

  GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement(R"sql(
      INSERT INTO base (id, title, emb_f32, emb_f64)
      VALUES
        (1, 'first', ARRAY[1.0, 2.0, 3.0]::real[], ARRAY[4.0, 5.0, 6.0]::double precision[]),
        (2, 'second', NULL, ARRAY[7.0, 8.0, 9.0]::double precision[])
    )sql")}));

  EXPECT_THAT(Query(R"sql(
      SELECT id, title, emb_f32, emb_f64
      FROM base
      ORDER BY id
    )sql"),
              IsOkAndHoldsRows(
                  {{1, "first", Value(std::vector<float>{1.0f, 2.0f, 3.0f}),
                    Value(std::vector<double>{4.0, 5.0, 6.0})},
                   {2, "second", Null<std::vector<float>>(),
                    Value(std::vector<double>{7.0, 8.0, 9.0})}}));

  EXPECT_THAT(CommitDml({SqlStatement(R"sql(
      INSERT INTO base (id, title, emb_f32, emb_f64)
      VALUES (3, 'bad_len', ARRAY[1.0, 2.0]::real[], ARRAY[1.0, 2.0, 3.0]::double precision[])
    )sql")}),
              StatusIs(absl::StatusCode::kInvalidArgument));

  GOOGLESQL_EXPECT_OK(SetSchema(
      {R"sql(DROP INDEX vec_f32)sql", R"sql(DROP INDEX vec_f64)sql"}));
}

TEST_F(PGANNTest, AlterVectorIndexAddAndDropIncludeColumn) {
  if (in_prod_env()) {
    GTEST_SKIP();
  }
  GOOGLESQL_ASSERT_OK(SetSchema({
      R"sql(
      CREATE TABLE items (
        k bigint PRIMARY KEY,
        v1 bigint,
        v2 varchar(64),
        emb real[] vector length 2
      )
    )sql",
      R"sql(
      CREATE INDEX vi_alter ON items USING ScaNN (emb)
        WITH (num_leaves = 1, tree_depth = 2, distance_type = 'euclidean')
        WHERE emb IS NOT NULL
    )sql"}));

  GOOGLESQL_EXPECT_OK(CommitDml({SqlStatement(R"sql(
      INSERT INTO items (k, v1, v2, emb)
      VALUES (1, 100, 'hello', ARRAY[1.0, 2.0]::real[])
    )sql")}));

  GOOGLESQL_EXPECT_OK(SetSchema({R"sql(
      ALTER INDEX vi_alter ADD INCLUDE COLUMN v1
    )sql"}));

  EXPECT_THAT(SetSchema({R"sql(
      ALTER INDEX vi_alter ADD INCLUDE COLUMN nonexistent
    )sql"}),
              StatusIs(absl::StatusCode::kFailedPrecondition));
  EXPECT_THAT(SetSchema({R"sql(
      ALTER INDEX vi_alter ADD INCLUDE COLUMN v1
    )sql"}),
              StatusIs(absl::StatusCode::kInvalidArgument));
  EXPECT_THAT(SetSchema({R"sql(
      ALTER INDEX vi_alter ADD INCLUDE COLUMN k
    )sql"}),
              StatusIs(absl::StatusCode::kFailedPrecondition));
  EXPECT_THAT(SetSchema({R"sql(
      ALTER INDEX vi_alter ADD INCLUDE COLUMN emb
    )sql"}),
              StatusIs(absl::StatusCode::kFailedPrecondition));
  EXPECT_THAT(SetSchema({R"sql(
      ALTER INDEX vi_alter DROP INCLUDE COLUMN nonexistent
    )sql"}),
              StatusIs(absl::StatusCode::kNotFound));
  EXPECT_THAT(SetSchema({R"sql(
      ALTER INDEX vi_alter DROP INCLUDE COLUMN emb
    )sql"}),
              StatusIs(absl::StatusCode::kInvalidArgument));

  GOOGLESQL_EXPECT_OK(SetSchema({R"sql(
      ALTER INDEX vi_alter DROP INCLUDE COLUMN v1
    )sql"}));
}

TEST_F(PGANNTest, GetDatabaseDdlAndLocalityGroup) {
  if (in_prod_env()) {
    GTEST_SKIP();
  }
  GOOGLESQL_ASSERT_OK(SetSchema({R"sql(CREATE LOCALITY GROUP vec_lg)sql",
                       R"sql(
      CREATE TABLE docs (
        id bigint PRIMARY KEY,
        tag varchar(32),
        emb real[] vector length 4
      )
    )sql",
                       R"sql(
      CREATE INDEX docs_vec_idx ON docs USING ScaNN (emb)
        INCLUDE (tag)
        WITH (tree_depth = 2, num_leaves = 4, distance_type = 'cosine')
        LOCALITY GROUP vec_lg
        WHERE emb IS NOT NULL
    )sql"}));

  GOOGLESQL_ASSERT_OK_AND_ASSIGN(std::vector<std::string> ddl, GetDatabaseDdl());
  std::string joined_ddl = absl::StrJoin(ddl, "\n");
  EXPECT_THAT(joined_ddl, testing::HasSubstr("real[] VECTOR LENGTH 4"));
  EXPECT_THAT(joined_ddl, testing::HasSubstr(
                              "CREATE INDEX docs_vec_idx ON docs USING ScaNN"));
  EXPECT_THAT(joined_ddl, testing::HasSubstr("INCLUDE (tag)"));
  EXPECT_THAT(
      joined_ddl,
      testing::HasSubstr(
          "WITH (tree_depth = 2, num_leaves = 4, distance_type = 'COSINE')"));
  EXPECT_THAT(joined_ddl, testing::HasSubstr("LOCALITY GROUP vec_lg"));
  EXPECT_THAT(joined_ddl, testing::HasSubstr("WHERE (emb IS NOT NULL)"));

  GOOGLESQL_EXPECT_OK(SetSchema({R"sql(
      ALTER INDEX docs_vec_idx SET LOCALITY GROUP NULL
    )sql"}));
  GOOGLESQL_EXPECT_OK(SetSchema({R"sql(
      DROP LOCALITY GROUP vec_lg
    )sql"}));
}

TEST_F(PGANNTest, InformationSchemaAndPgCatalogVectorIndex) {
  GOOGLESQL_ASSERT_OK(SetSchema({
      R"sql(
      CREATE TABLE vec_catalog_tbl (
        id bigint PRIMARY KEY,
        label varchar(50),
        emb real[] vector length 2
      )
    )sql",
      R"sql(
      CREATE INDEX vec_catalog_idx ON vec_catalog_tbl USING ScaNN (emb)
        INCLUDE (label)
        WITH (tree_depth = 2, num_leaves = 1, distance_type = 'cosine')
        WHERE emb IS NOT NULL
    )sql"}));

  EXPECT_THAT(Query(R"sql(
      SELECT index_name, index_type, is_unique, is_null_filtered, filter
      FROM information_schema.indexes
      WHERE table_name = 'vec_catalog_tbl' AND index_name = 'vec_catalog_idx'
    )sql"),
              IsOkAndHoldsRows({{"vec_catalog_idx", "ScaNN", "NO", "NO",
                                 "emb IS NOT NULL"}}));

  EXPECT_THAT(
      Query(R"sql(
      SELECT column_name, ordinal_position, column_ordering, is_nullable, spanner_type
      FROM information_schema.index_columns
      WHERE table_name = 'vec_catalog_tbl' AND index_name = 'vec_catalog_idx'
      ORDER BY ordinal_position NULLS FIRST, column_name
    )sql"),
      IsOkAndHoldsRows(
          {{"label", Null<std::int64_t>(), Null<std::string>(), "YES",
            "character varying(50)"},
           {"emb", 1, Null<std::string>(), "NO", "real[] vector length 2"}}));

  EXPECT_THAT(Query(R"sql(
      SELECT indexname
      FROM pg_catalog.pg_indexes
      WHERE tablename = 'vec_catalog_tbl'
    )sql"),
              IsOkAndHoldsRows({{"PK_vec_catalog_tbl"}}));

  EXPECT_THAT(Query(R"sql(
      SELECT a.attname
      FROM pg_catalog.pg_attribute AS a
      LEFT JOIN pg_catalog.pg_class AS c ON a.attrelid = c.oid
      WHERE c.oid IS NULL
    )sql"),
              IsOkAndHoldsRows({}));

  EXPECT_THAT(Query(R"sql(
      SELECT i.indnatts
      FROM pg_catalog.pg_index AS i
      LEFT JOIN pg_catalog.pg_class AS c ON i.indexrelid = c.oid
      WHERE c.oid IS NULL
    )sql"),
              IsOkAndHoldsRows({}));
}
}  // namespace

}  // namespace test
}  // namespace emulator
}  // namespace spanner
}  // namespace google
