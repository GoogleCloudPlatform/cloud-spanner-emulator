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

#include <memory>
#include <string>

#include "google/spanner/v1/commit_response.pb.h"
#include "google/spanner/v1/spanner.pb.h"
#include "google/spanner/v1/transaction.pb.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "tests/common/proto_matchers.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "absl/time/time.h"
#include "backend/transaction/options.h"
#include "common/errors.h"
#include "frontend/common/uris.h"
#include "frontend/converters/mutations.h"
#include "frontend/converters/time.h"
#include "frontend/entities/database.h"
#include "frontend/entities/session.h"
#include "frontend/server/environment.h"
#include "frontend/server/handler.h"
#include "frontend/server/request_context.h"
#include "tests/common/proto_matchers.h"
#include "tests/common/test_env.h"
#include "grpcpp/client_context.h"
#include "absl/status/status.h"
#include "googlesql/base/status_macros.h"

namespace google {
namespace spanner {
namespace emulator {
namespace frontend {
namespace {

using ::googlesql_base::testing::StatusIs;

namespace spanner_api = ::google::spanner::v1;

enum class SessionType {
  kRegularSession,
  kMultiplexedSession,
};

class TransactionApiTest : public test::ServerTest,
                           public testing::WithParamInterface<SessionType> {
 protected:
  void SetUp() override {
    GOOGLESQL_ASSERT_OK(CreateTestInstance());
    GOOGLESQL_ASSERT_OK(CreateTestDatabase());
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(test_session_uri_,
                         CreateTestSession(/*multiplexed=*/false));
    GOOGLESQL_ASSERT_OK_AND_ASSIGN(test_multiplexed_session_uri_,
                         CreateTestSession(/*multiplexed=*/true));
  }

  std::string GetSessionUri(bool multiplexed) {
    return multiplexed ? test_multiplexed_session_uri_ : test_session_uri_;
  }

  SessionType GetSessionType() { return GetParam(); }

  std::string test_session_uri_;
  std::string test_multiplexed_session_uri_;
};

INSTANTIATE_TEST_SUITE_P(SessionTypes, TransactionApiTest,
                         testing::Values(SessionType::kRegularSession,
                                         SessionType::kMultiplexedSession));

TEST_P(TransactionApiTest, CanBeginTransaction) {
  spanner_api::BeginTransactionRequest request = PARSE_TEXT_PROTO(R"(
    options { read_only {} }
  )");
  request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::Transaction response;
  GOOGLESQL_EXPECT_OK(BeginTransaction(request, &response));
}

TEST_P(TransactionApiTest, CanBeginMultipleTransactionsOnSameSession) {
  spanner_api::BeginTransactionRequest request1 = PARSE_TEXT_PROTO(R"(
    options { read_only {} }
  )");
  request1.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::Transaction response1;
  GOOGLESQL_EXPECT_OK(BeginTransaction(request1, &response1));

  spanner_api::BeginTransactionRequest request2 = PARSE_TEXT_PROTO(R"(
    options { read_write {} }
  )");
  request2.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::Transaction response2;
  GOOGLESQL_EXPECT_OK(BeginTransaction(request2, &response2));
}

TEST_P(TransactionApiTest, CanCommitAlreadyStartedTransaction) {
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"(
    options { read_write {} }
  )");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::Transaction transaction_response;
  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &transaction_response));

  spanner_api::CommitRequest commit_request;
  commit_request.set_transaction_id(transaction_response.id());
  commit_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::CommitResponse commit_response;
  GOOGLESQL_EXPECT_OK(Commit(commit_request, &commit_response));
  if (GetSessionType() == SessionType::kMultiplexedSession) {
    // commit retry protocol will kick in since the it was an empty commit.
    ASSERT_TRUE(commit_response.has_precommit_token());
    *commit_request.mutable_precommit_token() =
        commit_response.precommit_token();
    GOOGLESQL_ASSERT_OK(Commit(commit_request, &commit_response));
  }
}

TEST_P(TransactionApiTest, CannotCommitNonExistentTransaction) {
  spanner_api::CommitRequest commit_request;
  commit_request.set_transaction_id(std::to_string(1));
  commit_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::CommitResponse commit_response;
  EXPECT_THAT(Commit(commit_request, &commit_response),
              StatusIs(absl::StatusCode::kNotFound));
}

TEST_P(TransactionApiTest, CanCommitSingleUseReadWriteTransaction) {
  spanner_api::CommitRequest commit_request = PARSE_TEXT_PROTO(R"(
    single_use_transaction { read_write {} }
  )");
  commit_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::CommitResponse commit_response;
  GOOGLESQL_EXPECT_OK(Commit(commit_request, &commit_response));
}

TEST_P(TransactionApiTest, CannotCommitSingleUseReadOnlyTransaction) {
  spanner_api::CommitRequest commit_request = PARSE_TEXT_PROTO(R"(
    single_use_transaction { read_only {} }
  )");
  commit_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::CommitResponse commit_response;
  EXPECT_THAT(Commit(commit_request, &commit_response),
              StatusIs(absl::StatusCode::kFailedPrecondition));
}

TEST_P(TransactionApiTest, CannotCommitSingleUseInvalidTransactionMode) {
  spanner_api::CommitRequest commit_request = PARSE_TEXT_PROTO(R"(
    single_use_transaction {}
  )");
  commit_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::CommitResponse commit_response;
  EXPECT_THAT(Commit(commit_request, &commit_response),
              StatusIs(absl::StatusCode::kInvalidArgument));
}

TEST_P(TransactionApiTest, CannotCommitInvalidTransactionType) {
  spanner_api::CommitRequest commit_request = PARSE_TEXT_PROTO(R"(
  )");
  commit_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::CommitResponse commit_response;
  EXPECT_THAT(Commit(commit_request, &commit_response),
              StatusIs(absl::StatusCode::kInvalidArgument));
}

TEST_P(TransactionApiTest, CommitTransactionIsIdempotent) {
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"(
    options { read_write {} }
  )");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::Transaction transaction_response;
  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &transaction_response));

  spanner_api::CommitRequest commit_request1;
  commit_request1.set_transaction_id(transaction_response.id());
  commit_request1.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));
  if (GetSessionType() == SessionType::kMultiplexedSession) {
    commit_request1.mutable_precommit_token();
  }

  spanner_api::CommitResponse commit_response1;
  GOOGLESQL_EXPECT_OK(Commit(commit_request1, &commit_response1));

  spanner_api::CommitRequest commit_request2;
  commit_request2.set_transaction_id(transaction_response.id());
  commit_request2.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));
  if (GetSessionType() == SessionType::kMultiplexedSession) {
    commit_request2.mutable_precommit_token();
  }

  spanner_api::CommitResponse commit_response2;
  GOOGLESQL_EXPECT_OK(Commit(commit_request2, &commit_response2));

  // Responses should match.
  EXPECT_THAT(commit_response1, test::EqualsProto(commit_response2));
}

TEST_P(TransactionApiTest, CanRollbackAlreadyStartedTransaction) {
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"(
    options { read_write {} }
  )");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::Transaction transaction_response;
  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &transaction_response));

  spanner_api::RollbackRequest rollback_request;
  rollback_request.set_transaction_id(transaction_response.id());
  rollback_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  GOOGLESQL_EXPECT_OK(Rollback(rollback_request));
}

TEST_P(TransactionApiTest, CannotRollbackSnapshotTransaction) {
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"(
    options { read_only {} }
  )");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::Transaction transaction_response;
  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &transaction_response));

  spanner_api::RollbackRequest rollback_request;
  rollback_request.set_transaction_id(transaction_response.id());
  rollback_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  EXPECT_THAT(Rollback(rollback_request),
              StatusIs(absl::StatusCode::kFailedPrecondition));
}

TEST_P(TransactionApiTest, CannotRollbackAfterCommit) {
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"(
    options { read_write {} }
  )");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::Transaction transaction_response;
  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &transaction_response));

  spanner_api::CommitRequest commit_request1;
  commit_request1.set_transaction_id(transaction_response.id());
  commit_request1.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));
  if (GetSessionType() == SessionType::kMultiplexedSession) {
    commit_request1.mutable_precommit_token();
  }

  spanner_api::CommitResponse commit_response1;
  GOOGLESQL_EXPECT_OK(Commit(commit_request1, &commit_response1));

  spanner_api::RollbackRequest rollback_request;
  rollback_request.set_transaction_id(transaction_response.id());
  rollback_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  EXPECT_THAT(Rollback(rollback_request),
              StatusIs(absl::StatusCode::kFailedPrecondition));
}

TEST_P(TransactionApiTest, CannotCommitAfterRollback) {
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"(
    options { read_write {} }
  )");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::Transaction transaction_response;
  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &transaction_response));

  spanner_api::RollbackRequest rollback_request;
  rollback_request.set_transaction_id(transaction_response.id());
  rollback_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  GOOGLESQL_EXPECT_OK(Rollback(rollback_request));

  spanner_api::CommitRequest commit_request1;
  commit_request1.set_transaction_id(transaction_response.id());
  commit_request1.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));
  if (GetSessionType() == SessionType::kMultiplexedSession) {
    commit_request1.mutable_precommit_token();
  }

  spanner_api::CommitResponse commit_response1;
  EXPECT_THAT(Commit(commit_request1, &commit_response1),
              StatusIs(absl::StatusCode::kFailedPrecondition));
}

TEST_P(TransactionApiTest, CanUseTransactionAfterReadError) {
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"(
    options { read_write {} }
  )");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::Transaction transaction_response;
  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &transaction_response));

  // Invalid read request.
  spanner_api::ReadRequest read_request = PARSE_TEXT_PROTO(R"(
    table: "non_existent_table"
    columns: "int64_col"
    columns: "string_col"
    key_set { all: true }
  )");
  read_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));
  spanner_api::TransactionSelector selector;
  selector.set_id(transaction_response.id());
  *read_request.mutable_transaction() = selector;

  spanner_api::ResultSet read_response;
  EXPECT_THAT(Read(read_request, &read_response),
              StatusIs(absl::StatusCode::kNotFound));

  // Subsequent operations on the transaction should work as normal since a not
  // found error on read does not invalidate the transaction.
  spanner_api::CommitRequest commit_request;
  commit_request.set_transaction_id(transaction_response.id());
  commit_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));
  if (GetSessionType() == SessionType::kMultiplexedSession) {
    commit_request.mutable_precommit_token();
  }

  spanner_api::CommitResponse commit_response;
  GOOGLESQL_EXPECT_OK(Commit(commit_request, &commit_response));
}

TEST_P(TransactionApiTest,
       CanCreateReadWriteTransactionWithAllIsolationLevels) {
  // Can create a SERIALIZABLE transaction.
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"pb(
    options {
      read_write {}
      isolation_level: SERIALIZABLE
    }
  )pb");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::Transaction transaction_response;
  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &transaction_response));

  // Can create a REPEATABLE_READ transaction.
  begin_request = PARSE_TEXT_PROTO(R"pb(
    options {
      read_write {}
      isolation_level: REPEATABLE_READ
    }
  )pb");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &transaction_response));
}

TEST_P(TransactionApiTest,
       RWTransactionWithDBDefaultIsolationLevelRepeatableRead) {
  GOOGLESQL_ASSERT_OK(UpdateDatabaseDdl(test_database_uri_,
                              {"ALTER DATABASE `test-database` SET OPTIONS "
                               "(default_transaction_isolation = "
                               "'repeatable read')"}));
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"pb(
    options { read_write {} }
  )pb");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::Transaction transaction_response;
  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &transaction_response));

  spanner_api::CommitRequest commit_request;
  commit_request.set_transaction_id(transaction_response.id());
  commit_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));
  if (GetSessionType() == SessionType::kMultiplexedSession) {
    commit_request.mutable_precommit_token();
  }

  spanner_api::CommitResponse commit_response;
  GOOGLESQL_EXPECT_OK(Commit(commit_request, &commit_response));
  ASSERT_TRUE(commit_response.has_snapshot_timestamp());
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(absl::Time commit_timestamp,
                       TimestampFromProto(commit_response.commit_timestamp()));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      absl::Time snapshot_timestamp,
      TimestampFromProto(commit_response.snapshot_timestamp()));
  EXPECT_GT(commit_timestamp, snapshot_timestamp);
  GOOGLESQL_ASSERT_OK(UpdateDatabaseDdl(test_database_uri_,
                              {"ALTER DATABASE `test-database` SET OPTIONS "
                               "(default_transaction_isolation = null)"}));
}

TEST_P(TransactionApiTest,
       RWTransactionExplicitSerializableOverridesDBDefaultRepeatableRead) {
  GOOGLESQL_ASSERT_OK(UpdateDatabaseDdl(test_database_uri_,
                              {"ALTER DATABASE `test-database` SET OPTIONS "
                               "(default_transaction_isolation = "
                               "'repeatable read')"}));
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"pb(
    options {
      read_write {}
      isolation_level: SERIALIZABLE
    }
  )pb");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::Transaction transaction_response;
  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &transaction_response));

  spanner_api::CommitRequest commit_request;
  commit_request.set_transaction_id(transaction_response.id());
  commit_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));
  if (GetSessionType() == SessionType::kMultiplexedSession) {
    commit_request.mutable_precommit_token();
  }

  spanner_api::CommitResponse commit_response;
  GOOGLESQL_EXPECT_OK(Commit(commit_request, &commit_response));
  EXPECT_FALSE(commit_response.has_snapshot_timestamp());
  GOOGLESQL_ASSERT_OK(UpdateDatabaseDdl(test_database_uri_,
                              {"ALTER DATABASE `test-database` SET OPTIONS "
                               "(default_transaction_isolation = null)"}));
}

TEST_P(TransactionApiTest,
       SingleUseRWTransactionWithDBDefaultIsolationLevelRepeatableRead) {
  GOOGLESQL_ASSERT_OK(UpdateDatabaseDdl(test_database_uri_,
                              {"ALTER DATABASE `test-database` SET OPTIONS "
                               "(default_transaction_isolation = "
                               "'repeatable read')"}));

  // Unspecified isolation level inherits database default REPEATABLE_READ.
  spanner_api::CommitRequest commit_request = PARSE_TEXT_PROTO(R"pb(
    single_use_transaction { read_write {} }
  )pb");
  commit_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::CommitResponse commit_response;
  GOOGLESQL_EXPECT_OK(Commit(commit_request, &commit_response));
  ASSERT_TRUE(commit_response.has_snapshot_timestamp());
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(absl::Time commit_timestamp,
                       TimestampFromProto(commit_response.commit_timestamp()));
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      absl::Time snapshot_timestamp,
      TimestampFromProto(commit_response.snapshot_timestamp()));
  EXPECT_GT(commit_timestamp, snapshot_timestamp);

  // Explicit SERIALIZABLE overrides database default REPEATABLE_READ.
  spanner_api::CommitRequest serializable_commit_request =
      PARSE_TEXT_PROTO(R"pb(
        single_use_transaction {
          read_write {}
          isolation_level: SERIALIZABLE
        }
      )pb");
  serializable_commit_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::CommitResponse serializable_commit_response;
  GOOGLESQL_EXPECT_OK(Commit(serializable_commit_request, &serializable_commit_response));
  EXPECT_FALSE(serializable_commit_response.has_snapshot_timestamp());

  GOOGLESQL_ASSERT_OK(UpdateDatabaseDdl(test_database_uri_,
                              {"ALTER DATABASE `test-database` SET OPTIONS "
                               "(default_transaction_isolation = null)"}));
}

TEST_P(TransactionApiTest, CanCreateReadOnlyTransactionWithAllIsolationLevels) {
  // Can create a SERIALIZABLE transaction.
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"pb(
    options {
      read_only {}
      isolation_level: SERIALIZABLE
    }
  )pb");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::Transaction transaction_response;
  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &transaction_response));

  // Can create a REPEATABLE_READ transaction.
  begin_request = PARSE_TEXT_PROTO(R"pb(
    options {
      read_only {}
      isolation_level: REPEATABLE_READ
    }
  )pb");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &transaction_response));
}

TEST_P(TransactionApiTest, CanOnlyCreateSerializablePartitionedDmlTransaction) {
  // Can create a SERIALIZABLE transaction.
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"pb(
    options {
      partitioned_dml {}
      isolation_level: SERIALIZABLE
    }
  )pb");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::Transaction transaction_response;
  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &transaction_response));

  // Can't create a REPEATABLE_READ transaction.
  begin_request = PARSE_TEXT_PROTO(R"pb(
    options {
      partitioned_dml {}
      isolation_level: REPEATABLE_READ
    }
  )pb");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  EXPECT_THAT(BeginTransaction(begin_request, &transaction_response),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       ::testing::HasSubstr("not allowed on partitioned DML")));
}

TEST_P(TransactionApiTest,
       CanCreateReadWriteSerializableTransactionWithReadLockMode) {
  // Can create a SERIALIZABLE transaction with pessimistic locking.
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"pb(
    options {
      read_write { read_lock_mode: PESSIMISTIC }
      isolation_level: SERIALIZABLE
    }
  )pb");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::Transaction transaction_response;
  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &transaction_response));

  // Can create a SERIALIZABLE transaction with optimistic locking.
  begin_request = PARSE_TEXT_PROTO(R"pb(
    options {
      read_write { read_lock_mode: OPTIMISTIC }
      isolation_level: SERIALIZABLE
    }
  )pb");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &transaction_response));
}

TEST_P(TransactionApiTest,
       CreateReadWriteRepeatableReadTransactionWithReadLockMode) {
  // Create a REPEATABLE_READ transaction with pessimistic read lock mode.
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"pb(
    options {
      read_write { read_lock_mode: PESSIMISTIC }
      isolation_level: REPEATABLE_READ
    }
  )pb");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  spanner_api::Transaction transaction_response;
  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &transaction_response));

  // Create a REPEATABLE_READ transaction with optimistic read lock mode.
  begin_request = PARSE_TEXT_PROTO(R"pb(
    options {
      read_write { read_lock_mode: OPTIMISTIC }
      isolation_level: REPEATABLE_READ
    }
  )pb");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));

  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &transaction_response));
}

TEST_P(TransactionApiTest,
       ThrowInvalidArgumentErrorForInvalidMutationWithMultiplexedSession) {
  if (GetSessionType() != SessionType::kMultiplexedSession) {
    return;
  }
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"pb(
    options { read_write {} }
  )pb");
  begin_request.set_session(GetSessionUri(true));
  google::spanner::v1::Mutation m;
  google::spanner::v1::Mutation::Write insert = PARSE_TEXT_PROTO(R"pb(
    table: "test_table"
    columns: "int64_col"
    values { values { string_value: "test" } }
  )pb");
  *m.mutable_insert() = insert;
  // Add mutation key to begin request.
  *begin_request.mutable_mutation_key() = m;

  spanner_api::Transaction begin_response;
  EXPECT_THAT(
      BeginTransaction(begin_request, &begin_response),
      StatusIs(absl::StatusCode::kInvalidArgument,
               ::testing::HasSubstr("Could not parse test as an integer")));
}

TEST_P(TransactionApiTest,
       ThrowNotFoundErrorForMissingTableInMutationWithMultiplexedSession) {
  if (GetSessionType() != SessionType::kMultiplexedSession) {
    return;
  }
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"pb(
    options { read_write {} }
  )pb");
  begin_request.set_session(GetSessionUri(true));
  google::spanner::v1::Mutation m;
  google::spanner::v1::Mutation::Write insert = PARSE_TEXT_PROTO(R"pb(
    table: "testing"
    columns: "int64_col"
    values { values { string_value: "test" } }
  )pb");
  *m.mutable_insert() = insert;
  // Add mutation key to begin request.
  *begin_request.mutable_mutation_key() = m;

  spanner_api::Transaction begin_response;
  EXPECT_THAT(BeginTransaction(begin_request, &begin_response),
              StatusIs(absl::StatusCode::kNotFound,
                       ::testing::HasSubstr("Table not found: testing")));
}

TEST_P(TransactionApiTest, CommitTransactionWithMutations) {
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"pb(
    options { read_write {} }
  )pb");
  begin_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));
  google::spanner::v1::Mutation m;
  google::spanner::v1::Mutation::Write insert = PARSE_TEXT_PROTO(R"pb(
    table: "test_table"
    columns: "int64_col"
    columns: "string_col"
    values {
      values { string_value: "1" }
      values { string_value: "test_string" }
    }
  )pb");
  *m.mutable_insert() = insert;
  // Add mutation key to begin request.
  if (GetSessionType() == SessionType::kMultiplexedSession) {
    *begin_request.mutable_mutation_key() = m;
  }
  spanner_api::Transaction begin_response;
  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &begin_response));
  if (GetSessionType() == SessionType::kMultiplexedSession) {
    ASSERT_TRUE(begin_response.has_precommit_token());
  }
  spanner_api::CommitRequest commit_request;

  // Add Mutations to the transaction.
  commit_request.set_session(
      GetSessionUri(GetSessionType() == SessionType::kMultiplexedSession));
  commit_request.set_transaction_id(begin_response.id());
  *commit_request.add_mutations() = m;
  if (GetSessionType() == SessionType::kMultiplexedSession) {
    *commit_request.mutable_precommit_token() =
        begin_response.precommit_token();
  }
  spanner_api::CommitResponse commit_response;
  GOOGLESQL_ASSERT_OK(Commit(commit_request, &commit_response));
  ASSERT_TRUE(commit_response.has_commit_timestamp());
}

TEST_P(TransactionApiTest, CommitMultiplexedSessionRetryWithoutMutations) {
  if (GetSessionType() != SessionType::kMultiplexedSession) {
    return;
  }
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"pb(
    options { read_write {} }
  )pb");
  begin_request.set_session(GetSessionUri(true));

  spanner_api::Transaction begin_response;
  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &begin_response));

  // 1. First Commit: Send mutations, NO precommit token.
  //    Expect: OkStatus + precommit_token.
  spanner_api::CommitRequest commit_request1;
  commit_request1.set_session(GetSessionUri(true));
  commit_request1.set_transaction_id(begin_response.id());

  google::spanner::v1::Mutation m;
  google::spanner::v1::Mutation::Write insert = PARSE_TEXT_PROTO(R"pb(
    table: "test_table"
    columns: "int64_col"
    columns: "string_col"
    values {
      values { string_value: "999" }
      values { string_value: "retry_test" }
    }
  )pb");
  *m.mutable_insert() = insert;
  *commit_request1.add_mutations() = m;

  spanner_api::CommitResponse commit_response1;
  GOOGLESQL_EXPECT_OK(Commit(commit_request1, &commit_response1));
  EXPECT_TRUE(commit_response1.has_precommit_token());
  EXPECT_FALSE(
      commit_response1.has_commit_timestamp());  // Should NOT commit yet if
                                                 // buggy logic was active?

  // 2. Second Commit: Send precommit_token, NO mutations.
  //    Expect: Success + Data written.
  spanner_api::CommitRequest commit_request2;
  commit_request2.set_session(GetSessionUri(true));
  commit_request2.set_transaction_id(begin_response.id());
  *commit_request2.mutable_precommit_token() =
      commit_response1.precommit_token();

  // Crucially: NO mutations added to commit_request2.

  spanner_api::CommitResponse commit_response2;
  GOOGLESQL_EXPECT_OK(Commit(commit_request2, &commit_response2));
  EXPECT_TRUE(commit_response2.has_commit_timestamp());

  // Verify data is written.
  spanner_api::ReadRequest read_request = PARSE_TEXT_PROTO(R"pb(
    table: "test_table"
    columns: "string_col"
    key_set { keys { values { string_value: "999" } } }
  )pb");
  read_request.set_session(GetSessionUri(true));
  spanner_api::ResultSet read_response;
  GOOGLESQL_EXPECT_OK(Read(read_request, &read_response));
  EXPECT_EQ(read_response.rows_size(), 1);
  EXPECT_EQ(read_response.rows(0).values(0).string_value(), "retry_test");
}

TEST_P(TransactionApiTest, CommitMultiplexedSessionIsolation) {
  if (GetSessionType() != SessionType::kMultiplexedSession) {
    return;
  }
  spanner_api::BeginTransactionRequest begin_request = PARSE_TEXT_PROTO(R"pb(
    options { read_write {} }
  )pb");
  begin_request.set_session(GetSessionUri(true));

  spanner_api::Transaction begin_response;
  GOOGLESQL_EXPECT_OK(BeginTransaction(begin_request, &begin_response));

  // 1. Commit with mutations + NO precommit token.
  //    Expect: OkStatus + precommit_token.
  spanner_api::CommitRequest commit_request1;
  commit_request1.set_session(GetSessionUri(true));
  commit_request1.set_transaction_id(begin_response.id());

  google::spanner::v1::Mutation m;
  google::spanner::v1::Mutation::Write insert = PARSE_TEXT_PROTO(R"pb(
    table: "test_table"
    columns: "int64_col"
    columns: "string_col"
    values {
      values { string_value: "888" }
      values { string_value: "isolation_test" }
    }
  )pb");
  *m.mutable_insert() = insert;
  *commit_request1.add_mutations() = m;

  spanner_api::CommitResponse commit_response1;
  GOOGLESQL_EXPECT_OK(Commit(commit_request1, &commit_response1));
  EXPECT_TRUE(commit_response1.has_precommit_token());
  EXPECT_FALSE(commit_response1.has_commit_timestamp());

  // 2. Read from a DIFFERENT transaction/session (Single Use).
  //    Expect: Data NOT found.
  spanner_api::ReadRequest read_request = PARSE_TEXT_PROTO(R"pb(
    table: "test_table"
    columns: "string_col"
    key_set { keys { values { string_value: "888" } } }
  )pb");
  read_request.set_session(GetSessionUri(true));
  spanner_api::ResultSet read_response;
  GOOGLESQL_EXPECT_OK(Read(read_request, &read_response));
  EXPECT_EQ(read_response.rows_size(), 0);  // Should be empty!
}

}  // namespace

}  // namespace frontend
}  // namespace emulator
}  // namespace spanner
}  // namespace google
