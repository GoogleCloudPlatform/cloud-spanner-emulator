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

#include "google/protobuf/empty.pb.h"
#include "google/spanner/v1/commit_response.pb.h"
#include "google/spanner/v1/mutation.pb.h"
#include "google/spanner/v1/spanner.pb.h"
#include "google/spanner/v1/transaction.pb.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/time/time.h"
#include "backend/access/write.h"
#include "common/errors.h"
#include "frontend/converters/mutations.h"
#include "frontend/converters/time.h"
#include "frontend/entities/session.h"
#include "frontend/entities/transaction.h"
#include "frontend/server/handler.h"
#include "googlesql/base/status_macros.h"
#include "google/protobuf/repeated_ptr_field.h"
#include "absl/status/status.h"

namespace protobuf_api = ::google::protobuf;

namespace google {
namespace spanner {
namespace emulator {
namespace frontend {

// If the transaction isolation level is REPEATABLE_READ, sets the
// snapshot_timestamp field in the CommitResponse. The snapshot timestamp is
// set to 1ms before the commit timestamp to reflect that reads in repeatable
// read transactions occur at a snapshot before commit.
absl::Status MaybeSetSnapshotTimestamp(absl::Time commit_timestamp,
                                       const Transaction& txn,
                                       spanner_api::CommitResponse* response) {
  if (txn.GetIsolationLevel() ==
      spanner_api::TransactionOptions::REPEATABLE_READ) {
    absl::Time snapshot_timestamp = commit_timestamp - absl::Microseconds(1);
    GOOGLESQL_ASSIGN_OR_RETURN(*response->mutable_snapshot_timestamp(),
                     TimestampToProto(snapshot_timestamp));
  }
  return absl::OkStatus();
}

// Begins a new transaction.
absl::Status BeginTransaction(
    RequestContext* ctx, const spanner_api::BeginTransactionRequest* request,
    spanner_api::Transaction* response) {
  // Get session information.
  SessionManager* session_manager = ctx->env()->session_manager();
  GOOGLESQL_ASSIGN_OR_RETURN(std::shared_ptr<Session> session,
                   session_manager->GetSession(request->session()));

  // Create a new transaction.
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::shared_ptr<Transaction> txn,
      session->CreateMultiUseTransaction(
          request->options(), Session::TransactionActivation::kInitializeOnly));

  // Populate transaction proto in response.
  GOOGLESQL_ASSIGN_OR_RETURN(*response, txn->ToProto());

  if (txn->IsReadWrite() && session->multiplexed() &&
      request->has_mutation_key()) {
    backend::Mutation mutation;
    google::protobuf::RepeatedPtrField<spanner_api::Mutation> mutations;
    *mutations.Add() = request->mutation_key();
    absl::Status status =
        MutationFromProto(*txn->schema(), mutations, &mutation);
    // MutationFromProto returns FailedPrecondition if the proto does not
    // contain a syntactically valid proto. Spanner however returns
    // InvalidArgument in the same scenario, so we convert that here to
    // InvalidArgument. All other errors are returned as-is.
    if (status.code() == absl::StatusCode::kFailedPrecondition) {
      status =
          absl::Status(absl::StatusCode::kInvalidArgument, status.message());
    }
    GOOGLESQL_RETURN_IF_ERROR(status);
    // Set a precommit token in the begin transaction response.
    response->mutable_precommit_token();
  }

  return absl::OkStatus();
}
REGISTER_GRPC_HANDLER(Spanner, BeginTransaction);

// Commits a transaction.
absl::Status Commit(RequestContext* ctx,
                    const spanner_api::CommitRequest* request,
                    spanner_api::CommitResponse* response) {
  // Get session information.
  GOOGLESQL_ASSIGN_OR_RETURN(std::shared_ptr<Session> session,
                   GetSession(ctx, request->session()));

  // Get transaction object to commit.
  absl::StatusOr<std::shared_ptr<Transaction>> maybe_txn;
  bool is_single_use = false;
  switch (request->transaction_case()) {
    case spanner_api::CommitRequest::kSingleUseTransaction:
      maybe_txn = session->CreateSingleUseTransaction(
          request->single_use_transaction());
      is_single_use = true;
      break;
    case spanner_api::CommitRequest::kTransactionId:
      maybe_txn = session->FindAndUseTransaction(request->transaction_id());
      break;
    case spanner_api::CommitRequest::TRANSACTION_NOT_SET:
      return error::MissingRequiredFieldError("CommitRequest.transaction");
  }

  GOOGLESQL_ASSIGN_OR_RETURN(std::shared_ptr<Transaction> txn, maybe_txn);

  // Wrap all operations on this transaction so they are atomic .
  return txn->GuardedCall(Transaction::OpType::kCommit, [&]() -> absl::Status {
    // Cannot commit a ReadOnlyTransaction.
    if (txn->IsReadOnly()) {
      return error::CannotCommitRollbackReadOnlyOrPartitionedDmlTransaction();
    }

    // Cannot commit after transaction has been rolled back or encountered a
    // non-recoverable error.
    if (txn->IsInvalid()) {
      return error::CannotUseTransactionAfterConstraintError();
    }
    if (txn->IsRolledback()) {
      return error::CannotCommitAfterRollback();
    }

    // Commit should be indempotent.
    if (txn->IsCommitted()) {
      GOOGLESQL_ASSIGN_OR_RETURN(absl::Time commit_timestamp, txn->GetCommitTimestamp());
      GOOGLESQL_ASSIGN_OR_RETURN(*response->mutable_commit_timestamp(),
                       TimestampToProto(commit_timestamp));
      GOOGLESQL_RETURN_IF_ERROR(
          MaybeSetSnapshotTimestamp(commit_timestamp, *txn, response));
      return absl::OkStatus();
    }

    // Process mutations and write to transaction store.
    backend::Mutation mutation;
    GOOGLESQL_RETURN_IF_ERROR(
        MutationFromProto(*txn->schema(), request->mutations(), &mutation));
    GOOGLESQL_RETURN_IF_ERROR(txn->Write(mutation));

    if (txn->IsReadWrite() && session->multiplexed() && !is_single_use &&
        !request->has_precommit_token()) {
      // A lightweight commit retry protocol.
      response->mutable_precommit_token();
      return absl::OkStatus();
    }

    // Actually commit the request.
    GOOGLESQL_RETURN_IF_ERROR(txn->Commit());

    // Return commit timestamp to user.
    GOOGLESQL_ASSIGN_OR_RETURN(absl::Time commit_timestamp, txn->GetCommitTimestamp());
    GOOGLESQL_ASSIGN_OR_RETURN(*response->mutable_commit_timestamp(),
                     TimestampToProto(commit_timestamp));
    GOOGLESQL_RETURN_IF_ERROR(
        MaybeSetSnapshotTimestamp(commit_timestamp, *txn, response));
    return absl::OkStatus();
  });
}
REGISTER_GRPC_HANDLER(Spanner, Commit);

// Rolls back a transaction, releasing any locks it holds.
absl::Status Rollback(RequestContext* ctx,
                      const spanner_api::RollbackRequest* request,
                      protobuf_api::Empty* response) {
  // Get session information.
  GOOGLESQL_ASSIGN_OR_RETURN(std::shared_ptr<Session> session,
                   GetSession(ctx, request->session()));

  // Get transaction object to rollback.
  GOOGLESQL_ASSIGN_OR_RETURN(std::shared_ptr<Transaction> txn,
                   session->FindAndUseTransaction(request->transaction_id()));

  // Wrap all operations on this transaction so they are atomic.
  return txn->GuardedCall(
      Transaction::OpType::kRollback, [&]() -> absl::Status {
        // Can not rollback a ReadOnlyTransaction.
        if (txn->IsReadOnly()) {
          return error::
              CannotCommitRollbackReadOnlyOrPartitionedDmlTransaction();
        }

        // Committed transaction can not be rolled back.
        if (txn->IsCommitted()) {
          return error::CannotRollbackAfterCommit();
        }

        // Rollback should be idempotent.
        if (txn->IsRolledback()) {
          return absl::OkStatus();
        }

        // Rollback the transaction.
        return txn->Rollback();
      });
}
REGISTER_GRPC_HANDLER(Spanner, Rollback);

}  // namespace frontend
}  // namespace emulator
}  // namespace spanner
}  // namespace google
