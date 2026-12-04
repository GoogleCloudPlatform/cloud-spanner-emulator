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

#ifndef THIRD_PARTY_CLOUD_SPANNER_EMULATOR_BACKEND_QUERY_QUEUE_QUEUE_QUERY_MANAGER_H_
#define THIRD_PARTY_CLOUD_SPANNER_EMULATOR_BACKEND_QUERY_QUEUE_QUEUE_QUERY_MANAGER_H_

#include <cstdint>
#include <optional>
#include <string>
#include <utility>

#include "absl/base/thread_annotations.h"
#include "absl/container/flat_hash_map.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/mutex.h"
#include "absl/time/time.h"
#include "backend/datamodel/key.h"

namespace google {
namespace spanner {
namespace emulator {
namespace backend {

// Per-query state shared between the frontend streaming handler and the
// RECEIVE_<queue> TVF. The TVF marks the query as a receive query and records
// the requested max_duration so the frontend can keep polling for messages.
struct QueueReceiveMetadata {
  bool is_queue_receive_query = false;
  absl::Duration max_duration = absl::ZeroDuration();
};

// Tracks in-memory message leases for all queues of a database.
//
// A message is identified by its queue and its primary key in the queue's
// backing table. Receiving a message leases it for a fixed duration; while the
// lease is active the message is not delivered again by any RECEIVE_<queue> or
// RECEIVE_<queue>_PLACEMENT_<placement> execution. Leases are extended by
// RENEWLEASE_<queue>, expire on their own if neither renewed nor acknowledged
// (after which the message is redelivered), and are released as soon as the
// message is removed from the queue (Ack or Delete) so that a message re-sent
// with the same key is immediately deliverable.
//
// Thread-safe: one instance is shared by all queries and transactions of a
// database.
class QueueQueryManager {
 public:
  struct LeaseInfo {
    std::string lease_token;
    absl::Time expiration_time;
  };

  QueueQueryManager() = default;
  QueueQueryManager(const QueueQueryManager&) = delete;
  QueueQueryManager& operator=(const QueueQueryManager&) = delete;

  // Attempts to lease the message with primary key `message_key` in
  // `queue_name` at `now` for `lease_duration`. Returns `std::nullopt` if the
  // message already has an active (unexpired) lease; an expired lease is
  // replaced by a new one.
  std::optional<LeaseInfo> TryAcquireLease(absl::string_view queue_name,
                                           const Key& message_key,
                                           absl::Time now,
                                           absl::Duration lease_duration)
      ABSL_LOCKS_EXCLUDED(mu_);

  // Renews the lease identified by `old_token` in `queue_name` at `now` for
  // `lease_duration`, returning the new lease token and expiration time.
  // Returns `kRenewed`,  `kExpired`, or `kNotFound`.
  struct RenewLeaseResult {
    enum class Outcome { kRenewed, kExpired, kNotFound };
    Outcome outcome;
    // Set only when `outcome == kRenewed`.
    std::optional<LeaseInfo> lease;
  };
  RenewLeaseResult RenewLease(absl::string_view queue_name,
                              absl::string_view old_token, absl::Time now,
                              absl::Duration lease_duration)
      ABSL_LOCKS_EXCLUDED(mu_);

  // Releases the lease, if any, held on the message with primary key
  // `message_key` in `queue_name`. Called when the message is removed from the
  // queue.
  void ReleaseLease(absl::string_view queue_name, const Key& message_key)
      ABSL_LOCKS_EXCLUDED(mu_);

 private:
  // (lower-cased queue name, primary key) identifying a queue message.
  using MessageId = std::pair<std::string, std::string>;

  static MessageId MakeMessageId(absl::string_view queue_name,
                                 const Key& message_key);

  absl::Mutex mu_;
  int64_t next_token_id_ ABSL_GUARDED_BY(mu_) = 0;
  absl::flat_hash_map<MessageId, LeaseInfo> leases_by_message_
      ABSL_GUARDED_BY(mu_);
  absl::flat_hash_map<std::string, MessageId> message_by_token_
      ABSL_GUARDED_BY(mu_);
};

}  // namespace backend
}  // namespace emulator
}  // namespace spanner
}  // namespace google

#endif  // THIRD_PARTY_CLOUD_SPANNER_EMULATOR_BACKEND_QUERY_QUEUE_QUEUE_QUERY_MANAGER_H_
