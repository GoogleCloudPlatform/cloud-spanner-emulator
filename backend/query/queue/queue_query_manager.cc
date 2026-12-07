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

#include "backend/query/queue/queue_query_manager.h"

#include <optional>
#include <utility>

#include "absl/strings/ascii.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/mutex.h"
#include "absl/time/time.h"
#include "backend/datamodel/key.h"

namespace google {
namespace spanner {
namespace emulator {
namespace backend {

QueueQueryManager::MessageId QueueQueryManager::MakeMessageId(
    absl::string_view queue_name, const Key& message_key) {
  return MessageId{absl::AsciiStrToLower(queue_name),
                   message_key.DebugString()};
}

std::optional<QueueQueryManager::LeaseInfo> QueueQueryManager::TryAcquireLease(
    absl::string_view queue_name, const Key& message_key, absl::Time now,
    absl::Duration lease_duration) {
  absl::MutexLock lock(mu_);
  MessageId id = MakeMessageId(queue_name, message_key);
  if (auto it = leases_by_message_.find(id); it != leases_by_message_.end()) {
    if (it->second.expiration_time > now) {
      return std::nullopt;
    }
    message_by_token_.erase(it->second.lease_token);
  }
  LeaseInfo info{
      .lease_token = absl::StrCat("mock-lease-token-", ++next_token_id_),
      .expiration_time = now + lease_duration,
  };
  leases_by_message_[id] = info;
  message_by_token_[info.lease_token] = std::move(id);
  return info;
}

QueueQueryManager::RenewLeaseResult QueueQueryManager::RenewLease(
    absl::string_view queue_name, absl::string_view old_token, absl::Time now,
    absl::Duration lease_duration) {
  absl::MutexLock lock(mu_);
  auto token_it = message_by_token_.find(old_token);
  if (token_it == message_by_token_.end() ||
      token_it->second.first != absl::AsciiStrToLower(queue_name)) {
    return {.outcome = RenewLeaseResult::Outcome::kNotFound};
  }
  auto lease_it = leases_by_message_.find(token_it->second);
  if (lease_it == leases_by_message_.end()) {
    return {.outcome = RenewLeaseResult::Outcome::kNotFound};
  }
  if (lease_it->second.expiration_time <= now) {
    return {.outcome = RenewLeaseResult::Outcome::kExpired};
  }
  LeaseInfo renewed{
      .lease_token = absl::StrCat("mock-lease-token-", ++next_token_id_),
      .expiration_time = now + lease_duration,
  };
  MessageId id = std::move(token_it->second);
  message_by_token_.erase(token_it);
  lease_it->second = renewed;
  message_by_token_[renewed.lease_token] = std::move(id);
  return {.outcome = RenewLeaseResult::Outcome::kRenewed, .lease = renewed};
}

void QueueQueryManager::ReleaseLease(absl::string_view queue_name,
                                     const Key& message_key) {
  absl::MutexLock lock(mu_);
  auto it = leases_by_message_.find(MakeMessageId(queue_name, message_key));
  if (it == leases_by_message_.end()) {
    return;
  }
  message_by_token_.erase(it->second.lease_token);
  leases_by_message_.erase(it);
}

}  // namespace backend
}  // namespace emulator
}  // namespace spanner
}  // namespace google
