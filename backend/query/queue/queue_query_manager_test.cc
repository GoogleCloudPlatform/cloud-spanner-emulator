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

#include <cstdint>
#include <optional>
#include <string>

#include "googlesql/public/value.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "absl/time/time.h"
#include "backend/datamodel/key.h"

namespace google {
namespace spanner {
namespace emulator {
namespace backend {
namespace {

using ::testing::Eq;
using ::testing::Ne;
using ::testing::Optional;
using Outcome = QueueQueryManager::RenewLeaseResult::Outcome;

constexpr absl::Duration kLease = absl::Seconds(10);

Key MessageKey(int64_t id) { return Key({googlesql::values::Int64(id)}); }

class QueueQueryManagerTest : public ::testing::Test {
 protected:
  QueueQueryManager manager_;
  const absl::Time t0_ = absl::FromUnixSeconds(1'000'000);
};

TEST_F(QueueQueryManagerTest, AcquireBlocksUntilLeaseExpires) {
  std::optional<QueueQueryManager::LeaseInfo> lease =
      manager_.TryAcquireLease("TestQueue", MessageKey(1), t0_, kLease);
  ASSERT_TRUE(lease.has_value());
  EXPECT_EQ(lease->lease_token, "mock-lease-token-1");
  EXPECT_EQ(lease->expiration_time, t0_ + kLease);

  // While the lease is active, the message cannot be leased again.
  EXPECT_EQ(manager_.TryAcquireLease("TestQueue", MessageKey(1),
                                     t0_ + absl::Seconds(1), kLease),
            std::nullopt);
  EXPECT_EQ(
      manager_.TryAcquireLease("TestQueue", MessageKey(1),
                               t0_ + kLease - absl::Nanoseconds(1), kLease),
      std::nullopt);

  // Once expired, the message is redelivered with a fresh lease.
  lease = manager_.TryAcquireLease("TestQueue", MessageKey(1), t0_ + kLease,
                                   kLease);
  ASSERT_TRUE(lease.has_value());
  EXPECT_EQ(lease->lease_token, "mock-lease-token-2");
  EXPECT_EQ(lease->expiration_time, t0_ + kLease + kLease);
}

TEST_F(QueueQueryManagerTest, LeasesAreScopedPerQueueAndMessage) {
  ASSERT_TRUE(manager_.TryAcquireLease("TestQueue", MessageKey(1), t0_, kLease)
                  .has_value());

  // A different message in the same queue, or the same key in another queue,
  // is unaffected.
  EXPECT_TRUE(manager_.TryAcquireLease("TestQueue", MessageKey(2), t0_, kLease)
                  .has_value());
  EXPECT_TRUE(manager_.TryAcquireLease("OtherQueue", MessageKey(1), t0_, kLease)
                  .has_value());

  // Queue names are case-insensitive.
  EXPECT_EQ(manager_.TryAcquireLease("testqueue", MessageKey(1), t0_, kLease),
            std::nullopt);
}

TEST_F(QueueQueryManagerTest, RenewExtendsLeaseAndRotatesToken) {
  std::optional<QueueQueryManager::LeaseInfo> lease =
      manager_.TryAcquireLease("TestQueue", MessageKey(1), t0_, kLease);
  ASSERT_TRUE(lease.has_value());

  const absl::Time renew_time = t0_ + absl::Seconds(8);
  QueueQueryManager::RenewLeaseResult renewed =
      manager_.RenewLease("TestQueue", lease->lease_token, renew_time, kLease);
  ASSERT_EQ(renewed.outcome, Outcome::kRenewed);
  ASSERT_TRUE(renewed.lease.has_value());
  EXPECT_EQ(renewed.lease->lease_token, "mock-lease-token-2");
  EXPECT_EQ(renewed.lease->expiration_time, renew_time + kLease);

  // The original expiration has passed, but the renewed lease still blocks
  // redelivery until the new expiration.
  EXPECT_EQ(manager_.TryAcquireLease("TestQueue", MessageKey(1),
                                     t0_ + kLease + absl::Seconds(1), kLease),
            std::nullopt);
  EXPECT_THAT(
      manager_.TryAcquireLease("TestQueue", MessageKey(1), renew_time + kLease,
                               kLease),
      Optional(testing::Field(&QueueQueryManager::LeaseInfo::lease_token,
                              Ne(renewed.lease->lease_token))));

  // The superseded token can no longer be renewed.
  EXPECT_EQ(manager_
                .RenewLease("TestQueue", lease->lease_token,
                            renew_time + absl::Seconds(1), kLease)
                .outcome,
            Outcome::kNotFound);
}

TEST_F(QueueQueryManagerTest, RepeatedRenewalsKeepTokenBounded) {
  std::optional<QueueQueryManager::LeaseInfo> lease =
      manager_.TryAcquireLease("TestQueue", MessageKey(1), t0_, kLease);
  ASSERT_TRUE(lease.has_value());

  std::string token = lease->lease_token;
  absl::Time now = t0_;
  for (int i = 0; i < 1000; ++i) {
    now += absl::Seconds(1);
    QueueQueryManager::RenewLeaseResult renewed =
        manager_.RenewLease("TestQueue", token, now, kLease);
    ASSERT_EQ(renewed.outcome, Outcome::kRenewed);
    token = renewed.lease->lease_token;
  }
  EXPECT_EQ(token, "mock-lease-token-1001");
  // The lease is still held by the latest token.
  EXPECT_EQ(manager_.TryAcquireLease("TestQueue", MessageKey(1), now, kLease),
            std::nullopt);
}

TEST_F(QueueQueryManagerTest, RenewDoesNotExtendExpiredLease) {
  std::optional<QueueQueryManager::LeaseInfo> lease =
      manager_.TryAcquireLease("TestQueue", MessageKey(1), t0_, kLease);
  ASSERT_TRUE(lease.has_value());

  // Once the lease has expired the renewal is refused.
  EXPECT_EQ(
      manager_.RenewLease("TestQueue", lease->lease_token, t0_ + kLease, kLease)
          .outcome,
      Outcome::kExpired);
  EXPECT_THAT(
      manager_.TryAcquireLease("TestQueue", MessageKey(1),
                               t0_ + kLease + absl::Seconds(1), kLease),
      Optional(testing::Field(&QueueQueryManager::LeaseInfo::lease_token,
                              Eq("mock-lease-token-2"))));

  std::optional<QueueQueryManager::LeaseInfo> lease2 =
      manager_.TryAcquireLease("TestQueue", MessageKey(2), t0_, kLease);
  ASSERT_TRUE(lease2.has_value());
  EXPECT_EQ(manager_
                .RenewLease("TestQueue", lease2->lease_token,
                            t0_ + kLease - absl::Nanoseconds(1), kLease)
                .outcome,
            Outcome::kRenewed);
}

TEST_F(QueueQueryManagerTest, RenewUnknownTokenIsNotFound) {
  EXPECT_EQ(
      manager_.RenewLease("TestQueue", "no-such-token", t0_, kLease).outcome,
      Outcome::kNotFound);

  // A token issued for one queue cannot renew a lease in another queue.
  std::optional<QueueQueryManager::LeaseInfo> lease =
      manager_.TryAcquireLease("TestQueue", MessageKey(1), t0_, kLease);
  ASSERT_TRUE(lease.has_value());
  EXPECT_EQ(manager_.RenewLease("OtherQueue", lease->lease_token, t0_, kLease)
                .outcome,
            Outcome::kNotFound);
}

TEST_F(QueueQueryManagerTest, ReleaseMakesMessageImmediatelyLeasable) {
  std::optional<QueueQueryManager::LeaseInfo> lease =
      manager_.TryAcquireLease("TestQueue", MessageKey(1), t0_, kLease);
  ASSERT_TRUE(lease.has_value());

  // Acknowledging/deleting the message releases its lease, so a message
  // re-sent with the same key is deliverable right away.
  manager_.ReleaseLease("TestQueue", MessageKey(1));
  EXPECT_THAT(
      manager_.TryAcquireLease("TestQueue", MessageKey(1),
                               t0_ + absl::Seconds(1), kLease),
      Optional(testing::Field(&QueueQueryManager::LeaseInfo::lease_token,
                              Eq("mock-lease-token-2"))));

  // Releasing an unknown message is a no-op.
  manager_.ReleaseLease("TestQueue", MessageKey(42));
  manager_.ReleaseLease("NoSuchQueue", MessageKey(1));
}

TEST_F(QueueQueryManagerTest, ReleaseInvalidatesTokenForRenewal) {
  std::optional<QueueQueryManager::LeaseInfo> lease =
      manager_.TryAcquireLease("TestQueue", MessageKey(1), t0_, kLease);
  ASSERT_TRUE(lease.has_value());
  manager_.ReleaseLease("TestQueue", MessageKey(1));

  // Renewing the released token must not resurrect a lease on the message.
  EXPECT_EQ(manager_
                .RenewLease("TestQueue", lease->lease_token,
                            t0_ + absl::Seconds(1), kLease)
                .outcome,
            Outcome::kNotFound);
  EXPECT_TRUE(manager_
                  .TryAcquireLease("TestQueue", MessageKey(1),
                                   t0_ + absl::Seconds(2), kLease)
                  .has_value());
}

}  // namespace
}  // namespace backend
}  // namespace emulator
}  // namespace spanner
}  // namespace google
