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

#ifndef SHIMS_FAKE_BOUNDED_MEMORY_RESERVATION_MANAGER_H_
#define SHIMS_FAKE_BOUNDED_MEMORY_RESERVATION_MANAGER_H_

#include <cstddef>

#include "third_party/spanner_pg/interface/memory_reservation_manager.h"

namespace postgres_translator {

// Cumulative byte-capped MemoryReservationManager fake for tests (rejecting
// 0-byte requests).
// When `reset_on_failure` is true, a rejected reservation resets
// `reserved_bytes_` to 0 (matching grant-revocation test semantics).
class FakeBoundedMemoryReservationManager
    : public interfaces::MemoryReservationManager {
 public:
  explicit FakeBoundedMemoryReservationManager(size_t max_bytes,
                                               bool reset_on_failure = false)
      : max_bytes_(max_bytes), reset_on_failure_(reset_on_failure) {}
  FakeBoundedMemoryReservationManager(
      const FakeBoundedMemoryReservationManager&) = delete;
  FakeBoundedMemoryReservationManager& operator=(
      const FakeBoundedMemoryReservationManager&) = delete;

  bool TryAdditionalReserve(size_t size) override {
    if (size == 0 || size > max_bytes_ - reserved_bytes_) {
      if (reset_on_failure_) {
        reserved_bytes_ = 0;
      }
      return false;
    }
    reserved_bytes_ += size;
    return true;
  }

  size_t reserved_bytes() const { return reserved_bytes_; }

 private:
  size_t max_bytes_;
  bool reset_on_failure_;
  size_t reserved_bytes_ = 0;
};

}  // namespace postgres_translator

#endif  // SHIMS_FAKE_BOUNDED_MEMORY_RESERVATION_MANAGER_H_
