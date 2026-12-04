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

#include "third_party/spanner_pg/datatypes/extended/pg_jsonb_type.h"

#include <compare>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "google/spanner/v1/type.pb.h"
#include "absl/log/absl_log.h"
#include "googlesql/public/language_options.h"
#include "googlesql/public/options.pb.h"
#include "googlesql/public/strings.h"
#include "googlesql/public/type.h"
#include "googlesql/public/type.pb.h"
#include "googlesql/public/types/extended_type.h"
#include "googlesql/public/types/value_equality_check_options.h"
#include "googlesql/public/value.h"
#include "googlesql/public/value_content.h"
#include "absl/flags/flag.h"
#include "absl/hash/hash.h"
#include "absl/log/check.h"
#include "absl/log/log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/cord.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "third_party/spanner_pg/datatypes/common/jsonb/jsonb_value.h"
#include "third_party/spanner_pg/datatypes/extended/spanner_extended_type.h"
#include "third_party/spanner_pg/interface/pg_arena.h"
#include "third_party/spanner_pg/interface/pg_arena_factory.h"
#include "googlesql/base/compact_reference_counted.h"
#include "googlesql/base/ret_check.h"
#include "googlesql/base/status_builder.h"
#include "googlesql/base/status_macros.h"

namespace {
constexpr absl::string_view kNestedMemoryReservationHoldersError =
    "Nesting MemoryReservationHolders is not supported";

template <typename F>
auto WithFlat(const absl::Cord& c, F f) {
  if (auto flat = c.TryFlat()) return f(*flat);
  return f(absl::string_view(std::string(c)));
}
}  // namespace

namespace postgres_translator::spangres {
namespace datatypes {

using ExtendedType = ::googlesql::ExtendedType;
using LanguageOptions = ::googlesql::LanguageOptions;
using ProductMode = ::googlesql::ProductMode;
using Type = ::googlesql::Type;
using TypeParameters = ::googlesql::TypeParameters;
using TypeParameterValue = ::googlesql::TypeParameterValue;
using TypeProto = ::googlesql::TypeProto;
using ValueContent = ::googlesql::ValueContent;
using ValueProto = ::googlesql::ValueProto;
using postgres_translator::spangres::datatypes::common::jsonb::ParseJsonb;
using postgres_translator::spangres::datatypes::common::jsonb::PgJsonbValue;
using postgres_translator::spangres::datatypes::common::jsonb::TreeNode;
using TypeAnnotationCode = ::google::spanner::v1::TypeAnnotationCode;

using absl::StrAppend;
using absl::StrCat;
using googlesql_base::refcount::CompactReferenceCounted;

namespace {

absl::StatusOr<std::unique_ptr<postgres_translator::interfaces::PGArena>>
CreatePgArenaIfNeeded() {
  auto arena = postgres_translator::interfaces::CreatePGArena(nullptr);
  if (!arena.ok() &&
      arena.status().message() == kNestedMemoryReservationHoldersError) {
    return nullptr;
  }
  return arena;
}

absl::StatusOr<PgJsonbValue> ParsePgJsonbCord(
    const absl::Cord& cord, std::vector<std::unique_ptr<TreeNode>>* nodes) {
  return WithFlat(
      cord, [&](absl::string_view sv) -> absl::StatusOr<PgJsonbValue> {
        return PgJsonbValue::Parse(sv, nodes);
      });
}

}  // namespace

// PgJsonbRef is ref counted wrapper around an normalized pg_jsonb value
class PgJsonbRef final : public CompactReferenceCounted<PgJsonbRef> {
 public:
  PgJsonbRef() {}
  explicit PgJsonbRef(absl::Cord normalized)
      : normalized_(std::move(normalized)) {}

  PgJsonbRef(const PgJsonbRef&) = delete;
  PgJsonbRef& operator=(const PgJsonbRef&) = delete;

  const absl::Cord& value() const { return normalized_; }

  uint64_t physical_byte_size() const {
    return sizeof(PgJsonbRef) + normalized_.size() * sizeof(char);
  }

 private:
  const absl::Cord normalized_;
};

class PgJsonbType : public SpannerExtendedType {
 public:
  PgJsonbType() : SpannerExtendedType(TypeAnnotationCode::PG_JSONB) {}

  bool SupportsOrdering(const LanguageOptions& unused,
                        std::string* unused_type_description) const override {
    return true;
  }

  bool SupportsEquality() const override { return true; }

  bool SupportsEquality(const LanguageOptions& unused) const override {
    return SupportsEquality();
  }

  std::string ShortTypeName(ProductMode unused) const override {
    return "PG.JSONB";
  }

  std::string TypeName(ProductMode unused) const override {
    return ShortTypeName(unused);
  }

  absl::StatusOr<TypeParameters> ValidateAndResolveTypeParameters(
      const std::vector<TypeParameterValue>& type_parameter_values,
      ProductMode mode) const override {
    return absl::InvalidArgumentError(StrCat(
        ShortTypeName(/*unused=*/mode), " does not support type parameters"));
  }

  absl::Status ValidateResolvedTypeParameters(
      const TypeParameters& type_parameters, ProductMode mode) const override {
    return absl::InvalidArgumentError(StrCat(
        ShortTypeName(/*unused=*/mode), " does not support type parameters"));
  }

 protected:
  absl::HashState HashTypeParameter(absl::HashState state) const override {
    return state;  // Type doesn't have parameters.
  }

  absl::Status SerializeToProtoAndDistinctFileDescriptorsImpl(
      const BuildFileDescriptorSetMapOptions& options, TypeProto* type_proto,
      FileDescriptorSetMap* file_descriptor_set_map) const override {
    type_proto->set_type_kind(googlesql::TypeKind::TYPE_EXTENDED);
    type_proto->set_extended_type_name(TypeName(googlesql::PRODUCT_EXTERNAL));
    return absl::OkStatus();
  }

  int64_t GetEstimatedOwnedMemoryBytesSize() const override {
    return sizeof(*this);
  }

 private:
  bool SupportsGroupingImpl(const LanguageOptions& language_options,
                            const Type** no_grouping_type) const override {
    if (no_grouping_type != nullptr) {
      *no_grouping_type = nullptr;
    }
    return true;
  }

  bool SupportsPartitioningImpl(
      const LanguageOptions& language_options,
      const Type** no_partitioning_type) const override {
    if (no_partitioning_type != nullptr) {
      *no_partitioning_type = nullptr;
    }
    return true;
  }

  bool EqualsForSameKind(const Type* that, bool equivalent) const override {
    return that == this;
  }

  void DebugStringImpl(bool details, TypeOrStringVector* stack,
                       std::string* debug_string) const override {
    StrAppend(debug_string,
              ShortTypeName(/*unused=*/googlesql::PRODUCT_EXTERNAL));
  }

  void CopyValueContent(const ValueContent& from,
                        ValueContent* to) const override {
    from.GetAs<CompactReferenceCounted<PgJsonbRef>*>()->Ref();
    *to = from;
  }

  void ClearValueContent(const ValueContent& value) const override {
    value.GetAs<CompactReferenceCounted<PgJsonbRef>*>()->Unref();
  }

  // Compares two normalized PG.JSONB values following PostgreSQL
  // `compareJsonbContainers` rules. Returns an error if the PG memory context
  // arena can't be set up or if a value can't be parsed.
  absl::StatusOr<std::partial_ordering> CompareValueContent(
      const ValueContent& x, const ValueContent& y) const {
    const absl::Cord& x_cord = x.GetAs<PgJsonbRef*>()->value();
    const absl::Cord& y_cord = y.GetAs<PgJsonbRef*>()->value();
    if (x_cord.Compare(y_cord) == 0) {
      return std::partial_ordering::equivalent;
    }

    // Set up the memory context arena, which is required when ordering numeric
    // values. If the arena setup fails and it isn't because the arena has
    // already been set up, return the error. `arena` must stay alive until the
    // comparison below is done.
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::unique_ptr<postgres_translator::interfaces::PGArena> arena,
        CreatePgArenaIfNeeded());

    std::vector<std::unique_ptr<TreeNode>> x_nodes;
    std::vector<std::unique_ptr<TreeNode>> y_nodes;
    GOOGLESQL_ASSIGN_OR_RETURN(PgJsonbValue x_jsonb, ParsePgJsonbCord(x_cord, &x_nodes));
    GOOGLESQL_ASSIGN_OR_RETURN(PgJsonbValue y_jsonb, ParsePgJsonbCord(y_cord, &y_nodes));
    return x_jsonb <=> y_jsonb;
  }

  bool ValueContentEquals(
      const ValueContent& x, const ValueContent& y,
      const googlesql::ValueEqualityCheckOptions& options) const override {
    absl::StatusOr<std::partial_ordering> comparison_result =
        CompareValueContent(x, y);
    if (!comparison_result.ok()) {
      ABSL_LOG(ERROR) << "PG.JSONB Comparison failed. Status: "
                            << comparison_result.status();
      return false;
    }
    return std::is_eq(*comparison_result);
  }

  bool ValueContentLess(const ValueContent& x, const ValueContent& y,
                        const Type* other_type) const override {
    absl::StatusOr<std::partial_ordering> comparison_result =
        CompareValueContent(x, y);
    if (!comparison_result.ok()) {
      ABSL_LOG(ERROR) << "PG.JSONB Comparison failed. Status: "
                            << comparison_result.status();
      return false;
    }
    return std::is_lt(*comparison_result);
  }

  uint64_t GetValueContentExternallyAllocatedByteSize(
      const ValueContent& value) const override {
    return value.GetAs<PgJsonbRef*>()->physical_byte_size();
  }

  absl::HashState HashValueContent(const ValueContent& value,
                                   absl::HashState state) const override {
    const absl::Cord& cord = value.GetAs<PgJsonbRef*>()->value();

    auto arena = CreatePgArenaIfNeeded();
    if (!arena.ok()) {
      return absl::HashState::combine(std::move(state), cord);
    }

    std::vector<std::unique_ptr<TreeNode>> nodes;
    absl::StatusOr<PgJsonbValue> jsonb = ParsePgJsonbCord(cord, &nodes);
    if (!jsonb.ok()) {
      return absl::HashState::combine(std::move(state), cord);
    }

    return jsonb->HashValue(std::move(state));
  }

  std::string FormatValueContent(
      const ValueContent& value,
      const FormatValueContentOptions& options) const override {
    const std::string normalized_jsonb =
        std::string(value.GetAs<PgJsonbRef*>()->value());
    if (options.mode == FormatValueContentOptions::Mode::kSQLLiteral ||
        options.mode == FormatValueContentOptions::Mode::kSQLExpression) {
      return StrCat("CAST(",
                    googlesql::ToSingleQuotedStringLiteral(normalized_jsonb),
                    " AS PG.JSONB)");
    }
    return normalized_jsonb;
  }

  absl::Status SerializeValueContent(const ValueContent& value,
                                     ValueProto* value_proto) const override {
    return absl::InvalidArgumentError(
        StrCat(ShortTypeName(/*unused=*/googlesql::PRODUCT_EXTERNAL),
               " does not support serializing value content."));
  }

  absl::Status DeserializeValueContent(const ValueProto& value_proto,
                                       ValueContent* value) const override {
    return absl::InvalidArgumentError(
        StrCat(ShortTypeName(/*unused=*/googlesql::PRODUCT_EXTERNAL),
               " does not support deserializing value content."));
  }
};

const SpannerExtendedType* GetPgJsonbType() {
  static PgJsonbType* s_pg_jsonb_type = new PgJsonbType();
  return s_pg_jsonb_type;
}

const googlesql::ArrayType* GetPgJsonbArrayType() {
  static const googlesql::ArrayType* s_pg_jsonb_arr_type = []() {
    const googlesql::ArrayType* pg_jsonb_array_type = nullptr;
    ABSL_CHECK_OK(GetTypeFactory()->MakeArrayType(GetPgJsonbType(),
                                             &pg_jsonb_array_type));
    return pg_jsonb_array_type;
  }();
  return s_pg_jsonb_arr_type;
}

absl::StatusOr<googlesql::Value> CreatePgJsonbValue(
    absl::string_view denormalized_jsonb) {
  GOOGLESQL_ASSIGN_OR_RETURN(absl::Cord jsonb, ParseJsonb(denormalized_jsonb));
  return CreatePgJsonbValueFromNormalized(jsonb);
}

absl::StatusOr<googlesql::Value> CreatePgJsonbValueWithMemoryContext(
    absl::string_view jsonb_string) {
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<postgres_translator::interfaces::PGArena> pg_arena,
      postgres_translator::interfaces::CreatePGArena(nullptr));
  return spangres::datatypes::CreatePgJsonbValue(jsonb_string);
}

googlesql::Value CreatePgJsonbValueFromNormalized(
    const absl::Cord& normalized_jsonb) {
  return googlesql::Value::Extended(
      GetPgJsonbType(),
      googlesql::ValueContent::Create(new PgJsonbRef(normalized_jsonb)));
}

absl::StatusOr<absl::Cord> GetPgJsonbNormalizedValue(
    const googlesql::Value& value) {
  GOOGLESQL_RET_CHECK(!value.is_null());
  GOOGLESQL_RET_CHECK(value.type() == GetPgJsonbType());
  return value.extended_value().GetAs<PgJsonbRef*>()->value();
}

}  // namespace datatypes
}  // namespace postgres_translator::spangres
