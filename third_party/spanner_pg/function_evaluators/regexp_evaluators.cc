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

#include "third_party/spanner_pg/interface/regexp_evaluators.h"

#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "third_party/spanner_pg/postgres_includes/all.h"
#include "third_party/spanner_pg/shims/error_shim.h"
#include "third_party/spanner_pg/src/backend/catalog/pg_type_d.h"
#include "third_party/spanner_pg/src/backend/utils/fmgroids.h"
#include "third_party/spanner_pg/src/spangres/memory_cc.h"
#include "googlesql/base/status_macros.h"

namespace postgres_translator::function_evaluators {
namespace {

// Validates a 1-D output array and reserves the C++ output vector's memory
// (element slots plus serialized varlena payload) in O(1) against the active
// thread's MemoryReservationManager before copying elements.
template <typename ElemType>
absl::StatusOr<std::unique_ptr<std::vector<ElemType>>>
ReserveOutputVectorForArray(ArrayType* array, absl::string_view error_message) {
  if (array == nullptr) {
    return absl::InternalError("input array is null");
  }
  if (ARR_NDIM(array) == 0) {
    return std::make_unique<std::vector<ElemType>>();
  }
  if (ARR_NDIM(array) != 1) {
    return absl::InternalError("unsupported multi-dimensional array");
  }
  if (ARR_LBOUND(array)[0] != 1) {
    return absl::InternalError("invalid lower bound for array");
  }
  const int num_elements = ARR_DIMS(array)[0];
  if (num_elements <= 0) {
    return std::make_unique<std::vector<ElemType>>();
  }
  const size_t bytes = static_cast<size_t>(num_elements) * sizeof(ElemType) +
                       VARSIZE_ANY_EXHDR(array);
  if (thread_memory_reservation != nullptr &&
      !thread_memory_reservation->TryAdditionalReserve(bytes)) {
    return absl::ResourceExhaustedError(error_message);
  }
  auto result = std::make_unique<std::vector<ElemType>>();
  result->reserve(num_elements);
  return result;
}

}  // namespace

inline constexpr Datum kNullDatum = 0;

void CleanupRegexCache() { CleanupCompiledRegexCache(); }

static absl::StatusOr<std::unique_ptr<std::vector<std::string>>>
RegexpSplitToArray(absl::string_view string, absl::string_view pattern,
                   std::optional<absl::string_view> flags) {
  GOOGLESQL_ASSIGN_OR_RETURN(
      Datum string_in_datum,
      CheckedPgStringToDatum(std::string(string).c_str(), TEXTOID));
  GOOGLESQL_ASSIGN_OR_RETURN(
      Datum pattern_in_datum,
      CheckedPgStringToDatum(std::string(pattern).c_str(), TEXTOID));

  Datum matches_datum;
  if (flags.has_value()) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        Datum flags_in_datum,
        CheckedPgStringToDatum(std::string(flags.value()).c_str(), TEXTOID));
    GOOGLESQL_ASSIGN_OR_RETURN(matches_datum,
                     postgres_translator::CheckedOidFunctionCall3(
                         F_REGEXP_SPLIT_TO_ARRAY_TEXT_TEXT_TEXT,
                         string_in_datum, pattern_in_datum, flags_in_datum));
  } else {
    GOOGLESQL_ASSIGN_OR_RETURN(matches_datum,
                     postgres_translator::CheckedOidFunctionCall2(
                         F_REGEXP_SPLIT_TO_ARRAY_TEXT_TEXT, string_in_datum,
                         pattern_in_datum));
  }

  GOOGLESQL_ASSIGN_OR_RETURN(ArrayType * matches_array,
                   CheckedPgDatumGetArrayTypeP(matches_datum));
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<std::vector<std::string>> result,
      ReserveOutputVectorForArray<std::string>(
          matches_array, "Memory limit exceeded during regexp_split_to_array"));
  if (ARR_NDIM(matches_array) == 0 || ARR_DIMS(matches_array)[0] <= 0) {
    return result;
  }

  GOOGLESQL_ASSIGN_OR_RETURN(ArrayIterator it,
                   CheckedPgArrayCreateIterator(matches_array, /*slice_ndim=*/0,
                                                /*mstate=*/nullptr));
  Datum element;
  bool is_null;
  GOOGLESQL_ASSIGN_OR_RETURN(bool has_next,
                   CheckedPgArrayIterate(it, &element, &is_null));
  while (has_next) {
    if (is_null) {
      return absl::InternalError("null match when trying to split array");
    }
    GOOGLESQL_ASSIGN_OR_RETURN(char* value, CheckedPgTextDatumGetCString(element));
    result->emplace_back(value);
    pfree(value);

    GOOGLESQL_ASSIGN_OR_RETURN(has_next, CheckedPgArrayIterate(it, &element, &is_null));
  }
  return result;
}

absl::StatusOr<std::unique_ptr<std::vector<std::string>>> RegexpSplitToArray(
    absl::string_view string, absl::string_view pattern) {
  return RegexpSplitToArray(string, pattern, /*flags=*/std::nullopt);
}

absl::StatusOr<std::unique_ptr<std::vector<std::string>>> RegexpSplitToArray(
    absl::string_view string, absl::string_view pattern,
    absl::string_view flags) {
  return RegexpSplitToArray(string, pattern, std::make_optional(flags));
}

static absl::StatusOr<std::unique_ptr<std::vector<std::optional<std::string>>>>
RegexpMatch(absl::string_view string, absl::string_view pattern,
            std::optional<absl::string_view> flags) {
  GOOGLESQL_ASSIGN_OR_RETURN(
      Datum string_in_datum,
      CheckedPgStringToDatum(std::string(string).c_str(), TEXTOID));
  GOOGLESQL_ASSIGN_OR_RETURN(
      Datum pattern_in_datum,
      CheckedPgStringToDatum(std::string(pattern).c_str(), TEXTOID));

  Datum matches_datum;
  if (flags.has_value()) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        Datum flags_in_datum,
        CheckedPgStringToDatum(std::string(flags.value()).c_str(), TEXTOID));
    GOOGLESQL_ASSIGN_OR_RETURN(matches_datum,
                     postgres_translator::CheckedNullableOidFunctionCall3(
                         F_REGEXP_MATCH_TEXT_TEXT_TEXT, string_in_datum,
                         pattern_in_datum, flags_in_datum));
  } else {
    GOOGLESQL_ASSIGN_OR_RETURN(
        matches_datum,
        postgres_translator::CheckedNullableOidFunctionCall2(
            F_REGEXP_MATCH_TEXT_TEXT, string_in_datum, pattern_in_datum));
  }
  if (matches_datum == kNullDatum) {
    return nullptr;
  }

  GOOGLESQL_ASSIGN_OR_RETURN(ArrayType * matches_array,
                   CheckedPgDatumGetArrayTypeP(matches_datum));
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::unique_ptr<std::vector<std::optional<std::string>>> result,
      ReserveOutputVectorForArray<std::optional<std::string>>(
          matches_array, "Memory limit exceeded during regexp_match"));
  if (ARR_NDIM(matches_array) == 0 || ARR_DIMS(matches_array)[0] <= 0) {
    return result;
  }

  GOOGLESQL_ASSIGN_OR_RETURN(ArrayIterator it,
                   CheckedPgArrayCreateIterator(matches_array, /*slice_ndim=*/0,
                                                /*mstate=*/nullptr));
  Datum element;
  bool is_null;
  GOOGLESQL_ASSIGN_OR_RETURN(bool has_next,
                   CheckedPgArrayIterate(it, &element, &is_null));
  while (has_next) {
    if (is_null) {
      result->emplace_back(std::nullopt);
    } else {
      GOOGLESQL_ASSIGN_OR_RETURN(char* value, CheckedPgTextDatumGetCString(element));
      result->emplace_back(std::in_place, value);
      pfree(value);
    }

    GOOGLESQL_ASSIGN_OR_RETURN(has_next, CheckedPgArrayIterate(it, &element, &is_null));
  }
  return result;
}

absl::StatusOr<std::unique_ptr<std::vector<std::optional<std::string>>>>
RegexpMatch(absl::string_view string, absl::string_view pattern) {
  return RegexpMatch(string, pattern, /*flags=*/std::nullopt);
}

absl::StatusOr<std::unique_ptr<std::vector<std::optional<std::string>>>>
RegexpMatch(absl::string_view string, absl::string_view pattern,
            absl::string_view flags) {
  return RegexpMatch(string, pattern, std::make_optional(flags));
}

absl::StatusOr<bool> Textregexeq(absl::string_view string,
                                 absl::string_view pattern) {
  GOOGLESQL_ASSIGN_OR_RETURN(
      Datum string_in_datum,
      CheckedPgStringToDatum(std::string(string).c_str(), TEXTOID));
  GOOGLESQL_ASSIGN_OR_RETURN(
      Datum pattern_in_datum,
      CheckedPgStringToDatum(std::string(pattern).c_str(), TEXTOID));

  GOOGLESQL_ASSIGN_OR_RETURN(Datum result_datum,
                   postgres_translator::CheckedOidFunctionCall2(
                       F_TEXTREGEXEQ, string_in_datum, pattern_in_datum));

  return DatumGetBool(result_datum);
}

absl::StatusOr<bool> Textregexne(absl::string_view string,
                                 absl::string_view pattern) {
  GOOGLESQL_ASSIGN_OR_RETURN(
      Datum string_in_datum,
      CheckedPgStringToDatum(std::string(string).c_str(), TEXTOID));
  GOOGLESQL_ASSIGN_OR_RETURN(
      Datum pattern_in_datum,
      CheckedPgStringToDatum(std::string(pattern).c_str(), TEXTOID));

  // The PostgreSQL function returns true if there was no match
  GOOGLESQL_ASSIGN_OR_RETURN(Datum is_no_match,
                   postgres_translator::CheckedOidFunctionCall2(
                       F_TEXTREGEXNE, string_in_datum, pattern_in_datum));

  return DatumGetBool(is_no_match);
}

absl::StatusOr<bool> Texticlike(absl::string_view string,
                                absl::string_view pattern) {
  GOOGLESQL_ASSIGN_OR_RETURN(
      Datum string_in_datum,
      CheckedPgStringToDatum(std::string(string).c_str(), TEXTOID));
  GOOGLESQL_ASSIGN_OR_RETURN(
      Datum pattern_in_datum,
      CheckedPgStringToDatum(std::string(pattern).c_str(), TEXTOID));

  GOOGLESQL_ASSIGN_OR_RETURN(Datum result_datum,
                   postgres_translator::CheckedOidFunctionCall2(
                       F_TEXTICLIKE, string_in_datum, pattern_in_datum));

  return DatumGetBool(result_datum);
}

absl::StatusOr<bool> Texticnlike(absl::string_view string,
                                 absl::string_view pattern) {
  GOOGLESQL_ASSIGN_OR_RETURN(
      Datum string_in_datum,
      CheckedPgStringToDatum(std::string(string).c_str(), TEXTOID));
  GOOGLESQL_ASSIGN_OR_RETURN(
      Datum pattern_in_datum,
      CheckedPgStringToDatum(std::string(pattern).c_str(), TEXTOID));

  GOOGLESQL_ASSIGN_OR_RETURN(Datum result_datum,
                   postgres_translator::CheckedOidFunctionCall2(
                       F_TEXTICNLIKE, string_in_datum, pattern_in_datum));

  return DatumGetBool(result_datum);
}

absl::StatusOr<std::unique_ptr<std::string>> Textregexsubstr(
    absl::string_view string, absl::string_view pattern) {
  GOOGLESQL_ASSIGN_OR_RETURN(
      Datum string_in_datum,
      CheckedPgStringToDatum(std::string(string).c_str(), TEXTOID));
  GOOGLESQL_ASSIGN_OR_RETURN(
      Datum pattern_in_datum,
      CheckedPgStringToDatum(std::string(pattern).c_str(), TEXTOID));

  GOOGLESQL_ASSIGN_OR_RETURN(
      Datum substring_datum,
      postgres_translator::CheckedNullableOidFunctionCall2(
          F_SUBSTRING_TEXT_TEXT, string_in_datum, pattern_in_datum));

  if (substring_datum == kNullDatum) {
    return nullptr;
  }
  GOOGLESQL_ASSIGN_OR_RETURN(char* substring,
                   CheckedPgTextDatumGetCString(substring_datum));
  return std::make_unique<std::string>(substring);
}

absl::StatusOr<std::string> Textregexreplace(
    absl::string_view source, absl::string_view pattern,
    absl::string_view replacement, std::optional<absl::string_view> flags) {
  GOOGLESQL_ASSIGN_OR_RETURN(
      Datum source_in_datum,
      CheckedPgStringToDatum(std::string(source).c_str(), TEXTOID));
  GOOGLESQL_ASSIGN_OR_RETURN(
      Datum pattern_in_datum,
      CheckedPgStringToDatum(std::string(pattern).c_str(), TEXTOID));
  GOOGLESQL_ASSIGN_OR_RETURN(
      Datum replacement_in_datum,
      CheckedPgStringToDatum(std::string(replacement).c_str(), TEXTOID));

  Datum result_datum;
  if (flags) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        Datum flags_in_datum,
        CheckedPgStringToDatum(std::string(flags.value()).c_str(), TEXTOID));
    GOOGLESQL_ASSIGN_OR_RETURN(result_datum, postgres_translator::CheckedOidFunctionCall4(
                                       F_REGEXP_REPLACE_TEXT_TEXT_TEXT_TEXT,
                                       source_in_datum, pattern_in_datum,
                                       replacement_in_datum, flags_in_datum));
  } else {
    GOOGLESQL_ASSIGN_OR_RETURN(result_datum,
                     postgres_translator::CheckedOidFunctionCall3(
                         F_REGEXP_REPLACE_TEXT_TEXT_TEXT, source_in_datum,
                         pattern_in_datum, replacement_in_datum));
  }
  return CheckedPgTextDatumGetCString(result_datum);
}

}  // namespace postgres_translator::function_evaluators
