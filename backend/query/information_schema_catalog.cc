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

#include "backend/query/information_schema_catalog.h"

#include <algorithm>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "google/spanner/admin/database/v1/common.pb.h"
#include "googlesql/public/catalog.h"
#include "googlesql/public/simple_catalog.h"
#include "googlesql/public/types/type.h"
#include "googlesql/public/types/type_factory.h"
#include "googlesql/public/value.h"
#include "absl/base/no_destructor.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/log/check.h"
#include "absl/status/statusor.h"
#include "absl/strings/ascii.h"
#include "absl/strings/cord.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "absl/strings/string_view.h"
#include "absl/strings/strip.h"
#include "backend/common/utils.h"
#include "backend/query/analyzer_options.h"
#include "backend/query/info_schema_columns_metadata_values.h"
#include "backend/query/spanner_sys_catalog.h"
#include "backend/query/tables_from_metadata.h"
#include "backend/schema/catalog/change_stream.h"
#include "backend/schema/catalog/column.h"
#include "backend/schema/catalog/foreign_key.h"
#include "backend/schema/catalog/locality_group.h"
#include "backend/schema/catalog/model.h"
#include "backend/schema/catalog/placement.h"
#include "backend/schema/catalog/property_graph.h"
#include "backend/schema/catalog/queue.h"
#include "backend/schema/catalog/schema.h"
#include "backend/schema/catalog/sequence.h"
#include "backend/schema/ddl/operations.pb.h"
#include "backend/schema/parser/ddl_parser.h"
#include "backend/schema/printer/print_ddl.h"
#include "backend/schema/updater/ddl_type_conversion.h"
#include "common/constants.h"
#include "third_party/spanner_pg/catalog/spangres_type.h"
#include "third_party/spanner_pg/ddl/spangres_direct_schema_printer_impl.h"
#include "third_party/spanner_pg/ddl/spangres_schema_printer.h"
#include "google/protobuf/descriptor.h"
#include "google/protobuf/util/json_util.h"

namespace google {
namespace spanner {
namespace emulator {
namespace backend {

namespace {

using ::google::spanner::admin::database::v1::DatabaseDialect;
using ::googlesql::Value;
using ::googlesql::types::BoolType;
using ::googlesql::types::Int64Type;
using ::googlesql::types::StringType;
using ::googlesql::values::Bool;
using ::googlesql::values::Int64;
using ::googlesql::values::Json;
using googlesql::values::NullBytes;
using ::googlesql::values::NullInt64;
using ::googlesql::values::NullString;
using ::googlesql::values::String;
using ::googlesql::values::Timestamp;

static constexpr char kInformationSchema[] = "INFORMATION_SCHEMA";
static constexpr char kCatalogName[] = "CATALOG_NAME";
static constexpr char kTableCatalog[] = "TABLE_CATALOG";
static constexpr char kTableSchema[] = "TABLE_SCHEMA";
static constexpr char kTableName[] = "TABLE_NAME";
static constexpr char kColumnName[] = "COLUMN_NAME";
static constexpr char kOrdinalPosition[] = "ORDINAL_POSITION";
static constexpr char kColumnDefault[] = "COLUMN_DEFAULT";
static constexpr char kDataType[] = "DATA_TYPE";
static constexpr char kIsNullable[] = "IS_NULLABLE";
static constexpr char kIsHidden[] = "IS_HIDDEN";
static constexpr char kSpannerType[] = "SPANNER_TYPE";
static constexpr char kIsGenerated[] = "IS_GENERATED";
static constexpr char kIsStored[] = "IS_STORED";
static constexpr char kGenerationExpression[] = "GENERATION_EXPRESSION";
static constexpr char kOnUpdateExpression[] = "ON_UPDATE_EXPRESSION";
static constexpr char kIsIdentity[] = "IS_IDENTITY";
static constexpr char kIdentityGeneration[] = "IDENTITY_GENERATION";
static constexpr char kIdentityKind[] = "IDENTITY_KIND";
static constexpr char kBitReversedPositiveSequence[] =
    "BIT_REVERSED_POSITIVE_SEQUENCE";
static constexpr char kIdentityStartWithCounter[] =
    "IDENTITY_START_WITH_COUNTER";
static constexpr char kIdentitySkipRangeMin[] = "IDENTITY_SKIP_RANGE_MIN";
static constexpr char kIdentitySkipRangeMax[] = "IDENTITY_SKIP_RANGE_MAX";
static constexpr char kSpannerState[] = "SPANNER_STATE";
static constexpr char kColumns[] = "COLUMNS";
static constexpr char kSchemaName[] = "SCHEMA_NAME";
static constexpr char kSchemata[] = "SCHEMATA";
static constexpr char kProtoBundle[] = "PROTO_BUNDLE";
static constexpr char kSequences[] = "SEQUENCES";
static constexpr char kSequenceOptions[] = "SEQUENCE_OPTIONS";
static constexpr char kSpannerStatistics[] = "SPANNER_STATISTICS";
static constexpr char kPGCatalog[] = "PG_CATALOG";
static constexpr char kDatabaseOptions[] = "DATABASE_OPTIONS";
static constexpr char kOptionName[] = "OPTION_NAME";
static constexpr char kOptionType[] = "OPTION_TYPE";
static constexpr char kOptionValue[] = "OPTION_VALUE";
static constexpr char kTableType[] = "TABLE_TYPE";
static constexpr char kParentTableName[] = "PARENT_TABLE_NAME";
static constexpr char kOnDeleteAction[] = "ON_DELETE_ACTION";
static constexpr char kRowDeletionPolicyExpression[] =
    "ROW_DELETION_POLICY_EXPRESSION";
static constexpr char kTables[] = "TABLES";
static constexpr char kDatabaseDialect[] = "database_dialect";
static constexpr char kString[] = "STRING";
static constexpr char kStringMax[] = "STRING(MAX)";
static constexpr char kCharacterVarying[] = "character varying";
static constexpr char kPublic[] = "public";
static constexpr char kBaseTable[] = "BASE TABLE";
static constexpr char kQueue[] = "QUEUE";
static constexpr char kCommitted[] = "COMMITTED";
static constexpr char kInterleaveType[] = "INTERLEAVE_TYPE";
static constexpr char kInParent[] = "IN PARENT";
static constexpr char kIn[] = "IN";
static constexpr char kView[] = "VIEW";
static constexpr char kYes[] = "YES";
static constexpr char kNo[] = "NO";
static constexpr char kNone[] = "NONE";
static constexpr char kAlways[] = "ALWAYS";
static constexpr char kByDefault[] = "BY DEFAULT";
static constexpr char kNever[] = "NEVER";
static constexpr char kPrimary_Key[] = "PRIMARY_KEY";
static constexpr char kPrimaryKey[] = "PRIMARY KEY";
static constexpr char kColumnColumnUsage[] = "COLUMN_COLUMN_USAGE";
static constexpr char kDepenentColumn[] = "DEPENDENT_COLUMN";
static constexpr char kIndexes[] = "INDEXES";
static constexpr char kIndex[] = "INDEX";
static constexpr char kVectorIndex[] = "VECTOR";
static constexpr char kScaNNIndex[] = "ScaNN";
static constexpr char kSearchIndex[] = "SEARCH";
static constexpr char kIndexName[] = "INDEX_NAME";
static constexpr char kIndexType[] = "INDEX_TYPE";
static constexpr char kIsUnique[] = "IS_UNIQUE";
static constexpr char kIsNullFiltered[] = "IS_NULL_FILTERED";
static constexpr char kIndexState[] = "INDEX_STATE";
static constexpr char kSpannerIsManaged[] = "SPANNER_IS_MANAGED";
static constexpr char kReadWrite[] = "READ_WRITE";
static constexpr char kColumnOrdering[] = "COLUMN_ORDERING";
static constexpr char kConstraintCatalog[] = "CONSTRAINT_CATALOG";
static constexpr char kConstraintSchema[] = "CONSTRAINT_SCHEMA";
static constexpr char kConstraintName[] = "CONSTRAINT_NAME";
static constexpr char kCheckClause[] = "CHECK_CLAUSE";
static constexpr char kDesc[] = "DESC";
static constexpr char kAsc[] = "ASC";
static constexpr char kAscNullsFirst[] = "ASC NULLS FIRST";
static constexpr char kDescNullsLast[] = "DESC NULLS LAST";
static constexpr char kAllowCommitTimestamp[] = "allow_commit_timestamp";
static constexpr char kSpannerCommitTimestamp[] = "spanner.commit_timestamp";
static constexpr char kBool[] = "BOOL";
static constexpr char kBoolean[] = "boolean";
static constexpr char kTrue[] = "TRUE";
static constexpr char kFalse[] = "FALSE";
static constexpr char kConstraintType[] = "CONSTRAINT_TYPE";
static constexpr char kIsDeferrable[] = "IS_DEFERRABLE";
static constexpr char kInitiallyDeferred[] = "INITIALLY_DEFERRED";
static constexpr char kEnforced[] = "ENFORCED";
static constexpr char kCheck[] = "CHECK";
static constexpr char kColumnOptions[] = "COLUMN_OPTIONS";
static constexpr char kUnique[] = "UNIQUE";
static constexpr char kForeignKey[] = "FOREIGN KEY";
static constexpr char kIndexColumns[] = "INDEX_COLUMNS";
static constexpr char kTableConstraints[] = "TABLE_CONSTRAINTS";
static constexpr char kCheckConstraints[] = "CHECK_CONSTRAINTS";
static constexpr char kConstraintTableUsage[] = "CONSTRAINT_TABLE_USAGE";
static constexpr char kReferentialConstraints[] = "REFERENTIAL_CONSTRAINTS";
static constexpr char kUniqueConstraintCatalog[] = "UNIQUE_CONSTRAINT_CATALOG";
static constexpr char kUniqueConstraintSchema[] = "UNIQUE_CONSTRAINT_SCHEMA";
static constexpr char kUniqueConstraintName[] = "UNIQUE_CONSTRAINT_NAME";
static constexpr char kMatchOption[] = "MATCH_OPTION";
static constexpr char kUpdateRule[] = "UPDATE_RULE";
static constexpr char kDeleteRule[] = "DELETE_RULE";
static constexpr char kSimple[] = "SIMPLE";
static constexpr char kNoAction[] = "NO ACTION";
static constexpr char kCascade[] = "CASCADE";
static constexpr char kSetNull[] = "SET NULL";
static constexpr char kKeyColumnUsage[] = "KEY_COLUMN_USAGE";
static constexpr char kConstraintColumnUsage[] = "CONSTRAINT_COLUMN_USAGE";
static constexpr char kPositionInUniqueConstraint[] =
    "POSITION_IN_UNIQUE_CONSTRAINT";
static constexpr char kViews[] = "VIEWS";
static constexpr char kViewDefinition[] = "VIEW_DEFINITION";
static constexpr char kSecurityType[] = "SECURITY_TYPE";
static constexpr char kCharacterMaximumLength[] = "CHARACTER_MAXIMUM_LENGTH";
static constexpr char kNumericPrecision[] = "NUMERIC_PRECISION";
static constexpr char kNumericPrecisionRadix[] = "NUMERIC_PRECISION_RADIX";
static constexpr char kNumericScale[] = "NUMERIC_SCALE";
static constexpr char kChangeStreams[] = "CHANGE_STREAMS";
static constexpr char kChangeStreamTables[] = "CHANGE_STREAM_TABLES";
static constexpr char kChangeStreamColumns[] = "CHANGE_STREAM_COLUMNS";
static constexpr char kChangeStreamOptions[] = "CHANGE_STREAM_OPTIONS";
static constexpr char kModels[] = "MODELS";
static constexpr char kModelOptions[] = "MODEL_OPTIONS";
static constexpr char kModelColumns[] = "MODEL_COLUMNS";
static constexpr char kModelColumnOptions[] = "MODEL_COLUMN_OPTIONS";
static constexpr char kLocalityGroupOptions[] = "LOCALITY_GROUP_OPTIONS";
static constexpr char kLocalityGroup[] = "locality_group";
static constexpr char kPropertyGraphs[] = "PROPERTY_GRAPHS";
static constexpr char kPlacements[] = "PLACEMENTS";
static constexpr char kPlacementOptions[] = "PLACEMENT_OPTIONS";
static constexpr char kDefaultPlacementName[] = "default";

static int kFloatNumericPrecision = 24;
static int kDoubleNumericPrecision = 53;
static int kBigintNumericPrecision = 64;

// The radix for binary or decimal representation of a numeric value.
static int kBinaryRepresentedNumericPrecisionRadix = 2;
static int kDecimalRepresentedNumericPrecisionRadix = 10;

static const absl::NoDestructor<absl::flat_hash_set<std::string>>
    // For now, this is a set of tables that are created from metadata. Once the
    // migration to auto-create tables is complete, it'll be the tables from
    // https://cloud.google.com/spanner/docs/information-schema.
    kSupportedGSQLTables{{
        kChangeStreams,
        kChangeStreamColumns,
        kChangeStreamOptions,
        kChangeStreamTables,
        kCheckConstraints,
        kColumnColumnUsage,
        kColumnOptions,
        kColumns,
        kConstraintColumnUsage,
        kConstraintTableUsage,
        kDatabaseOptions,
        kIndexes,
        kIndexColumns,
        kKeyColumnUsage,
        kLocalityGroupOptions,
        kModels,
        kModelOptions,
        kModelColumns,
        kModelColumnOptions,
        kPlacements,
        kPlacementOptions,
        kReferentialConstraints,
        kSchemata,
        kSequences,
        kSequenceOptions,
        kSpannerStatistics,
        kTableConstraints,
        kTables,
        kViews,
        kPropertyGraphs,
    }};

static const absl::NoDestructor<absl::flat_hash_set<std::string>>
    // For now, this is a set of tables that are created from metadata. Once the
    // migration to auto-create tables is complete, it'll be the tables from
    // https://cloud.google.com/spanner/docs/information-schema-pg.
    kSupportedPGTables{{
        absl::AsciiStrToLower(kChangeStreams),
        absl::AsciiStrToLower(kChangeStreamColumns),
        absl::AsciiStrToLower(kChangeStreamOptions),
        absl::AsciiStrToLower(kChangeStreamTables),
        absl::AsciiStrToLower(kCheckConstraints),
        absl::AsciiStrToLower(kColumnColumnUsage),
        absl::AsciiStrToLower(kColumnOptions),
        absl::AsciiStrToLower(kColumns),
        absl::AsciiStrToLower(kConstraintColumnUsage),
        absl::AsciiStrToLower(kConstraintTableUsage),
        absl::AsciiStrToLower(kDatabaseOptions),
        absl::AsciiStrToLower(kIndexes),
        absl::AsciiStrToLower(kIndexColumns),
        absl::AsciiStrToLower(kKeyColumnUsage),
        absl::AsciiStrToLower(kPlacements),
        absl::AsciiStrToLower(kPlacementOptions),
        absl::AsciiStrToLower(kReferentialConstraints),
        absl::AsciiStrToLower(kLocalityGroupOptions),
        absl::AsciiStrToLower(kSchemata),
        absl::AsciiStrToLower(kSequences),
        absl::AsciiStrToLower(kSequenceOptions),
        absl::AsciiStrToLower(kSpannerStatistics),
        absl::AsciiStrToLower(kTableConstraints),
        absl::AsciiStrToLower(kTables),
        absl::AsciiStrToLower(kViews),
    }};

static const absl::NoDestructor<
    absl::flat_hash_map<googlesql::TypeKind, googlesql::Value>>
    kGSQLTypeKindToDefaultValue{{
        {googlesql::TypeKind::TYPE_STRING, String("")},
        {googlesql::TypeKind::TYPE_INT64, Int64(0)},
        {googlesql::TypeKind::TYPE_BOOL, Bool(false)},
        {googlesql::TypeKind::TYPE_TIMESTAMP, Timestamp(absl::UnixEpoch())},
    }};

bool IsNullable(const ColumnsMetaEntry& column) {
  return std::string(column.is_nullable) == kYes;
}

// Searches for a metadata entry from metadata_entries. Returns the iterator
// position to the entry if found, or the iterator end if not.
template <typename T>
typename std::vector<T>::const_iterator FindMetadata(
    const std::vector<T>& metadata_entries, const std::string& table_name,
    const std::string& column_name) {
  for (auto it = metadata_entries.cbegin(); it != metadata_entries.cend();
       ++it) {
    if (table_name == it->table_name && column_name == it->column_name)
      return it;
  }
  return metadata_entries.cend();
}

// Returns a reference to an information schema column's metadata. The column's
// metadata must exist; otherwise, the process crashes with a fatal message.
const ColumnsMetaEntry& GetColumnMetadata(const DatabaseDialect& dialect,
                                          const googlesql::Table* table,
                                          const googlesql::Column* column) {
  std::string error = "Missing metadata for column ";
  if (dialect == DatabaseDialect::POSTGRESQL) {
    std::string table_name = absl::AsciiStrToLower(table->Name());
    std::string column_name = absl::AsciiStrToLower(column->Name());
    auto m = FindMetadata(PGColumnsMetadata(), table_name, column_name);
    if (m == PGColumnsMetadata().end()) {
      ABSL_LOG(FATAL) << error << table_name << "." << column_name;
    }
    return *m;
  }

  auto m = FindMetadata(ColumnsMetadata(), table->Name(), column->Name());
  if (m == ColumnsMetadata().end()) {
    if (table->Name() == kSchemata && column->Name() == kProtoBundle) {
      // PROTO_BUNDLE is added dynamically to the SCHEMATA table and is not
      // present in the static ColumnsMetadata CSV. We return a hardcoded
      // metadata entry for it here.
      static const ColumnsMetaEntry kProtoBundleMetadata = {
          kSchemata, kProtoBundle, "YES", "PROTO<proto2.FileDescriptorSet>"};
      return kProtoBundleMetadata;
    }
    ABSL_LOG(FATAL) << error << table->Name() << "." << column->Name();
  }
  return *m;
}

// Returns a pointer to an information schema key column's metadata. Returns
// nullptr if not found.
const IndexColumnsMetaEntry* FindKeyColumnMetadata(
    const DatabaseDialect& dialect, const googlesql::Table* table,
    const googlesql::Column* column) {
  if (dialect == DatabaseDialect::POSTGRESQL) {
    auto m = FindMetadata(PGIndexColumnsMetadata(),
                          absl::AsciiStrToLower(table->Name()),
                          absl::AsciiStrToLower(column->Name()));
    return m == PGIndexColumnsMetadata().end() ? nullptr : &*m;
  } else {
    auto m =
        FindMetadata(IndexColumnsMetadata(), table->Name(), column->Name());
    return m == IndexColumnsMetadata().end() ? nullptr : &*m;
  }
}

template <typename T>
std::string PrimaryKeyName(const T* table) {
  return absl::StrCat("PK_", SDLObjectName::GetInSchemaName(table->Name()));
}

template <typename T, typename C>
std::string CheckNotNullName(const T* table, const C* column) {
  return absl::StrCat("CK_IS_NOT_NULL_",
                      SDLObjectName::GetInSchemaName(table->Name()), "_",
                      SDLObjectName::GetInSchemaName(column->Name()));
}

std::string CheckNotNullClause(absl::string_view column_name) {
  return absl::StrCat(column_name, " IS NOT NULL");
}

// If a foreign key uses the primary key for the referenced table as the
// referenced index, referenced_index() will return nullptr. In this case,
// construct the primary key index name from the table name for information
// schema purposes.
std::string ForeignKeyReferencedIndexName(const ForeignKey* foreign_key) {
  return foreign_key->referenced_index()
             ? std::string(SDLObjectName::GetInSchemaName(
                   foreign_key->referenced_index()->Name()))
             : PrimaryKeyName(foreign_key->referenced_table());
}

// Returns a table row of default values as key-values where the key is the
// column name and the value is the default value for that column type.
//
// Example: Given the following table schema:
//
// CREATE TABLE users(
//   user_id    INT64,
//   name       STRING(MAX),
//   verified   BOOL,
// ) PRIMARY KEY (user_id);
//
// this function will return the following key-value pairs:
//
// {
//   {"user_id", googlesql::values::Int64(0)},
//   {"name", googlesql::values::String("")},
//   {"verified", googlesql::values::Bool(false)},
// }
absl::flat_hash_map<std::string, googlesql::Value> GetColumnsWithDefault(
    const googlesql::Table* table) {
  absl::flat_hash_map<std::string, googlesql::Value> row;
  for (int i = 0; i < table->NumColumns(); ++i) {
    auto column = table->GetColumn(i);
    if (column->GetType()->kind() == googlesql::TypeKind::TYPE_PROTO) {
      // Proto columns default to NULL as they don't have a simple default
      // value.
      row[column->Name()] = googlesql::Value::Null(column->GetType());
    } else {
      row[column->Name()] =
          kGSQLTypeKindToDefaultValue->at(column->GetType()->kind());
    }
  }
  return row;
}

// Returns a row to be inserted into a googlesql::SimpleTable that's constructed
// using the given specific key-value pairs. If a specific value for a column is
// not provided, the default value for that type is assigned.
//
// Example: Given the following table schema:
//
// CREATE TABLE users(
//   user_id    INT64,
//   name       STRING(MAX),
//   verified   BOOL,
// ) PRIMARY KEY (user_id);
//
// and the following key-value pairs of specific values for certain columns:
//
// {
//   {"USER_ID", googlesql::values::Int64(1234)},
//   {"NAME", googlesql::values::String("Spanner User")},
// }
//
// this function will return the following row of values:
//
// {
//   googlesql::values::Int64(1234),
//   googlesql::values::String("Spanner User"),
//   googlesql::values::Bool(false),
// }
//
// where the first two values are taken from row_kvs and the last value is a
// default value.
//
// Note that the keys in row_kvs are expected to be created from the column name
// constants defined in this file and hence must be all upper-case. Otherwise
// this function will crash.
//
// Also note that whenever possible, populate the rows of a table as follows for
// improved readability:
//
// std::vector<std::vector<googlesql::Value>> rows;
// for (const Table* table : default_schema_->tables()) {
//   rows.push_back({
//       // table_catalog
//       DialectTableCatalog(),
//       // table_schema
//       DialectDefaultSchema(),
//       // table_name
//       String(table->Name()),
//   });
// }
//
// Only use this function when a table definition for the GoogleSQL dialect
// differs from the PostgreSQL dialect where some of the columns values are
// shared between the two dialects and others are not. See FillTablesTable() for
// an example.
std::vector<googlesql::Value> GetRowFromRowKVs(
    const googlesql::Table* table,
    const absl::flat_hash_map<std::string, googlesql::Value>& row_kvs) {
  auto default_row_kvs = GetColumnsWithDefault(table);
  std::vector<googlesql::Value> row;
  row.reserve(table->NumColumns());
  for (int i = 0; i < table->NumColumns(); ++i) {
    auto column = table->GetColumn(i);
    // Since the row_kvs are constructed using the column name constants defined
    // earlier in the file, all incoming keys in the map must be uppercase so we
    // ensure that if a key is found, it's not the lowercase column name.
    GOOGLESQL_VLOG(row_kvs.find(  // crash ok
              absl::AsciiStrToLower(column->Name())) == row_kvs.end());
    // We convert the column names to uppercase before looking it up on the map.
    if (auto kv = row_kvs.find(absl::AsciiStrToUpper(column->Name()));
        kv != row_kvs.end()) {
      row.push_back(kv->second);
    } else {
      row.push_back(default_row_kvs.at(column->Name()));
    }
  }
  return row;
}

std::vector<googlesql::Value> GetSchemaRow(const googlesql::Table* table,
                                           googlesql::Value tableCatalog,
                                           googlesql::Value schemaName,
                                           googlesql::Value protoBundle) {
  absl::flat_hash_map<std::string, googlesql::Value> specific_kvs;
  specific_kvs[kCatalogName] = tableCatalog;
  specific_kvs[kSchemaName] = schemaName;
  if (table->FindColumnByName(kProtoBundle) != nullptr) {
    specific_kvs[kProtoBundle] = protoBundle;
  }
  return GetRowFromRowKVs(table, specific_kvs);
}

googlesql::Value GetSearchPartitionBy(const Index* index) {
  if (!index->is_search_index() || index->partition_by().empty()) {
    return googlesql::Value::Null(googlesql::types::StringArrayType());
  }
  std::vector<googlesql::Value> values;
  for (const Column* column : index->partition_by()) {
    values.push_back(googlesql::Value::String(column->Name()));
  }
  absl::StatusOr<googlesql::Value> array_val =
      googlesql::Value::MakeArray(googlesql::types::StringArrayType(), values);
  ABSL_CHECK_OK(array_val.status());  // crash ok
  return array_val.value();
}

googlesql::Value GetSearchOrderBy(const Index* index) {
  if (!index->is_search_index() || index->order_by().empty()) {
    return googlesql::Value::Null(googlesql::types::StringArrayType());
  }
  std::vector<googlesql::Value> values;
  for (const KeyColumn* column : index->order_by()) {
    values.push_back(googlesql::Value::String(column->column()->Name()));
  }
  absl::StatusOr<googlesql::Value> array_val =
      googlesql::Value::MakeArray(googlesql::types::StringArrayType(), values);
  ABSL_CHECK_OK(array_val.status());  // crash ok
  return array_val.value();
}

}  // namespace

InformationSchemaCatalog::InformationSchemaCatalog(
    const std::string& catalog_name, const Schema* default_schema,
    const SpannerSysCatalog* spanner_sys_catalog)
    : googlesql::SimpleCatalog(catalog_name),
      default_schema_(default_schema),
      spanner_sys_catalog_(spanner_sys_catalog),
      dialect_(catalog_name == kPGName ? DatabaseDialect::POSTGRESQL
                                       : DatabaseDialect::GOOGLE_STANDARD_SQL) {
  // Create a subset of tables using columns metadata.
  if (dialect_ == DatabaseDialect::POSTGRESQL) {
    absl::StatusOr<
        std::unique_ptr<postgres_translator::spangres::SpangresSchemaPrinter>>
        printer =
            postgres_translator::spangres::CreateSpangresDirectSchemaPrinter();
    ABSL_CHECK_OK(printer.status());  // crash ok
    pg_schema_printer_ = std::move(*printer);

    tables_by_name_ = AddTablesFromMetadata(
        PGColumnsMetadata(), *kSpannerPGTypeToGSQLType, *kSupportedPGTables);
  } else {
    tables_by_name_ = AddTablesFromMetadata(
        ColumnsMetadata(), *kSpannerTypeToGSQLType, *kSupportedGSQLTables);
  }

  AddProtoBundleToSchemataTable();

  for (auto& [name, table] : tables_by_name_) {
    auto full_name = absl::StrCat(catalog_name, ".", name);
    ABSL_CHECK_OK(table->set_full_name(  // Crash OK
        dialect_ == DatabaseDialect::POSTGRESQL
            ? absl::AsciiStrToLower(full_name)
            : full_name));
    AddTable(table.get());
  }

  FillSchemataTable();
  // kSpannerStatistics currently has no rows in the emulator so we don't call a
  // function to fill the table.
  FillDatabaseOptionsTable();
  FillColumnOptionsTable();

  // These tables are populated only after all tables have been added to the
  // catalog (including meta tables) because they add rows based on the tables
  // in the catalog.
  FillTablesTable();
  FillColumnsTable();
  FillColumnColumnUsageTable();
  FillIndexesTable();
  FillIndexColumnsTable();
  FillCheckConstraintsTable();
  FillTableConstraintsTable();
  FillConstraintTableUsageTable();
  FillReferentialConstraintsTable();
  FillKeyColumnUsageTable();
  FillConstraintColumnUsageTable();
  FillViewsTable();
  FillChangeStreamsTable();
  FillChangeStreamColumnsTable();
  FillChangeStreamOptionsTable();
  FillChangeStreamTablesTable();
  FillSequencesTable();
  FillSequenceOptionsTable();
  FillLocalityGroupOptionsTable();
  FillModelsTable();
  FillModelOptionsTable();
  FillModelColumnsTable();
  FillModelColumnOptionsTable();
  FillPropertyGraphsTable();
  FillPlacementsTable();
  FillPlacementOptionsTable();
}

inline std::string InformationSchemaCatalog::GetNameForDialect(
    absl::string_view name) {
  // The system tables and associated columns are all defined in lowercase for
  // the PG dialect. The constants defined for the InformationSchema are for the
  // GoogleSQL dialect which are all uppercase. So we lowercase them here for
  // PG.
  if (dialect_ == DatabaseDialect::POSTGRESQL) {
    return absl::AsciiStrToLower(name);
  }
  return std::string(name);
}

inline googlesql::Value InformationSchemaCatalog::DialectDefaultSchema() {
  return String(dialect_ == DatabaseDialect::POSTGRESQL ? kPublic : "");
}

inline googlesql::Value InformationSchemaCatalog::DialectTableCatalog() {
  if (dialect_ == DatabaseDialect::POSTGRESQL) {
    return String(default_schema_->database_id());
  } else {
    return String("");
  }
}

inline std::pair<std::string, std::string>
InformationSchemaCatalog::GetSchemaAndNameForInformationSchema(
    std::string table_name) {
  const auto& [schema_part, name_part] =
      SDLObjectName::SplitSchemaName(table_name);
  return std::make_pair((schema_part.empty())
                            ? DialectDefaultSchema().ToString()
                            : std::string(schema_part),
                        std::string(name_part));
}

void InformationSchemaCatalog::AddProtoBundleToSchemataTable() {
  // Add PROTO_BUNDLE column to SCHEMATA table for GoogleSQL dialect.
  // We add it dynamically here because the static metadata system (CSV based)
  // does not support PROTO types.
  if (dialect_ != DatabaseDialect::GOOGLE_STANDARD_SQL) {
    return;
  }

  auto schemata_it = tables_by_name_.find(GetNameForDialect(kSchemata));
  if (schemata_it != tables_by_name_.end()) {
    auto* schemata_table = schemata_it->second.get();
    const google::protobuf::Descriptor* descriptor =
        google::protobuf::FileDescriptorSet::descriptor();
    const googlesql::Type* proto_type;
    ABSL_CHECK_OK(  // crash ok
        type_factory()->MakeProtoType(descriptor, &proto_type));
    auto proto_bundle_column = std::make_unique<googlesql::SimpleColumn>(
        schemata_table->Name(), kProtoBundle, proto_type);
    ABSL_CHECK_OK(  // crash ok
        schemata_table->AddColumn(std::move(proto_bundle_column)));
  }
}

googlesql::Value InformationSchemaCatalog::GetProtoBundleValue() {
  if (dialect_ == DatabaseDialect::GOOGLE_STANDARD_SQL) {
    const google::protobuf::Descriptor* descriptor =
        google::protobuf::FileDescriptorSet::descriptor();
    const googlesql::Type* proto_type;
    ABSL_CHECK_OK(  // crash ok
        type_factory()->MakeProtoType(descriptor, &proto_type));

    // Fetch the serialized proto descriptor bytes from the schema's proto
    // bundle.
    auto proto_descriptor_bytes_or =
        default_schema_->proto_bundle()->GetProtoDescriptorBytes();
    // If we successfully got the bytes and they are not empty, populate the
    // column. Empty bytes mean no protos are loaded, so we treat it as NULL.
    if (proto_descriptor_bytes_or.ok() &&
        !proto_descriptor_bytes_or.value().empty()) {
      return googlesql::Value::Proto(
          proto_type->AsProto(), absl::Cord(proto_descriptor_bytes_or.value()));
    } else {
      return googlesql::Value::Null(proto_type);
    }
  } else {
    return googlesql::Value::Null(googlesql::types::BytesType());
  }
}

void InformationSchemaCatalog::FillSchemataTable() {
  auto table = tables_by_name_.at(GetNameForDialect(kSchemata)).get();
  std::vector<std::vector<googlesql::Value>> rows;

  const googlesql::Value proto_bundle_val = GetProtoBundleValue();

  // Row for the unnamed default schema.
  rows.push_back(GetSchemaRow(table, DialectTableCatalog(),
                              DialectDefaultSchema(), proto_bundle_val));

  // Row for the information schema.
  rows.push_back(GetSchemaRow(table, DialectTableCatalog(),
                              String(GetNameForDialect(kInformationSchema)),
                              proto_bundle_val));

  // Row for the spanner_sys schema.
  rows.push_back(GetSchemaRow(
      table, DialectTableCatalog(),
      String(GetNameForDialect(SpannerSysCatalog::kName)), proto_bundle_val));

  // Row for the pg_catalog schema for PG databases.
  if (dialect_ == DatabaseDialect::POSTGRESQL) {
    rows.push_back(GetSchemaRow(table, DialectTableCatalog(),
                                String(GetNameForDialect(kPGCatalog)),
                                proto_bundle_val));
  }

  // Row for each named schema.
  for (const auto& named_schema : default_schema_->named_schemas()) {
    rows.push_back(GetSchemaRow(table, DialectTableCatalog(),
                                String(named_schema->Name()),
                                proto_bundle_val));
  }

  table->SetContents(rows);
}

void InformationSchemaCatalog::FillDatabaseOptionsTable() {
  auto table = tables_by_name_.at(GetNameForDialect(kDatabaseOptions)).get();
  std::vector<std::vector<googlesql::Value>> rows;
  absl::flat_hash_map<std::string, googlesql::Value> specific_kvs;

  specific_kvs[kCatalogName] = DialectTableCatalog();
  specific_kvs[kSchemaName] = DialectDefaultSchema();
  specific_kvs[kOptionType] = String(
      dialect_ == DatabaseDialect::POSTGRESQL ? kCharacterVarying : kString);
  specific_kvs[kOptionName] = String(kDatabaseDialect);
  specific_kvs[kOptionValue] = String(DatabaseDialect_Name(dialect_));
  rows.push_back(GetRowFromRowKVs(table, specific_kvs));

  if (default_schema_->options() != nullptr &&
      default_schema_->options()->default_sequence_kind().has_value()) {
    specific_kvs.clear();
    specific_kvs[kSchemaName] = DialectDefaultSchema();
    specific_kvs[kOptionType] = String(
        dialect_ == DatabaseDialect::POSTGRESQL ? kCharacterVarying : kString);
    specific_kvs[kOptionName] = String(ddl::kDefaultSequenceKindOptionName);
    specific_kvs[kOptionValue] =
        String(default_schema_->options()->default_sequence_kind().value());
    rows.push_back(GetRowFromRowKVs(table, specific_kvs));
  }

  if (default_schema_->options() != nullptr &&
      default_schema_->options()->default_time_zone().has_value()) {
    specific_kvs.clear();
    specific_kvs[kSchemaName] = DialectDefaultSchema();
    specific_kvs[kOptionType] = String(
        dialect_ == DatabaseDialect::POSTGRESQL ? kCharacterVarying : kString);
    specific_kvs[kOptionName] = String(ddl::kDefaultTimeZoneOptionName);
    specific_kvs[kOptionValue] =
        String(default_schema_->options()->default_time_zone().value());
    rows.push_back(GetRowFromRowKVs(table, specific_kvs));
  }

  if (default_schema_->options() != nullptr &&
      default_schema_->options()->version_retention_period().has_value()) {
    specific_kvs.clear();
    specific_kvs[kSchemaName] = DialectDefaultSchema();
    specific_kvs[kOptionType] = String(
        dialect_ == DatabaseDialect::POSTGRESQL ? kCharacterVarying : kString);
    specific_kvs[kOptionName] = String(ddl::kVersionRetentionPeriodOptionName);
    specific_kvs[kOptionValue] =
        String(default_schema_->options()->version_retention_period().value());
    rows.push_back(GetRowFromRowKVs(table, specific_kvs));
  }

  if (default_schema_->options() != nullptr &&
      default_schema_->options()->default_leader().has_value()) {
    specific_kvs.clear();
    specific_kvs[kSchemaName] = DialectDefaultSchema();
    specific_kvs[kOptionType] = String(
        dialect_ == DatabaseDialect::POSTGRESQL ? kCharacterVarying : kString);
    specific_kvs[kOptionName] = String(ddl::kDefaultLeaderOptionName);
    specific_kvs[kOptionValue] =
        String(default_schema_->options()->default_leader().value());
    rows.push_back(GetRowFromRowKVs(table, specific_kvs));
  }

  if (default_schema_->options() != nullptr &&
      default_schema_->options()->columnar_policy().has_value()) {
    specific_kvs.clear();
    specific_kvs[kSchemaName] = DialectDefaultSchema();
    specific_kvs[kOptionType] = String(
        dialect_ == DatabaseDialect::POSTGRESQL ? kCharacterVarying : kString);
    specific_kvs[kOptionName] = String(ddl::kColumnarPolicyOptionName);
    specific_kvs[kOptionValue] =
        String(default_schema_->options()->columnar_policy().value());
    rows.push_back(GetRowFromRowKVs(table, specific_kvs));
  }

  if (default_schema_->options() != nullptr &&
      default_schema_->options()->default_transaction_isolation().has_value()) {
    specific_kvs.clear();
    specific_kvs[kSchemaName] = DialectDefaultSchema();
    specific_kvs[kOptionType] = String(
        dialect_ == DatabaseDialect::POSTGRESQL ? kCharacterVarying : kString);
    specific_kvs[kOptionName] =
        String(ddl::kDefaultTransactionIsolationOptionName);
    specific_kvs[kOptionValue] = String(
        default_schema_->options()->default_transaction_isolation().value());
    rows.push_back(GetRowFromRowKVs(table, specific_kvs));
  }

  if (default_schema_->options() != nullptr &&
      default_schema_->options()->default_read_lock_mode().has_value()) {
    specific_kvs.clear();
    specific_kvs[kSchemaName] = DialectDefaultSchema();
    specific_kvs[kOptionType] = String(
        dialect_ == DatabaseDialect::POSTGRESQL ? kCharacterVarying : kString);
    specific_kvs[kOptionName] = String(ddl::kDefaultReadLockModeOptionName);
    specific_kvs[kOptionValue] =
        String(default_schema_->options()->default_read_lock_mode().value());
    rows.push_back(GetRowFromRowKVs(table, specific_kvs));
  }

  if (default_schema_->options() != nullptr &&
      default_schema_->options()->score_version().has_value()) {
    specific_kvs.clear();
    specific_kvs[kCatalogName] = DialectTableCatalog();
    specific_kvs[kSchemaName] = DialectDefaultSchema();
    specific_kvs[kOptionType] = GetSpannerType(Int64Type(), std::nullopt);
    specific_kvs[kOptionName] = String(ddl::kScoreVersionOptionName);
    specific_kvs[kOptionValue] =
        String(absl::StrCat(*default_schema_->options()->score_version()));
    rows.push_back(GetRowFromRowKVs(table, specific_kvs));
  }

  table->SetContents(rows);
}

// Fills the "information_schema.tables" table based on the specifications
// provided for each dialect:
// GoogleSQL: https://cloud.google.com/spanner/docs/information-schema#tables
// PostgreSQL:
// https://cloud.google.com/spanner/docs/information-schema-pg#tables
//
// Rows are added for each table and view defined in the default schema, as well
// as for tables in the information schema.
void InformationSchemaCatalog::FillTablesTable() {
  auto tables = tables_by_name_.at(GetNameForDialect(kTables)).get();

  // Add table rows.
  std::vector<std::vector<googlesql::Value>> rows;
  for (const Table* table : default_schema_->tables()) {
    absl::flat_hash_map<std::string, googlesql::Value> specific_kvs;
    if (dialect_ == DatabaseDialect::POSTGRESQL) {
      googlesql::Value row_deletion_policy_value = NullString();
      if (table->row_deletion_policy().has_value()) {
        // Use the PG schema printer to get the row deletion policy in a format
        // expected by the PG dialect.
        absl::StatusOr<std::string> row_deletion_policy =
            pg_schema_printer_->PrintRowDeletionPolicyForEmulator(
                table->row_deletion_policy().value());
        ABSL_CHECK_OK(row_deletion_policy.status());  // crash ok
        row_deletion_policy_value = String(*row_deletion_policy);
      }
      specific_kvs[kRowDeletionPolicyExpression] = row_deletion_policy_value;
    } else {
      specific_kvs[kRowDeletionPolicyExpression] =
          table->row_deletion_policy().has_value()
              ? String(RowDeletionPolicyToString(
                    table->row_deletion_policy().value()))
              : NullString();
    }

    const auto& [table_schema_part, table_name_part] =
        GetSchemaAndNameForInformationSchema(table->Name());
    specific_kvs[kTableCatalog] = DialectTableCatalog();
    specific_kvs[kTableSchema] = String(table_schema_part);
    specific_kvs[kTableName] = String(table_name_part);
    specific_kvs[kTableType] = String(kBaseTable);
    specific_kvs[kParentTableName] =
        table->parent()
            ? String(SDLObjectName::GetInSchemaName(table->parent()->Name()))
            : NullString();

    bool is_interleaved = table->parent() != nullptr;
    bool is_interleaved_in_parent =
        is_interleaved &&
        table->interleave_type().value() == Table::InterleaveType::kInParent;
    specific_kvs[kOnDeleteAction] =
        is_interleaved_in_parent
            ? String(OnDeleteActionToString(table->on_delete_action()))
            : NullString();
    specific_kvs[kSpannerState] = String(kCommitted);

    std::string interleave_type = "";
    if (is_interleaved_in_parent) {
      interleave_type = kInParent;
    } else if (is_interleaved) {
      interleave_type = kIn;
    }
    specific_kvs[kInterleaveType] =
        interleave_type.empty() ? NullString() : String(interleave_type);

    rows.push_back(GetRowFromRowKVs(tables, specific_kvs));
  }

  for (const Queue* queue : default_schema_->queues()) {
    absl::flat_hash_map<std::string, googlesql::Value> specific_kvs;
    if (dialect_ == DatabaseDialect::POSTGRESQL) {
      googlesql::Value row_deletion_policy_value = NullString();
      if (queue->row_deletion_policy().has_value()) {
        absl::StatusOr<std::string> row_deletion_policy =
            pg_schema_printer_->PrintRowDeletionPolicyForEmulator(
                queue->row_deletion_policy().value());
        ABSL_CHECK_OK(row_deletion_policy.status());  // crash ok
        row_deletion_policy_value = String(*row_deletion_policy);
      }
      specific_kvs[kRowDeletionPolicyExpression] = row_deletion_policy_value;
    } else {
      specific_kvs[kRowDeletionPolicyExpression] =
          queue->row_deletion_policy().has_value()
              ? String(RowDeletionPolicyToString(
                    queue->row_deletion_policy().value()))
              : NullString();
    }

    const auto& [queue_schema_part, queue_name_part] =
        GetSchemaAndNameForInformationSchema(queue->Name());
    specific_kvs[kTableCatalog] = DialectTableCatalog();
    specific_kvs[kTableSchema] = String(queue_schema_part);
    specific_kvs[kTableName] = String(queue_name_part);
    specific_kvs[kTableType] = String(kQueue);
    specific_kvs[kParentTableName] =
        queue->parent()
            ? String(SDLObjectName::GetInSchemaName(queue->parent()->Name()))
            : NullString();

    bool is_interleaved = queue->parent() != nullptr;
    specific_kvs[kOnDeleteAction] =
        is_interleaved
            ? String(OnDeleteActionToString(queue->on_delete_action()))
            : NullString();
    specific_kvs[kSpannerState] = NullString();
    specific_kvs[kInterleaveType] =
        is_interleaved ? String(kInParent) : NullString();

    rows.push_back(GetRowFromRowKVs(tables, specific_kvs));
  }

  for (const View* view : default_schema_->views()) {
    absl::flat_hash_map<std::string, googlesql::Value> specific_kvs;
    const auto& [schema_part, name_part] =
        GetSchemaAndNameForInformationSchema(view->Name());
    specific_kvs[kTableCatalog] = DialectTableCatalog();
    specific_kvs[kTableSchema] = String(schema_part);
    specific_kvs[kTableName] = String(name_part);
    specific_kvs[kTableType] = String(kView);
    specific_kvs[kSpannerState] = NullString();
    specific_kvs[kParentTableName] = NullString();
    specific_kvs[kOnDeleteAction] = NullString();
    specific_kvs[kInterleaveType] = NullString();
    specific_kvs[kRowDeletionPolicyExpression] = NullString();

    rows.push_back(GetRowFromRowKVs(tables, specific_kvs));
  }

  for (const auto& table : spanner_sys_catalog_->tables()) {
    absl::flat_hash_map<std::string, googlesql::Value> specific_kvs;
    specific_kvs[kTableCatalog] = DialectTableCatalog();
    specific_kvs[kTableSchema] =
        String(GetNameForDialect(SpannerSysCatalog::kName));
    specific_kvs[kTableType] = String(kView);
    specific_kvs[kTableName] = String(table->Name());
    specific_kvs[kParentTableName] = NullString();
    specific_kvs[kOnDeleteAction] = NullString();
    specific_kvs[kSpannerState] = NullString();
    specific_kvs[kRowDeletionPolicyExpression] = NullString();

    rows.push_back(GetRowFromRowKVs(tables, specific_kvs));
  }

  for (const auto& table : this->tables()) {
    absl::flat_hash_map<std::string, googlesql::Value> specific_kvs;
    specific_kvs[kTableCatalog] = DialectTableCatalog();
    specific_kvs[kTableSchema] = String(GetNameForDialect(kInformationSchema));
    specific_kvs[kTableName] = String(GetNameForDialect(table->Name()));
    specific_kvs[kTableType] = String(kView);
    specific_kvs[kParentTableName] = NullString();
    specific_kvs[kOnDeleteAction] = NullString();
    specific_kvs[kSpannerState] = NullString();
    specific_kvs[kRowDeletionPolicyExpression] = NullString();

    rows.push_back(GetRowFromRowKVs(tables, specific_kvs));
  }

  tables->SetContents(rows);
}

// Returns the spanner_type based on the dialect.
googlesql::Value InformationSchemaCatalog::GetSpannerType(
    const Column* column) {
  std::string type_string =
      GetSpannerType(column->GetType(), column->declared_max_length())
          .string_value();
  if (column->vector_length().has_value()) {
    if (dialect_ == DatabaseDialect::POSTGRESQL) {
      absl::StrAppend(&type_string, " vector length ",
                      column->vector_length().value());
    } else {
      absl::StrAppend(&type_string, "(vector_length=>",
                      column->vector_length().value(), ")");
    }
  }
  return String(type_string);
}

const char* InformationSchemaCatalog::IndexType(const Index* index) const {
  if (index->is_vector_index()) {
    return dialect_ == DatabaseDialect::POSTGRESQL ? kScaNNIndex : kVectorIndex;
  }
  if (index->is_search_index()) {
    return kSearchIndex;
  }
  return kIndex;
}

googlesql::Value InformationSchemaCatalog::GetSpannerType(
    const googlesql::Type* type, std::optional<int64_t> length) {
  if (dialect_ == DatabaseDialect::POSTGRESQL) {
    ddl::ColumnDefinition column_def = GoogleSqlTypeToDDLColumnType(type);
    if (length != std::nullopt) {
      if (type->IsArray()) {
        column_def.mutable_array_subtype()->set_length(length.value());
      } else {
        column_def.set_length(length.value());
      }
    }
    absl::StatusOr<std::string> spanner_type =
        pg_schema_printer_->PrintTypeForEmulator(column_def);
    ABSL_CHECK_OK(spanner_type.status());  // crash ok

    return String(*spanner_type);
  }

  return String(ColumnTypeToString(type, length));
}

// Returns the data_type for the PG dialect. If the type is an array, returns
// "ARRAY". Otherwise returns the spanner_type without the length.
googlesql::Value InformationSchemaCatalog::PGDataType(
    const googlesql::Type* type) {
  return type->IsArray() ? String("ARRAY") : GetSpannerType(type, std::nullopt);
}

// Returns the value to be used by the "numeric_precision" column of the
// "columns" table, based on the given column type.
googlesql::Value GetPGNumericPrecision(const googlesql::Type* type) {
  if (type->IsDouble()) {
    return Int64(kDoubleNumericPrecision);
  } else if (type->IsInt64()) {
    return Int64(kBigintNumericPrecision);
  } else if (type->IsFloat()) {
    return Int64(kFloatNumericPrecision);
  }
  return NullInt64();
}

// Returns the value to be used by the "numeric_precision_radix" column of the
// "columns" table, based on the given column type.
googlesql::Value GetPGNumericPrecisionRadix(const googlesql::Type* type) {
  // Setting the numeric precision radix.
  if (type->IsDouble() || type->IsInt64() || type->IsFloat()) {
    return Int64(kBinaryRepresentedNumericPrecisionRadix);
  } else if (type == postgres_translator::spangres::types::PgNumericMapping()
                         ->mapped_type()) {
    return Int64(kDecimalRepresentedNumericPrecisionRadix);
  }
  return NullInt64();
}

// Fills the "information_schema.columns" table based on the specifications
// provided for each dialect:
// GoogleSQL: https://cloud.google.com/spanner/docs/information-schema#columns
// PostgreSQL:
// https://cloud.google.com/spanner/docs/information-schema-pg#columns
//
// Rows are added for each column in each table and view defined in the default
// schema, as well as for tables in the information schema.
void InformationSchemaCatalog::FillColumnsTable() {
  auto columns = tables_by_name_.at(GetNameForDialect(kColumns)).get();

  // Add table rows.
  std::vector<std::vector<googlesql::Value>> rows;
  absl::flat_hash_map<std::string, googlesql::Value> specific_kvs;
  for (const Table* table : default_schema_->tables()) {
    int pos = 1;
    for (const Column* column : table->columns()) {
      if (dialect_ == DatabaseDialect::POSTGRESQL) {
        specific_kvs[kColumnDefault] =
            column->has_default_value() && !column->is_identity_column()
                ? String(column->original_expression().value())
                : NullString();

        const googlesql::Type* type = column->GetType();
        if (column->has_allows_commit_timestamp()) {
          specific_kvs[kDataType] = String(kSpannerCommitTimestamp);
          specific_kvs[kSpannerType] = String(kSpannerCommitTimestamp);
        } else {
          specific_kvs[kDataType] = PGDataType(type);
          specific_kvs[kSpannerType] = GetSpannerType(column);
        }

        specific_kvs[kCharacterMaximumLength] =
            (!type->IsArray() && column->declared_max_length() != std::nullopt)
                ? Int64(column->declared_max_length().value())
                : NullInt64();

        specific_kvs[kNumericPrecision] = GetPGNumericPrecision(type);
        specific_kvs[kNumericPrecisionRadix] = GetPGNumericPrecisionRadix(type);
        specific_kvs[kNumericScale] = type->IsInt64() ? Int64(0) : NullInt64();

        specific_kvs[kGenerationExpression] =
            column->is_generated()
                ? String(column->original_expression().value())
                : NullString();
      } else {
        specific_kvs[kGenerationExpression] = NullString();
        if (column->is_generated()) {
          absl::string_view expression = column->expression().value();
          absl::ConsumePrefix(&expression, "(");
          absl::ConsumeSuffix(&expression, ")");
          specific_kvs[kGenerationExpression] = String(expression);
        }

        specific_kvs[kColumnDefault] =
            (column->has_default_value() && !column->is_identity_column())
                ? String(column->expression().value())
                : NullString();

        specific_kvs[kDataType] = NullString();
        specific_kvs[kSpannerType] = GetSpannerType(column);
      }

      specific_kvs[kOnUpdateExpression] = NullString();
      if (column->has_on_update()) {
        specific_kvs[kOnUpdateExpression] =
            String(column->expression().value());
      }

      const auto& [table_schema_part, table_name_part] =
          GetSchemaAndNameForInformationSchema(table->Name());
      specific_kvs[kTableCatalog] = DialectTableCatalog();
      specific_kvs[kTableSchema] = String(table_schema_part);
      specific_kvs[kTableName] = String(table_name_part);
      specific_kvs[kColumnName] = String(column->Name());
      specific_kvs[kOrdinalPosition] = Int64(pos++);
      specific_kvs[kIsNullable] = String(column->is_nullable() ? kYes : kNo);
      specific_kvs[kIsHidden] = DialectBoolValue(column->hidden());
      specific_kvs[kIsGenerated] =
          String(column->is_generated() ? kAlways : kNever);
      if (column->is_generated()) {
        specific_kvs[kIsStored] =
            column->is_stored() ? String(kYes) : String(kNo);
      } else {
        specific_kvs[kIsStored] = NullString();
      }
      // Identity column fields.
      specific_kvs[kIsIdentity] =
          String(column->is_identity_column() ? kYes : kNo);
      specific_kvs[kSpannerState] = String(kCommitted);
      specific_kvs[kIdentityGeneration] = NullString();
      specific_kvs[kIdentityKind] = NullString();
      specific_kvs[kIdentityStartWithCounter] = NullString();
      specific_kvs[kIdentitySkipRangeMin] = NullString();
      specific_kvs[kIdentitySkipRangeMax] = NullString();
      if (column->is_identity_column()) {
        specific_kvs[kIdentityGeneration] = String(kByDefault);
        if (!column->sequences_used().empty()) {
          const Sequence* seq =
              static_cast<const Sequence*>(column->sequences_used().at(0));
          if (!seq->use_default_sequence_kind_option()) {
            specific_kvs[kIdentityKind] = String(kBitReversedPositiveSequence);
          }
          specific_kvs[kIdentityStartWithCounter] =
              seq->start_with_counter().has_value()
                  ? String(absl::StrCat(*seq->start_with_counter()))
                  : NullString();
          specific_kvs[kIdentitySkipRangeMin] =
              seq->skip_range_min().has_value()
                  ? String(absl::StrCat(*seq->skip_range_min()))
                  : NullString();
          specific_kvs[kIdentitySkipRangeMax] =
              seq->skip_range_max().has_value()
                  ? String(absl::StrCat(*seq->skip_range_max()))
                  : NullString();
        }
      }

      rows.push_back(GetRowFromRowKVs(columns, specific_kvs));
      specific_kvs.clear();
    }
  }
  for (const Queue* queue : default_schema_->queues()) {
    int pos = 1;
    const auto& [queue_schema_part, queue_name_part] =
        GetSchemaAndNameForInformationSchema(queue->Name());
    auto add_queue_column = [&](const Column* column,
                                absl::string_view column_name) {
      if (dialect_ == DatabaseDialect::POSTGRESQL) {
        const googlesql::Type* type = column->GetType();
        if (column->has_allows_commit_timestamp()) {
          specific_kvs[kDataType] = String(kSpannerCommitTimestamp);
          specific_kvs[kSpannerType] = String(kSpannerCommitTimestamp);
        } else {
          specific_kvs[kDataType] = PGDataType(type);
          specific_kvs[kSpannerType] = GetSpannerType(column);
        }
        specific_kvs[kCharacterMaximumLength] =
            (!type->IsArray() && column->declared_max_length() != std::nullopt)
                ? Int64(column->declared_max_length().value())
                : NullInt64();
        specific_kvs[kNumericPrecision] = GetPGNumericPrecision(type);
        specific_kvs[kNumericPrecisionRadix] = GetPGNumericPrecisionRadix(type);
        specific_kvs[kNumericScale] = type->IsInt64() ? Int64(0) : NullInt64();
      } else {
        specific_kvs[kDataType] = NullString();
        specific_kvs[kSpannerType] = GetSpannerType(column);
      }

      specific_kvs[kTableCatalog] = DialectTableCatalog();
      specific_kvs[kTableSchema] = String(queue_schema_part);
      specific_kvs[kTableName] = String(queue_name_part);
      specific_kvs[kColumnName] = String(column_name);
      specific_kvs[kOrdinalPosition] = Int64(pos++);
      specific_kvs[kColumnDefault] = NullString();
      specific_kvs[kIsNullable] = String(column->is_nullable() ? kYes : kNo);
      specific_kvs[kIsHidden] = DialectBoolValue(column->hidden());
      specific_kvs[kIsGenerated] = String(kNever);
      specific_kvs[kGenerationExpression] = NullString();
      specific_kvs[kIsStored] = NullString();
      specific_kvs[kSpannerState] = String(kCommitted);
      specific_kvs[kIsIdentity] = String(kNo);
      specific_kvs[kIdentityGeneration] = NullString();
      specific_kvs[kIdentityKind] = NullString();
      specific_kvs[kIdentityStartWithCounter] = NullString();
      specific_kvs[kIdentitySkipRangeMin] = NullString();
      specific_kvs[kIdentitySkipRangeMax] = NullString();
      specific_kvs[kOnUpdateExpression] = NullString();

      rows.push_back(GetRowFromRowKVs(columns, specific_kvs));
      specific_kvs.clear();
    };

    const Column* deliver_time_col =
        queue->backing_table() != nullptr
            ? queue->backing_table()->FindColumn(kQueueDeliverTime)
            : nullptr;
    if (dialect_ == DatabaseDialect::POSTGRESQL &&
        deliver_time_col != nullptr) {
      add_queue_column(deliver_time_col, kQueuePgDeliverTime);
    }
    for (const Column* column : queue->columns()) {
      add_queue_column(column, column->Name());
    }
    if (dialect_ != DatabaseDialect::POSTGRESQL &&
        deliver_time_col != nullptr) {
      add_queue_column(deliver_time_col, kQueueDeliverTime);
    }
  }

  // Add columns for views.
  for (const View* view : default_schema_->views()) {
    int pos = 1;
    for (const View::Column& column : view->columns()) {
      if (dialect_ == DatabaseDialect::POSTGRESQL) {
        // Emulator's View::Column doesn't store the length so we pass the
        // length in as a std::nullopt.
        specific_kvs[kDataType] = PGDataType(column.type);
        specific_kvs[kSpannerType] = GetSpannerType(column.type, std::nullopt);

        // Emulator's View::Column doesn't store the length so we assume the
        // length is the max string or byte length.
        // TODO: Update the View::Column to store the actual
        // length.
        specific_kvs[kCharacterMaximumLength] = NullInt64();

        specific_kvs[kNumericPrecision] = GetPGNumericPrecision(column.type);
        specific_kvs[kNumericPrecisionRadix] =
            GetPGNumericPrecisionRadix(column.type);
        specific_kvs[kNumericScale] =
            column.type->IsInt64() ? Int64(0) : NullInt64();
      } else {
        specific_kvs[kDataType] = NullString();
        specific_kvs[kSpannerType] = GetSpannerType(column.type, 0);
      }

      const auto& [view_schema_part, view_name_part] =
          GetSchemaAndNameForInformationSchema(view->Name());
      specific_kvs[kTableCatalog] = DialectTableCatalog();
      specific_kvs[kTableSchema] = String(view_schema_part);
      specific_kvs[kTableName] = String(view_name_part);
      specific_kvs[kColumnName] = String(column.name);
      specific_kvs[kOrdinalPosition] = Int64(pos++);
      specific_kvs[kColumnDefault] = NullBytes();
      specific_kvs[kIsNullable] = String(kYes);
      specific_kvs[kIsHidden] = DialectBoolValue(false);
      specific_kvs[kIsGenerated] = String(kNever);
      specific_kvs[kGenerationExpression] = NullString();
      specific_kvs[kIsStored] = NullString();
      specific_kvs[kSpannerState] = String(kCommitted);
      specific_kvs[kIsIdentity] = String(kNo);
      specific_kvs[kIdentityGeneration] = NullString();
      specific_kvs[kIdentityKind] = NullString();
      specific_kvs[kIdentityStartWithCounter] = NullString();
      specific_kvs[kIdentitySkipRangeMin] = NullString();
      specific_kvs[kIdentitySkipRangeMax] = NullString();
      specific_kvs[kOnUpdateExpression] = NullString();

      rows.push_back(GetRowFromRowKVs(columns, specific_kvs));
      specific_kvs.clear();
    }
  }

  // Add columns for the tables that live inside INFORMATION_SCHEMA.
  for (const auto& table : this->tables()) {
    int pos = 1;
    for (int i = 0; i < table->NumColumns(); ++i) {
      const auto* column = table->GetColumn(i);
      const auto& metadata = GetColumnMetadata(dialect_, table, column);

      if (dialect_ == DatabaseDialect::POSTGRESQL) {
        const googlesql::Type* type = column->GetType();
        // Information schema metadata doesn't store the length of a character
        // varying or bytea type. So we always pass in std::nullopt as the
        // length.
        specific_kvs[kDataType] = PGDataType(type);
        specific_kvs[kSpannerType] = GetSpannerType(type, std::nullopt);

        specific_kvs[kCharacterMaximumLength] = NullInt64();
        specific_kvs[kNumericPrecision] = GetPGNumericPrecision(type);
        specific_kvs[kNumericPrecisionRadix] = GetPGNumericPrecisionRadix(type);
        specific_kvs[kNumericScale] = type->IsInt64() ? Int64(0) : NullInt64();
      } else {
        specific_kvs[kDataType] = NullString();
        specific_kvs[kSpannerType] = String(metadata.spanner_type);
      }

      specific_kvs[kTableCatalog] = DialectTableCatalog();
      specific_kvs[kTableSchema] =
          String(GetNameForDialect(kInformationSchema));
      specific_kvs[kTableName] = String(GetNameForDialect(table->Name()));
      specific_kvs[kColumnName] = String(GetNameForDialect(column->Name()));
      specific_kvs[kOrdinalPosition] = Int64(pos++);
      specific_kvs[kColumnDefault] = NullBytes();
      specific_kvs[kIsNullable] = String(metadata.is_nullable);
      specific_kvs[kIsGenerated] = String(kNever);
      specific_kvs[kIsHidden] = DialectBoolValue(false);
      specific_kvs[kGenerationExpression] = NullString();
      specific_kvs[kIsStored] = NullString();
      specific_kvs[kSpannerState] = NullString();
      specific_kvs[kIsIdentity] = String(kNo);
      specific_kvs[kIdentityGeneration] = NullString();
      specific_kvs[kIdentityKind] = NullString();
      specific_kvs[kIdentityStartWithCounter] = NullString();
      specific_kvs[kIdentitySkipRangeMin] = NullString();
      specific_kvs[kIdentitySkipRangeMax] = NullString();
      specific_kvs[kOnUpdateExpression] = NullString();

      rows.push_back(GetRowFromRowKVs(columns, specific_kvs));
      specific_kvs.clear();
    }
  }

  // Add table to catalog.
  columns->SetContents(rows);
}

void InformationSchemaCatalog::FillColumnColumnUsageTable() {
  auto column_column_usage =
      tables_by_name_.at(GetNameForDialect(kColumnColumnUsage)).get();

  // Add table rows.
  std::vector<std::vector<googlesql::Value>> rows;
  for (const Table* table : default_schema_->tables()) {
    const auto& [table_schema_part, table_name_part] =
        GetSchemaAndNameForInformationSchema(table->Name());
    for (const Column* column : table->columns()) {
      if (column->is_generated()) {
        for (const Column* used_column : column->dependent_columns()) {
          rows.push_back({
              // table_catalog
              DialectTableCatalog(),
              // table_schema
              String(table_schema_part),
              // table_name
              String(table_name_part),
              // column_name
              String(used_column->Name()),
              // dependent_column
              String(column->Name()),
          });
        }
      }
    }
  }

  // Add table to catalog.
  column_column_usage->SetContents(rows);
}

// Returns a value that represents a boolean based on the dialect. I.e. "YES" or
// "NO" for PG or a true or false for GSQL.
inline googlesql::Value InformationSchemaCatalog::DialectBoolValue(bool value) {
  return dialect_ == DatabaseDialect::POSTGRESQL ? String(value ? kYes : kNo)
                                                 : Bool(value);
}

// Returns the column ordering based on dialect.
//
// For GSQL, it returns ASC or DESC based on whether the key column is set to
// ascending or descending, respectively.
//
// For PG, returns ASC if the order is ASC NULLS LAST, or ASC NULLS FIRST if
// that's the specified order. If the order is descending, returns DESC if the
// order is DESC NULLS FIRST, or DESC NULLS LAST if that's the specified order.
googlesql::Value InformationSchemaCatalog::DialectColumnOrdering(
    const KeyColumn* column) {
  if (dialect_ == DatabaseDialect::POSTGRESQL) {
    if (column->is_descending()) {
      return column->is_nulls_last() ? String(kDescNullsLast) : String(kDesc);
    } else {
      return column->is_nulls_last() ? String(kAsc) : String(kAscNullsFirst);
    }
  }
  return String(column->is_descending() ? kDesc : kAsc);
}

// Fills the "information_schema.indexes" table based on the specifications
// provided for each dialect:
// GoogleSQL: https://cloud.google.com/spanner/docs/information-schema#indexes
// PostgreSQL:
// https://cloud.google.com/spanner/docs/information-schema-pg#indexes
//
// Rows are added for each table defined in the default schema for both
// dialects, as well as for tables in the information schema for the GSQL
// dialect.
void InformationSchemaCatalog::FillIndexesTable() {
  auto indexes = tables_by_name_.at(GetNameForDialect(kIndexes)).get();

  std::vector<std::vector<googlesql::Value>> rows;
  absl::flat_hash_map<std::string, googlesql::Value> specific_kvs;
  for (const Table* table : default_schema_->tables()) {
    const auto& [table_schema_part, table_name_part] =
        GetSchemaAndNameForInformationSchema(table->Name());

    // Add normal indexes.
    for (const Index* index : table->indexes()) {
      rows.push_back({
          // table_catalog
          DialectTableCatalog(),
          // table_schema
          String(table_schema_part),
          // table_name
          String(table_name_part),
          // index_name
          String(SDLObjectName::GetInSchemaName(index->Name())),
          // index_type
          String(IndexType(index)),
          // parent_table_name
          String(index->parent()
                     ? SDLObjectName::GetInSchemaName(index->parent()->Name())
                     : ""),
          // is_unique
          DialectBoolValue(index->is_unique() || index->is_search_index()),
          // is_null_filtered
          DialectBoolValue(index->is_null_filtered()),
          // index_state
          String(kReadWrite),
          // filter
          index->is_null_filtered() || index->null_filtered_columns().empty()
              ? NullString()
              : String(PrintIndexFilter(index)),
          // spanner_is_managed
          DialectBoolValue(index->is_managed()),
          // search_partition_by
          GetSearchPartitionBy(index),
          // search_order_by
          GetSearchOrderBy(index),
      });
      if (dialect_ == DatabaseDialect::POSTGRESQL) {
        // Swap option_type and option_value as the order is different.
        std::swap(rows.back()[9], rows.back()[10]);
      }
    }

    // Add the primary key index.
    rows.push_back({
        // table_catalog
        DialectTableCatalog(),
        // table_schema
        String(table_schema_part),
        // table_name
        String(table_name_part),
        // index_name
        String(kPrimary_Key),
        // index_type
        String(kPrimary_Key),
        // parent_table_name
        String(""),
        // is_unique
        DialectBoolValue(true),
        // is_null_filtered
        DialectBoolValue(false),
        // index_state
        NullString(),
        // filter
        NullString(),
        // spanner_is_managed
        DialectBoolValue(false),
        // search_partition_by
        googlesql::Value::Null(googlesql::types::StringArrayType()),
        // search_order_by
        googlesql::Value::Null(googlesql::types::StringArrayType()),
    });
    if (dialect_ == DatabaseDialect::POSTGRESQL) {
      // Swap option_type and option_value as the order is different.
      std::swap(rows.back()[9], rows.back()[10]);
    }
  }

  for (const Queue* queue : default_schema_->queues()) {
    const auto& [table_schema_part, table_name_part] =
        GetSchemaAndNameForInformationSchema(queue->Name());
    rows.push_back({
        // table_catalog
        DialectTableCatalog(),
        // table_schema
        String(table_schema_part),
        // table_name
        String(table_name_part),
        // index_name
        String(kPrimary_Key),
        // index_type
        String(kPrimary_Key),
        // parent_table_name
        String(""),
        // is_unique
        DialectBoolValue(true),
        // is_null_filtered
        DialectBoolValue(false),
        // index_state
        NullString(),
        // filter
        NullString(),
        // spanner_is_managed
        DialectBoolValue(false),
        // search_partition_by
        googlesql::Value::Null(googlesql::types::StringArrayType()),
        // search_order_by
        googlesql::Value::Null(googlesql::types::StringArrayType()),
    });
    if (dialect_ == DatabaseDialect::POSTGRESQL) {
      // Swap option_type and option_value as the order is different.
      std::swap(rows.back()[9], rows.back()[10]);
    }
  }

  // The primary key index for tables in the INFORMATION_SCHEMA are not added in
  // the PG dialect in production so we also don't add it in the emulator.
  if (dialect_ != DatabaseDialect::POSTGRESQL) {
    // Add the primary key index for tables that live in INFORMATION_SCHEMA.
    for (const auto& table : this->tables()) {
      rows.push_back({
          // table_catalog
          DialectTableCatalog(),
          // table_schema
          String(kInformationSchema),
          // table_name
          String(table->Name()),
          // index_name
          String(kPrimary_Key),
          // index_type
          String(kPrimary_Key),
          // parent_table_name
          String(""),
          // is_unique
          Bool(true),
          // is_null_filtered
          Bool(false),
          // index_state
          NullString(),
          // filter
          NullString(),
          // spanner_is_managed
          Bool(false),
          // search_partition_by
          googlesql::Value::Null(googlesql::types::StringArrayType()),
          // search_order_by
          googlesql::Value::Null(googlesql::types::StringArrayType()),
      });
    }
  }

  // Add table to catalog.
  indexes->SetContents(rows);
}

// Fills the "information_schema.index_columns" table based on the
// specifications provided for each dialect:
// GoogleSQL:
// https://cloud.google.com/spanner/docs/information-schema#index_columns
// PostgreSQL:
// https://cloud.google.com/spanner/docs/information-schema-pg#index_columns
//
// Rows are added for each table defined in the default schema for both
// dialects, as well as for tables in the information schema for the GSQL
// dialect.
void InformationSchemaCatalog::FillIndexColumnsTable() {
  auto index_columns =
      tables_by_name_.at(GetNameForDialect(kIndexColumns)).get();

  // Add table rows.
  std::vector<std::vector<googlesql::Value>> rows;
  for (const Table* table : default_schema_->tables()) {
    const auto& [table_schema_part, table_name_part] =
        GetSchemaAndNameForInformationSchema(table->Name());
    // Add normal indexes.
    for (const Index* index : table->indexes()) {
      int pos = 1;
      // Add key columns.
      for (const KeyColumn* key_column : index->key_columns()) {
        rows.push_back({// table_catalog
                        DialectTableCatalog(),
                        // table_schema
                        String(table_schema_part),
                        // table_name
                        String(table_name_part),
                        // index_name
                        String(SDLObjectName::GetInSchemaName(index->Name())),
                        // index_type
                        String(IndexType(index)),
                        // column_name
                        String(key_column->column()->Name()),
                        // ordinal_position
                        Int64(pos++),
                        // column_ordering
                        index->is_vector_index() || index->is_search_index()
                            ? NullString()
                            : DialectColumnOrdering(key_column),
                        // is_nullable
                        String(key_column->column()->is_nullable() &&
                                       !index->is_null_filtered()
                                   ? kYes
                                   : kNo),
                        // spanner_type
                        GetSpannerType(key_column->column())});
      }
      if (index->is_search_index()) {
        // Add partition columns.
        for (const Column* column : index->partition_by()) {
          rows.push_back({
              // table_catalog
              DialectTableCatalog(),
              // table_schema
              String(table_schema_part),
              // table_name
              String(table_name_part),
              // index_name
              String(SDLObjectName::GetInSchemaName(index->Name())),
              // index_type
              String(kSearchIndex),
              // column_name
              String(column->Name()),
              // ordinal_position
              Int64(pos++),
              // column_ordering
              String("ASC"),
              // is_nullable
              String(column->is_nullable() ? kYes : kNo),
              // spanner_type
              GetSpannerType(column),
          });
        }
        // Add order columns.
        for (const KeyColumn* key_column : index->order_by()) {
          rows.push_back({
              // table_catalog
              DialectTableCatalog(),
              // table_schema
              String(table_schema_part),
              // table_name
              String(table_name_part),
              // index_name
              String(SDLObjectName::GetInSchemaName(index->Name())),
              // index_type
              String(kSearchIndex),
              // column_name
              String(key_column->column()->Name()),
              // ordinal_position
              Int64(pos++),
              // column_ordering
              DialectColumnOrdering(key_column),
              // is_nullable
              String(key_column->column()->is_nullable() ? kYes : kNo),
              // spanner_type
              GetSpannerType(key_column->column()),
          });
        }
      }
      // Add storing columns.
      for (const Column* column : index->stored_columns()) {
        rows.push_back({
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(table_schema_part),
            // table_name
            String(table_name_part),
            // index_name
            String(SDLObjectName::GetInSchemaName(index->Name())),
            // index_type
            String(IndexType(index)),
            // column_name
            String(column->Name()),
            // ordinal_position
            NullInt64(),
            // column_ordering
            NullString(),
            // is_nullable
            String(column->is_nullable() ? kYes : kNo),
            // spanner_type
            GetSpannerType(column),
        });
      }
    }

    // Add the primary key columns.
    {
      int pos = 1;
      for (const KeyColumn* key_column : table->primary_key()) {
        rows.push_back({
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(table_schema_part),
            // table_name
            String(table_name_part),
            // index_name
            String(kPrimary_Key),
            // index_type
            String(kPrimary_Key),
            // column_name
            String(key_column->column()->Name()),
            // ordinal_position
            Int64(pos++),
            // column_ordering
            DialectColumnOrdering(key_column),
            // is_nullable
            String(key_column->column()->is_nullable() ? kYes : kNo),
            // spanner_type
            GetSpannerType(key_column->column()),
        });
      }
    }
  }

  for (const Queue* queue : default_schema_->queues()) {
    const auto& [table_schema_part, table_name_part] =
        GetSchemaAndNameForInformationSchema(queue->Name());
    int pos = 1;
    for (const KeyColumn* key_column : queue->primary_key()) {
      rows.push_back({
          // table_catalog
          DialectTableCatalog(),
          // table_schema
          String(table_schema_part),
          // table_name
          String(table_name_part),
          // index_name
          String(kPrimary_Key),
          // index_type
          String(kPrimary_Key),
          // column_name
          String(key_column->column()->Name()),
          // ordinal_position
          Int64(pos++),
          // column_ordering
          DialectColumnOrdering(key_column),
          // is_nullable
          String(key_column->column()->is_nullable() ? kYes : kNo),
          // spanner_type
          GetSpannerType(key_column->column()),
      });
    }
  }

  // The primary key columns for tables in the INFORMATION_SCHEMA are not added
  // in the PG dialect in production so we also don't add it in the emulator.
  if (dialect_ != DatabaseDialect::POSTGRESQL) {
    // Add the information schema primary key columns.
    for (const auto& table : this->tables()) {
      int primary_key_ordinal = 1;
      for (int i = 0; i < table->NumColumns(); ++i) {
        const auto* column = table->GetColumn(i);
        const auto* metadata = FindKeyColumnMetadata(dialect_, table, column);
        if (metadata == nullptr) {
          continue;  // Not a primary key column.
        }
        rows.push_back({
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(kInformationSchema),
            // table_name
            String(table->Name()),
            // index_name
            String(kPrimary_Key),
            // index_type
            String(kPrimary_Key),
            // column_name
            String(column->Name()),
            // ordinal_position
            Int64(metadata->primary_key_ordinal > 0
                      ? metadata->primary_key_ordinal
                      : primary_key_ordinal++),
            // column_ordering
            String(metadata->column_ordering),
            // is_nullable
            String(metadata->is_nullable),
            // spanner_type
            String(metadata->spanner_type),
        });
      }
    }
  }

  index_columns->SetContents(rows);
}

// Fills the "information_schema.column_options" table based on the
// specifications provided for each dialect:
// GoogleSQL:
// https://cloud.google.com/spanner/docs/information-schema#column_options
// PostgreSQL:
// https://cloud.google.com/spanner/docs/information-schema-pg#column_options
//
// Rows are added for each table defined in the default schema for just the GSQL
// dialect.
void InformationSchemaCatalog::FillColumnOptionsTable() {
  auto column_options =
      tables_by_name_.at(GetNameForDialect(kColumnOptions)).get();

  std::vector<std::vector<googlesql::Value>> rows;
  for (const Table* table : default_schema_->tables()) {
    const auto& [schema_part, table_name_part] =
        GetSchemaAndNameForInformationSchema(table->Name());
    for (const Column* column : table->columns()) {
      if (column->allows_commit_timestamp()) {
        std::vector<googlesql::Value> row = {
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(schema_part),
            // table_name
            String(table_name_part),
            // column_name
            String(column->Name()),
            // option_name
            String(kAllowCommitTimestamp),
            // option_type
            (dialect_ == DatabaseDialect::POSTGRESQL) ? String(kBoolean)
                                                      : String(kBool),
            // option_value
            String(kTrue)};
        if (dialect_ == DatabaseDialect::POSTGRESQL) {
          // Swap option_type and option_value as the order is different.
          std::swap(row[5], row[6]);
        }
        rows.push_back(std::move(row));
      }
      if (column->locality_group()) {
        std::vector<googlesql::Value> row = {
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(schema_part),
            // table_name
            String(table_name_part),
            // column_name
            String(column->Name()),
            // option_name
            String(kLocalityGroup),
            // option_type
            (dialect_ == DatabaseDialect::POSTGRESQL)
                ? String(kCharacterVarying)
                : String(kString),
            // option_value
            String(column->locality_group()->Name())};
        if (dialect_ == DatabaseDialect::POSTGRESQL) {
          // Swap option_type and option_value as the order is different.
          std::swap(row[5], row[6]);
        }
        rows.push_back(std::move(row));
      }
    }
  }
  for (const Queue* queue : default_schema_->queues()) {
    const auto& [schema_part, queue_name_part] =
        GetSchemaAndNameForInformationSchema(queue->Name());
    for (const Column* column : queue->columns()) {
      if (column->allows_commit_timestamp()) {
        std::vector<googlesql::Value> row = {
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(schema_part),
            // table_name
            String(queue_name_part),
            // column_name
            String(column->Name()),
            // option_name
            String(kAllowCommitTimestamp),
            // option_type
            (dialect_ == DatabaseDialect::POSTGRESQL) ? String(kBoolean)
                                                      : String(kBool),
            // option_value
            String(kTrue)};
        if (dialect_ == DatabaseDialect::POSTGRESQL) {
          // Swap option_type and option_value as the order is different.
          std::swap(row[5], row[6]);
        }
        rows.push_back(std::move(row));
      }
    }
  }

  column_options->SetContents(rows);
}

// Fills the "information_schema.table_constraints" table based on the
// specifications provided for each dialect:
// GoogleSQL:
// https://cloud.google.com/spanner/docs/information-schema#table_constraints
// PostgreSQL:
// https://cloud.google.com/spanner/docs/information-schema-pg#table_constraints
//
// Rows are added for each table defined in the default schema for both
// dialects, as well as for tables in the information schema for the GSQL
// dialect.
void InformationSchemaCatalog::FillTableConstraintsTable() {
  auto table_constraints =
      tables_by_name_.at(GetNameForDialect(kTableConstraints)).get();

  std::vector<std::vector<googlesql::Value>> rows;

  // Add the user table constraints.
  for (const auto* table : default_schema_->tables()) {
    const auto& [table_schema_part, table_name_part] =
        GetSchemaAndNameForInformationSchema(table->Name());
    // Add the primary key.
    rows.push_back({
        // constraint_catalog
        DialectTableCatalog(),
        // constraint_schema
        String(table_schema_part),
        // constraint_name
        String(PrimaryKeyName(table)),
        // table_catalog
        DialectTableCatalog(),
        // table_schema
        String(table_schema_part),
        // table_name
        String(table_name_part),
        // constraint_type,
        String(kPrimaryKey),
        // is_deferrable,
        String(kNo),
        // initially_deferred,
        String(kNo),
        // enforced,
        String(kYes),
    });

    // Add the NOT NULL check constraints.
    for (const auto* column : table->columns()) {
      if (column->is_nullable()) {
        continue;
      }
      rows.push_back({
          // constraint_catalog
          DialectTableCatalog(),
          // constraint_schema
          String(table_schema_part),
          // constraint_name
          String(CheckNotNullName(table, column)),
          // table_catalog
          DialectTableCatalog(),
          // table_schema
          String(table_schema_part),
          // table_name
          String(table_name_part),
          // constraint_type,
          String(kCheck),
          // is_deferrable,
          String(kNo),
          // initially_deferred,
          String(kNo),
          // enforced,
          String(kYes),
      });
    }

    // Add the check constraints defined by the GOOGLESQL_VLOG keyword.
    for (const auto* check_constraint : table->check_constraints()) {
      rows.push_back({
          // constraint_catalog
          DialectTableCatalog(),
          // constraint_schema
          String(table_schema_part),
          // constraint_name
          String(check_constraint->Name()),
          // table_catalog
          DialectTableCatalog(),
          // table_schema
          String(table_schema_part),
          // table_name
          String(table_name_part),
          // constraint_type,
          String(kCheck),
          // is_deferrable,
          String(kNo),
          // initially_deferred,
          String(kNo),
          // enforced,
          String(kYes),
      });
    }
    // Add the foreign keys.
    for (const auto* foreign_key : table->foreign_keys()) {
      rows.push_back({
          // constraint_catalog
          DialectTableCatalog(),
          // constraint_schema
          String(table_schema_part),
          // constraint_name
          String(SDLObjectName::GetInSchemaName(foreign_key->Name())),
          // table_catalog
          DialectTableCatalog(),
          // table_schema
          String(table_schema_part),
          // table_name
          String(table_name_part),
          // constraint_type,
          String(kForeignKey),
          // is_deferrable,
          String(kNo),
          // initially_deferred,
          String(kNo),
          // enforced,
          foreign_key->enforced() ? String(kYes) : String(kNo),
      });

      // Add the foreign key's unique backing index as a unique constraint.
      const auto& [referenced_table_schema_part, referenced_table_name_part] =
          GetSchemaAndNameForInformationSchema(
              foreign_key->referenced_table()->Name());
      if (foreign_key->referenced_index()) {
        rows.push_back({
            // constraint_catalog
            DialectTableCatalog(),
            // constraint_schema
            DialectDefaultSchema(),
            // constraint_name
            String(foreign_key->referenced_index()->Name()),
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(referenced_table_schema_part),
            // table_name
            String(referenced_table_name_part),
            // constraint_type,
            String(kUnique),
            // is_deferrable,
            String(kNo),
            // initially_deferred,
            String(kNo),
            // enforced,
            String(kYes),
        });
      }
    }
  }

  // Production doesn't add check constraints for the information schema so we
  // also don't add it in the emulator.
  if (dialect_ != DatabaseDialect::POSTGRESQL) {
    // Add the information schema constraints.
    for (const auto* table : this->tables()) {
      // Add the primary key.
      rows.push_back({
          // constraint_catalog
          DialectTableCatalog(),
          // constraint_schema
          String(kInformationSchema),
          // constraint_name
          String(PrimaryKeyName(table)),
          // table_catalog
          DialectTableCatalog(),
          // table_schema
          String(kInformationSchema),
          // table_name
          String(table->Name()),
          // constraint_type
          String(kPrimaryKey),
          // is_deferrable,
          String(kNo),
          // initially_deferred
          String(kNo),
          // enforced
          String(kYes),
      });

      // Add the NOT NULL check constraints.
      for (int i = 0; i < table->NumColumns(); ++i) {
        const auto* column = table->GetColumn(i);
        const auto& metadata = GetColumnMetadata(dialect_, table, column);
        if (IsNullable(metadata)) {
          continue;
        }
        rows.push_back({
            // constraint_catalog
            DialectTableCatalog(),
            // constraint_schema
            String(kInformationSchema),
            // constraint_name
            String(CheckNotNullName(table, column)),
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(kInformationSchema),
            // table_name
            String(table->Name()),
            // constraint_type,
            String(kCheck),
            // is_deferrable,
            String(kNo),
            // initially_deferred,
            String(kNo),
            // enforced,
            String(kYes),
        });
      }
    }
  }

  table_constraints->SetContents(rows);
}

// Fills the "information_schema.check_constraints" table based on the
// specifications provided for each dialect:
// GoogleSQL:
// https://cloud.google.com/spanner/docs/information-schema#check_constraints
// PostgreSQL:
// https://cloud.google.com/spanner/docs/information-schema-pg#check_constraints
//
// Rows are added for each table defined in the default schema for both
// dialects, as well as for tables in the information schema for the GSQL
// dialect.
void InformationSchemaCatalog::FillCheckConstraintsTable() {
  auto check_constraints =
      tables_by_name_.at(GetNameForDialect(kCheckConstraints)).get();

  std::vector<std::vector<googlesql::Value>> rows;

  // Add the user table check constraints.
  for (const auto* table : default_schema_->tables()) {
    const auto& [table_schema_part, table_name_part] =
        GetSchemaAndNameForInformationSchema(table->Name());
    // Add the NOT NULL check constraints.
    for (const auto* column : table->columns()) {
      if (column->is_nullable()) {
        continue;
      }
      rows.push_back({
          // constraint_catalog
          DialectTableCatalog(),
          // constraint_schema
          String(table_schema_part),
          // constraint_name
          String(CheckNotNullName(table, column)),
          // check clause
          String(CheckNotNullClause(column->Name())),
          // spanner state
          String(kCommitted),
      });
    }

    // Add the check constraints defined by the GOOGLESQL_VLOG keyword.
    for (const auto* check_constraint : table->check_constraints()) {
      rows.push_back({
          // constraint_catalog
          DialectTableCatalog(),
          // constraint_schema
          String(table_schema_part),
          // constraint_name
          String(SDLObjectName::GetInSchemaName(check_constraint->Name())),
          // check clause
          String(dialect_ == DatabaseDialect::POSTGRESQL
                     ? check_constraint->original_expression().value()
                     : check_constraint->expression()),
          // original_expression() is not yet visible externally.
          // spanner state
          String(kCommitted),
      });
    }
  }

  // Production doesn't add check constraints for the information schema so we
  // also don't add it in the emulator.
  if (dialect_ != DatabaseDialect::POSTGRESQL) {
    // Add the information schema constraints.
    for (const auto* table : this->tables()) {
      // Add the NOT NULL check constraints.
      for (int i = 0; i < table->NumColumns(); ++i) {
        const auto* column = table->GetColumn(i);
        const auto& metadata = GetColumnMetadata(dialect_, table, column);
        if (IsNullable(metadata)) {
          continue;
        }
        rows.push_back({
            // constraint_catalog
            DialectTableCatalog(),
            // constraint_schema
            String(kInformationSchema),
            // constraint_name
            String(CheckNotNullName(table, column)),
            // check clause
            String(CheckNotNullClause(column->Name())),
            // spanner state
            String(kCommitted),
        });
      }
    }
  }
  check_constraints->SetContents(rows);
}

// Fills the "information_schema.constraint_table_usage" table based on the
// specifications provided for each dialect:
// GoogleSQL:
// https://cloud.google.com/spanner/docs/information-schema#constraint_table_usage
// PostgreSQL:
// https://cloud.google.com/spanner/docs/information-schema-pg#constraint_table_usage
//
// Rows are added for each table defined in the default schema for both
// dialects, as well as for tables in the information schema for the GSQL
// dialect.
void InformationSchemaCatalog::FillConstraintTableUsageTable() {
  auto constraint_table_usage =
      tables_by_name_.at(GetNameForDialect(kConstraintTableUsage)).get();

  std::vector<std::vector<googlesql::Value>> rows;

  // Add the user table constraints.
  for (const auto* table : default_schema_->tables()) {
    const auto& [table_schema_part, table_name_part] =
        GetSchemaAndNameForInformationSchema(table->Name());
    // Add the primary key.
    rows.push_back({
        // table_catalog
        DialectTableCatalog(),
        // table_schema
        String(table_schema_part),
        // table_name
        String(table_name_part),
        // constraint_catalog
        DialectTableCatalog(),
        // constraint_schema
        String(table_schema_part),
        // constraint_name
        String(PrimaryKeyName(table)),
    });

    // Production doesn't add check constraints to the information schema for
    // this table so we also don't add it in the emulator.
    if (dialect_ != DatabaseDialect::POSTGRESQL) {
      // Add the NOT NULL check constraints.
      for (const auto* column : table->columns()) {
        if (column->is_nullable()) {
          continue;
        }
        rows.push_back({
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(table_schema_part),
            // table_name
            String(table_name_part),
            // constraint_catalog
            DialectTableCatalog(),
            // constraint_schema
            String(table_schema_part),
            // constraint_name
            String(CheckNotNullName(table, column)),
        });
      }

      // Add the check constraints defined by the GOOGLESQL_VLOG keyword.
      for (const auto* check_constraint : table->check_constraints()) {
        rows.push_back({
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(table_schema_part),
            // table_name
            String(table_name_part),
            // constraint_catalog
            DialectTableCatalog(),
            // constraint_schema
            String(table_schema_part),
            // constraint_name
            String(SDLObjectName::GetInSchemaName(check_constraint->Name())),
        });
      }
    }

    // Add the foreign keys.
    for (const auto* foreign_key : table->foreign_keys()) {
      const auto& [referenced_table_schema_part, referenced_table_name_part] =
          GetSchemaAndNameForInformationSchema(
              foreign_key->referenced_table()->Name());
      rows.push_back({
          // table_catalog
          DialectTableCatalog(),
          // table_schema
          String(referenced_table_schema_part),
          // table_name
          String(referenced_table_name_part),
          // constraint_catalog
          DialectTableCatalog(),
          // constraint_schema
          String(table_schema_part),
          // constraint_name
          String(SDLObjectName::GetInSchemaName(foreign_key->Name())),
      });

      // Add the foreign key's unique backing index as a unique constraint.
      if (foreign_key->referenced_index()) {
        rows.push_back({
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(referenced_table_schema_part),
            // table_name
            String(referenced_table_name_part),
            // constraint_catalog
            DialectTableCatalog(),
            // constraint_schema
            String(table_schema_part),
            // constraint_name
            String(foreign_key->referenced_index()->Name()),
        });
      }
    }
  }

  // Production doesn't add check constraints for the information schema so we
  // also don't add it in the emulator.
  if (dialect_ != DatabaseDialect::POSTGRESQL) {
    // Add the information schema constraints.
    for (const auto* table : this->tables()) {
      // Add the primary key.
      rows.push_back({
          // table_catalog
          DialectTableCatalog(),
          // table_schema
          String(kInformationSchema),
          // table_name
          String(table->Name()),
          // constraint_catalog
          DialectTableCatalog(),
          // constraint_schema
          String(kInformationSchema),
          // constraint_name
          String(PrimaryKeyName(table)),
      });

      // Add the NOT NULL check constraints.
      for (int i = 0; i < table->NumColumns(); ++i) {
        const auto* column = table->GetColumn(i);
        const auto& metadata = GetColumnMetadata(dialect_, table, column);
        if (IsNullable(metadata)) {
          continue;
        }
        rows.push_back({
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(kInformationSchema),
            // table_name
            String(table->Name()),
            // constraint_catalog
            DialectTableCatalog(),
            // constraint_schema
            String(kInformationSchema),
            // constraint_name
            String(CheckNotNullName(table, column)),
        });
      }
    }
  }

  constraint_table_usage->SetContents(rows);
}

// Fills the "information_schema.referential_constraints" table based on the
// specifications provided for each dialect:
// GoogleSQL:
// https://cloud.google.com/spanner/docs/information-schema#referential_constraints
// PostgreSQL:
// https://cloud.google.com/spanner/docs/information-schema-pg#referential_constraints
//
// Rows are added for each foreign key defined in the default schema for both
// dialects.
void InformationSchemaCatalog::FillReferentialConstraintsTable() {
  auto referential_constraints =
      tables_by_name_.at(GetNameForDialect(kReferentialConstraints)).get();

  std::vector<std::vector<googlesql::Value>> rows;

  // Add the foreign key constraints.
  for (const auto* table : default_schema_->tables()) {
    const auto& [table_schema_part, table_name_part] =
        GetSchemaAndNameForInformationSchema(table->Name());
    for (const auto* foreign_key : table->foreign_keys()) {
      const auto& [referenced_table_schema_part, referenced_table_name_part] =
          GetSchemaAndNameForInformationSchema(
              foreign_key->referenced_table()->Name());
      absl::string_view delete_rule = kNoAction;
      if (foreign_key->on_delete_action() == ForeignKey::Action::kCascade) {
        delete_rule = kCascade;
      } else if (foreign_key->on_delete_action() ==
                 ForeignKey::Action::kSetNull) {
        delete_rule = kSetNull;
      }
      rows.push_back({
          // constraint_catalog
          DialectTableCatalog(),
          // constraint_schema
          String(table_schema_part),
          // constraint_name
          String(SDLObjectName::GetInSchemaName(foreign_key->Name())),
          // unique_constraint_catalog
          DialectTableCatalog(),
          // unique_constraint_schema
          String(referenced_table_schema_part),
          // unique_constraint_name
          String(ForeignKeyReferencedIndexName(foreign_key)),
          // match_option
          String(dialect_ == DatabaseDialect::POSTGRESQL ? kNone : kSimple),
          // update_rule
          String(kNoAction),
          // delete_rule
          String(delete_rule),
          // spanner_state
          String(kCommitted),
      });
    }
  }

  referential_constraints->SetContents(rows);
}

// Fills the "information_schema.key_column_usage" table based on the
// specifications provided for each dialect:
// GoogleSQL:
// https://cloud.google.com/spanner/docs/information-schema#key_column_usage
// PostgreSQL:
// https://cloud.google.com/spanner/docs/information-schema-pg#key_column_usage
//
// Rows are added for each key column defined in the default schema for both
// dialects, as well as for key columns in the information schema for the GSQL
// dialect.
void InformationSchemaCatalog::FillKeyColumnUsageTable() {
  auto key_column_usage =
      tables_by_name_.at(GetNameForDialect(kKeyColumnUsage)).get();

  std::vector<std::vector<googlesql::Value>> rows;
  for (const auto* table : default_schema_->tables()) {
    const auto& [table_schema_part, table_name_part] =
        GetSchemaAndNameForInformationSchema(table->Name());

    // Add the primary key columns.
    int table_ordinal = 1;
    for (const auto* key_column : table->primary_key()) {
      rows.push_back({
          // constraint_catalog
          DialectTableCatalog(),
          // constraint_schema
          String(table_schema_part),
          // constraint_name
          String(PrimaryKeyName(table)),
          // table_catalog
          DialectTableCatalog(),
          // table_schema
          String(table_schema_part),
          // table_name
          String(table_name_part),
          // column_name
          String(key_column->column()->Name()),
          // ordinal_position
          Int64(table_ordinal++),
          // position_in_unique_constraint
          NullString(),
      });
    }

    // Add the foreign keys.
    for (const auto* foreign_key : table->foreign_keys()) {
      // Add the foreign key referencing columns.
      int foreign_key_ordinal = 1;
      for (const auto* column : foreign_key->referencing_columns()) {
        rows.push_back({
            // constraint_catalog
            DialectTableCatalog(),
            // constraint_schema
            String(table_schema_part),
            // constraint_name
            String(SDLObjectName::GetInSchemaName(foreign_key->Name())),
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(table_schema_part),
            // table_name
            String(table_name_part),
            // column_name
            String(column->Name()),
            // ordinal_position
            Int64(foreign_key_ordinal),
            // position_in_unique_constraint
            Int64(foreign_key_ordinal),
        });
        ++foreign_key_ordinal;
      }

      // Add the foreign key's unique backing index columns.
      if (foreign_key->referenced_index()) {
        const auto& [referenced_table_schema_part, referenced_table_name_part] =
            GetSchemaAndNameForInformationSchema(
                foreign_key->referenced_table()->Name());
        int index_ordinal = 1;
        for (const auto* key_column :
             foreign_key->referenced_index()->key_columns()) {
          rows.push_back({
              // constraint_catalog
              DialectTableCatalog(),
              // constraint_schema
              String(table_schema_part),
              // constraint_name
              String(SDLObjectName::GetInSchemaName(
                  foreign_key->referenced_index()->Name())),
              // table_catalog
              DialectTableCatalog(),
              // table_schema
              String(referenced_table_schema_part),
              // table_name
              String(referenced_table_name_part),
              // column_name
              String(key_column->column()->Name()),
              // ordinal_position
              Int64(index_ordinal++),
              // position_in_unique_constraint
              NullInt64(),
          });
        }
      }
    }
  }

  // Production doesn't add check constraints for the information schema so we
  // also don't add it in the emulator.
  if (dialect_ != DatabaseDialect::POSTGRESQL) {
    // Add the information schema primary key columns.
    for (const auto& table : this->tables()) {
      int primary_key_ordinal = 1;
      for (int i = 0; i < table->NumColumns(); ++i) {
        const auto* column = table->GetColumn(i);
        const auto* metadata = FindKeyColumnMetadata(dialect_, table, column);
        if (metadata == nullptr) {
          continue;  // Not a primary key column.
        }
        rows.push_back({
            // constraint_catalog
            DialectTableCatalog(),
            // constraint_schema
            String(kInformationSchema),
            // constraint_name
            String(PrimaryKeyName(table)),
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(kInformationSchema),
            // table_name
            String(table->Name()),
            // column_name
            String(metadata->column_name),
            // ordinal_position
            Int64(metadata->primary_key_ordinal > 0
                      ? metadata->primary_key_ordinal
                      : primary_key_ordinal++),
            // position_in_unique_constraint
            NullString(),
        });
      }
    }
  }

  key_column_usage->SetContents(rows);
}

// Fills the "information_schema.constraints_column_usage" table based on the
// specifications provided for each dialect:
// GoogleSQL:
// https://cloud.google.com/spanner/docs/information-schema#constraints_column_usage
// PostgreSQL:
// https://cloud.google.com/spanner/docs/information-schema-pg#constraints_column_usage
//
// Rows are added for each column defined in the default schema for both
// dialects, as well as for columns in the information schema for the GSQL
// dialect.
void InformationSchemaCatalog::FillConstraintColumnUsageTable() {
  auto constraint_column_usage =
      tables_by_name_.at(GetNameForDialect(kConstraintColumnUsage)).get();

  std::vector<std::vector<googlesql::Value>> rows;
  for (const auto* table : default_schema_->tables()) {
    const auto& [table_schema_part, table_name_part] =
        GetSchemaAndNameForInformationSchema(table->Name());
    // Add the primary key columns.
    for (const auto* key_column : table->primary_key()) {
      rows.push_back({
          // table_catalog
          DialectTableCatalog(),
          // table_schema
          String(table_schema_part),
          // table_name
          String(table_name_part),
          // column_name
          String(key_column->column()->Name()),
          // constraint_catalog
          DialectTableCatalog(),
          // constraint_schema
          String(table_schema_part),
          // constraint_name
          String(PrimaryKeyName(table)),
      });
    }

    // Add the NOT NULL check constraints.
    for (const auto* column : table->columns()) {
      if (column->is_nullable()) {
        continue;
      }
      rows.push_back({
          // table_catalog
          DialectTableCatalog(),
          // table_schema
          String(table_schema_part),
          // table_name
          String(table_name_part),
          // column_name
          String(column->Name()),
          // constraint_catalog
          DialectTableCatalog(),
          // constraint_schema
          String(table_schema_part),
          // constraint_name
          String(CheckNotNullName(table, column)),
      });
    }

    // Add the check constraints defined by the GOOGLESQL_VLOG keyword.
    for (const auto* check_constraint : table->check_constraints()) {
      for (const auto* dep_column : check_constraint->dependent_columns()) {
        rows.push_back({
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(table_schema_part),
            // table_name
            String(table_name_part),
            // column_name
            String(dep_column->Name()),
            // constraint_catalog
            DialectTableCatalog(),
            // constraint_schema
            String(table_schema_part),
            // constraint_name
            String(SDLObjectName::GetInSchemaName(check_constraint->Name())),
        });
      }
    }

    // Add the foreign keys.
    for (const auto* foreign_key : table->foreign_keys()) {
      const auto& [referenced_table_schema_part, referenced_table_name_part] =
          GetSchemaAndNameForInformationSchema(
              foreign_key->referenced_table()->Name());

      // Add the foreign key referenced columns.
      for (const auto* column : foreign_key->referenced_columns()) {
        rows.push_back({
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(referenced_table_schema_part),
            // table_name
            String(referenced_table_name_part),
            // column_name
            String(column->Name()),
            // constraint_catalog
            DialectTableCatalog(),
            // constraint_schema
            String(table_schema_part),
            // constraint_name
            String(SDLObjectName::GetInSchemaName(foreign_key->Name())),
        });
      }

      // Add the foreign key's unique backing index columns.
      if (foreign_key->referenced_index()) {
        for (const auto* key_column :
             foreign_key->referenced_index()->key_columns()) {
          rows.push_back({
              // table_catalog
              DialectTableCatalog(),
              // table_schema
              String(referenced_table_schema_part),
              // table_name
              String(referenced_table_name_part),
              // column_name
              String(key_column->column()->Name()),
              // constraint_catalog
              DialectTableCatalog(),
              // constraint_schema
              String(table_schema_part),
              // constraint_name
              String(SDLObjectName::GetInSchemaName(
                  foreign_key->referenced_index()->Name())),
          });
        }
      }
    }
  }

  // Production doesn't add constraint column usage for the information schema
  // so we also don't add it in the emulator.
  if (dialect_ != DatabaseDialect::POSTGRESQL) {
    // Add the information schema primary key columns.
    for (const auto& table : this->tables()) {
      for (int i = 0; i < table->NumColumns(); ++i) {
        const auto* column = table->GetColumn(i);
        const auto* metadata = FindKeyColumnMetadata(dialect_, table, column);
        if (metadata == nullptr) {
          continue;  // Not a primary key column.
        }
        rows.push_back({
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(kInformationSchema),
            // table_name
            String(table->Name()),
            // column_name
            String(metadata->column_name),
            // constraint_catalog
            DialectTableCatalog(),
            // constraint_schema
            String(kInformationSchema),
            // constraint_name
            String(PrimaryKeyName(table)),
        });
      }
    }

    // Add the information schema NOT NULL check constraints.
    for (const auto& table : this->tables()) {
      for (int i = 0; i < table->NumColumns(); ++i) {
        const auto* column = table->GetColumn(i);
        const auto& metadata = GetColumnMetadata(dialect_, table, column);
        if (IsNullable(metadata)) {
          continue;
        }
        rows.push_back({
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(kInformationSchema),
            // table_name
            String(table->Name()),
            // column_name
            String(metadata.column_name),
            // constraint_catalog
            DialectTableCatalog(),
            // constraint_schema
            String(kInformationSchema),
            // constraint_name
            String(CheckNotNullName(table, column)),
        });
      }
    }
  }

  constraint_column_usage->SetContents(rows);
}

// Fills the "information_schema.views" table based on the specifications
// provided for each dialect:
// GoogleSQL: https://cloud.google.com/spanner/docs/information-schema#views
// PostgreSQL:
// https://cloud.google.com/spanner/docs/information-schema-pg#views
//
// Rows are added for each view defined in the default schema.
void InformationSchemaCatalog::FillViewsTable() {
  auto views = tables_by_name_.at(GetNameForDialect(kViews)).get();

  std::vector<std::vector<googlesql::Value>> rows;
  absl::flat_hash_map<std::string, googlesql::Value> specific_kvs;
  for (const View* view : default_schema_->views()) {
    const auto& [view_schema_part, view_name_part] =
        GetSchemaAndNameForInformationSchema(view->Name());
    specific_kvs[kTableCatalog] = DialectTableCatalog();
    specific_kvs[kTableSchema] = String(view_schema_part);
    specific_kvs[kTableName] = String(view_name_part);
    if (dialect_ == DatabaseDialect::POSTGRESQL) {
      specific_kvs[kViewDefinition] = String(view->body_origin().value());
    } else {
      specific_kvs[kViewDefinition] = String(view->body());
    }
    specific_kvs[kSecurityType] =
        String(view->security() == View::DEFINER ? "DEFINER" : "INVOKER");
    rows.push_back(GetRowFromRowKVs(views, specific_kvs));
    specific_kvs.clear();
  }

  views->SetContents(rows);
}

// Fills the "information_schema.change_treams" table based on the
// specifications provided for each dialect: GoogleSQL:
// https://cloud.google.com/spanner/docs/information-schema#change-streams
// PostgreSQL:
// https://cloud.google.com/spanner/docs/information-schema-pg#change-streams
//
// Rows are added for each change stream defined in the default schema.
void InformationSchemaCatalog::FillChangeStreamsTable() {
  auto change_streams =
      tables_by_name_.at(GetNameForDialect(kChangeStreams)).get();
  std::vector<std::vector<googlesql::Value>> rows;
  absl::flat_hash_map<std::string, googlesql::Value> specific_kvs;
  for (const ChangeStream* change_stream : default_schema_->change_streams()) {
    rows.push_back({// change_stream_catalog
                    DialectTableCatalog(),
                    // change_stream_schema
                    DialectDefaultSchema(),
                    // change_stream_name
                    String(change_stream->Name()),
                    // all
                    DialectBoolValue(change_stream->track_all())});
  }
  change_streams->SetContents(rows);
}

// Fills the "information_schema.change_tream_columns" table based on the
// specifications provided for each dialect: GoogleSQL:
// https://cloud.google.com/spanner/docs/information-schema#change-stream-columns
// PostgreSQL:
// https://cloud.google.com/spanner/docs/information-schema-pg#change-strea-columns
//
// Rows are added for each column tracked explicitly by each change stream
// defined in the default schema.
void InformationSchemaCatalog::FillChangeStreamColumnsTable() {
  auto change_stream_columns =
      tables_by_name_.at(GetNameForDialect(kChangeStreamColumns)).get();
  std::vector<std::vector<googlesql::Value>> rows;
  for (const ChangeStream* change_stream : default_schema_->change_streams()) {
    // Skip change streams tracking the entire database.
    if (change_stream->track_all()) {
      continue;
    }
    for (const auto& table_to_columns :
         change_stream->tracked_tables_columns()) {
      const std::string table_name = table_to_columns.first;
      const auto& [table_schema_part, table_name_part] =
          GetSchemaAndNameForInformationSchema(table_name);
      // Skip change streams tracking the entire table.
      if (change_stream->TracksWholeTable(table_name)) {
        continue;
      }
      for (const auto& column : table_to_columns.second) {
        rows.push_back({
            // change_stream_catalog
            DialectTableCatalog(),
            // change_stream_schema
            DialectDefaultSchema(),
            // change_stream_name
            String(change_stream->Name()),
            // table_catalog
            DialectTableCatalog(),
            // table_schema
            String(table_schema_part),
            // table_name
            String(table_name_part),
            // column_name
            String(column),
        });
      }
    }
  }
  change_stream_columns->SetContents(rows);
}

// Fills the "information_schema.change_tream_options" table based on the
// specifications provided for each dialect: GoogleSQL:
// https://cloud.google.com/spanner/docs/information-schema#change-stream-options
// PostgreSQL:
// https://cloud.google.com/spanner/docs/information-schema-pg#change-streams-options
//
// Rows are added for each explicitly specified option for each change stream
// defined in the default schema.
void InformationSchemaCatalog::FillChangeStreamOptionsTable() {
  auto change_stream_options =
      tables_by_name_.at(GetNameForDialect(kChangeStreamOptions)).get();
  std::vector<std::vector<googlesql::Value>> rows;
  const bool is_pg = dialect_ == DatabaseDialect::POSTGRESQL;
  const char* string_type = is_pg ? kCharacterVarying : kString;
  const char* bool_type = is_pg ? kBoolean : kBool;
  for (const ChangeStream* change_stream : default_schema_->change_streams()) {
    for (const ddl::SetOption& option : change_stream->options()) {
      // ChangeStream::options() only produces string and bool options.
      std::string option_type;
      std::string option_value;
      if (option.has_bool_value()) {
        option_type = bool_type;
        option_value = option.bool_value() ? kTrue : kFalse;
      } else {
        ABSL_DCHECK(option.has_string_value()) << option.DebugString();
        option_type = string_type;
        option_value = option.string_value();
      }
      rows.push_back({
          // change_stream_catalog
          DialectTableCatalog(),
          // change_stream_schema
          DialectDefaultSchema(),
          // change_stream_name
          String(change_stream->Name()),
          // option_name
          String(option.option_name()),
          // option_type
          String(option_type),
          // option_value
          String(option_value),
      });
    }
  }
  change_stream_options->SetContents(rows);
}

// Fills the "information_schema.change_tream_tables" table based on the
// specifications provided for each dialect: GoogleSQL:
// https://cloud.google.com/spanner/docs/information-schema#change-stream-tables
// PostgreSQL:
// https://cloud.google.com/spanner/docs/information-schema-pg#change-strea-tables
//
// Rows are added for each table tracked explicitly by each change stream
// defined in the default schema.
void InformationSchemaCatalog::FillChangeStreamTablesTable() {
  auto change_stream_tables =
      tables_by_name_.at(GetNameForDialect(kChangeStreamTables)).get();
  std::vector<std::vector<googlesql::Value>> rows;
  for (const ChangeStream* change_stream : default_schema_->change_streams()) {
    // Skip change streams tracking the entire database.
    if (change_stream->track_all()) {
      continue;
    }
    for (const auto& table_to_columns :
         change_stream->tracked_tables_columns()) {
      const std::string table_name = table_to_columns.first;
      const auto& [table_schema_part, table_name_part] =
          GetSchemaAndNameForInformationSchema(table_name);
      // A change stream is tracking entire table if it is created for the table
      // without explicit columns.
      const bool is_tracking_all_cols =
          change_stream->TracksWholeTable(table_name);
      rows.push_back({
          // change_stream_catalog
          DialectTableCatalog(),
          // change_stream_schema
          DialectDefaultSchema(),
          // change_stream_name
          String(change_stream->Name()),
          // table_catalog
          DialectTableCatalog(),
          // table_schema
          String(table_schema_part),
          // table_name
          String(table_name_part),
          // all_columns
          DialectBoolValue(is_tracking_all_cols),
      });
    }
  }
  change_stream_tables->SetContents(rows);
}

// Fills the "information_schema.sequences" table based on the
// specifications provided for each dialect: GoogleSQL:
// https://cloud.google.com/spanner/docs/information-schema#sequences
// PostgreSQL:
// https://cloud.google.com/spanner/docs/information-schema-pg#sequences
//
// Rows are added for each sequence defined in the default schema.
void InformationSchemaCatalog::FillSequencesTable() {
  auto sequences = tables_by_name_.at(GetNameForDialect(kSequences)).get();
  std::vector<std::vector<googlesql::Value>> rows;
  for (const Sequence* sequence : default_schema_->user_visible_sequences()) {
    const auto& [sequence_schema_part, sequence_name_part] =
        GetSchemaAndNameForInformationSchema(sequence->Name());
    if (dialect_ == DatabaseDialect::POSTGRESQL) {
      rows.push_back({// sequence_catalog
                      DialectTableCatalog(),
                      // sequence_schema
                      String(sequence_schema_part),
                      // sequence_name
                      String(sequence_name_part),
                      // data_type
                      String("INT64"),
                      // numeric_precision
                      NullInt64(),
                      // numeric_precision_radix
                      NullInt64(),
                      // numeric_scale
                      NullInt64(),
                      // start_value
                      NullInt64(),
                      // minimum_value
                      NullInt64(),
                      // maximum_value
                      NullInt64(),
                      // increment
                      NullInt64(),
                      // cycle_option
                      String(kNo),
                      // sequence_kind
                      String(GetNameForDialect(sequence->sequence_kind_name())),
                      // counter_start_value
                      (sequence->start_with_counter().has_value()
                           ? Int64(sequence->start_with_counter().value())
                           : NullInt64()),
                      // skip_range_min
                      (sequence->skip_range_min().has_value()
                           ? Int64(sequence->skip_range_min().value())
                           : NullInt64()),
                      // skip_range_max
                      (sequence->skip_range_max().has_value()
                           ? Int64(sequence->skip_range_max().value())
                           : NullInt64())});
    } else {
      rows.push_back({// catalog
                      DialectTableCatalog(),
                      // schema
                      String(sequence_schema_part),
                      // name
                      String(sequence_name_part),
                      // data_type
                      String("INT64")});
    }
  }
  sequences->SetContents(rows);
}

// Fills the "information_schema.sequences" table based on the
// specifications provided for GoogleSQL:
// https://cloud.google.com/spanner/docs/information-schema#sequence_options //
// NOLINT
void InformationSchemaCatalog::FillSequenceOptionsTable() {
  if (dialect_ == DatabaseDialect::POSTGRESQL) {
    // PostgreSQL dialect does not have the SEQUENCE_OPTIONS table.
    return;
  }
  auto sequences =
      tables_by_name_.at(GetNameForDialect(kSequenceOptions)).get();
  std::vector<std::vector<googlesql::Value>> rows;
  for (const Sequence* sequence : default_schema_->user_visible_sequences()) {
    const auto& [sequence_schema_part, sequence_name_part] =
        GetSchemaAndNameForInformationSchema(sequence->Name());
    rows.push_back(
        {// catalog
         DialectTableCatalog(),
         // schema
         String(sequence_schema_part),
         // name
         String(sequence_name_part),
         // option_name
         String("sequence_kind"),
         // option_type
         String("STRING"),
         // option_value
         String(absl::AsciiStrToLower(sequence->sequence_kind_name()))});
    if (sequence->skip_range_min().has_value()) {
      rows.push_back({// catalog
                      DialectTableCatalog(),
                      // schema
                      String(sequence_schema_part),
                      // name
                      String(sequence_name_part),
                      // option_name
                      String("skip_range_min"),
                      // option_type
                      String("INT64"),
                      // option_value
                      Int64(sequence->skip_range_min().value())});
    }
    if (sequence->skip_range_max().has_value()) {
      rows.push_back({// catalog
                      DialectTableCatalog(),
                      // schema
                      String(sequence_schema_part),
                      // name
                      String(sequence_name_part),
                      // option_name
                      String("skip_range_max"),
                      // option_type
                      String("INT64"),
                      // option_value
                      Int64(sequence->skip_range_max().value())});
    }
    if (sequence->start_with_counter().has_value()) {
      rows.push_back({// catalog
                      DialectTableCatalog(),
                      // schema
                      String(sequence_schema_part),
                      // name
                      String(sequence_name_part),
                      // option_name
                      String("start_with_counter"),
                      // option_type
                      String("INT64"),
                      // option_value
                      Int64(sequence->start_with_counter().value())});
    }
  }
  sequences->SetContents(rows);
}

void InformationSchemaCatalog::FillModelsTable() {
  if (dialect_ == DatabaseDialect::POSTGRESQL) {
    return;
  }

  std::vector<std::vector<googlesql::Value>> rows;
  for (const Model* model : default_schema_->models()) {
    const auto& [model_schema_part, model_name_part] =
        GetSchemaAndNameForInformationSchema(model->Name());
    rows.push_back({
        // model_catalog
        DialectTableCatalog(),
        // model_schema
        String(model_schema_part),
        // model_name
        String(model_name_part),
        // is_remote
        Bool(model->is_remote()),
    });
  }

  tables_by_name_.at(GetNameForDialect(kModels))->SetContents(rows);
}

void InformationSchemaCatalog::FillModelOptionsTable() {
  if (dialect_ == DatabaseDialect::POSTGRESQL) {
    return;
  }

  std::vector<std::vector<googlesql::Value>> rows;
  for (const Model* model : default_schema_->models()) {
    const auto& [model_schema_part, model_name_part] =
        GetSchemaAndNameForInformationSchema(model->Name());
    if (model->default_batch_size().has_value()) {
      rows.push_back({
          // model_catalog
          DialectTableCatalog(),
          // model_schema
          String(model_schema_part),
          // model_name
          String(model_name_part),
          // option_name
          String("default_batch_size"),
          // option_type
          String("INT64"),
          // option_value
          Int64(*model->default_batch_size()),
      });
    }
    if (model->endpoint().has_value()) {
      rows.push_back({
          // model_catalog
          DialectTableCatalog(),
          // model_schema
          String(model_schema_part),
          // model_name
          String(model_name_part),
          // option_name
          String("endpoint"),
          // option_type
          String("STRING"),
          // option_value
          String(*model->endpoint()),
      });
    }
    if (!model->endpoints().empty()) {
      rows.push_back({
          // model_catalog
          DialectTableCatalog(),
          // model_schema
          String(model_schema_part),
          // model_name
          String(model_name_part),
          // option_name
          String("endpoints"),
          // option_type
          String("ARRAY<STRING>"),
          // option_value
          String(absl::StrCat(
              "[",
              absl::StrJoin(model->endpoints(), ", ",
                            [](std::string* out, const std::string& endpoint) {
                              absl::StrAppend(out, "'", endpoint, "'");
                            }),
              "]")),
      });
    }
  }

  tables_by_name_.at(GetNameForDialect(kModelOptions))->SetContents(rows);
}

void InformationSchemaCatalog::FillModelColumnsTable() {
  if (dialect_ == DatabaseDialect::POSTGRESQL) {
    return;
  }

  std::vector<std::vector<googlesql::Value>> rows;
  for (const Model* model : default_schema_->models()) {
    for (int i = 0; i < model->input().size(); ++i) {
      FillModelColumnsTable(*model, model->input().at(i), "INPUT", i + 1,
                            &rows);
    }
    for (int i = 0; i < model->output().size(); ++i) {
      FillModelColumnsTable(*model, model->output().at(i), "OUTPUT", i + 1,
                            &rows);
    }
  }

  tables_by_name_.at(GetNameForDialect(kModelColumns))->SetContents(rows);
}

void InformationSchemaCatalog::FillModelColumnsTable(
    const Model& model, const Model::ModelColumn& column,
    absl::string_view column_kind, int64_t ordinal_position,
    std::vector<std::vector<googlesql::Value>>* rows) {
  const auto& [model_schema_part, model_name_part] =
      GetSchemaAndNameForInformationSchema(model.Name());
  rows->push_back({
      // model_catalog
      DialectTableCatalog(),
      // model_schema
      String(model_schema_part),
      // model_name
      String(model_name_part),
      // column_kind
      String(column_kind),
      // column_name
      String(column.name),
      // ordinal_position
      Int64(ordinal_position),
      // data_type
      GetSpannerType(column.type, std::nullopt),
      // is_explicit
      Bool(column.is_explicit),
  });
}

void InformationSchemaCatalog::FillModelColumnOptionsTable() {
  if (dialect_ == DatabaseDialect::POSTGRESQL) {
    return;
  }

  std::vector<std::vector<googlesql::Value>> rows;
  for (const Model* model : default_schema_->models()) {
    for (int i = 0; i < model->input().size(); ++i) {
      FillModelColumnOptionsTable(*model, model->input().at(i), "INPUT", &rows);
    }
    for (int i = 0; i < model->output().size(); ++i) {
      FillModelColumnOptionsTable(*model, model->output().at(i), "OUTPUT",
                                  &rows);
    }
  }

  tables_by_name_.at(GetNameForDialect(kModelColumnOptions))->SetContents(rows);
}

void InformationSchemaCatalog::FillModelColumnOptionsTable(
    const Model& model, const Model::ModelColumn& column,
    absl::string_view column_kind,
    std::vector<std::vector<googlesql::Value>>* rows) {
  const auto& [model_schema_part, model_name_part] =
      GetSchemaAndNameForInformationSchema(model.Name());
  rows->push_back({
      // model_catalog
      DialectTableCatalog(),
      // model_schema
      String(model_schema_part),
      // model_name
      String(model_name_part),
      // column_kind
      String(column_kind),
      // column_name
      String(column.name),
      // option_name
      String("required"),
      // option_type
      GetSpannerType(BoolType(), std::nullopt),
      // option_value
      String(column.is_required.value_or(true) ? kTrue : kFalse),
  });
}

void InformationSchemaCatalog::FillLocalityGroupOptionsTable() {
  std::vector<std::vector<googlesql::Value>> rows;
  auto append_rows = [&rows](absl::string_view locality_group_name,
                             absl::string_view storage_value,
                             const googlesql::Value& spill_timespan_value) {
    rows.push_back({
        String(locality_group_name),
        String(ddl::kLocalityGroupStorageOptionName),
        String(storage_value),
    });
    rows.push_back({
        String(locality_group_name),
        String(ddl::kLocalityGroupSpillTimeSpanOptionName),
        spill_timespan_value,
    });
  };

  auto resolve_storage = [](const LocalityGroup& locality_group,
                            absl::string_view fallback) {
    absl::string_view storage_value = fallback;
    for (const ddl::SetOption& option : locality_group.options()) {
      if (option.option_name() !=
          ddl::kInternalLocalityGroupStorageOptionName) {
        continue;
      }
      if (option.has_null_value() || !option.has_bool_value()) {
        storage_value = fallback;
      } else {
        storage_value = option.bool_value()
                            ? ddl::kLocalityGroupStorageOptionSSDVal
                            : ddl::kLocalityGroupStorageOptionHDDVal;
      }
    }
    return storage_value;
  };

  // Public Cloud Spanner instance configs default storage to 'ssd' instead of
  // leaving it unset; user locality groups without an explicit storage option
  // inherit from the `default` locality group when it overrides storage. Emit
  // the implicit `default` group when it has not been altered, and report an
  // explicit NULL row when `ssd_to_hdd_spill_timespan` is unset.
  // Match `default` case-sensitively so a quoted user group (e.g. "Default")
  // cannot shadow the implicit default locality group.
  const LocalityGroup* default_group = nullptr;
  for (const LocalityGroup* locality_group :
       default_schema_->locality_groups()) {
    if (locality_group->Name() == ddl::kDefaultLocalityGroupName) {
      default_group = locality_group;
      break;
    }
  }
  const absl::string_view default_storage =
      default_group == nullptr
          ? ddl::kLocalityGroupStorageOptionSSDVal
          : resolve_storage(*default_group,
                            ddl::kLocalityGroupStorageOptionSSDVal);
  if (default_group == nullptr) {
    append_rows(ddl::kDefaultLocalityGroupName, default_storage, NullString());
  }
  for (const LocalityGroup* locality_group :
       default_schema_->locality_groups()) {
    if (IsSystemLocalityGroup(locality_group->Name())) {
      continue;
    }
    const absl::string_view storage_value =
        resolve_storage(*locality_group, default_storage);
    googlesql::Value spill_timespan_value = NullString();
    for (const ddl::SetOption& option : locality_group->options()) {
      if (option.option_name() !=
          ddl::kInternalLocalityGroupSpillTimeSpanOptionName) {
        continue;
      }
      if (option.has_null_value() || option.string_list_value().empty()) {
        spill_timespan_value = NullString();
        continue;
      }
      absl::string_view raw_time_span = option.string_list_value(0);
      if (absl::ConsumePrefix(&raw_time_span, "disk:")) {
        spill_timespan_value = String(raw_time_span);
      } else {
        spill_timespan_value = NullString();
      }
    }
    append_rows(locality_group->Name(), storage_value, spill_timespan_value);
  }
  tables_by_name_.at(GetNameForDialect(kLocalityGroupOptions))
      ->SetContents(rows);
}

void InformationSchemaCatalog::FillPropertyGraphsTable() {
  if (dialect_ == DatabaseDialect::POSTGRESQL) {
    return;
  }

  std::vector<std::vector<googlesql::Value>> rows;
  for (const PropertyGraph* property_graph :
       default_schema_->property_graphs()) {
    const auto& [property_graph_schema_part, property_graph_name_part] =
        GetSchemaAndNameForInformationSchema(property_graph->Name());
    std::string property_graph_json;
    QCHECK_OK(
        google::protobuf::util::MessageToJsonString(property_graph->ToProto(),
                                          &property_graph_json));  // Crash OK
    rows.push_back({
        // property_graph_catalog
        String(""),
        // property_graph_schema
        String(property_graph_schema_part),
        // property_graph_name
        String(property_graph_name_part),
        // json metadata
        Json(
            googlesql::JSONValue::ParseJSONString(property_graph_json).value()),
    });
  }
  tables_by_name_.at(GetNameForDialect(kPropertyGraphs))->SetContents(rows);
}

void InformationSchemaCatalog::FillPlacementsTable() {
  std::vector<std::vector<googlesql::Value>> rows;
  rows.reserve(default_schema_->placements().size() + 1);
  rows.push_back({
      String(kDefaultPlacementName),
      DialectBoolValue(true),
  });
  for (const Placement* placement : default_schema_->placements()) {
    rows.push_back({
        String(placement->PlacementName()),
        DialectBoolValue(false),
    });
  }
  tables_by_name_.at(GetNameForDialect(kPlacements))->SetContents(rows);
}

void InformationSchemaCatalog::FillPlacementOptionsTable() {
  const googlesql::Value option_type = String(
      dialect_ == DatabaseDialect::POSTGRESQL ? kCharacterVarying : kStringMax);
  std::vector<std::vector<googlesql::Value>> rows;

  rows.push_back({
      String(kDefaultPlacementName),
      String(ddl::kPlacementInstancePartitionOptionName),
      option_type,
      String(kDefaultPlacementName),
  });
  if (default_schema_->options() != nullptr &&
      default_schema_->options()->default_leader().has_value()) {
    rows.push_back({
        String(kDefaultPlacementName),
        String(ddl::kPlacementDefaultLeaderOptionName),
        option_type,
        String(default_schema_->options()->default_leader().value()),
    });
  }

  for (const Placement* placement : default_schema_->placements()) {
    if (placement->InstancePartition().has_value()) {
      rows.push_back({
          String(placement->PlacementName()),
          String(ddl::kPlacementInstancePartitionOptionName),
          option_type,
          String(placement->InstancePartition().value()),
      });
    }
    if (placement->DefaultLeader().has_value()) {
      rows.push_back({
          String(placement->PlacementName()),
          String(ddl::kPlacementDefaultLeaderOptionName),
          option_type,
          String(placement->DefaultLeader().value()),
      });
    }
  }
  tables_by_name_.at(GetNameForDialect(kPlacementOptions))->SetContents(rows);
}

}  // namespace backend
}  // namespace emulator
}  // namespace spanner
}  // namespace google
