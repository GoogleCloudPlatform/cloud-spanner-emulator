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

#include "third_party/spanner_pg/ddl/pg_to_spanner_ddl_translator.h"

#include <string.h>

#include <cmath>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/flags/flag.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/ascii.h"
#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/str_join.h"
#include "absl/strings/string_view.h"
#include "absl/strings/substitute.h"
#include "absl/types/optional.h"
#include "nlohmann/json.hpp"
#include "third_party/spanner_pg/ddl/ddl_translator.h"
#include "third_party/spanner_pg/ddl/pg_parse_tree_validator.h"
#include "third_party/spanner_pg/ddl/translation_utils.h"
#include "third_party/spanner_pg/interface/parser_output.h"
#include "third_party/spanner_pg/postgres_includes/all.h"
#include "third_party/spanner_pg/shims/error_shim.h"
#include "third_party/spanner_pg/shims/timezone_helper.h"
#include "third_party/spanner_pg/util/interval_helpers.h"
#include "third_party/spanner_pg/util/pg_list_iterators.h"
#include "third_party/spanner_pg/util/postgres.h"
#include "third_party/spanner_pg/src/include/nodes/nodes.h"
#include "third_party/spanner_pg/src/include/nodes/parsenodes.h"
#include "third_party/spanner_pg/src/include/nodes/pg_list.h"
#include "third_party/spanner_pg/src/include/nodes/value.h"
#include "third_party/spanner_pg/src/include/pgtime.h"
#include "google/protobuf/repeated_ptr_field.h"
#include "re2/re2.h"
#include "googlesql/base/ret_check.h"
#include "googlesql/base/status_macros.h"

namespace postgres_translator::spangres {

typedef google::protobuf::RepeatedPtrField<google::spanner::emulator::backend::ddl::SetOption> OptionList;

namespace {
using PGConstants = internal::PostgreSQLConstants;
using internal::FieldTypeChecker;
using ::postgres_translator::internal::GetUdfParameterName;
using ::postgres_translator::internal::PostgresCastToNode;
using ::google::spanner::emulator::backend::ddl::Function;

namespace {
enum class ChangeStreamOption {
  kValueCaptureType,
  kRetentionPeriod,
  kExcludeInsert,
  kExcludeUpdate,
  kExcludeDelete,
  kExcludeTtlDeletes,
  kAllowTxnExclusion,
  kPartitionMode,
  kPerPlacementTvf,
};

absl::optional<ChangeStreamOption> GetChangeStreamOption(
    absl::string_view option_name) {
  if (option_name ==
      internal::PostgreSQLConstants::kChangeStreamValueCaptureTypeOptionName) {
    return ChangeStreamOption::kValueCaptureType;
  }
  if (option_name ==
      internal::PostgreSQLConstants::kChangeStreamRetentionPeriodOptionName) {
    return ChangeStreamOption::kRetentionPeriod;
  }
  if (option_name ==
      internal::PostgreSQLConstants::kChangeStreamExcludeInsertOptionName) {
    return ChangeStreamOption::kExcludeInsert;
  }
  if (option_name ==
      internal::PostgreSQLConstants::kChangeStreamExcludeUpdateOptionName) {
    return ChangeStreamOption::kExcludeUpdate;
  }
  if (option_name ==
      internal::PostgreSQLConstants::kChangeStreamExcludeDeleteOptionName) {
    return ChangeStreamOption::kExcludeDelete;
  }
  if (option_name ==
      internal::PostgreSQLConstants::kChangeStreamExcludeTtlDeletesOptionName) {
    return ChangeStreamOption::kExcludeTtlDeletes;
  }
  if (option_name ==
      internal::PostgreSQLConstants::kChangeStreamAllowTxnExclusionOptionName) {
    return ChangeStreamOption::kAllowTxnExclusion;
  }
  if (option_name ==
      internal::PostgreSQLConstants::kChangeStreamPartitionModeOptionName) {
    return ChangeStreamOption::kPartitionMode;
  }
  if (option_name ==
      internal::PostgreSQLConstants::kChangeStreamPerPlacementTvfOptionName) {
    return ChangeStreamOption::kPerPlacementTvf;
  }
  return std::nullopt;
}

enum class QueueOption {
  kReceiveMode,
  kPerPlacementTvf,
  kDisableSend,
  kDisableDelivery,
  kLocalityGroup,
};

absl::optional<QueueOption> GetQueueOption(absl::string_view option_name) {
  if (option_name ==
      internal::PostgreSQLConstants::kInternalQueueReceiveModeOptionName) {
    return QueueOption::kReceiveMode;
  }
  if (option_name ==
      internal::PostgreSQLConstants::kInternalQueuePerPlacementTvfOptionName) {
    return QueueOption::kPerPlacementTvf;
  }
  if (option_name ==
      internal::PostgreSQLConstants::kInternalQueueDisableSendOptionName) {
    return QueueOption::kDisableSend;
  }
  if (option_name ==
      internal::PostgreSQLConstants::kInternalQueueDisableDeliveryOptionName) {
    return QueueOption::kDisableDelivery;
  }
  if (option_name ==
      internal::PostgreSQLConstants::kInternalQueueLocalityGroupOptionName) {
    return QueueOption::kLocalityGroup;
  }
  return std::nullopt;
}
}  // namespace

namespace {
absl::Status GetFunctionDeterminism(
    char* const option_val,
    absl::optional<Function::Determinism>* determinism) {
  if (option_val == PGConstants::kFunctionVolatile) {
    *determinism = Function::NOT_DETERMINISTIC_VOLATILE;
  } else if (option_val == internal::PostgreSQLConstants::kFunctionStable) {
    *determinism = Function::NOT_DETERMINISTIC_STABLE;
  } else if (option_val == internal::PostgreSQLConstants::kFunctionImmutable) {
    *determinism = Function::DETERMINISTIC;
  } else {
    return absl::InvalidArgumentError(
        absl::Substitute("Failed to provide determinism value "
                         "in CREATE FUNCTION statement."));
  }
  return absl::OkStatus();
}
}  // namespace

// Translator from PostgreSQL DDL to Spanner schema dialect.
class PostgreSQLToSpannerDDLTranslatorImpl
    : public PostgreSQLToSpannerDDLTranslator {
 public:
  absl::Status Translate(
      const interfaces::ParserOutput& parser_output,
      const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::DDLStatementList& out_statements) const override;

 private:
  class Visitor {
   public:
    Visitor(const PostgreSQLToSpannerDDLTranslatorImpl& ddl_translator,
            const TranslationOptions& options,
            google::spanner::emulator::backend::ddl::DDLStatementList& output)
        : ddl_translator_(ddl_translator), options_(options), output_(output) {}
    absl::Status Visit(const List& parse_tree);
    absl::Status Visit(const RawStmt& raw_statement);

   private:
    void AddStatementToOutput(google::spanner::emulator::backend::ddl::DDLStatement&& statement) {
      *output_.add_statement() = std::move(statement);
    }

    template <typename PgStatementT, typename SchemaStatementT>
    absl::Status TranslateAndAddStatement(
        const PgStatementT& input_statement,
        std::function<absl::Status(const PgStatementT& pg_statement,
                                   SchemaStatementT& output)>
            translate_function,
        std::function<SchemaStatementT*(google::spanner::emulator::backend::ddl::DDLStatement&)>
            statement_member_selector) {
      google::spanner::emulator::backend::ddl::DDLStatement statement;
      GOOGLESQL_RETURN_IF_ERROR(translate_function(
          input_statement, *statement_member_selector(statement)));
      AddStatementToOutput(std::move(statement));
      return absl::OkStatus();
    }

    const PostgreSQLToSpannerDDLTranslatorImpl& ddl_translator_;
    const TranslationOptions& options_;
    google::spanner::emulator::backend::ddl::DDLStatementList& output_;
  };

  friend class Visitor;

  // Helper class grouping functionality related to CREATE INDEX statement
  // translation.
  class CreateIndexStatementTranslator {
   public:
    CreateIndexStatementTranslator(
        const CreateIndexStatementTranslator& other) = delete;
    CreateIndexStatementTranslator& operator=(
        const CreateIndexStatementTranslator& other) = delete;

    CreateIndexStatementTranslator(
        const CreateIndexStatementTranslator&& other) = delete;
    CreateIndexStatementTranslator& operator=(
        CreateIndexStatementTranslator&& other) = delete;

    CreateIndexStatementTranslator(
        const PostgreSQLToSpannerDDLTranslatorImpl& ddl_translator,
        const TranslationOptions& options)
        : ddl_translator_(ddl_translator), options_(options) {}

    absl::Status Translate(const IndexStmt& create_index_statement,
                           std::variant<google::spanner::emulator::backend::ddl::CreateIndex,
                                        google::spanner::emulator::backend::ddl::CreateVectorIndex>& out,
                           const TranslationOptions& options);

    absl::Status Translate(const AlterTableStmt& alter_index_statement,
                           google::spanner::emulator::backend::ddl::AlterIndex& out);

   protected:
    absl::StatusOr<absl::string_view> GetColumnName(
        const NullTest& null_test, absl::string_view parent_statement) const;

    absl::Status TranslateWhereNode(
        const Node* node, std::set<absl::string_view>* null_filtered_columns,
        absl::string_view parent_statement);
    absl::Status TranslateNullTest(
        const NullTest* null_test,
        std::set<absl::string_view>* null_filtered_columns,
        absl::string_view parent_statement);
    absl::Status TranslateBoolExpr(
        const BoolExpr* bool_expr,
        std::set<absl::string_view>* null_filtered_columns,
        absl::string_view parent_statement);

    absl::StatusOr<absl::string_view> TranslateIndexElem(
        const IndexElem& index_elem,
        google::spanner::emulator::backend::ddl::KeyPartClause::Order& ordering,
        const TranslationOptions& options);

    absl::StatusOr<google::spanner::emulator::backend::ddl::KeyPartClause::Order> ProcessOrdering(
        const SortByDir& index_elem_ordering,
        const SortByNulls& index_elem_nulls_ordering,
        const TranslationOptions& options) const;

    // We reuse the data structure "InterleaveSpec", originally created for
    // <CREATE TABLE>, for <CREATE INDEX>. Even the parser can guard on grammar
    // level. We still double check the data in translator for safety purpose.
    absl::Status CheckInterleaveInParserOutput(
        const InterleaveSpec* pg_interleave) const;

    absl::Status UnsupportedTranslationError(
        absl::string_view error_message) const {
      return ddl_translator_.UnsupportedTranslationError(error_message);
    }

    absl::Status WhereClauseTranslationError(
        absl::string_view parent_statement) const {
      return ddl_translator_.UnsupportedTranslationError(absl::Substitute(
          "<WHERE> clause of <$0> statement supports only "
          "conjunction of <column IS NOT NULL> expressions using <AND>, where "
          "<column> is part of an index.",
          parent_statement));
    }

    template <typename PgStmtType, typename SDLType>
    absl::Status ProcessLocalityGroup(
        const PgStmtType& stmt, SDLType& out, const TranslationOptions& options,
        absl::string_view statement_type = "CREATE INDEX") const {
      if (stmt.locality_group_name != nullptr) {
        if (!options.enable_locality_groups) {
          return UnsupportedTranslationError(absl::Substitute(
              "Locality groups are not supported in <$0> statement.",
              statement_type));
        }
        google::spanner::emulator::backend::ddl::SetOption* set_option = out.add_set_options();
        set_option->set_option_name("locality_group");
        if (stmt.locality_group_name->is_null) {
          set_option->set_null_value(true);
        } else {
          set_option->set_string_value(stmt.locality_group_name->value);
        }
      }
      return absl::OkStatus();
    }

    template <typename PgStmtType, typename SDLType>
    absl::Status ProcessColumnarPolicy(
        const PgStmtType& stmt, SDLType& out, const TranslationOptions& options,
        absl::string_view statement_type = "CREATE INDEX") const {
      if (stmt.columnar_policy_name != nullptr) {
        if (!options.enable_columnar_policy) {
          return UnsupportedTranslationError(absl::Substitute(
              "<$0 ... SET COLUMNAR POLICY> statement is not supported.",
              statement_type));
        }
        google::spanner::emulator::backend::ddl::SetOption* const columnar_policy_option =
            out.add_set_options();
        columnar_policy_option->set_option_name("columnar_policy");
        if (stmt.columnar_policy_name->is_null) {
          columnar_policy_option->set_null_value(true);
        } else {
          columnar_policy_option->set_string_value(
              stmt.columnar_policy_name->value);
        }
      }
      return absl::OkStatus();
    }

    absl::Status TranslateVectorIndexOptions(
        const IndexStmt& create_index_statement,
        google::spanner::emulator::backend::ddl::CreateVectorIndex& create_vector_index);
    absl::StatusOr<google::spanner::emulator::backend::ddl::CreateVectorIndex> TranslateVectorIndex(
        const IndexStmt& create_index_statement,
        const TranslationOptions& options);
    absl::StatusOr<google::spanner::emulator::backend::ddl::CreateIndex> TranslateCreateIndex(
        const IndexStmt& create_index_statement,
        const TranslationOptions& options);

    const PostgreSQLToSpannerDDLTranslatorImpl& ddl_translator_;
    const TranslationOptions& options_;

    // All null filtered columns of the index (meaning WHERE <column> IS NOT
    // NULL predicate applied to them) go here.
    std::set<absl::string_view> null_filtered_columns_;
  };

  friend class CreateIndexStatementTranslator;

  class CreateSearchIndexStatementTranslator
      : public CreateIndexStatementTranslator {
   public:
    CreateSearchIndexStatementTranslator(
        const CreateSearchIndexStatementTranslator& other) = delete;
    CreateSearchIndexStatementTranslator& operator=(
        const CreateSearchIndexStatementTranslator& other) = delete;

    CreateSearchIndexStatementTranslator(
        const CreateSearchIndexStatementTranslator&& other) = delete;
    CreateSearchIndexStatementTranslator& operator=(
        CreateSearchIndexStatementTranslator&& other) = delete;

    CreateSearchIndexStatementTranslator(
        const PostgreSQLToSpannerDDLTranslatorImpl& ddl_translator,
        const TranslationOptions& options)
        : CreateIndexStatementTranslator(ddl_translator, options),
          ddl_search_translator_(ddl_translator) {}

    absl::Status Translate(
        const CreateSearchIndexStmt& create_search_index_stmt,
        const TranslationOptions& options,
        google::spanner::emulator::backend::ddl::CreateSearchIndex& out);

   private:
    absl::Status PopulateSearchIndexOptions(
        List* opt_options, absl::string_view parent_statement,
        OptionList* options_out, const TranslationOptions& options) const;

    absl::StatusOr<absl::string_view> TranslateSortBy(
        const SortBy& sort_by, google::spanner::emulator::backend::ddl::KeyPartClause::Order& ordering,
        const TranslationOptions& options);

    // Translate a partition key in the `PARTITION BY` clause.
    // Example: `PARTITION BY column1 ASC NULLS FIRST, column2 DESC NULLS LAST`.
    // This function is used to translate each partition key.
    absl::StatusOr<absl::string_view> TranslatePartitionBy(
        const IndexElem& index_elem,
        google::spanner::emulator::backend::ddl::KeyPartClause::Order& ordering,
        const TranslationOptions& options);

    // Validates that `index_elem` names a column rather than an expression and
    // returns its column name.
    absl::StatusOr<absl::string_view> ValidateAndGetColumnName(
        const IndexElem& index_elem) const;

    absl::StatusOr<absl::string_view> GetNodeColumnName(const Node* node);
    const PostgreSQLToSpannerDDLTranslatorImpl& ddl_search_translator_;

    absl::Status OrderByTranslationError(
        absl::string_view parent_statement) const {
      return ddl_search_translator_.UnsupportedTranslationError(
          absl::Substitute("<ORDER BY> clause of <$0> statement supports only "
                           "expressions of the form <column ASC/DESC>, where "
                           "<column> is part of an index.",
                           parent_statement));
    }
  };

  friend class CreateSearchIndexStatementTranslator;

  // Class holding the context for CREATE/ALTER TABLE operations, e.g. primary
  // keys, other constraints, etc.
  struct TableContext;

  static absl::StatusOr<google::spanner::emulator::backend::ddl::InterleaveClause::Type>
  GetInterleaveClauseType(InterleaveInType type);

  // Converts PostgreSQL column <TypeName> into Spanner type, honoring extra
  // attributes like length, array size, etc.
  absl::Status ProcessColumnTypeWithAttributes(
      const TypeName& type, const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::ColumnDefinition& out) const;

  // Translate<statement> methods convert PostgreSQL <statement> node into the
  // corresponding spanner sdl construct. Methods take resulting statement by
  // reference to allow for more efficient use of protobuf via add*/mutable*
  // methods.
  absl::Status TranslateAlterTable(const AlterTableStmt& alter_statement,
                                   const TranslationOptions& options,
                                   google::spanner::emulator::backend::ddl::AlterTable& out) const;
  absl::Status TranslateAlterTableAlterIdentity(
      const AlterTableStmt& alter_statement, const AlterTableCmd& first_cmd,
      const TranslationOptions& options, google::spanner::emulator::backend::ddl::AlterTable& out) const;
  absl::Status TranslateAlterTableRestartCounter(
      const AlterTableStmt& alter_statement, const AlterTableCmd& first_cmd,
      const TranslationOptions& options, google::spanner::emulator::backend::ddl::AlterTable& out) const;
  absl::Status TranslateCreateTable(const CreateStmt& create_statement,
                                    const TranslationOptions& options,
                                    google::spanner::emulator::backend::ddl::CreateTable& out) const;
  absl::Status TranslateDropStatement(const DropStmt& drop_statement,
                                      const TranslationOptions& options,
                                      google::spanner::emulator::backend::ddl::DDLStatement& out) const;
  absl::Status TranslateDropTable(const DropStmt& drop_statement,
                                  google::spanner::emulator::backend::ddl::DropTable& out,
                                  const TranslationOptions& options) const;
  absl::Status TranslateDropIndex(const DropStmt& drop_statement,
                                  google::spanner::emulator::backend::ddl::DropIndex& out,
                                  const TranslationOptions& options) const;
  absl::Status TranslateDropSchema(const DropStmt& drop_statement,
                                   google::spanner::emulator::backend::ddl::DropSchema& out) const;
  absl::Status TranslateCreateIndex(
      const IndexStmt& create_index_statement,
      const TranslationOptions& options,
      std::variant<google::spanner::emulator::backend::ddl::CreateIndex, google::spanner::emulator::backend::ddl::CreateVectorIndex>&
          out) const;
  absl::Status TranslateAlterIndex(const AlterTableStmt& alter_index_statement,
                                   const TranslationOptions& options,
                                   google::spanner::emulator::backend::ddl::AlterIndex& out) const;
  absl::Status TranslateReindex(const ReindexStmt& reindex_statement,
                                const TranslationOptions& options,
                                google::spanner::emulator::backend::ddl::AlterVectorIndex& out) const;
  absl::Status TranslateCreateSchema(const CreateSchemaStmt& create_statement,
                                     google::spanner::emulator::backend::ddl::CreateSchema& out) const;
  absl::Status TranslateVacuum(const VacuumStmt& vacuum_statement,
                               const TranslationOptions& options,
                               google::spanner::emulator::backend::ddl::Analyze& out) const;
  absl::Status TranslateCreateFunction(
      const CreateFunctionStmt& function_statement,
      const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::CreateFunction& out) const;
  std::string PrintAsSpannerType(
      google::spanner::emulator::backend::ddl::ColumnDefinition const& column) const;
  absl::StatusOr<std::string> PgTypeNameToGoogleSqlString(
      const TypeName& type, const TranslationOptions& options) const;
  absl::Status PopulateFunctionOptions(
      List* opt_options, absl::string_view function_name,
      google::spanner::emulator::backend::ddl::Function_SqlSecurity* sql_security,
      absl::optional<Function::Determinism>* determinism,
      absl::optional<Function::Language>* language,
      absl::optional<std::string>* as_definition,
      const TranslationOptions& options) const;
  absl::Status TranslateCreateView(const ViewStmt& view_statement,
                                   const TranslationOptions& options,
                                   google::spanner::emulator::backend::ddl::CreateFunction& out) const;
  absl::Status TranslateDropView(const DropStmt& drop_statement,
                                 google::spanner::emulator::backend::ddl::DropFunction& out) const;
  absl::Status TranslateDropFunction(const DropStmt& drop_statement,
                                     const TranslationOptions& options,
                                     google::spanner::emulator::backend::ddl::DropFunction& out) const;
  absl::Status TranslateDropChangeStream(
      const DropStmt& drop_change_stream_statement,
      const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::DropChangeStream& out) const;

  absl::Status TranslateDropPlacement(const DropStmt& drop_placement_statement,
                                      const TranslationOptions& options,
                                      google::spanner::emulator::backend::ddl::DropPlacement& out) const;
  absl::Status TranslateDropSearchIndex(
      const DropStmt& drop_search_index_statement,
      const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::DropSearchIndex& out) const;

  absl::Status TranslateDropLocalityGroup(
      const DropStmt& drop_locality_group_statement,
      const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::DropLocalityGroup& out) const;

  // Updates table translation <context> with the information about translated
  // table <constraint>. If constraint is defined on column level, the
  // pointer to this column is given in <target_column>. Otherwise (constraint
  // is defined on the table level), <target_column> is nullptr.
  //
  // Currently supported constraints: NULL, NOT NULL, PRIMARY KEY, FOREIGN KEY.
  absl::Status ProcessTableConstraint(
      const Constraint& constraint, const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::ColumnDefinition* target_column,
      TableContext& context) const;

  absl::Status TranslateInterleaveIn(
      const InterleaveSpec* pg_interleave,
      google::spanner::emulator::backend::ddl::InterleaveClause* interleave_out,
      const TranslationOptions& options) const;

  // Translates <FOREIGN KEY> <constraint> and adds information about it to the
  // table translation <context>. If <FOREIGN KEY> clause is attached to
  // the column, the pointer to this column is given in <target_column>.
  // Otherwise (clause is defined on the table level), <target_column> is
  // nullptr.
  absl::Status TranslateForeignKey(
      const Constraint& constraint,
      const google::spanner::emulator::backend::ddl::ColumnDefinition* target_column,
      google::spanner::emulator::backend::ddl::ForeignKey& out) const;

  absl::Status TranslateCheckConstraint(
      const Constraint& constraint, const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::CheckConstraint& out) const;

  absl::Status TranslateGeneratedColumn(
      const Constraint& generated, const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::ColumnDefinition& out) const;

  absl::Status TranslateIdentityColumn(
      const Constraint& identity, const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::ColumnDefinition& out) const;

  absl::Status TranslateColumnDefault(
      const Constraint& column_default, const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::ColumnDefinition& out) const;

  absl::Status TranslateColumnOnUpdate(
      const Constraint& column_on_update, const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::ColumnDefinition& out) const;

  absl::Status TranslateVectorLength(
      const Constraint& vector_length, const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::ColumnDefinition& out) const;

  absl::Status TranslatePlacementColumn(
      const Constraint& placement, const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::ColumnDefinition& out) const;

  // Translates PostgreSQL <column_definition> used with <CREATE TABLE> and
  // <ALTER TABLE> statements. Updates table translation state stored in
  // <context> with information about processed columns.
  absl::Status TranslateColumnDefinition(
      const ColumnDef& column_definition, const TranslationOptions& options,
      TableContext& context, google::spanner::emulator::backend::ddl::ColumnDefinition& out) const;
  absl::Status TranslateCreateDatabase(const CreatedbStmt& create_statement,
                                       google::spanner::emulator::backend::ddl::CreateDatabase& out) const;

  absl::Status TranslateAlterDatabase(
      const AlterDatabaseSetStmt& alter_statement,
      const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::AlterDatabase& out) const;

  absl::StatusOr<internal::PGAlterOption> TranslateOption(
      absl::string_view option_name, const TranslationOptions& options) const;

  absl::Status UnsupportedTranslationError(
      absl::string_view error_message) const;

  absl::StatusOr<google::spanner::emulator::backend::ddl::InterleaveClause::Action>
  GetInterleaveParentDeleteActionType(char action) const;

  absl::StatusOr<google::spanner::emulator::backend::ddl::ForeignKey::Action> GetForeignKeyAction(
      char action) const;

  absl::StatusOr<std::string> GetSchemaName(
      const String& value, absl::string_view parent_statement_type) const;

  absl::StatusOr<std::string> GetTableName(
      const RangeVar& range_var, absl::string_view parent_statement_type) const;

  absl::StatusOr<std::string> GetChangeStreamTableName(
      const RangeVar& range_var, absl::string_view parent_statement_type) const;

  absl::StatusOr<std::string> GetPlacementName(
      const RangeVar& range_var, absl::string_view parent_statement_type) const;
  absl::StatusOr<std::string> GetSearchIndexName(
      const RangeVar& range_var, absl::string_view parent_statement_type) const;

  absl::StatusOr<std::string> GetLocalityGroupName(
      const RangeVar& range_var, absl::string_view parent_statement_type) const;

  absl::StatusOr<std::string> GetFunctionName(
      const ObjectWithArgs& object_with_args, bool is_grant,
      absl::string_view parent_statement_type) const;

  absl::StatusOr<std::string> GetQueueName(
      const RangeVar& range_var, absl::string_view parent_statement_type) const;

  // Parses PG column type represented as a List into schema name and type name.
  absl::Status ParseColumnType(const TypeName& type, std::string& schema_name,
                               std::string& type_name) const;

  // Converts PostgreSQL type with type modifiers into Spanner type.
  absl::Status ProcessPostgresType(absl::string_view type_name,
                                   const TypeName& type,
                                   const TranslationOptions& options,
                                   google::spanner::emulator::backend::ddl::ColumnDefinition& out) const;

  // Converts extended type into Spanner type, honoring all the extra options.
  absl::Status ProcessExtendedType(absl::string_view type_name,
                                   const TypeName& type,
                                   const TranslationOptions& options,
                                   google::spanner::emulator::backend::ddl::ColumnDefinition& out) const;

  // Take a Ttl node and apply it to the provided RowDeletionPolicy proto.
  absl::Status TranslateRowDeletionPolicy(
      const Ttl& ttl,
      google::spanner::emulator::backend::ddl::RowDeletionPolicy& row_deletion_policy) const;

  // Translate the CREATE CHANGE STREAM statement.
  absl::Status TranslateCreateChangeStream(
      const CreateChangeStreamStmt& create_change_stream_stmt,
      const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::CreateChangeStream& out) const;

  absl::Status PopulateChangeStreamForClause(
      const List* opt_for_or_drop_for_tables, bool for_or_drop_for_all,
      absl::string_view parent_statement,
      google::spanner::emulator::backend::ddl::ChangeStreamForClause* change_stream_for_clause) const;

  absl::Status PopulateChangeStreamOptions(
      List* opt_options, absl::string_view parent_statement,
      OptionList* options_out, const TranslationOptions& options) const;

  // Translate the ALTER CHANGE STREAM statement.
  absl::Status TranslateAlterChangeStream(
      const AlterChangeStreamStmt& alter_change_stream_stmt,
      const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::AlterChangeStream& out) const;

  // Translate the CREATE PLACEMENT statement.
  absl::Status TranslateCreatePlacement(
      const CreatePlacementStmt& create_placement_stmt,
      const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::CreatePlacement& out) const;

  absl::Status PopulatePlacementOptions(List* param_defs,
                                        absl::string_view parent_statement,
                                        OptionList* param_defs_out,
                                        const TranslationOptions& options,
                                        bool is_create) const;

  // Translate the ALTER PLACEMENT statement.
  absl::Status TranslateAlterPlacement(
      const AlterPlacementStmt& alter_placement_stmt,
      const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::AlterPlacement& out) const;

  absl::Status TranslateCreateSearchIndex(
      const CreateSearchIndexStmt& create_search_index_stmt,
      const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::CreateSearchIndex& out) const;

  absl::Status TranslateStorageOption(
      const LocalityGroupOption* storage,
      google::spanner::emulator::backend::ddl::SetOption& option_out) const;
  absl::Status TranslateSpillTimespanOption(
      const LocalityGroupOption* ssd_to_hdd_spill_timespan,
      google::spanner::emulator::backend::ddl::SetOption& option_out) const;
  absl::Status TranslateCreateLocalityGroup(
      const CreateLocalityGroupStmt& create_locality_group_stmt,
      const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::CreateLocalityGroup& out) const;
  absl::Status TranslateAlterLocalityGroup(
      const AlterLocalityGroupStmt& alter_locality_group_stmt,
      const TranslationOptions& options,
      google::spanner::emulator::backend::ddl::AlterLocalityGroup& out) const;
  absl::Status TranslateAlterColumnLocalityGroup(
    const AlterColumnLocalityGroupStmt& alter_column_locality_group_stmt,
    const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::SetColumnOptions& out) const;

  // SEQUENCE translation statements.
  absl::Status ProcessSequenceSkipRangeOption(
      const DefElem& skip_range,
      ::google::spanner::emulator::backend::ddl::SetOption& skip_range_min_option,
      ::google::spanner::emulator::backend::ddl::SetOption& skip_range_max_option) const;
  absl::Status TranslateCreateSequence(const CreateSeqStmt& create_statement,
                                       const TranslationOptions& options,
                                       google::spanner::emulator::backend::ddl::CreateSequence& out) const;
  absl::Status TranslateDropSequence(const DropStmt& drop_statement,
                                     const TranslationOptions& options,
                                     google::spanner::emulator::backend::ddl::DropSequence& out) const;
  absl::Status TranslateAlterSequence(const AlterSeqStmt& alter_statement,
                                      const TranslationOptions& options,
                                      google::spanner::emulator::backend::ddl::AlterSequence& out) const;
  absl::Status TranslateCreateQueue(const CreateQueueStmt& create_statement,
                                    const TranslationOptions& options,
                                    google::spanner::emulator::backend::ddl::CreateQueue& out) const;
  absl::Status TranslateDropQueue(const DropStmt& drop_statement,
                                  const TranslationOptions& options,
                                  google::spanner::emulator::backend::ddl::DropQueue& out) const;
  absl::Status TranslateAlterQueue(const AlterQueueStmt& alter_statement,
                                   const TranslationOptions& options,
                                   google::spanner::emulator::backend::ddl::AlterQueue& out) const;
  absl::Status PopulateQueueOptions(List* opt_options,
                                    absl::string_view parent_statement,
                                    OptionList* options_out,
                                    const TranslationOptions& options) const;

  // Rename translation statement.
  absl::Status TranslateRenameStatement(const RenameStmt& rename_statement,
                                        const TranslationOptions& options,
                                        google::spanner::emulator::backend::ddl::AlterTable& out) const;
  // Rename Chain translation statement.
  absl::Status TranslateTableChainedRenameStatement(
      const TableChainedRenameStmt& table_chained_rename_statement,
      const TranslationOptions& options, google::spanner::emulator::backend::ddl::RenameTable& out) const;
};

// IntervalString extracts the interval from a TTL struct, or returns an
// error if the chain of nodes from the TTL struct aren't valid.
absl::StatusOr<char*> IntervalString(const Ttl& node) {
  GOOGLESQL_ASSIGN_OR_RETURN(const TypeCast* tcnode,
                   (DowncastNode<TypeCast, T_TypeCast>(node.interval)));
  if (tcnode->arg == nullptr) {
    return UnsupportedTranslationError("null arg field in ttl struct");
  }
  GOOGLESQL_ASSIGN_OR_RETURN(const A_Const* acnode,
                   (DowncastNode<A_Const, T_A_Const>(tcnode->arg)));
  return acnode->val.sval.sval;
}

// Returns true if PG list is empty or nullptr
bool IsListEmpty(const List* list) { return list_length(list) == 0; }

const absl::flat_hash_map<absl::string_view,
                          absl::optional<google::spanner::emulator::backend::ddl::ColumnDefinition::Type>>&
GetTypeMap() {
  static auto* map = new absl::flat_hash_map<
      absl::string_view, absl::optional<google::spanner::emulator::backend::ddl::ColumnDefinition::Type>>{
      // Both <bool> and <boolean> are named <bool> in PG AST.
      {"bool", google::spanner::emulator::backend::ddl::ColumnDefinition::BOOL},
      {"bytea", google::spanner::emulator::backend::ddl::ColumnDefinition::BYTES},
      // Both <float8> and <double precision> are named <float8> in PG AST.
      {"float4", google::spanner::emulator::backend::ddl::ColumnDefinition::FLOAT},
      {"float8", google::spanner::emulator::backend::ddl::ColumnDefinition::DOUBLE},
      // Both <int8_t> and <bigint> are named <int8_t> in PG AST.
      {"int8", google::spanner::emulator::backend::ddl::ColumnDefinition::INT64},
      {"text", google::spanner::emulator::backend::ddl::ColumnDefinition::STRING},
      // Both <varchar> and <character varying> are named <varchar> in PG AST.
      {"varchar", google::spanner::emulator::backend::ddl::ColumnDefinition::STRING},
      {"date", google::spanner::emulator::backend::ddl::ColumnDefinition::DATE},
      // Both <timestamp with time zone> and <timestamptz> are named
      // <timestamptz> in PG AST.
      // Only timestamp with timezone is supported
      {"timestamptz", google::spanner::emulator::backend::ddl::ColumnDefinition::TIMESTAMP},
      {"numeric", google::spanner::emulator::backend::ddl::ColumnDefinition::PG_NUMERIC},
      {"decimal", google::spanner::emulator::backend::ddl::ColumnDefinition::PG_NUMERIC},
      {"jsonb", google::spanner::emulator::backend::ddl::ColumnDefinition::PG_JSONB},
      {"interval", google::spanner::emulator::backend::ddl::ColumnDefinition::INTERVAL},
      {"uuid", google::spanner::emulator::backend::ddl::ColumnDefinition::UUID},
      {"tokenlist", google::spanner::emulator::backend::ddl::ColumnDefinition::TOKENLIST},
      // Unsupported standard types from pg_catalog schema
      {"aclitem", std::nullopt},
      {"any", std::nullopt},
      {"anyarray", std::nullopt},
      {"anycompatible", std::nullopt},
      {"anycompatiblearray", std::nullopt},
      {"anycompatiblenonarray", std::nullopt},
      {"anycompatiblerange", std::nullopt},
      {"anyelement", std::nullopt},
      {"anyenum", std::nullopt},
      {"anynonarray", std::nullopt},
      {"anyrange", std::nullopt},
      {"bit", std::nullopt},
      {"box", std::nullopt},
      {"bpchar", std::nullopt},
      {"char", std::nullopt},
      {"cid", std::nullopt},
      {"cidr", std::nullopt},
      {"circle", std::nullopt},
      {"cstring", std::nullopt},
      {"date", std::nullopt},
      {"daterange", std::nullopt},
      {"event_trigger", std::nullopt},
      {"fdw_handler", std::nullopt},
      {"gtsvector", std::nullopt},
      {"index_am_handler", std::nullopt},
      {"inet", std::nullopt},
      {"int2", std::nullopt},
      {"int2vector", std::nullopt},
      {"int4", std::nullopt},
      {"int4range", std::nullopt},
      {"int8range", std::nullopt},
      {"internal", std::nullopt},
      {"uuid", std::nullopt},
      {"json", std::nullopt},
      {"jsonpath", std::nullopt},
      {"language_handler", std::nullopt},
      {"line", std::nullopt},
      {"lseg", std::nullopt},
      {"macaddr", std::nullopt},
      {"macaddr8", std::nullopt},
      {"money", std::nullopt},
      {"name", std::nullopt},
      {"numrange", std::nullopt},
      {"oid", std::nullopt},
      {"oidvector", std::nullopt},
      {"path", std::nullopt},
      {"pg_ddl_command", std::nullopt},
      {"pg_dependencies", std::nullopt},
      {"pg_lsn", std::nullopt},
      {"pg_mcv_list", std::nullopt},
      {"pg_ndistinct", std::nullopt},
      {"pg_node_tree", std::nullopt},
      {"pg_snapshot", std::nullopt},
      {"point", std::nullopt},
      {"polygon", std::nullopt},
      {"record", std::nullopt},
      {"refcursor", std::nullopt},
      {"regclass", std::nullopt},
      {"regcollation", std::nullopt},
      {"regconfig", std::nullopt},
      {"regdictionary", std::nullopt},
      {"regnamespace", std::nullopt},
      {"regoper", std::nullopt},
      {"regoperator", std::nullopt},
      {"regproc", std::nullopt},
      {"regprocedure", std::nullopt},
      {"regrole", std::nullopt},
      {"regtype", std::nullopt},
      {"table_am_handler", std::nullopt},
      {"tid", std::nullopt},
      {"time", std::nullopt},
      {"timestamp", std::nullopt},
      {"timestamptz", std::nullopt},
      {"timetz", std::nullopt},
      {"trigger", std::nullopt},
      {"tsm_handler", std::nullopt},
      {"tsquery", std::nullopt},
      {"tsrange", std::nullopt},
      {"tstzrange", std::nullopt},
      {"tsvector", std::nullopt},
      {"txid_snapshot", std::nullopt},
      {"unknown", std::nullopt},
      {"uuid", std::nullopt},
      {"varbit", std::nullopt},
      {"varchar", std::nullopt},
      {"void", std::nullopt},
      {"xid", std::nullopt},
      {"xid8", std::nullopt},
      {"xml", std::nullopt},
      // These 6 variants of SERIAL types are pseudo types supported in
      // transformColumnDefinition()
      // third_party/spanner_pg/src/backend/parser/parse_utilcmd.c
      {"bigserial", google::spanner::emulator::backend::ddl::ColumnDefinition::INT64},
      {"serial8", google::spanner::emulator::backend::ddl::ColumnDefinition::INT64},
      {"serial", google::spanner::emulator::backend::ddl::ColumnDefinition::INT64},
      {"serial4", google::spanner::emulator::backend::ddl::ColumnDefinition::INT64},
      {"smallserial", google::spanner::emulator::backend::ddl::ColumnDefinition::INT64},
      {"serial2", google::spanner::emulator::backend::ddl::ColumnDefinition::INT64},
  };

  return *map;
}

// Suggest a type for unsupported PostgreSQL types based on
// https://cloud.google.com/spanner/docs/migrating-postgres-spanner-pgcompat#data-types
const absl::flat_hash_map<absl::string_view, std::vector<absl::string_view>>&
GetSuggestedTypeMap() {
  static auto* map = new absl::flat_hash_map<absl::string_view,
                                             std::vector<absl::string_view>>{
      {"bigserial", {"bigint", "int8"}},
      {"serial8", {"bigint", "int8"}},
      {"cidr", {"text"}},
      {"inet", {"text"}},
      {"integer", {"bigint", "int8"}},
      {"int4", {"bigint", "int8"}},
      {"json", {"jsonb"}},
      {"macaddr", {"text"}},
      {"money", {"numeric", "decimal"}},
      {"realfloat4", {"double precision", "float8"}},
      {"smallint", {"bigint", "int8"}},
      {"int2", {"bigint", "int8"}},
      {"smallserial", {"bigint", "int8"}},
      {"serial2", {"bigint", "int8"}},
      {"serial", {"bigint, int8"}},
      {"serial4", {"bigint", "int8"}},
      {"uuid", {"text", "bytea"}},
      {"xml", {"text"}}};

  return *map;
}

// Return true if a type is one of SERIAL types.
bool IsSerialType(absl::string_view type_name) {
  static auto* set = new absl::flat_hash_set<absl::string_view>{
      "smallserial", "serial2", "serial", "serial4", "bigserial", "serial8"};
  return set->contains(type_name);
}

// Returns the first and only element of the single-item list cast to
// <NodeType*>. Checks that element's type is equal to NodeTypeTag.
template <typename NodeType, const NodeTag NodeTypeTag>
absl::StatusOr<const NodeType*> SingleItemListAsNode(const List* list) {
  GOOGLESQL_RET_CHECK_NE(list, nullptr);
  GOOGLESQL_RET_CHECK_EQ(list->type, T_List);
  GOOGLESQL_RET_CHECK_EQ(list_length(list), 1);

  NodeType* node = static_cast<NodeType*>(linitial(list));

  GOOGLESQL_RET_CHECK_NE(node, nullptr);
  GOOGLESQL_RET_CHECK_EQ(node->type, NodeTypeTag);

  return node;
}

// Returns the nth element of the list cast to <NodeType*>. Checks that
// element's type is equal to NodeTypeTag.
template <typename NodeType, const NodeTag NodeTypeTag>
absl::StatusOr<const NodeType*> GetListItemAsNode(const List* list, int n) {
  GOOGLESQL_RET_CHECK_NE(list, nullptr);
  GOOGLESQL_RET_CHECK_EQ(list->type, T_List);
  GOOGLESQL_RET_CHECK_GT(list_length(list), n);

  // PostgreSQL now (13+) stores lists as arrays of cells with O(1) access to
  // any one of them via new helper functions.
  NodeType* node = static_cast<NodeType*>(list_nth(list, n));

  GOOGLESQL_RET_CHECK_NE(node, nullptr);
  GOOGLESQL_RET_CHECK_EQ(node->type, NodeTypeTag);

  return node;
}

// PostgreSQL parse tree uses C-style struct hierarchy, with the first field
// of every node being <type> (thus everything is guaranteed to 'inherit'
// from Node). This means that the only way to cast a generic <Node> to
// actual type is via <reinterpret_cast>, as <down_cast> requires types to be
// connected to one another via C++ inheritance, which is not true in this case.
template <typename NodeType, const NodeTag NodeTypeTag, typename FromNodeType>
absl::StatusOr<const NodeType*> DowncastNode(const FromNodeType* node) {
  GOOGLESQL_RET_CHECK_NE(node, nullptr);
  // Extra precaution: nothing prevents reinterpret_cast from casting Node to
  // any type available, with a subsequent segfaults, so we pass expected type
  // tag explicitly and make sure the node has this type before casting.
  GOOGLESQL_RET_CHECK_EQ(node->type, NodeTypeTag);

  return reinterpret_cast<const NodeType*>(node);
}

// Represents table translation context. This context helps to perform
// post-translation validation and enforce translation rules that depend on
// table state (e.g. attaching <NOT NULL> constraints to primary key columns).
struct PostgreSQLToSpannerDDLTranslatorImpl::TableContext {
  // Names of the columns to make not nullable. Include both columns with
  // NOT NULL constraint and PRIMARY KEY columns. Actual strings key point to
  // are part of PostgreSQL parse tree and live in the memory arena, thus are
  // guaranteed to stay alive for the duration of the translation.
  absl::flat_hash_set<absl::string_view> not_null_columns;
  // Names of the columns with NULL constraint (columns that are nullable by
  // default are not included). Actual strings key point to are part of
  // PostgreSQL parse tree and live in the memory arena, thus are guaranteed to
  // stay alive for the duration of the translation.
  absl::flat_hash_set<absl::string_view> nullable_columns;
  // Name of the column that is set as placement key if any.
  absl::string_view placement_key_column;
  std::vector<google::spanner::emulator::backend::ddl::ForeignKey> foreign_keys;
  std::vector<google::spanner::emulator::backend::ddl::KeyPartClause> primary_key_columns;
  std::vector<google::spanner::emulator::backend::ddl::CheckConstraint> check_constraints;
};

absl::StatusOr<google::spanner::emulator::backend::ddl::InterleaveClause::Type>
PostgreSQLToSpannerDDLTranslatorImpl::GetInterleaveClauseType(
    const InterleaveInType type) {
  switch (type) {
    case INTERLEAVE_IN_PARENT: {
      return google::spanner::emulator::backend::ddl::InterleaveClause::IN_PARENT;
    }
    case INTERLEAVE_IN: {
      return google::spanner::emulator::backend::ddl::InterleaveClause::IN;
    }
  }

  GOOGLESQL_RET_CHECK_FAIL() << "Unknown value of InterleaveInType " << type << ".";
}

absl::StatusOr<internal::PGAlterOption>
PostgreSQLToSpannerDDLTranslatorImpl::TranslateOption(
    absl::string_view option_name, const TranslationOptions& options) const {
  GOOGLESQL_RET_CHECK(!option_name.empty()) << "Option name is missing.";

  absl::optional<internal::PGAlterOption> option =
      internal::GetOptionByInternalName(option_name);
  if (!option) {
    return UnsupportedTranslationError(
        absl::StrCat("Database option <", option_name, "> is not supported."));
  }

  if (option->PGName() ==
          internal::PostgreSQLConstants::
              kSpangresDatabaseOptInDataplacementOptionName &&
      !options.enable_opt_in_dataplacement_preview) {
    return UnsupportedTranslationError(
        absl::StrCat("Database option <", option_name, "> is not supported."));
  } else if (option->PGName() ==
                 internal::PostgreSQLConstants::
                     kSpangresDatabaseAutoManagedRootPlacementTableOptionName &&
             !options.enable_auto_managed_root_placement_table_name) {
    return UnsupportedTranslationError(
        absl::StrCat("Database option <", option_name, "> is not supported."));
  } else if (option->PGName() ==
                 internal::PostgreSQLConstants::
                     kSpangresDatabasePerPlacementRoutingMetadataOptionName &&
             !options.enable_per_placement_routing_metadata) {
    return UnsupportedTranslationError(
        absl::StrCat("Database option <", option_name, "> is not supported."));
  }

  if (option->PGName() ==
          internal::PostgreSQLConstants::
              kSpangresDefaultSequenceKindOptionName &&
      !options.enable_default_sequence_kind) {
    return UnsupportedTranslationError(
        absl::StrCat("Database option <", option_name, "> is not supported."));
  }

  if (option->PGName() ==
          internal::PostgreSQLConstants::kSpangresDefaultTimeZoneOptionName &&
      !options.enable_default_time_zone) {
    return UnsupportedTranslationError(
        absl::StrCat("Database option <", option_name, "> is not supported."));
  }

  if ((option->PGName() == internal::PostgreSQLConstants::
                               kSpangresDefaultIsolationLevelOptionName ||
       option->PGName() == internal::PostgreSQLConstants::
                               kSpangresDefaultReadLockModeOptionName) &&
      !options.enable_default_isolation_level_read_lock_mode) {
    return UnsupportedTranslationError(
        absl::StrCat("Database option <", option_name, "> is not supported."));
  }

  if (option->PGName() ==
          internal::PostgreSQLConstants::
              kSpangresColumnarPolicyOptionName &&
      !options.enable_columnar_policy) {
    return UnsupportedTranslationError(
        absl::StrCat("Database option <", option_name, "> is not supported."));
  }

  return *option;
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::ParseColumnType(
    const TypeName& type, std::string& schema_name,
    std::string& type_name) const {
  // We expect type in a form of [ [<catalog>,] <type_name> ], so there could
  // either be 1 (just name) or 2 (schema name and type name) parts.
  bool type_name_contains_schema_part = list_length(type.names) == 2;

  schema_name = "";

  for (const String* type_name_part : StructList<String*>(type.names)) {
    if (type_name_contains_schema_part) {
      schema_name = type_name_part->sval;
      type_name_contains_schema_part = false;
    } else {
      type_name = type_name_part->sval;
    }
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::ProcessTableConstraint(
    const Constraint& constraint, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::ColumnDefinition* target_column,
    TableContext& context) const {
  GOOGLESQL_RETURN_IF_ERROR(
      ValidateParseTreeNode(constraint, /*add_in_alter=*/false, options));

  switch (constraint.contype) {
    case CONSTR_PRIMARY: {
      if (!context.primary_key_columns.empty()) {
        return UnsupportedTranslationError(
            "Primary key can be only defined once.");
      }

      if (constraint.conname != nullptr) {
        return UnsupportedTranslationError(
            "Setting a name of a <PRIMARY KEY> constraint is not supported.");
      }

      std::vector<absl::string_view> primary_key_column_names;

      if (target_column != nullptr) {
        // Constraint is defined directly on the column.
        GOOGLESQL_RET_CHECK(target_column->has_column_name());

        primary_key_column_names.push_back(target_column->column_name());
      } else {
        // Constraint is defined as a separate expression.
        GOOGLESQL_RET_CHECK(!IsListEmpty(constraint.keys));
        for (const String* primary_key_part :
             StructList<String*>(constraint.keys)) {
          GOOGLESQL_RET_CHECK_EQ(primary_key_part->type, T_String);
          GOOGLESQL_RET_CHECK_NE(primary_key_part->sval, nullptr);

          primary_key_column_names.push_back(primary_key_part->sval);
        }
      }

      for (const absl::string_view key_part_name : primary_key_column_names) {
        google::spanner::emulator::backend::ddl::KeyPartClause key_part;

        key_part.set_key_name(key_part_name);
        if (options.enable_nulls_ordering) {
          key_part.set_order(google::spanner::emulator::backend::ddl::KeyPartClause::ASC_NULLS_LAST);
        }
        context.primary_key_columns.push_back(std::move(key_part));

        // All the columns included in primary key should have NOT NULL
        // constraint applied to them to be compatible with Postgresql.
        context.not_null_columns.insert(key_part_name);
      }

      return absl::OkStatus();
    }

    case CONSTR_NOTNULL: {
      // NOT NULL can be defined only as column constraint
      GOOGLESQL_RET_CHECK_NE(target_column, nullptr);
      GOOGLESQL_RET_CHECK(target_column->has_column_name());
      if (constraint.conname != nullptr) {
        return UnsupportedTranslationError(
            "Setting a name of a <NOT NULL> constraint is not supported.");
      }

      context.not_null_columns.insert(target_column->column_name());
      return absl::OkStatus();
    }

    case CONSTR_NULL: {
      // NULL can be defined only as column constraint
      GOOGLESQL_RET_CHECK_NE(target_column, nullptr);
      GOOGLESQL_RET_CHECK(target_column->has_column_name());
      if (constraint.conname != nullptr) {
          return UnsupportedTranslationError(
              "Setting a name of a <NULL> constraint is not supported.");
      }

      context.nullable_columns.insert(target_column->column_name());
      return absl::OkStatus();
    }

    case CONSTR_FOREIGN: {
      google::spanner::emulator::backend::ddl::ForeignKey foreign_key;
      GOOGLESQL_RETURN_IF_ERROR(
          TranslateForeignKey(constraint, target_column, foreign_key));
      context.foreign_keys.push_back(std::move(foreign_key));

      return absl::OkStatus();
    }

    case CONSTR_CHECK: {
      google::spanner::emulator::backend::ddl::CheckConstraint check_constraint;
      GOOGLESQL_RETURN_IF_ERROR(
          TranslateCheckConstraint(constraint, options, check_constraint));
      context.check_constraints.push_back(std::move(check_constraint));
      return absl::OkStatus();
    }

    case CONSTR_GENERATED: {
      if (!options.enable_generated_column) {
        return UnsupportedTranslationError(
            "<GENERATED> constraint type is not supported.");
      }
      if (target_column->has_identity_column()) {
        return UnsupportedTranslationError(
            absl::StrFormat("Both identity and generation expression specified "
                            "for column \"%s\"",
                            target_column->column_name()));
      }
      GOOGLESQL_RETURN_IF_ERROR(
          TranslateGeneratedColumn(constraint, options, *target_column));
      return absl::OkStatus();
    }

    case CONSTR_IDENTITY: {
      if (!options.enable_identity_column) {
        return UnsupportedTranslationError(
            "Identity column is not supported.");
      }
      // If the column is already an identity column, then it must be set by
      // one of the SERIAL types. We should not allow SERIAL and IDENTITY to be
      // set on the same column.
      if (target_column->has_identity_column()) {
        return UnsupportedTranslationError(absl::StrFormat(
            "Both serial and identity specified for column \"%s\"",
            target_column->column_name()));
      }
      if (target_column->has_column_default()) {
        return UnsupportedTranslationError(absl::StrFormat(
            "Both identity and default value specified for column \"%s\"",
            target_column->column_name()));
      }
      if (target_column->has_generated_column()) {
        return UnsupportedTranslationError(
            absl::StrFormat("Both identity and generation expression specified "
                            "for column \"%s\"",
                            target_column->column_name()));
      }
      GOOGLESQL_RETURN_IF_ERROR(
          TranslateIdentityColumn(constraint, options, *target_column));
      return absl::OkStatus();
    }

    case CONSTR_DEFAULT: {
      if (!options.enable_column_default) {
        return UnsupportedTranslationError(
            "<DEFAULT> constraint type is not supported.");
      }
      if (target_column->has_identity_column()) {
        return UnsupportedTranslationError(absl::StrFormat(
            "Both identity and default value specified for column \"%s\"",
            target_column->column_name()));
      }
      GOOGLESQL_RETURN_IF_ERROR(
          TranslateColumnDefault(constraint, options, *target_column));
      return absl::OkStatus();
    }

    case CONSTR_ON_UPDATE: {
      if (target_column->has_identity_column()) {
        return UnsupportedTranslationError(absl::StrFormat(
            "Both identity and on update specified for column \"%s\"",
            target_column->column_name()));
      }
      GOOGLESQL_RETURN_IF_ERROR(
          TranslateColumnOnUpdate(constraint, options, *target_column));
      return absl::OkStatus();
    }

    case CONSTR_VECTOR_LENGTH: {
      // VECTOR LENGTH can be defined only as column constraint.
      GOOGLESQL_RET_CHECK_NE(target_column, nullptr);
      GOOGLESQL_RET_CHECK(target_column->has_column_name());
      GOOGLESQL_RETURN_IF_ERROR(
          TranslateVectorLength(constraint, options, *target_column));
      return absl::OkStatus();
    }

    case CONSTR_PLACEMENT_KEY: {
      if (!options.enable_data_placement) {
        return UnsupportedTranslationError(
            "<PLACEMENT KEY> constraint type is not supported.");
      }
      if (!context.placement_key_column.empty()) {
        return absl::InvalidArgumentError(
            "Placement key can be only defined once in <CREATE TABLE> "
            "statement.");
      }
      if (constraint.conname != nullptr) {
        return UnsupportedTranslationError(
            "Setting a name of a <PLACEMENT KEY> constraint is not supported.");
      }
      GOOGLESQL_RET_CHECK_NE(target_column, nullptr);
      GOOGLESQL_RET_CHECK(target_column->has_column_name());
      target_column->set_placement_key(true);
      context.placement_key_column = target_column->column_name();
      return absl::OkStatus();
    }
    case CONSTR_HIDDEN: {
      if (!options.enable_hidden_column) {
        return UnsupportedTranslationError(
            "<HIDDEN> constraint type is not supported.");
      }
      if (constraint.conname != nullptr) {
        return UnsupportedTranslationError(
            "Setting a name of a <HIDDEN> constraint is not supported.");
      }
      GOOGLESQL_RET_CHECK_NE(target_column, nullptr);
      GOOGLESQL_RET_CHECK(target_column->has_column_name());
      target_column->set_hidden(true);
      return absl::OkStatus();
    }

    case CONSTR_ATTR_IMMEDIATE:
    case CONSTR_ATTR_NOT_DEFERRABLE: {
      // This means NOT DEFERRABLE and/or INITIALLY IMMEDIATE is set on
      // column-level constraint. This is default behavior, we just skip this
      // definition.
      return absl::OkStatus();
    }

    default:
      GOOGLESQL_RET_CHECK_FAIL() << "Constraint type should have been validated "
                          "separately in ValidateParseTreeNode";
  }

  return absl::OkStatus();
}

absl::StatusOr<google::spanner::emulator::backend::ddl::InterleaveClause::Action>
PostgreSQLToSpannerDDLTranslatorImpl::GetInterleaveParentDeleteActionType(
    const char action) const {
  switch (action) {
    case FKCONSTR_ACTION_NOACTION: {
      return google::spanner::emulator::backend::ddl::InterleaveClause::NO_ACTION;
    }
    case FKCONSTR_ACTION_CASCADE: {
      return google::spanner::emulator::backend::ddl::InterleaveClause::CASCADE;
    }
    default:
      return UnsupportedTranslationError(
          "Only <NO ACTION> and <CASCADE> are supported in <ON DELETE> clause "
          "of <INTERLEAVE IN PARENT>.");
  }
}

absl::StatusOr<std::string> PostgreSQLToSpannerDDLTranslatorImpl::GetSchemaName(
    const String& value, absl::string_view parent_statement_type) const {
  if (value.sval == nullptr) {
    return absl::InvalidArgumentError(absl::Substitute(
        "Schema name not specified in $0 statement.", parent_statement_type));
  }
  if (strcmp(value.sval, "public") != 0) {
    return value.sval;
  }
  // Return empty string for public schema.
  return "";
}

absl::StatusOr<std::string> PostgreSQLToSpannerDDLTranslatorImpl::GetTableName(
    const RangeVar& range_var, absl::string_view parent_statement_type) const {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(range_var, parent_statement_type));
  if (range_var.schemaname != nullptr &&
      strcmp(range_var.schemaname, "public") != 0) {
    return absl::Substitute("$0.$1", range_var.schemaname, range_var.relname);
  }
  return range_var.relname;
}

absl::StatusOr<std::string> PostgreSQLToSpannerDDLTranslatorImpl::
    GetChangeStreamTableName(
    const RangeVar& range_var, absl::string_view parent_statement_type) const {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(range_var, parent_statement_type));
  if (range_var.schemaname != nullptr &&
      strcmp(range_var.schemaname, "public") != 0) {
    return absl::InvalidArgumentError(absl::Substitute(
        "Schema name can only be 'public' in <$0> statement.",
        parent_statement_type));
  }
  return range_var.relname;
}

absl::StatusOr<std::string>
PostgreSQLToSpannerDDLTranslatorImpl::GetPlacementName(
    const RangeVar& range_var, absl::string_view parent_statement_type) const {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(range_var, parent_statement_type));
  if (range_var.schemaname != nullptr &&
      strcmp(range_var.schemaname, "public") != 0) {
    return absl::InvalidArgumentError(
        absl::Substitute("Schema name can only be 'public' in <$0> statement.",
                         parent_statement_type));
  }
  return range_var.relname;
}

absl::StatusOr<std::string>
PostgreSQLToSpannerDDLTranslatorImpl::GetLocalityGroupName(
    const RangeVar& range_var, absl::string_view parent_statement_type) const {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(range_var, parent_statement_type));
  if (range_var.schemaname != nullptr &&
      strcmp(range_var.schemaname, "public") != 0) {
    return absl::InvalidArgumentError(
        absl::Substitute("Schema name can only be 'public' in <$0> statement.",
                         parent_statement_type));
  }
  return range_var.relname;
}

absl::StatusOr<std::string>
PostgreSQLToSpannerDDLTranslatorImpl::GetFunctionName(
    const ObjectWithArgs& object_with_args, bool is_grant,
    absl::string_view parent_statement_type) const {
  GOOGLESQL_RETURN_IF_ERROR(
      ValidateParseTreeNode(object_with_args, /*is_grant=*/is_grant));
  bool uses_spanner_namespace = false;
  if (list_length(object_with_args.objname) == 2) {
    absl::string_view function_namespace =
        static_cast<String*>(linitial(object_with_args.objname))->sval;
    if (function_namespace == "spanner") {
      uses_spanner_namespace = true;
    }
  }
  if (!uses_spanner_namespace) {
    return absl::InvalidArgumentError(absl::Substitute(
        "Namespace 'spanner' must be specified in <$0> statement on functions.",
        parent_statement_type));
  }
  std::string function_name =
      static_cast<String*>(lsecond(object_with_args.objname))->sval;
  return function_name;
}

absl::StatusOr<std::string>
PostgreSQLToSpannerDDLTranslatorImpl::GetQueueName(
    const RangeVar& range_var, absl::string_view parent_statement_type) const {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(range_var, parent_statement_type));
  if (range_var.schemaname != nullptr &&
      strcmp(range_var.schemaname, "public") != 0) {
    return absl::InvalidArgumentError(
        absl::Substitute("Schema name can only be 'public' in <$0> statement.",
                         parent_statement_type));
  }
  return range_var.relname;
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateInterleaveIn(
    const InterleaveSpec* pg_interleave,
    google::spanner::emulator::backend::ddl::InterleaveClause* interleave_out,
    const TranslationOptions& options) const {
  GOOGLESQL_RET_CHECK_NE(pg_interleave, nullptr);
  GOOGLESQL_RET_CHECK_NE(interleave_out, nullptr);
  GOOGLESQL_RET_CHECK_NE(pg_interleave->parent, nullptr);

  GOOGLESQL_ASSIGN_OR_RETURN(auto relname,
                   GetTableName(*pg_interleave->parent, "INTERLEAVE"));
  interleave_out->set_table_name(relname);

  GOOGLESQL_ASSIGN_OR_RETURN(google::spanner::emulator::backend::ddl::InterleaveClause::Type type,
                   GetInterleaveClauseType(pg_interleave->interleavetype));

  switch (type) {
    case google::spanner::emulator::backend::ddl::InterleaveClause::IN: {
      if (!options.enable_interleave_in) {
        return UnsupportedTranslationError(
            "<INTERLEAVE IN> clause is not supported. Consider using "
            "<INTERLEAVE IN PARENT>.");
      }
    }
    [[fallthrough]];
    case google::spanner::emulator::backend::ddl::InterleaveClause::IN_PARENT: {
      if (pg_interleave->on_delete_action) {
        GOOGLESQL_ASSIGN_OR_RETURN(
            google::spanner::emulator::backend::ddl::InterleaveClause::Action action,
            GetInterleaveParentDeleteActionType(
                pg_interleave->on_delete_action));
        interleave_out->set_on_delete(action);
      }
      break;
    }

    default:
      // Should never get here
      GOOGLESQL_RET_CHECK_FAIL() << "Unknown interleave type.";
  }
  interleave_out->set_type(type);

  return absl::OkStatus();
}

absl::StatusOr<google::spanner::emulator::backend::ddl::ForeignKey::Action>
PostgreSQLToSpannerDDLTranslatorImpl::GetForeignKeyAction(
    const char action) const {
  switch (action) {
    case FKCONSTR_ACTION_NOACTION: {
      // Spanner ForeignKey_Action_ACTION_UNSPECIFIED equals to NOACTION
      return google::spanner::emulator::backend::ddl::ForeignKey::ACTION_UNSPECIFIED;
    }
    case FKCONSTR_ACTION_CASCADE: {
      return google::spanner::emulator::backend::ddl::ForeignKey::CASCADE;
    }
    case FKCONSTR_ACTION_SETNULL: {
      return google::spanner::emulator::backend::ddl::ForeignKey::SET_NULL;
    }
    default:
      return UnsupportedTranslationError(
          "Requested foreign key action is not supported.");
  }
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateCheckConstraint(
    const Constraint& check_constraint, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::CheckConstraint& out) const {
  GOOGLESQL_RET_CHECK_EQ(check_constraint.contype, CONSTR_CHECK);
  GOOGLESQL_RET_CHECK_NE(check_constraint.raw_expr, nullptr)
      << "parse tree must be present for CHECK constraints.";

  out.set_enforced(true);

  if (check_constraint.conname && *check_constraint.conname != '\0') {
    out.set_name(check_constraint.conname);
  }

  google::spanner::emulator::backend::ddl::SQLExpressionOrigin* expression_origin =
      out.mutable_expression_origin();

  GOOGLESQL_ASSIGN_OR_RETURN(std::string serialized_expression,
                   CheckedPgNodeToString(check_constraint.raw_expr));
  expression_origin->set_serialized_parse_tree(serialized_expression);
  if (options.enable_expression_string) {
    expression_origin->set_original_expression(
        check_constraint.constraint_expr_string);
  }
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateColumnDefault(
    const Constraint& column_default, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::ColumnDefinition& out) const {
  GOOGLESQL_RET_CHECK_EQ(column_default.contype, CONSTR_DEFAULT);
  GOOGLESQL_RET_CHECK_NE(column_default.raw_expr, nullptr)
      << "parse tree must be present for column DEFAULT constraints.";

  google::spanner::emulator::backend::ddl::ColumnDefinition::ColumnDefaultDefinition* column_default_def =
      out.mutable_column_default();

  google::spanner::emulator::backend::ddl::SQLExpressionOrigin* expression_origin =
      column_default_def->mutable_expression_origin();

  GOOGLESQL_ASSIGN_OR_RETURN(std::string serialized_expression,
                   CheckedPgNodeToString(column_default.raw_expr));
  expression_origin->set_serialized_parse_tree(serialized_expression);
  if (options.enable_expression_string) {
    expression_origin->set_original_expression(
        column_default.constraint_expr_string);
  }
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateColumnOnUpdate(
    const Constraint& column_on_update, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::ColumnDefinition& out) const {
  GOOGLESQL_RET_CHECK_EQ(column_on_update.contype, CONSTR_ON_UPDATE);
  GOOGLESQL_RET_CHECK_NE(column_on_update.raw_expr, nullptr)
      << "parse tree must be present for column ON UPDATE constraints.";

  google::spanner::emulator::backend::ddl::ColumnDefinition::ColumnOnUpdateDefinition*
      column_on_update_def = out.mutable_column_on_update();

  google::spanner::emulator::backend::ddl::SQLExpressionOrigin* expression_origin =
      column_on_update_def->mutable_expression_origin();

  GOOGLESQL_ASSIGN_OR_RETURN(std::string serialized_expression,
                   CheckedPgNodeToString(column_on_update.raw_expr));
  expression_origin->set_serialized_parse_tree(serialized_expression);
  if (options.enable_expression_string) {
    expression_origin->set_original_expression(
        column_on_update.constraint_expr_string);
  }
  // Note: ColumnOnUpdateDefinition::expression() is intentionally not set here.
  // Column expression fields are set in a second pass over the output SDL in
  // DdlTestHelper::TranslateExpressions.
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateIdentityColumn(
    const Constraint& identity, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::ColumnDefinition& out) const {
  GOOGLESQL_RET_CHECK_EQ(identity.contype, CONSTR_IDENTITY);
  GOOGLESQL_RETURN_IF_ERROR(
      ValidateParseTreeNode(identity, /*add_in_alter=*/false, options));

  // Currently we only support GENERATED BY DEFAULT for identity column.
  // However, PostgreSQL supports both GENERATED ALWAYS and GENERATED BY DEFAULT
  // for identity column.
  if (identity.generated_when != ATTRIBUTE_IDENTITY_BY_DEFAULT) {
    return UnsupportedTranslationError(
        "Only <GENERATED BY DEFAULT> is supported for identity column.");
  }

  google::spanner::emulator::backend::ddl::ColumnDefinition::IdentityColumnDefinition*
      identity_column_def = out.mutable_identity_column();

  List* opts = identity.options;
  for (int i = 0; i < list_length(opts); ++i) {
    DefElem* elem = ::postgres_translator::internal::PostgresCastNode(
        DefElem, opts->elements[i].ptr_value);
    absl::string_view name = elem->defname;
    if (name == "bit_reversed_positive") {
      if (identity_column_def->has_type()) {
        return absl::InvalidArgumentError(
            "The sequence kind is set more than once.");
      }
      identity_column_def->set_type(
          google::spanner::emulator::backend::ddl::ColumnDefinition::IdentityColumnDefinition::
              BIT_REVERSED_POSITIVE);
    } else if (name == "start_counter") {
      if (identity_column_def->has_start_with_counter()) {
        return absl::InvalidArgumentError(
            "START COUNTER WITH is set more than once.");
      }
      GOOGLESQL_ASSIGN_OR_RETURN(int64_t value, CheckedPgDefGetInt64(elem));
      identity_column_def->set_start_with_counter(value);
    } else if (name == "skip_range" && elem->arg != nullptr) {
      if (identity_column_def->has_skip_range_min() ||
          identity_column_def->has_skip_range_max()) {
        return absl::InvalidArgumentError("SKIP RANGE is set more than once.");
      }
      GOOGLESQL_ASSIGN_OR_RETURN(const List* skip_range,
                       (DowncastNode<List, T_List>(elem->arg)));

      // Can not use the DowncastNode because the type tag could be either
      // T_INTEGER or T_FLOAT.
      Node* skip_range_min = PostgresCastToNode(linitial(skip_range));
      char min_name[] = "skip_range_min";
      GOOGLESQL_ASSIGN_OR_RETURN(
          DefElem * min_elem,
          CheckedPgMakeDefElem(min_name, PostgresCastToNode(skip_range_min),
                               elem->location));
      GOOGLESQL_ASSIGN_OR_RETURN(int64_t min_int64, CheckedPgDefGetInt64(min_elem));
      identity_column_def->set_skip_range_min(min_int64);

      // Can not use the DowncastNode because the type tag could be either
      // T_INTEGER or T_FLOAT.
      Node* skip_range_max = PostgresCastToNode(lsecond(skip_range));
      char max_name[] = "skip_range_max";
      GOOGLESQL_ASSIGN_OR_RETURN(
          DefElem * max_elem,
          CheckedPgMakeDefElem(max_name, PostgresCastToNode(skip_range_max),
                               elem->location));
      GOOGLESQL_ASSIGN_OR_RETURN(int64_t max_int64, CheckedPgDefGetInt64(max_elem));
      identity_column_def->set_skip_range_max(max_int64);
    }
    // else ignore NO MINVALUE | NO MAXVALUE | NO CYCLE
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateGeneratedColumn(
    const Constraint& generated, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::ColumnDefinition& out) const {
  GOOGLESQL_RET_CHECK_EQ(generated.contype, CONSTR_GENERATED);
  GOOGLESQL_RET_CHECK_NE(generated.raw_expr, nullptr)
      << "parse tree must be present for GENERATED column constraints.";

  // Postgresql also support GENERATED BY DEFAULT for identity column which we
  // do not support yet.
  if (generated.generated_when != ATTRIBUTE_IDENTITY_ALWAYS) {
    return UnsupportedTranslationError(
        "Only <GENERATED ALWAYS> is supported for generated column.");
  }

  google::spanner::emulator::backend::ddl::ColumnDefinition::GeneratedColumnDefinition*
      generated_column_def = out.mutable_generated_column();
  // PostgreSQL's generated column only support `stored`. Spangres support
  // non-stored generated column.
  if (generated.stored_kind == GENERATED_COL_NON_STORED) {
    if (!options.enable_virtual_generated_column) {
      return UnsupportedTranslationError(
          "<VIRTUAL> is not supported for generated column."
          "Only <STORED> is supported.");
    }
    generated_column_def->set_stored(false);
  }  else {
    generated_column_def->set_stored(true);
  }
  // `expression` is `required` field for spanner, set as empty here;
  generated_column_def->set_expression("");

  google::spanner::emulator::backend::ddl::SQLExpressionOrigin* expression_origin =
      generated_column_def->mutable_expression_origin();

  GOOGLESQL_ASSIGN_OR_RETURN(std::string serialized_expression,
                   CheckedPgNodeToString(generated.raw_expr));
  expression_origin->set_serialized_parse_tree(serialized_expression);
  if (options.enable_expression_string) {
    expression_origin->set_original_expression(
        generated.constraint_expr_string);
  }
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateVectorLength(
    const Constraint& length, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::ColumnDefinition& out) const {
  GOOGLESQL_RET_CHECK_EQ(length.contype, CONSTR_VECTOR_LENGTH);
  out.set_vector_length(length.vector_length);
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslatePlacementColumn(
    const Constraint& placement, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::ColumnDefinition& out) const {
  GOOGLESQL_RET_CHECK_EQ(placement.contype, CONSTR_PLACEMENT_KEY);
  out.set_placement_key(true);
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateForeignKey(
    const Constraint& constraint,
    const google::spanner::emulator::backend::ddl::ColumnDefinition* target_column,
    google::spanner::emulator::backend::ddl::ForeignKey& out) const {
  GOOGLESQL_RET_CHECK_EQ(constraint.contype, CONSTR_FOREIGN);
  GOOGLESQL_RET_CHECK_NE(constraint.pktable, nullptr)
      << "Referenced table name is missing.";

  if (IsListEmpty(constraint.pk_attrs)) {
    return UnsupportedTranslationError(
        "At least one referenced column is required in foreign key.");
  }

  // All PG foreign keys are enforced
  // TODO: add option to allow creating non-enforced fks
  out.set_enforced(true);

  if (constraint.conname && *constraint.conname != '\0') {
    out.set_constraint_name(constraint.conname);
  }

  if (target_column != nullptr) {
    // Constraint is defined directly on the column -> we use column name as
    // constrained column
    GOOGLESQL_RET_CHECK(IsListEmpty(constraint.fk_attrs));
    GOOGLESQL_RET_CHECK(target_column->has_column_name());

    out.add_constrained_column_name(target_column->column_name());
  } else {
    // Constraint is defined at table level -> we use data from constraint
    // itself to set constrained columns
    GOOGLESQL_RET_CHECK(!IsListEmpty(constraint.fk_attrs));
    for (String* attr_name : StructList<String*>(constraint.fk_attrs)) {
      GOOGLESQL_RET_CHECK_NE(attr_name, nullptr);
      GOOGLESQL_RET_CHECK_EQ(attr_name->type, T_String);

      out.add_constrained_column_name(attr_name->sval);
    }
  }

  for (String* attr_name : StructList<String*>(constraint.pk_attrs)) {
    GOOGLESQL_RET_CHECK_NE(attr_name, nullptr);
    GOOGLESQL_RET_CHECK_EQ(attr_name->type, T_String);
    out.add_referenced_column_name(attr_name->sval);
  }

  GOOGLESQL_ASSIGN_OR_RETURN(std::string pk_table_name,
                   GetTableName(*constraint.pktable, "FOREIGN KEY"));

  out.set_referenced_table_name(pk_table_name);

  GOOGLESQL_ASSIGN_OR_RETURN(google::spanner::emulator::backend::ddl::ForeignKey::Action del_action,
                   GetForeignKeyAction(constraint.fk_del_action));
  out.set_on_delete(del_action);

  GOOGLESQL_ASSIGN_OR_RETURN(google::spanner::emulator::backend::ddl::ForeignKey::Action upd_action,
                   GetForeignKeyAction(constraint.fk_upd_action));
  out.set_on_update(upd_action);

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateColumnDefinition(
    const ColumnDef& column_definition, const TranslationOptions& options,
    TableContext& context, google::spanner::emulator::backend::ddl::ColumnDefinition& out) const {
  GOOGLESQL_RETURN_IF_ERROR(
      ValidateParseTreeNode(column_definition, /*alter_column=*/false));

  *out.mutable_column_name() = column_definition.colname;

  GOOGLESQL_RETURN_IF_ERROR(ProcessColumnTypeWithAttributes(*column_definition.typeName,
                                                  options, out));

  if (column_definition.is_not_null) {
    context.not_null_columns.insert(column_definition.colname);
  }

  if (column_definition.constraints != nullptr) {
    for (const Constraint* constraint :
         StructList<Constraint*>(column_definition.constraints)) {
      GOOGLESQL_RETURN_IF_ERROR(
          ProcessTableConstraint(*constraint, options, &out, context));
    }
  }

  bool is_text_or_unbounded_varchar =
      out.has_type() && out.type() == google::spanner::emulator::backend::ddl::ColumnDefinition::STRING &&
      !out.has_length();
  if (out.has_placement_key() && !is_text_or_unbounded_varchar) {
    return absl::InvalidArgumentError(
        "Placement key column must be TEXT or unbounded VARCHAR.");
  }

  if (column_definition.locality_group_name != nullptr) {
    if (!options.enable_locality_groups) {
      return UnsupportedTranslationError(
          "<CREATE TABLE ... SET LOCALITY GROUP> statement is not supported.");
    }
    google::spanner::emulator::backend::ddl::SetOption* const locality_group_option =
        out.add_set_options();
    locality_group_option->set_option_name("locality_group");
    if (column_definition.locality_group_name->is_null) {
      locality_group_option->set_null_value(true);
    } else {
      locality_group_option->set_string_value(
          column_definition.locality_group_name->value);
    }
  }

  return absl::OkStatus();
}

absl::Status
PostgreSQLToSpannerDDLTranslatorImpl::ProcessColumnTypeWithAttributes(
    const TypeName& type, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::ColumnDefinition& out) const {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(type));

  // This checking could be removed soon after 28.1 released and merged to
  // mainline. There is on branch test depends on this.
  if (!options.enable_arrays_type && !IsListEmpty(type.arrayBounds)) {
    return UnsupportedTranslationError("Arrays are not supported.");
  }

  std::string schema_name, type_name;
  GOOGLESQL_RETURN_IF_ERROR(ParseColumnType(type, schema_name, type_name));

  if (schema_name.empty() || schema_name == "pg_catalog") {
    // Postgres integral types
    return ProcessPostgresType(type_name, type, options, out);
  }
  if (schema_name == "spanner") {
    // Extended type. Currently only commit_timestamp is supported.

    if (!options.enable_arrays_type && !IsListEmpty(type.arrayBounds)) {
      return UnsupportedTranslationError(absl::StrCat(
          "Arrays are not supported for the type <", type_name, ">."));
    }
    return ProcessExtendedType(type_name, type, options, out);
  }

  return UnsupportedTranslationError(absl::StrCat(
      "Types from namespace <", schema_name, "> are not supported."));
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::ProcessPostgresType(
    const absl::string_view type_name, const TypeName& type,
    const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::ColumnDefinition& out) const {
  google::spanner::emulator::backend::ddl::ColumnDefinition* where_to_set_type = &out;
  // Spanner accepts array types in a peculiar way, necessitating the creation
  // of separate column definition describing actual type for arrays
  if (!IsListEmpty(type.arrayBounds)) {
    out.set_type(google::spanner::emulator::backend::ddl::ColumnDefinition::ARRAY);
    where_to_set_type = out.mutable_array_subtype();
  }
  if (!options.enable_date_type && type_name == "date") {
    return UnsupportedTranslationError(
        absl::StrCat("Type <date> is not supported."));
  }

  if (!options.enable_jsonb_type && type_name == "jsonb") {
    return UnsupportedTranslationError(
        absl::StrCat("Type <jsonb> is not supported."));
  }

  if (!options.enable_array_jsonb_type && type_name == "jsonb" &&
      !IsListEmpty(type.arrayBounds)) {
    return UnsupportedTranslationError(
        absl::StrCat("Type Array of <jsonb> is not supported."));
  }

  if (!options.enable_interval_type && type_name == "interval") {
    return UnsupportedTranslationError(
        absl::StrCat("Column of type <interval> is not supported."));
  }

  if (!options.enable_uuid_type && type_name == "uuid") {
    return UnsupportedTranslationError(
        absl::StrCat("Type <uuid> is not supported."));
  }

  auto type_it = GetTypeMap().find(type_name);
  if (type_it == GetTypeMap().end()) {
    // type not found
    // TODO: properly handle case when type keyword isn't
    // translated into actual type by parser
    return UnsupportedTranslationError(
        absl::StrCat("Type <", type_name, "> does not exist."));
  }
  if (!type_it->second.has_value()
      || (!options.enable_serial_types && IsSerialType(type_name))
  ) {
    // type not supported
    auto suggested_type_it = GetSuggestedTypeMap().find(type_name);
    if (suggested_type_it != GetSuggestedTypeMap().end()) {
      return UnsupportedTranslationError(
          absl::StrFormat(
              "Type <%s> is not supported; use %s instead.", type_name,
              absl::StrJoin(suggested_type_it->second, " or ")));
    }
    return UnsupportedTranslationError(
        absl::StrCat("Type <", type_name, "> is not supported."));
  }

  google::spanner::emulator::backend::ddl::ColumnDefinition::Type spanner_type = type_it->second.value();
  where_to_set_type->set_type(spanner_type);

  // Type modifiers present
  if (!IsListEmpty(type.typmods)) {
    static constexpr absl::string_view type_modifier_not_supported =
        "Type modifier is not supported for type <$0>.";
    // Type modifiers mean different things for different types
    switch (spanner_type) {
      case google::spanner::emulator::backend::ddl::ColumnDefinition::STRING: {
        if (type_name == "text") {
          return UnsupportedTranslationError(
              absl::Substitute(type_modifier_not_supported, type_name));
        } else if (type_name == "varchar") {
          if (list_length(type.typmods) > 1) {
            return UnsupportedTranslationError(
                absl::Substitute(type_modifier_not_supported, type_name));
          }
          // This is called only if length is specified for the VARCHAR type.
          // Otherwise (if length is not specified, or for TEXT types) 'length'
          // is left not set on the target STRING type, meaning it defaults to
          // MAX.
          GOOGLESQL_ASSIGN_OR_RETURN(
              const A_Const* length,
              (SingleItemListAsNode<A_Const, T_A_Const>)(type.typmods));
          if (length->val.ival.ival > PGConstants::kMaxStringLength) {
            return UnsupportedTranslationError(
                absl::StrCat("Maximum length for <varchar> fields is ",
                             PGConstants::kMaxStringLength, "."));
          }
          where_to_set_type->set_length(length->val.ival.ival);
        } else {
          // should never get here
          GOOGLESQL_RET_CHECK_FAIL() << "Unexpected type name: " << type_name << ".";
        }
        break;
      }
      default:
        // TODO: Add support for fixed-precision numeric DDL.
        return UnsupportedTranslationError(
            absl::Substitute(type_modifier_not_supported, type_name));
    }
  }

  if (IsSerialType(type_name)) {
    where_to_set_type->mutable_identity_column();
    where_to_set_type->set_not_null(true);
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::ProcessExtendedType(
    const absl::string_view type_name, const TypeName& type,
    const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::ColumnDefinition& out) const {
  if (!options.enable_search_index && type_name == "tokenlist") {
    return UnsupportedTranslationError(
        absl::StrCat("Type <", type_name, "> is not supported."));
  }
  if (!IsListEmpty(type.typmods)) {
    return UnsupportedTranslationError(absl::StrCat(
        "Type modifiers are not supported for the type <", type_name, ">."));
  }

  if (type_name == "commit_timestamp") {
    if (!IsListEmpty(type.arrayBounds)) {
      return UnsupportedTranslationError(
          absl::StrCat(
              "Arrays are not supported for the type <", type_name, ">."));
    }
    out.set_type(google::spanner::emulator::backend::ddl::ColumnDefinition::TIMESTAMP);
    google::spanner::emulator::backend::ddl::SetOption* commit_ts_option = out.add_set_options();
    commit_ts_option->set_option_name(
        PGConstants::kInternalCommitTimestampOptionName);
    commit_ts_option->set_bool_value(true);
    return absl::OkStatus();
  }
  if (type_name == "tokenlist") {
    if (!IsListEmpty(type.arrayBounds)) {
      return UnsupportedTranslationError(
        absl::StrCat(
            "Arrays are not supported for the type <", type_name, ">."));
    }
    out.set_type(google::spanner::emulator::backend::ddl::ColumnDefinition::TOKENLIST);
    return absl::OkStatus();
  }

  return UnsupportedTranslationError(
      absl::StrCat("Type <", type_name, "> does not exist."));
}

const int kDefaultRowDeletionInterval = 3;
const int kSecsPerDay = 86400;

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateRowDeletionPolicy(
    const Ttl& ttl,
    google::spanner::emulator::backend::ddl::RowDeletionPolicy& row_deletion_policy) const {
  row_deletion_policy.set_column_name(ttl.name);

  google::spanner::emulator::backend::ddl::DDLTimeLengthProto* interval =
      row_deletion_policy.mutable_interval();
  interval->set_count(kDefaultRowDeletionInterval);
  interval->set_unit(google::spanner::emulator::backend::ddl::DDLTimeLengthProto_Unit_DAYS);

  google::spanner::emulator::backend::ddl::DDLTimeLengthProto* older_than =
      row_deletion_policy.mutable_older_than();
  GOOGLESQL_ASSIGN_OR_RETURN(char* interval_str, IntervalString(ttl));
  GOOGLESQL_ASSIGN_OR_RETURN(int64_t ttl_secs, IntervalToSecs(interval_str));

  if (ttl_secs < 0) {
    return UnsupportedTranslationError(
        "TTL interval must be greater than or equal to zero");
  }

  // If we're here then we don't allow fine-grained time, so that means checking
  // to see if we're on a day boundary.
  if (ttl_secs % kSecsPerDay) {
    return absl::InvalidArgumentError(
        "TTL interval must be a whole number of days");
  }
  older_than->set_unit(google::spanner::emulator::backend::ddl::DDLTimeLengthProto_Unit_DAYS);
  older_than->set_count(ttl_secs / kSecsPerDay);
  return absl::OkStatus();
}

absl::Status
PostgreSQLToSpannerDDLTranslatorImpl::ProcessSequenceSkipRangeOption(
    const DefElem& skip_range, ::google::spanner::emulator::backend::ddl::SetOption& skip_range_min_option,
    ::google::spanner::emulator::backend::ddl::SetOption& skip_range_max_option) const {
  GOOGLESQL_ASSIGN_OR_RETURN(const List* args,
                   (DowncastNode<List, T_List>(skip_range.arg)));
  // Can not use the DowncastNode because the type tag could be either
  // T_INTEGER or T_FLOAT.
  char min_name[] = "skip_range_min";
  GOOGLESQL_ASSIGN_OR_RETURN(
      DefElem * min_elem,
      CheckedPgMakeDefElem(min_name, PostgresCastToNode(linitial(args)),
                           skip_range.location));
  GOOGLESQL_ASSIGN_OR_RETURN(int64_t min_int64, CheckedPgDefGetInt64(min_elem));
  skip_range_min_option.set_option_name(min_name);
  skip_range_min_option.set_int64_value(min_int64);

  // Can not use the DowncastNode because the type tag could be either
  // T_INTEGER or T_FLOAT.
  char max_name[] = "skip_range_max";
  GOOGLESQL_ASSIGN_OR_RETURN(
      DefElem * max_elem,
      CheckedPgMakeDefElem(max_name, PostgresCastToNode(lsecond(args)),
                           skip_range.location));
  GOOGLESQL_ASSIGN_OR_RETURN(int64_t max_int64, CheckedPgDefGetInt64(max_elem));
  skip_range_max_option.set_option_name(max_name);
  skip_range_max_option.set_int64_value(max_int64);

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateCreateSequence(
    const CreateSeqStmt& create_statement, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::CreateSequence& out) const {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(create_statement, options));

  absl::string_view sequence_name;
  GOOGLESQL_ASSIGN_OR_RETURN(sequence_name,
                   GetTableName(*create_statement.sequence, "CREATE SEQUENCE"));
  out.set_sequence_name(sequence_name);

  List* opts = create_statement.options;

  // This function originally translated and added `sequence_kind` option first
  // because it is mandatory. The option is now optional after the support
  // of `default_sequence_kind` database option but we still want to keep this
  // ordering of options; hence, we add an extra for loop to search and add
  // `bit_reversed_positive` instead of just searching for it in the original
  // for loop.
  for (int i = 0; i < list_length(opts); ++i) {
    DefElem* elem = ::postgres_translator::internal::PostgresCastNode(
        DefElem, opts->elements[i].ptr_value);
    absl::string_view name = elem->defname;
    if (name == "bit_reversed_positive") {
      out.set_type(google::spanner::emulator::backend::ddl::CreateSequence::BIT_REVERSED_POSITIVE);
      ::google::spanner::emulator::backend::ddl::SetOption* sequence_type = out.add_set_options();
      sequence_type->set_option_name(PGConstants::kSequenceKindOptionName);
      sequence_type->set_string_value(
          PGConstants::kSequenceKindBitReversedPositive);
      break;
    }
  }

  // Default `start_with_counter` value is `1`.
  ::google::spanner::emulator::backend::ddl::SetOption* start_counter = out.add_set_options();
  start_counter->set_option_name("start_with_counter");
  start_counter->set_int64_value(1);

  for (int i = 0; i < list_length(opts); ++i) {
    DefElem* elem = ::postgres_translator::internal::PostgresCastNode(
        DefElem, opts->elements[i].ptr_value);
    absl::string_view name = elem->defname;
    if (name == "start_counter") {
      GOOGLESQL_ASSIGN_OR_RETURN(int64_t value, CheckedPgDefGetInt64(elem));
      start_counter->set_int64_value(value);
    } else if (name == "skip_range") {
      GOOGLESQL_RETURN_IF_ERROR(ProcessSequenceSkipRangeOption(
          *elem, *out.add_set_options(), *out.add_set_options()));
    }
  }

  if (create_statement.if_not_exists) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_NOT_EXISTS);
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateAlterSequence(
    const AlterSeqStmt& alter_statement, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::AlterSequence& out) const {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(alter_statement, options));

  absl::string_view sequence_name;
  GOOGLESQL_ASSIGN_OR_RETURN(sequence_name,
                   GetTableName(*alter_statement.sequence, "ALTER SEQUENCE"));
  out.set_sequence_name(sequence_name);

  List* opts = alter_statement.options;
  for (int i = 0; i < list_length(opts); ++i) {
    DefElem* elem = ::postgres_translator::internal::PostgresCastNode(
        DefElem, opts->elements[i].ptr_value);
    absl::string_view name = elem->defname;
    if (name == "restart_counter") {
      GOOGLESQL_ASSIGN_OR_RETURN(int64_t value, CheckedPgDefGetInt64(elem));
      auto* opt = out.mutable_set_options()->add_options();
      opt->set_option_name("start_with_counter");
      opt->set_int64_value(value);
      continue;
    } else if (name == "skip_range") {
      GOOGLESQL_RETURN_IF_ERROR(ProcessSequenceSkipRangeOption(
          *elem, *out.mutable_set_options()->add_options(),
          *out.mutable_set_options()->add_options()));
    }
  }
  if (!out.has_set_options() || out.set_options().options().empty()) {
    return UnsupportedTranslationError(
        "Altering sequence with only no-op options (NO MINVALUE, NO MAXVALUE, "
        "NO CYCLE, OWNED BY NONE) is not supported.");
  }

  if (alter_statement.missing_ok) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_EXISTS);
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateDropSequence(
    const DropStmt& drop_statement, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::DropSequence& out) const {
  GOOGLESQL_RET_CHECK_EQ(drop_statement.removeType, OBJECT_SEQUENCE);
  if (!options.enable_sequence) {
    return UnsupportedTranslationError("DROP SEQUENCE is not supported");
  }

  GOOGLESQL_ASSIGN_OR_RETURN(
      const List* sequence_to_drop_list,
      (SingleItemListAsNode<List, T_List>(drop_statement.objects)));

  // Caller should have called ValidateParseTreeNode, which ensures the size of
  // sequence_to_drop_list is 1 or 2.
  if (sequence_to_drop_list->length == 2) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        const String* schema_to_drop_node,
        (GetListItemAsNode<String, T_String>)(sequence_to_drop_list, 0));
    GOOGLESQL_ASSIGN_OR_RETURN(
        const String* sequence_to_drop_node,
        (GetListItemAsNode<String, T_String>)(sequence_to_drop_list, 1));
    if (strcmp(schema_to_drop_node->sval, "public") != 0) {
      *out.mutable_sequence_name() =
          absl::Substitute("$0.$1", schema_to_drop_node->sval,
                           sequence_to_drop_node->sval);
    } else {
      *out.mutable_sequence_name() =
          absl::StrCat(sequence_to_drop_node->sval);
    }
  } else {
    GOOGLESQL_RET_CHECK_EQ(sequence_to_drop_list->length, 1)
        << "Incorrect number of name components in drop target.";
    GOOGLESQL_ASSIGN_OR_RETURN(
        const String* sequence_to_drop_node,
        (SingleItemListAsNode<String, T_String>)(sequence_to_drop_list));
    *out.mutable_sequence_name() = sequence_to_drop_node->sval;
  }

  if (drop_statement.missing_ok) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_EXISTS);
  }
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateCreateQueue(
    const CreateQueueStmt& create_statement, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::CreateQueue& out) const {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(create_statement, options));
  if (!options.enable_queue) {
    return UnsupportedTranslationError(
        "<CREATE QUEUE> statement is not supported.");
  }

  absl::string_view queue_name;
  GOOGLESQL_ASSIGN_OR_RETURN(queue_name,
                   GetQueueName(*create_statement.queue, "CREATE QUEUE"));
  if (internal::IsReservedName(queue_name)) {
    return absl::InvalidArgumentError(
        "'pg_' is not supported as a prefix for a queue name.");
  }
  *out.mutable_queue_name() = queue_name;

  TableContext context;

  for (const Node* node : StructList<Node*>(create_statement.tableElts)) {
    GOOGLESQL_RET_CHECK_NE(node, nullptr);
    switch (node->type) {
      case T_ColumnDef: {
        GOOGLESQL_ASSIGN_OR_RETURN(const ColumnDef* column,
                         (DowncastNode<ColumnDef, T_ColumnDef>(node)));
        GOOGLESQL_RETURN_IF_ERROR(TranslateColumnDefinition(*column, options, context,
                                                  *out.add_column()));
        break;
      }
      case T_Constraint: {
        GOOGLESQL_ASSIGN_OR_RETURN(const Constraint* constraint,
                         (DowncastNode<Constraint, T_Constraint>(node)));
        GOOGLESQL_RETURN_IF_ERROR(
            ProcessTableConstraint(*constraint, options, nullptr, context));
        break;
      }
      default: {
        return UnsupportedTranslationError(
            "Unknown clause in <CREATE QUEUE> statement.");
      }
    }
  }

  if (create_statement.interleavespec != nullptr) {
    GOOGLESQL_RETURN_IF_ERROR(TranslateInterleaveIn(create_statement.interleavespec,
                                          out.mutable_interleave_clause(),
                                          options));
  }

  if (create_statement.ttl != nullptr) {
    GOOGLESQL_RETURN_IF_ERROR(TranslateRowDeletionPolicy(
        *create_statement.ttl, *out.mutable_row_deletion_policy()));
  }

  if (create_statement.options != nullptr) {
    GOOGLESQL_RETURN_IF_ERROR(PopulateQueueOptions(create_statement.options,
                                         "CREATE QUEUE",
                                         out.mutable_set_options(), options));
  }

  if (create_statement.if_not_exists) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_NOT_EXISTS);
  }

  for (int i = 0; i < out.column_size(); i++) {
    google::spanner::emulator::backend::ddl::ColumnDefinition* column = out.mutable_column(i);
    const bool is_nullable =
        context.nullable_columns.contains(column->column_name());
    const bool is_not_null =
        context.not_null_columns.contains(column->column_name());

    if (is_nullable && is_not_null) {
      return UnsupportedTranslationError(
          "Nullable <PRIMARY KEY> columns are not supported.");
    } else if (is_nullable) {
      column->set_not_null(false);
    } else if (is_not_null) {
      column->set_not_null(true);
    }
  }

  for (google::spanner::emulator::backend::ddl::KeyPartClause& primary_key_part :
       context.primary_key_columns) {
    *out.add_primary_key() = std::move(primary_key_part);
  }

  if (out.primary_key_size() == 0) {
    return UnsupportedTranslationError(absl::StrCat(
        "Primary key must be defined for queue \"", queue_name, "\"."));
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateDropQueue(
    const DropStmt& drop_statement, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::DropQueue& out) const {
  if (!options.enable_queue) {
    return UnsupportedTranslationError(
        "<DROP QUEUE> statement is not supported.");
  }
  GOOGLESQL_RET_CHECK_EQ(drop_statement.removeType, OBJECT_QUEUE);
  if (drop_statement.missing_ok) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_EXISTS);
  }
  GOOGLESQL_ASSIGN_OR_RETURN(
      const RangeVar* queue_to_drop_node,
      (SingleItemListAsNode<RangeVar, T_RangeVar>(drop_statement.objects)));
  GOOGLESQL_ASSIGN_OR_RETURN(*out.mutable_queue_name(),
                   GetQueueName(*queue_to_drop_node, "DROP QUEUE"));
  out.set_queue_name(queue_to_drop_node->relname);
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateAlterQueue(
    const AlterQueueStmt& alter_statement, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::AlterQueue& out) const {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(alter_statement));
  if (!options.enable_queue) {
    return UnsupportedTranslationError(
        "<ALTER QUEUE> statement is not supported.");
  }

  absl::string_view queue_name;
  GOOGLESQL_ASSIGN_OR_RETURN(queue_name,
                   GetQueueName(*alter_statement.queue, "ALTER QUEUE"));
  *out.mutable_queue_name() = std::string(queue_name);

  if (alter_statement.options != nullptr) {
    GOOGLESQL_RETURN_IF_ERROR(PopulateQueueOptions(
        alter_statement.options, "ALTER QUEUE",
        out.mutable_set_options()->mutable_options(), options));
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateCreateTable(
    const CreateStmt& create_statement, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::CreateTable& out) const {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(create_statement, options));

  absl::string_view table_name;
  GOOGLESQL_ASSIGN_OR_RETURN(table_name,
                   GetTableName(*create_statement.relation, "CREATE TABLE"));
  if (internal::IsReservedName(table_name)) {
    return absl::InvalidArgumentError(
        "'pg_' is not supported as a prefix for a table name.");
  }
  *out.mutable_table_name() = table_name;

  TableContext context;

  // <tableElts> contains a List that can include ColumnDef, Constraint or
  // T_TableLikeClause. See transformCreateStmt for details.
  for (const Node* node : StructList<Node*>(create_statement.tableElts)) {
    GOOGLESQL_RET_CHECK_NE(node, nullptr);
    switch (node->type) {
      case T_ColumnDef: {
        GOOGLESQL_ASSIGN_OR_RETURN(const ColumnDef* column,
                         (DowncastNode<ColumnDef, T_ColumnDef>(node)));
        GOOGLESQL_RETURN_IF_ERROR(TranslateColumnDefinition(*column, options, context,
                                                  *out.add_column()));
        break;
      }

      case T_Constraint: {
        GOOGLESQL_ASSIGN_OR_RETURN(const Constraint* constraint,
                         (DowncastNode<Constraint, T_Constraint>(node)));
        GOOGLESQL_RETURN_IF_ERROR(
            ProcessTableConstraint(*constraint, options, nullptr, context));
        break;
      }

      case T_SynonymClause: {
        GOOGLESQL_ASSIGN_OR_RETURN(const SynonymClause* synonym_clause,
                         (DowncastNode<SynonymClause, T_SynonymClause>(node)));
        out.set_synonym(synonym_clause->name);
        break;
      }

      case T_TableLikeClause: {
        return UnsupportedTranslationError(
            "<LIKE> clause is not supported in <CREATE TABLE> statement.");
      }

      default: {
        return UnsupportedTranslationError(
            "Unknown clause in <CREATE TABLE> statement.");
      }
    }
  }

  if (create_statement.constraints != nullptr) {
    // <constraints> contains list of Constraint nodes.
    for (const Constraint* constraint :
         StructList<Constraint*>(create_statement.constraints)) {
      GOOGLESQL_RETURN_IF_ERROR(
          ProcessTableConstraint(*constraint, options, nullptr, context));
    }
  }

  if (create_statement.interleavespec != nullptr) {
    GOOGLESQL_RETURN_IF_ERROR(TranslateInterleaveIn(create_statement.interleavespec,
                                          out.mutable_interleave_clause(),
                                          options));
  }

  if (create_statement.ttl != nullptr) {
    GOOGLESQL_RETURN_IF_ERROR(TranslateRowDeletionPolicy(
        *create_statement.ttl, *out.mutable_row_deletion_policy()));
  }

  if (create_statement.if_not_exists) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_NOT_EXISTS);
  }

  if (create_statement.locality_group_name != nullptr) {
    if (!options.enable_locality_groups) {
      return UnsupportedTranslationError(
          "<CREATE TABLE ... SET LOCALITY GROUP> statement is not supported.");
    }
    google::spanner::emulator::backend::ddl::SetOption* const locality_group_option =
        out.add_set_options();
    locality_group_option->set_option_name("locality_group");
    if (create_statement.locality_group_name->is_null) {
      locality_group_option->set_null_value(true);
    } else {
      locality_group_option->set_string_value(
          create_statement.locality_group_name->value);
    }
  }

  if (create_statement.columnar_policy_name != nullptr) {
    if (!options.enable_columnar_policy) {
      return UnsupportedTranslationError(
          "<CREATE TABLE ... SET COLUMNAR POLICY> statement is not supported.");
    }
    google::spanner::emulator::backend::ddl::SetOption* const columnar_policy_option =
        out.add_set_options();
    columnar_policy_option->set_option_name("columnar_policy");
    if (create_statement.columnar_policy_name->is_null) {
      columnar_policy_option->set_null_value(true);
    } else {
      columnar_policy_option->set_string_value(
          create_statement.columnar_policy_name->value);
    }
  }

  // Post processing phase: add all the constraints (PRIMARY KEY, FOREIGN KEY,
  // NULL, NOT NULL).
  for (int i = 0; i < out.column_size(); i++) {
    google::spanner::emulator::backend::ddl::ColumnDefinition* column = out.mutable_column(i);

    // Explicitly check that primary key columns don't have NULL constraints on
    // them
    if (context.nullable_columns.contains(column->column_name()) &&
        context.not_null_columns.contains(column->column_name())) {
      return UnsupportedTranslationError(
          "Nullable <PRIMARY KEY> columns are not supported.");
    }

    if (context.nullable_columns.contains(column->column_name())) {
      column->set_not_null(false);
    }
    if (context.not_null_columns.contains(column->column_name())) {
      column->set_not_null(true);
    }
  }

  if (!context.placement_key_column.empty()) {
    if (!context.not_null_columns.contains(context.placement_key_column)) {
      return absl::InvalidArgumentError(
          "Placement key column must be NOT NULL and/or a PRIMARY KEY.");
    }
    if (context.primary_key_columns.size() > 1) {
      bool placement_key_is_primary_key = false;
      for (google::spanner::emulator::backend::ddl::KeyPartClause& primary_key_part :
           context.primary_key_columns) {
        if (primary_key_part.key_name() == context.placement_key_column) {
          placement_key_is_primary_key = true;
          break;
        }
      }
      if (placement_key_is_primary_key) {
        return absl::InvalidArgumentError(
            "Placement key column must be the only primary key.");
      }
    }
    // INTERLEAVE IN PARENT translation must be done before this.
    if (out.has_interleave_clause()) {
      return absl::InvalidArgumentError(
          "PLACEMENT KEY column attribute cannot be defined on tables with an "
          "INTERLEAVE IN PARENT clause.");
    }
  }

  for (google::spanner::emulator::backend::ddl::ForeignKey& foreign_key : context.foreign_keys) {
    *out.add_foreign_key() = std::move(foreign_key);
  }

  for (google::spanner::emulator::backend::ddl::KeyPartClause& primary_key_part :
       context.primary_key_columns) {
    *out.add_primary_key() = std::move(primary_key_part);
  }

  for (google::spanner::emulator::backend::ddl::CheckConstraint& check_constraint :
       context.check_constraints) {
    *out.add_check_constraint() = std::move(check_constraint);
  }

  if (out.primary_key_size() == 0) {
    if (!options.enable_tables_without_primary_keys) {
      return UnsupportedTranslationError(absl::StrCat(
          "Primary key must be defined for table \"", table_name, "\"."));
    }
    // If no primary key is specified, we generate a primary key column with
    // the HIDDEN option.
    google::spanner::emulator::backend::ddl::ColumnDefinition* column = out.add_column();
    std::string generated_pk_name = "rowid";
    column->set_column_name(generated_pk_name);
    column->set_type(google::spanner::emulator::backend::ddl::ColumnDefinition::INT64);
    column->set_not_null(true);
    column->set_hidden(true);
    column->mutable_identity_column()->set_type(
        google::spanner::emulator::backend::ddl::ColumnDefinition::IdentityColumnDefinition::
            BIT_REVERSED_POSITIVE);
    google::spanner::emulator::backend::ddl::KeyPartClause* primary_key_part = out.add_primary_key();
    primary_key_part->set_key_name(generated_pk_name);
    // This is the default ordering for PG.
    primary_key_part->set_order(google::spanner::emulator::backend::ddl::KeyPartClause::ASC_NULLS_LAST);
  }

  return absl::OkStatus();
}

absl::Status
PostgreSQLToSpannerDDLTranslatorImpl::TranslateAlterTableAlterIdentity(
    const AlterTableStmt& alter_statement, const AlterTableCmd& first_cmd,
    const TranslationOptions& options, google::spanner::emulator::backend::ddl::AlterTable& out) const {
  GOOGLESQL_RET_CHECK_EQ(alter_statement.objtype, OBJECT_TABLE);
  GOOGLESQL_RET_CHECK_EQ(first_cmd.subtype, AT_SetIdentity);
  if (!options.enable_identity_column) {
    return UnsupportedTranslationError(
        "Identity option altering is not supported in <ALTER TABLE ... "
        "ALTER COLUMN> statement.");
  }
  google::spanner::emulator::backend::ddl::AlterTable::AlterColumn* alter_column =
      out.mutable_alter_column();
  alter_column->mutable_column()->set_column_name(first_cmd.name);
  alter_column->set_operation(
      google::spanner::emulator::backend::ddl::AlterTable::AlterColumn::ALTER_IDENTITY);
  // `type` is required in ColumnDefinition, so set it to NONE here. It will be
  // replaced later using the type from current schema when applying the schema
  // in analyzer.
  alter_column->mutable_column()->set_type(
      google::spanner::emulator::backend::ddl::ColumnDefinition::NONE);
  GOOGLESQL_ASSIGN_OR_RETURN(const List* alter_options,
                   (DowncastNode<List, T_List>(first_cmd.def)));
  // We currently support altering only one option at a time, so get the
  // first and only option.
  GOOGLESQL_ASSIGN_OR_RETURN(const DefElem* elem,
                   (GetListItemAsNode<DefElem, T_DefElem>(alter_options, 0)));
  absl::string_view name = elem->defname;
  if (name == "skip_range") {
    alter_column->set_identity_alter_skip_range(true);
    if (elem->arg != nullptr) {
      GOOGLESQL_ASSIGN_OR_RETURN(const List* skip_range,
                       (DowncastNode<List, T_List>(elem->arg)));

      Node* skip_range_min = PostgresCastToNode(linitial(skip_range));
      char min_name[] = "skip_range_min";
      GOOGLESQL_ASSIGN_OR_RETURN(
          DefElem * min_elem,
          CheckedPgMakeDefElem(min_name, skip_range_min, elem->location));
      GOOGLESQL_ASSIGN_OR_RETURN(int64_t min_int64, CheckedPgDefGetInt64(min_elem));
      alter_column->mutable_column()
          ->mutable_identity_column()
          ->set_skip_range_min(min_int64);

      Node* skip_range_max = PostgresCastToNode(lsecond(skip_range));
      char max_name[] = "skip_range_max";
      GOOGLESQL_ASSIGN_OR_RETURN(
          DefElem * max_elem,
          CheckedPgMakeDefElem(max_name, skip_range_max, elem->location));
      GOOGLESQL_ASSIGN_OR_RETURN(int64_t max_int64, CheckedPgDefGetInt64(max_elem));
      alter_column->mutable_column()
          ->mutable_identity_column()
          ->set_skip_range_max(max_int64);
    } else {
      alter_column->mutable_column()
          ->mutable_identity_column()
          ->clear_skip_range_min();
      alter_column->mutable_column()
          ->mutable_identity_column()
          ->clear_skip_range_max();
    }
  } else {
    return UnsupportedTranslationError(
        "Altering identity column with only no-op options (NO MINVALUE, NO "
        "MAXVALUE, NO CYCLE) is not supported.");
  }
  return absl::OkStatus();
}

absl::Status
PostgreSQLToSpannerDDLTranslatorImpl::TranslateAlterTableRestartCounter(
    const AlterTableStmt& alter_statement, const AlterTableCmd& first_cmd,
    const TranslationOptions& options, google::spanner::emulator::backend::ddl::AlterTable& out) const {
  GOOGLESQL_RET_CHECK_EQ(alter_statement.objtype, OBJECT_TABLE);
  GOOGLESQL_RET_CHECK_EQ(first_cmd.subtype, AT_RestartCounter);
  if (!options.enable_identity_column) {
    return UnsupportedTranslationError(
        "Identity option altering is not supported in <ALTER TABLE ... "
        "ALTER COLUMN> statement.");
  }
  google::spanner::emulator::backend::ddl::AlterTable::AlterColumn* alter_column =
      out.mutable_alter_column();
  alter_column->mutable_column()->set_column_name(first_cmd.name);
  alter_column->set_operation(
      google::spanner::emulator::backend::ddl::AlterTable::AlterColumn::ALTER_IDENTITY);
  // `type` is required in ColumnDefinition, so set it to NONE here. It will be
  // replaced later using the type from current schema when applying the schema
  // in analyzer.
  alter_column->mutable_column()->set_type(
      google::spanner::emulator::backend::ddl::ColumnDefinition::NONE);
  alter_column->set_identity_alter_start_with_counter(true);
  // Can not use the DowncastNode because the type tag could be either
  // T_INTEGER or T_FLOAT.
  char restart_counter_name[] = "restart_counter";
  GOOGLESQL_ASSIGN_OR_RETURN(DefElem * elem, CheckedPgMakeDefElem(restart_counter_name,
                                                        first_cmd.def, 0));
  GOOGLESQL_ASSIGN_OR_RETURN(int64_t restart_counter_int64, CheckedPgDefGetInt64(elem));
  alter_column->mutable_column()
      ->mutable_identity_column()
      ->set_start_with_counter(restart_counter_int64);
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateAlterTable(
    const AlterTableStmt& alter_statement, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::AlterTable& out) const {
  GOOGLESQL_RET_CHECK_EQ(alter_statement.objtype, OBJECT_TABLE);
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(alter_statement, options));

  GOOGLESQL_ASSIGN_OR_RETURN(*out.mutable_table_name(),
                   GetTableName(*alter_statement.relation, "ALTER TABLE"));

  GOOGLESQL_ASSIGN_OR_RETURN(const AlterTableCmd* first_cmd,
                   (GetListItemAsNode<AlterTableCmd, T_AlterTableCmd>(
                       alter_statement.cmds, 0)));

  if (alter_statement.missing_ok) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_EXISTS);
  }

  switch (first_cmd->subtype) {
    case AT_AddColumn: {
      TableContext context;

      GOOGLESQL_ASSIGN_OR_RETURN(const ColumnDef* column,
                       (DowncastNode<ColumnDef, T_ColumnDef>(first_cmd->def)));
      GOOGLESQL_RETURN_IF_ERROR(TranslateColumnDefinition(
          *column, options, context,
          *out.mutable_add_column()->mutable_column()));

      absl::string_view column_name = out.add_column().column().column_name();

      // It is not possible to create table without primary key, therefore
      // any new primary key will be invalid
      if (!context.primary_key_columns.empty()) {
        return UnsupportedTranslationError(
            "Primary keys cannot be added via <ALTER TABLE> "
            "statement.");
      }

      // TODO: Spanner SDL requires separate alter statement for
      // a constraint (foreign key, check, etc.) which might pose atomicity
      // issues; support for this requires further investigation
      if (!context.foreign_keys.empty()) {
        return UnsupportedTranslationError(
            "Foreign key creation is not supported in <ALTER TABLE ADD COLUMN> "
            "statement.");
      }
      if (!context.check_constraints.empty()) {
        return UnsupportedTranslationError(
            "Check constraint creation is not supported in <ALTER TABLE ADD "
            "COLUMN> statement");
      }

      if (context.not_null_columns.contains(column_name)) {
        out.mutable_add_column()->mutable_column()->set_not_null(true);
      }

      if (first_cmd->missing_ok) {
        if (!options.enable_if_not_exists) {
          return UnsupportedTranslationError(
              "IF NOT EXISTS is not supported in <ALTER TABLE ADD "
              "COLUMN> statement");
        }
        out.mutable_add_column()->set_existence_modifier(
            google::spanner::emulator::backend::ddl::IF_NOT_EXISTS);
      }

      return absl::OkStatus();
    }

    case AT_DropColumn: {
      out.set_drop_column(first_cmd->name);

      return absl::OkStatus();
    }

    case AT_AddConstraint: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const Constraint* constraint,
          (DowncastNode<Constraint, T_Constraint>(first_cmd->def)));
      GOOGLESQL_RETURN_IF_ERROR(
          ValidateParseTreeNode(*constraint, /*add_in_alter=*/true, options));

      if (!constraint->initially_valid && constraint->skip_validation) {
        return UnsupportedTranslationError(
            "<NOT VALID> clause is not supported in <ALTER TABLE ADD> "
            "statement.");
      }

      switch (constraint->contype) {
        case CONSTR_FOREIGN:
          GOOGLESQL_RETURN_IF_ERROR(TranslateForeignKey(
              *constraint, /*target_column=*/nullptr,
              *out.mutable_add_foreign_key()->mutable_foreign_key()));
          break;

        case CONSTR_CHECK:
          GOOGLESQL_RETURN_IF_ERROR(TranslateCheckConstraint(
              *constraint, options,
              *out.mutable_add_check_constraint()->mutable_check_constraint()));
          break;

        default:
          GOOGLESQL_RET_CHECK_FAIL() << "Constraint type should have been validated "
                              "separately in ValidateParseTreeNode";
      }

      return absl::OkStatus();
    }

    case AT_DropConstraint: {
      out.mutable_drop_constraint()->set_name(first_cmd->name);

      return absl::OkStatus();
    }

    case AT_SetIdentity:
      return TranslateAlterTableAlterIdentity(alter_statement, *first_cmd,
                                              options, out);
    case AT_RestartCounter:
      return TranslateAlterTableRestartCounter(alter_statement, *first_cmd,
                                               options, out);

    case AT_AlterColumnType: {
      google::spanner::emulator::backend::ddl::ColumnDefinition* out_column =
          out.mutable_alter_column()->mutable_column();

      out_column->set_column_name(first_cmd->name);
      GOOGLESQL_ASSIGN_OR_RETURN(const ColumnDef* column_def,
                       (DowncastNode<ColumnDef, T_ColumnDef>(first_cmd->def)));
      const TypeName* t = column_def->typeName;
      GOOGLESQL_RETURN_IF_ERROR(
          ProcessColumnTypeWithAttributes(*t, options, *out_column));
      if (list_length(alter_statement.cmds) == 2) {
        GOOGLESQL_ASSIGN_OR_RETURN(const AlterTableCmd* second_cmd,
                         (GetListItemAsNode<AlterTableCmd, T_AlterTableCmd>(
                             alter_statement.cmds, 1)));
        out_column->set_not_null(second_cmd->subtype == AT_SetNotNull);
      }
      return absl::OkStatus();
    }

    case AT_ColumnDefault: {
      google::spanner::emulator::backend::ddl::AlterTable::AlterColumn* alter_column =
          out.mutable_alter_column();
      alter_column->mutable_column()->set_column_name(first_cmd->name);

      // `type` is required in ColumnDefinition, so set it to NONE here.
      // It will be replaced later using the type from current schema when
      // applying the schema in analyzer.
      alter_column->mutable_column()->set_type(
          google::spanner::emulator::backend::ddl::ColumnDefinition::NONE);

      if (first_cmd->def == nullptr) {
        alter_column->set_operation(
            google::spanner::emulator::backend::ddl::AlterTable::AlterColumn::DROP_DEFAULT);
      } else {
        alter_column->set_operation(
            google::spanner::emulator::backend::ddl::AlterTable::AlterColumn::SET_DEFAULT);
        GOOGLESQL_ASSIGN_OR_RETURN(std::string serialized_expression,
                         CheckedPgNodeToString(first_cmd->def));
        google::spanner::emulator::backend::ddl::SQLExpressionOrigin* expression_origin =
            alter_column->mutable_column()
                ->mutable_column_default()
                ->mutable_expression_origin();
        expression_origin->set_serialized_parse_tree(serialized_expression);
        if (options.enable_expression_string) {
          expression_origin->set_original_expression(
              first_cmd->raw_expr_string);
        }
      }
      return absl::OkStatus();
    }

    case AT_ColumnOnUpdate: {
      google::spanner::emulator::backend::ddl::AlterTable::AlterColumn* alter_column =
          out.mutable_alter_column();
      alter_column->mutable_column()->set_column_name(first_cmd->name);

      // Per ColumnDefinition::Type, NONE is used for ALTER statements that have
      // no effect on the column type. See comments there for more details.
      alter_column->mutable_column()->set_type(
          google::spanner::emulator::backend::ddl::ColumnDefinition::NONE);

      if (first_cmd->def == nullptr) {
        alter_column->set_operation(
            google::spanner::emulator::backend::ddl::AlterTable::AlterColumn::DROP_ON_UPDATE);
      } else {
        alter_column->set_operation(
            google::spanner::emulator::backend::ddl::AlterTable::AlterColumn::SET_ON_UPDATE);
        GOOGLESQL_ASSIGN_OR_RETURN(std::string serialized_expression,
                         CheckedPgNodeToString(first_cmd->def));
        google::spanner::emulator::backend::ddl::SQLExpressionOrigin* expression_origin =
            alter_column->mutable_column()
                ->mutable_column_on_update()
                ->mutable_expression_origin();
        expression_origin->set_serialized_parse_tree(serialized_expression);
        if (options.enable_expression_string) {
          expression_origin->set_original_expression(
              first_cmd->raw_expr_string);
        }
      }
      return absl::OkStatus();
    }

    case AT_SetNotNull: {
      google::spanner::emulator::backend::ddl::AlterTable::AlterColumn* alter_column =
          out.mutable_alter_column();
      alter_column->mutable_column()->set_column_name(first_cmd->name);
      alter_column->set_operation(
          google::spanner::emulator::backend::ddl::AlterTable::AlterColumn::SET_NOT_NULL);
      // `type` is required in ColumnDefinition, so set it to NONE here.
      // It will be replaced later using the type from current schema when
      // applying the schema in analyzer.
      alter_column->mutable_column()->set_type(
          google::spanner::emulator::backend::ddl::ColumnDefinition::NONE);

      google::spanner::emulator::backend::ddl::ColumnDefinition* out_column =
          out.mutable_alter_column()->mutable_column();
      out_column->set_not_null(true);
      return absl::OkStatus();
    }

    case AT_DropNotNull: {
      google::spanner::emulator::backend::ddl::AlterTable::AlterColumn* alter_column =
          out.mutable_alter_column();
      alter_column->mutable_column()->set_column_name(first_cmd->name);
      alter_column->set_operation(
          google::spanner::emulator::backend::ddl::AlterTable::AlterColumn::DROP_NOT_NULL);
      // `type` is required in ColumnDefinition, so set it to NONE here.
      // It will be replaced later using the type from current schema when
      // applying the schema in analyzer.
      alter_column->mutable_column()->set_type(
          google::spanner::emulator::backend::ddl::ColumnDefinition::NONE);

      google::spanner::emulator::backend::ddl::ColumnDefinition* out_column =
          out.mutable_alter_column()->mutable_column();
      out_column->set_not_null(false);
      return absl::OkStatus();
    }

    case AT_DropTtl: {
      // The row deletion policy drop message is empty, so just call the mutable
      // accessor and ignore what it returns. That'll instantiate and set this
      // field in the oneof, which is what we want.
      out.mutable_drop_row_deletion_policy();
      return absl::OkStatus();
    }

    case AT_AddTtl: {
      GOOGLESQL_ASSIGN_OR_RETURN(const Ttl* ttl,
                       (DowncastNode<Ttl, T_Ttl>(first_cmd->def)));
      return TranslateRowDeletionPolicy(*ttl,
                                        *out.mutable_add_row_deletion_policy());
    }
    case AT_AlterTtl: {
      GOOGLESQL_ASSIGN_OR_RETURN(const Ttl* ttl,
                       (DowncastNode<Ttl, T_Ttl>(first_cmd->def)));
      return TranslateRowDeletionPolicy(
          *ttl, *out.mutable_alter_row_deletion_policy());
    }

    case AT_SetOnDeleteCascade: {
      out.mutable_set_on_delete()->set_action(
          google::spanner::emulator::backend::ddl::InterleaveClause::CASCADE);
      return absl::
          OkStatus();
    }
    case AT_SetOnDeleteNoAction: {
      out.mutable_set_on_delete()->set_action(
          google::spanner::emulator::backend::ddl::InterleaveClause::NO_ACTION);
      return absl::OkStatus();
    }
    case AT_SetInterleaveIn: {
      if (!options.enable_interleave_in) {
        return UnsupportedTranslationError(
            "<ALTER TABLE ... SET INTERLEAVE IN> statement is not supported.");
      }

      GOOGLESQL_ASSIGN_OR_RETURN(
          const InterleaveSpec* interleavespec,
          (DowncastNode<InterleaveSpec, T_InterleaveSpec>(first_cmd->def)));

      GOOGLESQL_RETURN_IF_ERROR(TranslateInterleaveIn(
          interleavespec,
          out.mutable_set_interleave_clause()->mutable_interleave_clause(),
          options));
      return absl::OkStatus();
    }

    case AT_AddSynonym: {
      out.mutable_add_synonym()->set_synonym(first_cmd->name);
      return absl::OkStatus();
    }
    case AT_DropSynonym: {
      out.mutable_drop_synonym()->set_synonym(first_cmd->name);
      return absl::OkStatus();
    }

    case AT_SetLocalityGroup: {
      if (!options.enable_locality_groups) {
        return UnsupportedTranslationError(
            "<ALTER TABLE ... SET LOCALITY GROUP> statement is not supported.");
      }
      google::spanner::emulator::backend::ddl::SetOption* const locality_group_option =
          out.mutable_set_options()->add_options();
      locality_group_option->set_option_name("locality_group");
      if (first_cmd->locality_group_name->is_null) {
        locality_group_option->set_null_value(true);
      } else {
        locality_group_option->set_string_value(
            first_cmd->locality_group_name->value);
      }
      return absl::OkStatus();
    }

    case AT_SetColumnarPolicy: {
      if (!options.enable_columnar_policy) {
        return UnsupportedTranslationError(
            "<ALTER TABLE ... SET COLUMNAR POLICY> statement is not "
            "supported.");
      }
      google::spanner::emulator::backend::ddl::SetOption* const columnar_policy_option =
          out.mutable_set_options()->add_options();
      columnar_policy_option->set_option_name("columnar_policy");
      if (first_cmd->columnar_policy_name->is_null) {
        columnar_policy_option->set_null_value(true);
      } else {
        columnar_policy_option->set_string_value(
            first_cmd->columnar_policy_name->value);
      }
      return absl::OkStatus();
    }

    default: {
      GOOGLESQL_RET_CHECK_FAIL() << "Unknown command type in <ALTER TABLE> statement.";
    }
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::UnsupportedTranslationError(
    absl::string_view error_message) const {
  return absl::FailedPreconditionError(error_message);
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateCreateDatabase(
    const CreatedbStmt& create_statement,
    google::spanner::emulator::backend::ddl::CreateDatabase& out) const {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(create_statement));

  *out.mutable_db_name() = create_statement.dbname;
  GOOGLESQL_RET_CHECK(!out.db_name().empty());

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateDropStatement(
    const DropStmt& drop_statement, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::DDLStatement& out) const {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(drop_statement, options));

  switch (drop_statement.removeType) {
    case OBJECT_TABLE:
      return TranslateDropTable(drop_statement, *out.mutable_drop_table(),
                                options);

    case OBJECT_INDEX:
      return TranslateDropIndex(drop_statement, *out.mutable_drop_index(),
                                options);

    case OBJECT_SCHEMA:
      return TranslateDropSchema(drop_statement, *out.mutable_drop_schema());

    case OBJECT_VIEW:
      return TranslateDropView(drop_statement, *out.mutable_drop_function());

    case OBJECT_FUNCTION:
      return TranslateDropFunction(drop_statement, options,
                                   *out.mutable_drop_function());

    case OBJECT_CHANGE_STREAM:
      return TranslateDropChangeStream(
          drop_statement, options, *out.mutable_drop_change_stream());

    case OBJECT_DATA_PLACEMENT:
      return TranslateDropPlacement(drop_statement, options,
                                    *out.mutable_drop_placement());
    case OBJECT_SEARCH_INDEX:
      return TranslateDropSearchIndex(drop_statement, options,
                                      *out.mutable_drop_search_index());

    case OBJECT_LOCALITY_GROUP:
      return TranslateDropLocalityGroup(drop_statement, options,
                                        *out.mutable_drop_locality_group());

    case OBJECT_SEQUENCE:
      return TranslateDropSequence(drop_statement, options,
                                   *out.mutable_drop_sequence());
    case OBJECT_QUEUE:
      return TranslateDropQueue(drop_statement, options,
                                   *out.mutable_drop_queue());
    default:
      GOOGLESQL_RET_CHECK_FAIL()
          << "removeType should have been validated in ValidateTreeNode.";
  }
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateDropChangeStream(
    const DropStmt& drop_change_stream_statement,
    const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::DropChangeStream& out) const {
  if (!options.enable_change_streams) {
    return UnsupportedTranslationError(
        "<DROP CHANGE STREAM> statement is not supported.");
  }

  GOOGLESQL_RET_CHECK_EQ(drop_change_stream_statement.removeType, OBJECT_CHANGE_STREAM);
  if (drop_change_stream_statement.missing_ok) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_EXISTS);
  }
  GOOGLESQL_ASSIGN_OR_RETURN(
      const RangeVar* changestream_to_drop_node,
      (SingleItemListAsNode<RangeVar, T_RangeVar>(
          drop_change_stream_statement.objects)));
  GOOGLESQL_RET_CHECK(changestream_to_drop_node->relname &&
            *changestream_to_drop_node->relname != '\0');

  GOOGLESQL_ASSIGN_OR_RETURN(
      std::string change_stream_name,
      GetChangeStreamTableName(*changestream_to_drop_node,
                               "DROP CHANGE STREAM"));
  out.set_change_stream_name(change_stream_name);
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateDropPlacement(
    const DropStmt& drop_placement_statement, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::DropPlacement& out) const {
  if (!options.enable_data_placement) {
    return UnsupportedTranslationError(
        "<DROP PLACEMENT> statement is not supported.");
  }
  GOOGLESQL_RET_CHECK_EQ(drop_placement_statement.removeType, OBJECT_DATA_PLACEMENT);
  if (drop_placement_statement.missing_ok) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_EXISTS);
  }
  GOOGLESQL_ASSIGN_OR_RETURN(const RangeVar* placement_to_drop_node,
                   (SingleItemListAsNode<RangeVar, T_RangeVar>(
                       drop_placement_statement.objects)));
  GOOGLESQL_ASSIGN_OR_RETURN(std::string placement_name,
                   GetPlacementName(*placement_to_drop_node, "DROP PLACEMENT"));
  out.set_placement_name(placement_name);
  return absl::OkStatus();
}
absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateDropSearchIndex(
    const DropStmt& drop_search_index_statement,
    const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::DropSearchIndex& out) const {
  if (!options.enable_search_index) {
    return UnsupportedTranslationError(
        "<DROP SEARCH INDEX> statement is not supported.");
  }
  GOOGLESQL_RET_CHECK_EQ(drop_search_index_statement.removeType, OBJECT_SEARCH_INDEX);

  GOOGLESQL_ASSIGN_OR_RETURN(const List* search_index_to_drop_list,
                   (SingleItemListAsNode<List, T_List>(
                       drop_search_index_statement.objects)));

  // Caller should have called ValidateParseTreeNode, which ensures the size of
  // search_index_to_drop_list is 1 or 2.
  if (search_index_to_drop_list->length == 2) {
    GOOGLESQL_ASSIGN_OR_RETURN(const String* schema_to_drop_node,
                     (GetListItemAsNode<String, T_String>)(
                         search_index_to_drop_list, 0));
    GOOGLESQL_ASSIGN_OR_RETURN(const String* search_index_to_drop_node,
                     (GetListItemAsNode<String, T_String>)(
                         search_index_to_drop_list, 1));
    if (strcmp(schema_to_drop_node->sval, "public") != 0) {
      *out.mutable_index_name() = absl::Substitute("$0.$1",
                                                  schema_to_drop_node->sval,
                                                  search_index_to_drop_node->sval);
    } else {
      *out.mutable_index_name() = absl::StrCat(search_index_to_drop_node->sval);
    }
  } else {
    GOOGLESQL_RET_CHECK_EQ(search_index_to_drop_list->length, 1)
        << "Incorrect number of name components in drop target.";
    GOOGLESQL_ASSIGN_OR_RETURN(const String* search_index_to_drop_node,
                     (SingleItemListAsNode<String, T_String>)(
                         search_index_to_drop_list));
    *out.mutable_index_name() = search_index_to_drop_node->sval;
  }
  if (drop_search_index_statement.missing_ok && options.enable_if_not_exists) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_EXISTS);
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateDropLocalityGroup(
    const DropStmt& drop_locality_group_statement,
    const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::DropLocalityGroup& out) const {
  if (!options.enable_locality_groups) {
    return UnsupportedTranslationError(
        "<DROP LOCALITY GROUP> statement is not supported.");
  }
  GOOGLESQL_RET_CHECK_EQ(drop_locality_group_statement.removeType, OBJECT_LOCALITY_GROUP);
  if (drop_locality_group_statement.missing_ok) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_EXISTS);
  }
  GOOGLESQL_ASSIGN_OR_RETURN(const RangeVar* locality_group_to_drop_node,
                   (SingleItemListAsNode<RangeVar, T_RangeVar>(
                       drop_locality_group_statement.objects)));
  GOOGLESQL_ASSIGN_OR_RETURN(std::string locality_group_name,
                   GetLocalityGroupName(*locality_group_to_drop_node,
                                        "DROP LOCALITY GROUP"));
  out.set_locality_group_name(locality_group_name);
  return absl::OkStatus();
}

absl::Status TranslateDropFunctionOrView(const DropStmt& drop_statement,
                                         const List* name_parts_node_list,
                                         google::spanner::emulator::backend::ddl::DropFunction& out) {
  if (name_parts_node_list->length == 2) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        const String* name_node,
        (GetListItemAsNode<String, T_String>)(name_parts_node_list, 0));
    GOOGLESQL_ASSIGN_OR_RETURN(
        const String* function_to_drop_node,
        (GetListItemAsNode<String, T_String>)(name_parts_node_list, 1));
    if (strcmp(name_node->sval, "public") != 0) {
      *out.mutable_function_name() = absl::Substitute(
          "$0.$1", name_node->sval, function_to_drop_node->sval);
    } else {
      *out.mutable_function_name() = function_to_drop_node->sval;
    }
  } else if (name_parts_node_list->length == 1) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        const String* name_node,
        (SingleItemListAsNode<String, T_String>)(name_parts_node_list));
    *out.mutable_function_name() = name_node->sval;
  } else {
    // Caller should have called ValidateParseTreeNode, which ensures the size
    // of name_parts_node_list is 1 or 2. So this should never be reached.
    GOOGLESQL_RET_CHECK_FAIL() << "Incorrect number of name components in drop target: "
                     << name_parts_node_list->length;
  }

  if (drop_statement.missing_ok) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_EXISTS);
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateDropFunction(
    const DropStmt& drop_statement, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::DropFunction& out) const {
  if (!options.enable_create_function) {
    return UnsupportedTranslationError(
        "<DROP FUNCTION> statement is not supported.");
  }
  GOOGLESQL_RET_CHECK_EQ(drop_statement.removeType, OBJECT_FUNCTION);

  out.set_function_kind(google::spanner::emulator::backend::ddl::Function::FUNCTION);

  GOOGLESQL_ASSIGN_OR_RETURN(
      const ObjectWithArgs* object_with_args,
      (SingleItemListAsNode<ObjectWithArgs, T_ObjectWithArgs>)(drop_statement
                                                                   .objects));
  const List* function_to_drop_list = object_with_args->objname;
  return ::postgres_translator::spangres::TranslateDropFunctionOrView(
      drop_statement, function_to_drop_list, out);
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateDropView(
    const DropStmt& drop_statement, google::spanner::emulator::backend::ddl::DropFunction& out) const {
  GOOGLESQL_RET_CHECK_EQ(drop_statement.removeType, OBJECT_VIEW);

  GOOGLESQL_ASSIGN_OR_RETURN(
      const List* view_to_drop_list,
      (SingleItemListAsNode<List, T_List>)(drop_statement.objects));

  out.set_function_kind(google::spanner::emulator::backend::ddl::Function::VIEW);
  return ::postgres_translator::spangres::TranslateDropFunctionOrView(
      drop_statement, view_to_drop_list, out);
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateDropTable(
    const DropStmt& drop_statement, google::spanner::emulator::backend::ddl::DropTable& out,
    const TranslationOptions& options) const {
  GOOGLESQL_RET_CHECK_EQ(drop_statement.removeType, OBJECT_TABLE);

  GOOGLESQL_ASSIGN_OR_RETURN(
      const List* table_to_drop_list,
      (SingleItemListAsNode<List, T_List>(drop_statement.objects)));

  // Caller should have called ValidateParseTreeNode, which ensures the size of
  // table_to_drop_list is 1 or 2.
  if (table_to_drop_list->length == 2) {
    GOOGLESQL_ASSIGN_OR_RETURN(const String* schema_to_drop_node,
                     (GetListItemAsNode<String, T_String>)(
                         table_to_drop_list, 0));
    GOOGLESQL_ASSIGN_OR_RETURN(const String* table_to_drop_node,
                     (GetListItemAsNode<String, T_String>)(
                         table_to_drop_list, 1));
    if (strcmp(schema_to_drop_node->sval, "public") != 0) {
      *out.mutable_table_name() = absl::Substitute("$0.$1",
                                                  schema_to_drop_node->sval,
                                                  table_to_drop_node->sval);
    } else {
      *out.mutable_table_name() = absl::StrCat(table_to_drop_node->sval);
    }
  } else {
    GOOGLESQL_RET_CHECK_EQ(table_to_drop_list->length, 1)
        << "Incorrect number of name components in drop target.";
    GOOGLESQL_ASSIGN_OR_RETURN(const String* table_to_drop_node,
                     (SingleItemListAsNode<String, T_String>)(
                         table_to_drop_list));
    *out.mutable_table_name() = table_to_drop_node->sval;
  }

  if (drop_statement.missing_ok && options.enable_if_not_exists) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_EXISTS);
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateCreateIndex(
    const IndexStmt& create_index_statement, const TranslationOptions& options,
    std::variant<google::spanner::emulator::backend::ddl::CreateIndex, google::spanner::emulator::backend::ddl::CreateVectorIndex>&
        out) const {
  CreateIndexStatementTranslator translator(*this, options);
  GOOGLESQL_RETURN_IF_ERROR(translator.Translate(create_index_statement, out, options));
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateAlterIndex(
    const AlterTableStmt& alter_index_statement, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::AlterIndex& out) const {
  if (!options.enable_alter_index) {
    return UnsupportedTranslationError("<ALTER INDEX> is not supported.");
  }

  GOOGLESQL_RET_CHECK_EQ(alter_index_statement.objtype, OBJECT_INDEX);
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(alter_index_statement, options));

  CreateIndexStatementTranslator translator(*this, options);
  GOOGLESQL_RETURN_IF_ERROR(translator.Translate(alter_index_statement, out));
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateReindex(
    const ReindexStmt& reindex_statement, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::AlterVectorIndex& out) const {
  if (!options.enable_vector_index_rebuild) {
    return UnsupportedTranslationError("<REINDEX> is not supported.");
  }
  if (reindex_statement.kind != REINDEX_OBJECT_INDEX) {
    return UnsupportedTranslationError(
        "<REINDEX> is only supported for indexes.");
  }
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(reindex_statement, options));

  GOOGLESQL_ASSIGN_OR_RETURN(std::string index_name,
                   GetTableName(*reindex_statement.relation, "REINDEX"));
  *out.mutable_index_name() = index_name;

  bool concurrent = false;
  if (reindex_statement.params != nullptr) {
    for (int i = 0; i < reindex_statement.params->length; ++i) {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const DefElem* def_elem,
          (GetListItemAsNode<DefElem, T_DefElem>(reindex_statement.params, i)));
      if (strcmp(def_elem->defname, "concurrently") == 0) {
        concurrent = true;
      }
    }
  }

  if (concurrent) {
    out.mutable_rebuild();
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateDropIndex(
    const DropStmt& drop_statement, google::spanner::emulator::backend::ddl::DropIndex& out,
    const TranslationOptions& options) const {
  GOOGLESQL_RET_CHECK_EQ(drop_statement.removeType, OBJECT_INDEX);

  GOOGLESQL_ASSIGN_OR_RETURN(
      const List* index_to_drop_list,
      (SingleItemListAsNode<List, T_List>)(drop_statement.objects));

  // Caller should have called ValidateParseTreeNode, which ensures the size of
  // index_to_drop_list is 1 or 2.
  if (index_to_drop_list->length == 2) {
    GOOGLESQL_ASSIGN_OR_RETURN(const String* schema_to_drop_node,
                     (GetListItemAsNode<String, T_String>)(
                         index_to_drop_list, 0));
    GOOGLESQL_ASSIGN_OR_RETURN(const String* index_to_drop_node,
                     (GetListItemAsNode<String, T_String>)(
                         index_to_drop_list, 1));
    if (strcmp(schema_to_drop_node->sval, "public") != 0) {
      *out.mutable_index_name() = absl::Substitute("$0.$1",
                                                  schema_to_drop_node->sval,
                                                  index_to_drop_node->sval);
    } else {
      *out.mutable_index_name() = absl::StrCat(index_to_drop_node->sval);
    }
  } else {
    GOOGLESQL_RET_CHECK_EQ(index_to_drop_list->length, 1)
        << "Incorrect number of name components in drop target.";
    GOOGLESQL_ASSIGN_OR_RETURN(const String* index_to_drop_node,
                     (SingleItemListAsNode<String, T_String>)(
                         index_to_drop_list));
    *out.mutable_index_name() = index_to_drop_node->sval;
  }

  if (drop_statement.missing_ok && options.enable_if_not_exists) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_EXISTS);
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateCreateSchema(
    const CreateSchemaStmt& create_statement,
    google::spanner::emulator::backend::ddl::CreateSchema& out) const {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(create_statement));

  if (internal::IsReservedName(create_statement.schemaname)) {
    return absl::InvalidArgumentError(
        "'pg_' is not supported as a prefix for a schema name.");
  }
  if (absl::StartsWith(create_statement.schemaname, "spanner_")) {
    // "spanner_*" namespaces are mainly reserved for functions; it's a place to
    // put old versions of functions whose behavior we need to modify. It would
    // be spanner_{version}.{function_name}.
    return absl::InvalidArgumentError(
        "'spanner_' is not supported as a prefix for a schema name.");
  }
  if (create_statement.if_not_exists) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::CreateSchema::IF_NOT_EXISTS);
  }
  out.set_schema_name(create_statement.schemaname);
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateDropSchema(
    const DropStmt& drop_statement, google::spanner::emulator::backend::ddl::DropSchema& out) const {
  GOOGLESQL_RET_CHECK_EQ(drop_statement.removeType, OBJECT_SCHEMA);

  GOOGLESQL_ASSIGN_OR_RETURN(
      const String* schema_to_drop_node,
      (SingleItemListAsNode<String, T_String>)(drop_statement.objects));

  *out.mutable_schema_name() = schema_to_drop_node->sval;

  if (drop_statement.missing_ok) {
    out.set_if_exists(true);
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateAlterDatabase(
    const AlterDatabaseSetStmt& alter_statement,
    const TranslationOptions& options, google::spanner::emulator::backend::ddl::AlterDatabase& out) const {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(alter_statement));

  const VariableSetStmt* set_statement = alter_statement.setstmt;

  out.set_db_name(alter_statement.dbname);
  google::spanner::emulator::backend::ddl::SetOption* opt{out.mutable_set_options()->add_options()};

  switch (set_statement->kind) {
    case VAR_SET_VALUE: {
      GOOGLESQL_ASSIGN_OR_RETURN(internal::PGAlterOption option,
                       TranslateOption(set_statement->name, options));

      opt->set_option_name(option.SpannerName());

      GOOGLESQL_RET_CHECK(!IsListEmpty(set_statement->args))
          << "Option value is missing.";

      if (list_length(set_statement->args) != 1 && option.PGType() != T_List) {
        return UnsupportedTranslationError(
            absl::StrCat("Unsupported option value for <", option.PGName(),
                         "> in <ALTER DATABASE> statement."));
      }

      if (option.PGType() == T_List) {
        for (A_Const* arg : StructList<A_Const*>(set_statement->args)) {
          if (arg->val.node.type != T_String) {
            return UnsupportedTranslationError(absl::StrCat(
                "Unsupported option value in the list for <", option.PGName(),
                "> in <ALTER DATABASE> statement."));
          }
          opt->add_string_list_value(arg->val.sval.sval);
        }
        break;
      }
      GOOGLESQL_ASSIGN_OR_RETURN(
          const A_Const* arg,
          (SingleItemListAsNode<A_Const, T_A_Const>)(set_statement->args));

      // Special handling for bool options, such as
      // `spanner.opt_in_dataplacement_preview`.
      //
      // These options have `option.PGType()` as `T_Boolean` but
      // `arg->val.node.type` as `T_String`.
      if (option.PGType() == T_Boolean) {
        if (arg->val.node.type != T_String) {
          return UnsupportedTranslationError(
              absl::StrCat("Unsupported option value for <", option.PGName(),
                           "> in <ALTER DATABASE> statement."));
        }
        if (arg->val.sval.sval == PGConstants::kPgTrueLiteral) {
          opt->set_bool_value(true);
        } else if (arg->val.sval.sval == PGConstants::kPgFalseLiteral) {
          opt->set_bool_value(false);
        } else {
          return UnsupportedTranslationError(
              absl::StrCat("Unsupported option value for <", option.PGName(),
                           "> in <ALTER DATABASE> statement."));
        }
      } else {
        if (arg->val.node.type != option.PGType()) {
            return UnsupportedTranslationError(
                "Incorrect datatype specified for option.");
        }

        switch (arg->val.node.type) {
          case T_Integer: {
            opt->set_int64_value(arg->val.ival.ival);
            break;
          }

          case T_String: {
            if (option.PGName() == internal::PostgreSQLConstants::
                                       kSpangresDefaultTimeZoneOptionName) {
              absl::StatusOr<pg_tz*> tz =
                  (arg->val.sval.sval != nullptr &&
                   arg->val.sval.sval[0] != '\0')
                      ? CheckedPgTZSet(arg->val.sval.sval)
                      : nullptr;
              CleanupTimezone();
              if (!tz.ok() || *tz == nullptr) {
                return UnsupportedTranslationError("Invalid time zone name.");
              }
            }
            if (option.PGName() ==
                    internal::PostgreSQLConstants::
                        kSpangresDefaultIsolationLevelOptionName ||
                option.PGName() == internal::PostgreSQLConstants::
                                       kSpangresDefaultReadLockModeOptionName) {
              opt->set_string_value(absl::AsciiStrToLower(arg->val.sval.sval));
            } else {
              opt->set_string_value(arg->val.sval.sval);
            }
            break;
          }

          default: {
            return UnsupportedTranslationError(
                "Option type is not supported by <ALTER DATABASE> statement.");
          }
        }
      }

      break;
    }

    case VAR_SET_DEFAULT:
    case VAR_RESET: {
      GOOGLESQL_ASSIGN_OR_RETURN(internal::PGAlterOption option,
                       TranslateOption(set_statement->name, options));

      opt->set_option_name(option.SpannerName());

      opt->set_null_value(true);
      GOOGLESQL_RET_CHECK(IsListEmpty(set_statement->args));
      break;
    }

    case VAR_SET_CURRENT:
    case VAR_SET_MULTI:
    case VAR_RESET_ALL: {
      return UnsupportedTranslationError(
          "Operation is not supported by <ALTER DATABASE> statement.");
    }
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateVacuum(
    const VacuumStmt& vacuum_statement, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::Analyze& out) const {
  if (!options.enable_analyze) {
    return UnsupportedTranslationError("<ANALYZE> statement is not supported.");
  }

  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(vacuum_statement));
  return absl::OkStatus();
}

absl::Status ParseAsDefinitionForRemoteUdf(
    absl::string_view as_definition,
    google::protobuf::RepeatedPtrField<google::spanner::emulator::backend::ddl::SqlOption>* options_out) {
  ::nlohmann::json definition =
      ::nlohmann::json::parse(as_definition, /*cb=*/nullptr,
                              /*allow_exceptions=*/false);
  if (definition.is_discarded() || !definition.is_object()) {
    return absl::InvalidArgumentError(
        "As clause for remote function should contain a valid JSON "
        "object.");
  }

  for (const auto& [key, value] : definition.items()) {
    google::spanner::emulator::backend::ddl::SqlOption option;
    option.set_name(key);

    if (value.is_string() || value.is_number_integer()) {
      // SQL and JSON representations of the value are the same.
      option.set_sql_value(value.dump());
    } else if (value.is_array()) {
      for (const auto& elem : value) {
        if (!elem.is_string()) {
          return absl::InvalidArgumentError(absl::Substitute(
              "Unsupported array element type '$0' for option '$1' in "
              "CREATE FUNCTION statement.",
              elem.type_name(), key));
        }
      }
      option.set_sql_value(value.dump());
    } else {
      return absl::InvalidArgumentError(
          absl::Substitute("Unsupported value type '$0' for option '$1' in "
                           "CREATE FUNCTION statement.",
                           value.type_name(), key));
    }

    options_out->Add(std::move(option));
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateCreateFunction(
    const CreateFunctionStmt& function_statement,
    const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::CreateFunction& out) const {
  if (!options.enable_create_function) {
    return UnsupportedTranslationError(
        "<CREATE FUNCTION> statement is not supported.");
  }

  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(function_statement));

  std::vector<std::string> function_name_parts;
  for (String* function_name_part :
       StructList<String*>(function_statement.funcname)) {
    function_name_parts.push_back(function_name_part->sval);
  }
  out.set_function_name(absl::StrJoin(function_name_parts, "."));

  out.set_function_kind(google::spanner::emulator::backend::ddl::Function_Kind_FUNCTION);
  out.set_is_or_replace(function_statement.replace);
  google::spanner::emulator::backend::ddl::Function_SqlSecurity sql_security = google::spanner::emulator::backend::ddl::
      Function_SqlSecurity::Function_SqlSecurity_UNSPECIFIED_SQL_SECURITY;
  absl::optional<Function::Determinism> determinism = std::nullopt;
  absl::optional<Function::Language> language = std::nullopt;
  absl::optional<std::string> as_definition = std::nullopt;
  GOOGLESQL_RETURN_IF_ERROR(PopulateFunctionOptions(
      function_statement.options, out.function_name(), &sql_security,
      &determinism, &language, &as_definition, options));
  if (sql_security != google::spanner::emulator::backend::ddl::Function_SqlSecurity::
                          Function_SqlSecurity_UNSPECIFIED_SQL_SECURITY) {
    out.set_sql_security(sql_security);
  }
  if (determinism.has_value()) {
    out.set_determinism(determinism.value());
  }
  if (language.has_value()) {
    out.set_language(language.value());
  }

  // Note that the parameter default naming convention is 1-based.
  int param_index = 0;
  absl::flat_hash_set<std::string> seen_param_names;
  for (FunctionParameter* param :
       StructList<FunctionParameter*>(function_statement.parameters)) {
    ++param_index;
    google::spanner::emulator::backend::ddl::Function_Parameter* param_out = out.add_param();
    // If the parameter has a name, use it. Otherwise, set the name as the
    // stringified parameter index - e.g. `$1`.
    if (param->name != nullptr) {
      if (seen_param_names.contains(param->name)) {
        return absl::InvalidArgumentError(
            absl::Substitute("Duplicate parameter name '$0' in CREATE "
                             "FUNCTION statement.",
                             param->name));
      }
      seen_param_names.insert(param->name);
      param_out->set_name(param->name);
    } else {
      param_out->set_name(GetUdfParameterName(param_index));
    }
    const TypeName* t = param->argType;
    GOOGLESQL_ASSIGN_OR_RETURN(*param_out->mutable_param_typename(),
                     PgTypeNameToGoogleSqlString(*t, options));
    if (param->def_expr_string != nullptr) {
      param_out->mutable_default_value_origin()->set_original_expression(
          param->def_expr_string);
    }
  }
  GOOGLESQL_RET_CHECK_LE(out.param_size(), FUNC_MAX_ARGS);
  const TypeName* t = function_statement.returnType;
  GOOGLESQL_ASSIGN_OR_RETURN(*out.mutable_return_typename(),
                   PgTypeNameToGoogleSqlString(*t, options));

  // Schema will validate if options are valid for this language.
  if (as_definition.has_value()) {
    if (language.value_or(Function::SQL) != Function::REMOTE) {
      return UnsupportedTranslationError(
          "AS clause is supported only for REMOTE functions.");
    }

    GOOGLESQL_RETURN_IF_ERROR(
        ParseAsDefinitionForRemoteUdf(*as_definition, out.mutable_options()));

    out.set_original_definition(*as_definition);
  }

  absl::string_view routine_body_string =
      function_statement.routine_body_string == nullptr
          ? ""
          : function_statement.routine_body_string;

  if (language.value_or(Function::SQL) == Function::SQL) {
    std::string* sql_body_origin =
        out.mutable_sql_body_origin()->mutable_original_expression();
    if (!RE2::FullMatch(routine_body_string, R"((?is)return\s+(.*))",
                        sql_body_origin)) {
      if (RE2::FullMatch(routine_body_string, R"((?i)begin\s+atomic\s+.*)")) {
        return UnsupportedTranslationError(
            "<CREATE FUNCTION> statement with block SQL body is not "
            "supported.");
      }
      return UnsupportedTranslationError(
          "<CREATE FUNCTION> statement without a SQL body is not supported.");
    }
  } else {
    if (!routine_body_string.empty()) {
      return UnsupportedTranslationError(
          "SQL body is supported only for SQL functions.");
    }
  }

  return absl::OkStatus();
}

std::string PostgreSQLToSpannerDDLTranslatorImpl::PrintAsSpannerType(
    google::spanner::emulator::backend::ddl::ColumnDefinition const& column) const {
  std::string type_name;
  if (column.type() == google::spanner::emulator::backend::ddl::ColumnDefinition::ARRAY) {
    std::string subtype_name = ::google::spanner::emulator::backend::ddl::ColumnDefinition_Type_Name(
        column.array_subtype().type());
    type_name = absl::StrCat("ARRAY<", subtype_name, ">");
  } else {
    type_name = ::google::spanner::emulator::backend::ddl::ColumnDefinition_Type_Name(column.type());
  }
  return type_name;
}

// TODO: Remove after type refactoring.
absl::StatusOr<std::string> SpannerSdlTypeEnumNameToGoogleSqlTypeName(
    const std::string& sdl_enum_name) {
  // Handle special Spangres extended types
  if (sdl_enum_name == "PG_NUMERIC") {
    return "PG.NUMERIC";
  }
  if (sdl_enum_name == "PG_JSONB") {
    return "PG.JSONB";
  }
  if (sdl_enum_name == "PG_OID") {
    return "PG.OID";
  }
  GOOGLESQL_RET_CHECK(!absl::StartsWith(sdl_enum_name, "PG_"))
      << "Unexpected type name: " << sdl_enum_name;

  if (sdl_enum_name == "FLOAT") {
    return "FLOAT32";
  }
  if (sdl_enum_name == "DOUBLE") {
    return "FLOAT64";
  }

  // For standard types, the enum name usually matches the GoogleSQL name (e.g.,
  // "INT64", "STRING") The current logic handles arrays, this function assumes
  // the input is a non-array name.
  return sdl_enum_name;
}

absl::StatusOr<std::string>
PostgreSQLToSpannerDDLTranslatorImpl::PgTypeNameToGoogleSqlString(
    const TypeName& type, const TranslationOptions& options) const {
  google::spanner::emulator::backend::ddl::ColumnDefinition column;
  GOOGLESQL_RETURN_IF_ERROR(ProcessColumnTypeWithAttributes(type, options, column));
  std::string type_name = PrintAsSpannerType(column);
  if (absl::StartsWith(type_name, "ARRAY<") && absl::EndsWith(type_name, ">")) {
    std::string array_type_name = type_name.substr(6, type_name.size() - 7);
    GOOGLESQL_ASSIGN_OR_RETURN(array_type_name, SpannerSdlTypeEnumNameToGoogleSqlTypeName(
                                          array_type_name));
    type_name = absl::StrCat("ARRAY<", array_type_name, ">");
  } else {
    GOOGLESQL_ASSIGN_OR_RETURN(type_name,
                     SpannerSdlTypeEnumNameToGoogleSqlTypeName(type_name));
  }
  return type_name;
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::PopulateFunctionOptions(
    List* opt_options, absl::string_view function_name,
    google::spanner::emulator::backend::ddl::Function_SqlSecurity* sql_security,
    absl::optional<Function::Determinism>* determinism,
    absl::optional<Function::Language>* language,
    absl::optional<std::string>* as_definition,
    const TranslationOptions& options) const {
  absl::flat_hash_set<std::string> seen_options;
  for (DefElem* def_elem : StructList<DefElem*>(opt_options)) {
    if (def_elem == nullptr || def_elem->arg == nullptr || !def_elem->defname ||
        *def_elem->defname == '\0') {
      return absl::InvalidArgumentError(
          absl::Substitute("Failed to parse function option correctly in "
                           "CREATE FUNCTION statement for '$0'.",
                           function_name));
    }
    if (seen_options.contains(def_elem->defname)) {
      return absl::InvalidArgumentError(
          absl::Substitute("Contains duplicate function option '$0' in CREATE "
                           "FUNCTION statement.",
                           def_elem->defname));
    }
    seen_options.insert(def_elem->defname);
    if (def_elem->defname ==
        internal::PostgreSQLConstants::kFunctionAsOptionName) {

      if (def_elem->arg->type != T_List) {
        return absl::InvalidArgumentError(
            absl::Substitute("Failed to provide valid option value for '$0' in "
                             "CREATE FUNCTION statement.",
                             def_elem->defname));
      }

      GOOGLESQL_ASSIGN_OR_RETURN(const List* as_list,
                       (DowncastNode<List, T_List>(def_elem->arg)));

      if (list_length(as_list) != 1) {
        return absl::InvalidArgumentError(
            absl::Substitute("Failed to provide valid option value for '$0' in "
                             "CREATE FUNCTION statement. Object file and link "
                             "symbol are not supported.",
                             def_elem->defname));
      }

      GOOGLESQL_ASSIGN_OR_RETURN(const String* arg_value,
                       (SingleItemListAsNode<String, T_String>)(as_list));
      *as_definition = arg_value->sval;
    } else if (def_elem->defname ==
               internal::PostgreSQLConstants::kFunctionSecurityOptionName) {
      if (def_elem->arg->type != T_Boolean) {
        return absl::InvalidArgumentError(
            absl::Substitute("Failed to provide valid option value for '$0' in "
                             "CREATE FUNCTION statement.",
                             def_elem->defname));
      }
      GOOGLESQL_ASSIGN_OR_RETURN(const Boolean* arg_value,
                       (DowncastNode<Boolean, T_Boolean>(def_elem->arg)));
      if (arg_value->boolval) {
        return absl::InvalidArgumentError(
            "Security value DEFINER is not supported in CREATE FUNCTION "
            "statement.");
      } else {
        *sql_security =
            google::spanner::emulator::backend::ddl::Function_SqlSecurity::Function_SqlSecurity_INVOKER;
      }
    } else if (def_elem->defname == internal::PostgreSQLConstants::
                                        kFunctionVolatilityOptionName ||
               def_elem->defname ==
                   internal::PostgreSQLConstants::kFunctionLanguageOptionName) {
      if (def_elem->arg->type != T_String) {
        return absl::InvalidArgumentError(
            absl::Substitute("Failed to provide valid option value for '$0' in "
                             "CREATE FUNCTION statement.",
                             def_elem->defname));
      }
      GOOGLESQL_ASSIGN_OR_RETURN(const String* arg_value,
                       (DowncastNode<String, T_String>(def_elem->arg)));
      if (def_elem->defname ==
          internal::PostgreSQLConstants::kFunctionLanguageOptionName) {
        if (strcmp(arg_value->sval, "sql") == 0) {
          // Leave `language` unset: `Function::SQL` is the implicit default for
          // SQL UDFs in Spanner SDL (see `language.value_or(Function::SQL)` in
          // `TranslateCreateFunctionStatement`), and explicitly setting it on
          // `CreateFunction` causes `sdl_printer` to emit `LANGUAGE SQL AS
          // (...)`, which the GoogleSQL analyzer rejects.
          continue;
        } else if (
            strcmp(arg_value->sval, "remote") == 0) {
          *language = Function::REMOTE;
          continue;
        } else {
          return absl::InvalidArgumentError(
              absl::Substitute("Unsupported option value '$0' for '$1' in "
                               "CREATE FUNCTION statement.",
                               arg_value->sval, def_elem->defname));
        }
      }
      GOOGLESQL_RETURN_IF_ERROR(GetFunctionDeterminism(arg_value->sval, determinism));
    } else {
      return UnsupportedTranslationError(
          absl::Substitute("Unsupported option value in function option "
                           "'$0' in CREATE FUNCTION statement.",
                           def_elem->defname));
    }
  }
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateCreateView(
    const ViewStmt& view_statement, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::CreateFunction& out) const {
  if (!options.enable_create_view) {
    return UnsupportedTranslationError(
        "<CREATE VIEW> statement is not supported.");
  }

  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(view_statement));

  out.set_function_kind(google::spanner::emulator::backend::ddl::Function_Kind_VIEW);
  out.set_is_or_replace(view_statement.replace);
  out.set_sql_security(
      google::spanner::emulator::backend::ddl::Function_SqlSecurity::Function_SqlSecurity_INVOKER);
  out.set_function_name(
      GetTableName(*view_statement.view, "CREATE VIEW").value());
  out.mutable_sql_body_origin()->set_original_expression(
      view_statement.query_string);
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateAlterChangeStream(
    const AlterChangeStreamStmt& alter_change_stream_stmt,
    const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::AlterChangeStream& out) const {
  if (!options.enable_change_streams) {
    return UnsupportedTranslationError(
        "<ALTER CHANGE STREAM> statement is not supported.");
  }
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(alter_change_stream_stmt));

  // Populate the change stream name.
  GOOGLESQL_ASSIGN_OR_RETURN(std::string change_stream_name,
                   GetChangeStreamTableName(
                       *alter_change_stream_stmt.change_stream_name,
                       "ALTER CHANGE STREAM"));
  out.set_change_stream_name(change_stream_name);

  // Change stream set for clause.
  if (alter_change_stream_stmt.opt_for_tables != nullptr ||
      alter_change_stream_stmt.for_all) {
    GOOGLESQL_RETURN_IF_ERROR(PopulateChangeStreamForClause(
        alter_change_stream_stmt.opt_for_tables,
        alter_change_stream_stmt.for_all, "ALTER CHANGE STREAM",
        out.mutable_set_for_clause()));
  }

  // Change stream drop for clause.
  if (alter_change_stream_stmt.opt_drop_for_tables != nullptr) {
    return absl::InvalidArgumentError(
        "Only DROP FOR ALL is supported for now.");
  }
  if (alter_change_stream_stmt.drop_for_all) {
    GOOGLESQL_RETURN_IF_ERROR(PopulateChangeStreamForClause(
        alter_change_stream_stmt.opt_drop_for_tables,
        alter_change_stream_stmt.drop_for_all, "ALTER CHANGE STREAM",
        out.mutable_drop_for_clause()));
  }

  // Populate the change stream options, if any.
  if (alter_change_stream_stmt.opt_options != nullptr) {
    GOOGLESQL_RETURN_IF_ERROR(PopulateChangeStreamOptions(
        alter_change_stream_stmt.opt_options, "ALTER CHANGE STREAM",
        out.mutable_set_options()->mutable_options(), options));
  }

  // Populate the change stream reset options, if any.
  if (alter_change_stream_stmt.opt_reset_options != nullptr) {
    for (const String* option_name :
         StructList<String*>(alter_change_stream_stmt.opt_reset_options)) {
      GOOGLESQL_RET_CHECK_EQ(option_name->type, T_String);
      GOOGLESQL_RET_CHECK_NE(option_name->sval, nullptr);
      GOOGLESQL_RET_CHECK_NE(*option_name->sval, '\0');
      std::string option_string = option_name->sval;
      absl::optional<ChangeStreamOption> option_kind =
          GetChangeStreamOption(option_string);

      if (!option_kind.has_value()) {
        return absl::InvalidArgumentError(
            "Invalid change stream option in <ALTER CHANGE STREAM> statement.");
      }

      switch (option_kind.value()) {
        case ChangeStreamOption::kValueCaptureType: {
          google::spanner::emulator::backend::ddl::SetOption* option_out =
              out.mutable_set_options()->mutable_options()->Add();
          option_out->set_option_name(option_string);
          option_out->set_string_value("OLD_AND_NEW_VALUES");
          break;
        }
        case ChangeStreamOption::kRetentionPeriod: {
          google::spanner::emulator::backend::ddl::SetOption* option_out =
              out.mutable_set_options()->mutable_options()->Add();
          option_out->set_option_name(option_string);
          option_out->set_null_value(true);
          break;
        }
        case ChangeStreamOption::kExcludeInsert:
        case ChangeStreamOption::kExcludeUpdate:
        case ChangeStreamOption::kExcludeDelete:
        case ChangeStreamOption::kExcludeTtlDeletes:
        case ChangeStreamOption::kAllowTxnExclusion:
        case ChangeStreamOption::kPerPlacementTvf: {
          google::spanner::emulator::backend::ddl::SetOption* option_out =
              out.mutable_set_options()->mutable_options()->Add();
          option_out->set_option_name(option_string);
          option_out->set_bool_value(false);
          break;
        }
        default:
          return absl::InvalidArgumentError(
              "Invalid change stream option in <ALTER CHANGE STREAM> "
              "statement.");
      }
    }
  }
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateCreateChangeStream(
    const CreateChangeStreamStmt& create_change_stream_stmt,
    const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::CreateChangeStream& out) const {
  if (!options.enable_change_streams) {
    return UnsupportedTranslationError(
        "<CREATE CHANGE STREAM> statement is not supported.");
  }
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(create_change_stream_stmt, options));
  if (create_change_stream_stmt.if_not_exists) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_NOT_EXISTS);
  }

  // Populate the change stream name.
  GOOGLESQL_ASSIGN_OR_RETURN(std::string change_stream_name,
                   GetChangeStreamTableName(
                       *create_change_stream_stmt.change_stream_name,
                       "CREATE CHANGE STREAM"));
  out.set_change_stream_name(change_stream_name);

  // Change stream for clause.
  if (create_change_stream_stmt.opt_for_tables != nullptr ||
      create_change_stream_stmt.for_all) {
    GOOGLESQL_RETURN_IF_ERROR(PopulateChangeStreamForClause(
        create_change_stream_stmt.opt_for_tables,
        create_change_stream_stmt.for_all, "CREATE CHANGE STREAM",
        out.mutable_for_clause()));
  }

  // Populate the change stream options, if any.
  if (create_change_stream_stmt.opt_options != nullptr) {
    GOOGLESQL_RETURN_IF_ERROR(PopulateChangeStreamOptions(
        create_change_stream_stmt.opt_options, "CREATE CHANGE STREAM",
        out.mutable_set_options(), options));
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::PopulateChangeStreamOptions(
    List* opt_options, absl::string_view parent_statement,
    OptionList* options_out, const TranslationOptions& options) const {
  ABSL_DCHECK(opt_options != nullptr);
  absl::flat_hash_set<std::string> seen_options;
  for (DefElem* def_elem : StructList<DefElem*>(opt_options)) {
    if (def_elem == nullptr || def_elem->arg == nullptr || !def_elem->defname ||
        *def_elem->defname == '\0') {
      return absl::InvalidArgumentError(absl::Substitute(
          "Failed to parse change stream option correctly in <$0> statement.",
          parent_statement));
    }
    const absl::string_view defname = def_elem->defname;
    if (seen_options.contains(defname)) {
      return absl::InvalidArgumentError(absl::Substitute(
          "Contains duplicate change stream option '$0' in <$1> statement.",
          defname, parent_statement));
    }
    seen_options.insert(std::string(defname));

    absl::optional<ChangeStreamOption> option_kind =
        GetChangeStreamOption(defname);
    if (!option_kind.has_value()) {
      return absl::InvalidArgumentError(absl::Substitute(
          "Invalid change stream option '$0' in <$1> statement.", defname,
          parent_statement));
    }

    switch (option_kind.value()) {
      // String-valued options.
      case ChangeStreamOption::kValueCaptureType:
      case ChangeStreamOption::kRetentionPeriod:
      case ChangeStreamOption::kPartitionMode: {
        if (option_kind == ChangeStreamOption::kPartitionMode &&
            !options.enable_change_streams_partition_mode_option) {
          return UnsupportedTranslationError(
              "Option partition_mode is not supported yet.");
        }
        if (def_elem->arg->type != T_String) {
          return absl::InvalidArgumentError(absl::Substitute(
              "Failed to provide valid option value for '$0' in <$1> "
              "statement.",
              defname, parent_statement));
        }
        GOOGLESQL_ASSIGN_OR_RETURN(const String* arg_value,
                         (DowncastNode<String, T_String>(def_elem->arg)));
        std::string value = arg_value->sval;
        google::spanner::emulator::backend::ddl::SetOption* option_out = options_out->Add();
        option_out->set_option_name(defname);
        if (absl::AsciiStrToLower(value) == "null") {
          option_out->set_null_value(true);
        } else {
          option_out->set_string_value(value);
        }
        break;
      }
      // Boolean-valued options.
      case ChangeStreamOption::kExcludeInsert:
      case ChangeStreamOption::kExcludeUpdate:
      case ChangeStreamOption::kExcludeDelete:
      case ChangeStreamOption::kExcludeTtlDeletes:
      case ChangeStreamOption::kAllowTxnExclusion:
      case ChangeStreamOption::kPerPlacementTvf: {
        if (option_kind == ChangeStreamOption::kExcludeTtlDeletes &&
            !options.enable_change_streams_ttl_deletes_filter_option) {
          return UnsupportedTranslationError(
              "Option exclude_ttl_deletes is not supported yet.");
        }
        if (option_kind == ChangeStreamOption::kAllowTxnExclusion &&
            !options.enable_change_streams_allow_txn_exclusion_option) {
          return UnsupportedTranslationError(
              "Option allow_txn_exclusion is not supported yet.");
        }
        if (option_kind == ChangeStreamOption::kPerPlacementTvf &&
            !options.enable_change_streams_per_placement_tvf_option) {
          return UnsupportedTranslationError(
              "Option per_placement_tvf is not supported yet.");
        }
        if ((option_kind == ChangeStreamOption::kExcludeInsert ||
             option_kind == ChangeStreamOption::kExcludeUpdate ||
             option_kind == ChangeStreamOption::kExcludeDelete) &&
            !options.enable_change_streams_mod_type_filter_options) {
          return UnsupportedTranslationError(
              "Options exclude_insert, exclude_update, and exclude_delete are "
              "not supported yet.");
        }

        if (def_elem->arg->type != T_String) {
          return absl::InvalidArgumentError(absl::Substitute(
              "Failed to provide valid option value for '$0' in <$1> "
              "statement.",
              defname, parent_statement));
        }
        GOOGLESQL_ASSIGN_OR_RETURN(const String* arg_value,
                         (DowncastNode<String, T_String>(def_elem->arg)));
        std::string value = arg_value->sval;
        google::spanner::emulator::backend::ddl::SetOption* option_out = options_out->Add();
        option_out->set_option_name(defname);
        if (absl::AsciiStrToLower(value) == "null") {
          option_out->set_null_value(true);
        } else if (value == PGConstants::kPgTrueLiteral) {
          option_out->set_bool_value(true);
        } else if (value == PGConstants::kPgFalseLiteral) {
          option_out->set_bool_value(false);
        } else {
          return UnsupportedTranslationError(absl::Substitute(
              "Unsupported option value in change stream option "
              "'$0' in <$1> statement.",
              defname, parent_statement));
        }
        break;
      }
      default:
        return absl::InvalidArgumentError(absl::Substitute(
            "Invalid change stream option '$0' in <$1> statement.", defname,
            parent_statement));
    }
  }
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::PopulateQueueOptions(
    List* opt_options, absl::string_view parent_statement,
    OptionList* options_out, const TranslationOptions& options) const {
  ABSL_DCHECK(opt_options != nullptr);
  absl::flat_hash_set<std::string> seen_options;
  for (DefElem* def_elem : StructList<DefElem*>(opt_options)) {
    if (def_elem == nullptr || def_elem->arg == nullptr || !def_elem->defname ||
        *def_elem->defname == '\0') {
      return absl::InvalidArgumentError(absl::Substitute(
          "Failed to parse queue option correctly in <$0> statement.",
          parent_statement));
    }
    const absl::string_view defname = def_elem->defname;
    if (seen_options.contains(defname)) {
      return absl::InvalidArgumentError(absl::Substitute(
          "Contains duplicate queue option '$0' in <$1> statement.", defname,
          parent_statement));
    }
    seen_options.insert(std::string(defname));

    absl::optional<QueueOption> option_kind = GetQueueOption(defname);
    if (!option_kind.has_value()) {
      return absl::InvalidArgumentError(
          absl::Substitute("Invalid queue option '$0' in <$1> statement.",
                           defname, parent_statement));
    }

    switch (option_kind.value()) {
      // String-valued options.
      case QueueOption::kReceiveMode:
      case QueueOption::kLocalityGroup: {
        if (def_elem->arg->type != T_String) {
          return absl::InvalidArgumentError(absl::Substitute(
              "Failed to provide valid option value for '$0' in <$1> "
              "statement.",
              defname, parent_statement));
        }
        GOOGLESQL_ASSIGN_OR_RETURN(const String* arg_value,
                         (DowncastNode<String, T_String>(def_elem->arg)));
        std::string value = arg_value->sval;
        google::spanner::emulator::backend::ddl::SetOption* option_out = options_out->Add();
        option_out->set_option_name(defname);
        if (absl::AsciiStrToLower(value) == "null") {
          option_out->set_null_value(true);
        } else {
          option_out->set_string_value(value);
        }
        break;
      }
      // Boolean-valued options.
      case QueueOption::kPerPlacementTvf:
      case QueueOption::kDisableSend:
      case QueueOption::kDisableDelivery: {
        bool is_supported =
            (option_kind.value() == QueueOption::kPerPlacementTvf)
                ? options.enable_queues_per_placement_tvf_option
                : options.enable_queue_traffic_control_options;
        if (!is_supported) {
          return UnsupportedTranslationError(
              absl::Substitute("Option $0 is not supported yet.", defname));
        }
        if (def_elem->arg->type != T_String) {
          return absl::InvalidArgumentError(absl::Substitute(
              "Failed to provide valid option value for '$0' in <$1> "
              "statement.",
              defname, parent_statement));
        }
        GOOGLESQL_ASSIGN_OR_RETURN(const String* arg_value,
                         (DowncastNode<String, T_String>(def_elem->arg)));
        std::string value = arg_value->sval;
        google::spanner::emulator::backend::ddl::SetOption* option_out = options_out->Add();
        option_out->set_option_name(defname);
        if (absl::AsciiStrToLower(value) == "null") {
          option_out->set_null_value(true);
        } else if (value == PGConstants::kPgTrueLiteral) {
          option_out->set_bool_value(true);
        } else if (value == PGConstants::kPgFalseLiteral) {
          option_out->set_bool_value(false);
        } else {
          return UnsupportedTranslationError(
              absl::Substitute("Unsupported option value in queue option "
                               "'$0' in <$1> statement.",
                               defname, parent_statement));
        }
        break;
      }
    }
  }
  return absl::OkStatus();
}

absl::Status
PostgreSQLToSpannerDDLTranslatorImpl::PopulateChangeStreamForClause(
    const List* opt_for_or_drop_for_tables, bool for_or_drop_for_all,
    absl::string_view parent_statement,
    google::spanner::emulator::backend::ddl::ChangeStreamForClause* change_stream_for_clause) const {
  if (opt_for_or_drop_for_tables != nullptr) {
    for (ChangeStreamTrackedTable* tracked_table :
         StructList<ChangeStreamTrackedTable*>(opt_for_or_drop_for_tables)) {
      google::spanner::emulator::backend::ddl::ChangeStreamForClause::TrackedTables::Entry*
          tracked_table_out = change_stream_for_clause->mutable_tracked_tables()
                                  ->add_table_entry();
      // Set the table name.
      GOOGLESQL_ASSIGN_OR_RETURN(
          std::string table_name,
          GetTableName(*tracked_table->table_name, parent_statement));

      tracked_table_out->set_table_name(table_name);

      // Populate tracked columns, if any.
      ::google::spanner::emulator::backend::ddl::ChangeStreamForClause_TrackedTables_Entry_TrackedColumns*
          columns = tracked_table_out->mutable_tracked_columns();
      if (tracked_table->columns != nullptr) {
        // If there are explicitly tracked columns, for_all_columns cannot
        // be set to true.
        GOOGLESQL_RET_CHECK_EQ(tracked_table->for_all_columns, false);
        for (String* column_value :
             StructList<String*>(tracked_table->columns)) {
          const char* column_name = column_value->sval;
          GOOGLESQL_RET_CHECK(column_name && *column_name != '\0');
          columns->add_column_name(column_name);
        }
      } else if (tracked_table->for_all_columns == true) {
        tracked_table_out->set_all_columns(true);
      }
    }
  } else if (for_or_drop_for_all == true) {
    change_stream_for_clause->set_all(true);
  }
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateCreatePlacement(
    const CreatePlacementStmt& create_placement_stmt,
    const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::CreatePlacement& out) const {
  if (!options.enable_data_placement) {
    return UnsupportedTranslationError(
        "<CREATE PLACEMENT> statement is not supported.");
  }
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(create_placement_stmt));
  if (create_placement_stmt.if_not_exists) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_NOT_EXISTS);
  }
  GOOGLESQL_ASSIGN_OR_RETURN(std::string placement_name,
                   GetPlacementName(*create_placement_stmt.placement_name,
                                    "CREATE PLACEMENT"));
  out.set_placement_name(placement_name);

  // Populate the placement options.
  if (create_placement_stmt.options != nullptr) {
    GOOGLESQL_RETURN_IF_ERROR(PopulatePlacementOptions(
        create_placement_stmt.options, "CREATE PLACEMENT",
        out.mutable_set_options(), options, /*is_create=*/true));
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateAlterPlacement(
    const AlterPlacementStmt& alter_placement_stmt,
    const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::AlterPlacement& out) const {
  if (!options.enable_data_placement) {
    return UnsupportedTranslationError(
        "<ALTER PLACEMENT> statement is not supported.");
  }
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(alter_placement_stmt));
  if (alter_placement_stmt.missing_ok) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_EXISTS);
  }
  GOOGLESQL_ASSIGN_OR_RETURN(std::string placement_name,
                   GetPlacementName(*alter_placement_stmt.placement_name,
                                    "ALTER PLACEMENT"));
  out.set_placement_name(placement_name);

  // Populate the placement options.
  if (alter_placement_stmt.options != nullptr) {
    GOOGLESQL_RETURN_IF_ERROR(PopulatePlacementOptions(
        alter_placement_stmt.options, "ALTER PLACEMENT",
        out.mutable_set_options(), options, /*is_create=*/false));
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::PopulatePlacementOptions(
    List* param_defs, absl::string_view parent_statement,
    OptionList* param_defs_out, const TranslationOptions& options,
    bool is_create) const {
  ABSL_DCHECK(param_defs != nullptr);
  absl::flat_hash_set<std::string> seen_options;
  for (DefElem* def_elem : StructList<DefElem*>(param_defs)) {
    if (def_elem == nullptr || def_elem->arg == nullptr || !def_elem->defname ||
        *def_elem->defname == '\0') {
      return absl::InvalidArgumentError(absl::Substitute(
          "Failed to parse placement option correctly in <$0> statement.",
          parent_statement));
    }
    if (seen_options.contains(def_elem->defname)) {
      return absl::InvalidArgumentError(absl::Substitute(
          "Contains duplicate placement option '$0' in <$1> statement.",
          def_elem->defname, parent_statement));
    }
    seen_options.insert(def_elem->defname);
    if (def_elem->defname == internal::PostgreSQLConstants::
                                 kDataPlacementDefaultLeaderOptionName ||
        def_elem->defname == internal::PostgreSQLConstants::
                                 kDataPlacementInstancePartitionOptionName ||
        def_elem->defname == internal::PostgreSQLConstants::
                                 kDataPlacementReadLeaseRegionsOptionName) {
      if (def_elem->arg->type != T_String) {
        return absl::InvalidArgumentError(absl::Substitute(
            "Failed to provide valid option value for '$0' in <$1> statement.",
            def_elem->defname, parent_statement));
      }
      GOOGLESQL_ASSIGN_OR_RETURN(const String* arg_value,
                       (DowncastNode<String, T_String>(def_elem->arg)));
      std::string value = arg_value->sval;
      google::spanner::emulator::backend::ddl::SetOption* option_out = param_defs_out->Add();
      option_out->set_option_name(def_elem->defname);
      if (absl::AsciiStrToLower(value) == "null") {
        if (def_elem->defname ==
            internal::PostgreSQLConstants::
                kDataPlacementInstancePartitionOptionName) {
          return absl::InvalidArgumentError(
              "Placements must have a non-NULL instance_partition.");
        }
        option_out->set_null_value(true);
      } else if (value.empty()) {
        return absl::InvalidArgumentError(absl::Substitute(
            "Empty string is an invalid value for $0. If you'd like to clear a "
            "previously set value, use NULL.",
            def_elem->defname));
      } else {
        option_out->set_string_value(value);
      }
    } else {
      return absl::InvalidArgumentError(absl::Substitute(
          "Invalid placement parameter '$0' in <$1> statement.",
          def_elem->defname, parent_statement));
    }
  }

  if (is_create &&
      !seen_options.contains(internal::PostgreSQLConstants::
                                 kDataPlacementInstancePartitionOptionName)) {
    return absl::InvalidArgumentError(
        "<CREATE PLACEMENT> statements require option `instance_partition` to "
        "be set.");
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateCreateSearchIndex(
    const CreateSearchIndexStmt& create_search_index_stmt,
    const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::CreateSearchIndex& out) const {
  if (!options.enable_search_index) {
    return UnsupportedTranslationError(
        "<CREATE SEARCH INDEX> statement is not supported.");
  }
  CreateSearchIndexStatementTranslator translator(*this, options);
  GOOGLESQL_RETURN_IF_ERROR(translator.Translate(create_search_index_stmt, options, out));
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::
    CreateSearchIndexStatementTranslator::Translate(
        const CreateSearchIndexStmt& create_search_index_stmt,
        const TranslationOptions& options,
        google::spanner::emulator::backend::ddl::CreateSearchIndex& out) {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(create_search_index_stmt));
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::string table_name,
      ddl_search_translator_.GetTableName(*create_search_index_stmt.table_name,
                                          "CREATE SEARCH INDEX"));
  out.set_index_base_name(table_name);

  if (create_search_index_stmt.table_name->schemaname != nullptr &&
      strcmp(create_search_index_stmt.table_name->schemaname, "public") != 0) {
    out.set_index_name(absl::Substitute(
        "$0.$1", create_search_index_stmt.table_name->schemaname,
        create_search_index_stmt.search_index_name));
  } else {
    out.set_index_name(create_search_index_stmt.search_index_name);
  }

  // Process token columns.
  for (IndexElem* index_elem :
       StructList<IndexElem*>(create_search_index_stmt.token_columns)) {
    GOOGLESQL_ASSIGN_OR_RETURN(absl::string_view column_name,
                     ValidateAndGetColumnName(*index_elem));
    google::spanner::emulator::backend::ddl::TokenColumnDefinition* token_column_definition =
        out.add_token_column_definition();
    token_column_definition->mutable_token_column()->set_key_name(column_name);
    // Tokenlist columns do not support ordering.
    if (index_elem->ordering != SORTBY_DEFAULT ||
        index_elem->nulls_ordering != SORTBY_NULLS_DEFAULT) {
      return ddl_search_translator_.UnsupportedTranslationError(
          absl::Substitute(
              "Ordering is not supported for tokenlist columns in <$0> "
              "statement.",
              "CREATE SEARCH INDEX"));
    }
  }

  // Process include(storing) columns.
  for (IndexElem* included_elem :
       StructList<IndexElem*>(create_search_index_stmt.storing)) {
    GOOGLESQL_ASSIGN_OR_RETURN(absl::string_view column_name,
                     ValidateAndGetColumnName(*included_elem));
    google::spanner::emulator::backend::ddl::StoredColumnDefinition* stored_column =
        out.add_stored_column_definition();
    stored_column->set_name(column_name);
    // Included columns for search index do not support ordering.
    if (included_elem->ordering != SORTBY_DEFAULT ||
        included_elem->nulls_ordering != SORTBY_NULLS_DEFAULT) {
      return ddl_search_translator_.UnsupportedTranslationError(
          absl::Substitute(
              "Ordering is not supported for included columns in <$0> "
              "statement.",
              "CREATE SEARCH INDEX"));
    }
  }

  // Process Partition by.
  for (IndexElem* partition_key :
       StructList<IndexElem*>(create_search_index_stmt.partition)) {
    google::spanner::emulator::backend::ddl::KeyPartClause* partition_by_key = out.add_partition_by();
    google::spanner::emulator::backend::ddl::KeyPartClause::Order ordering;
    GOOGLESQL_ASSIGN_OR_RETURN(absl::string_view partition_key_name,
                     TranslatePartitionBy(*partition_key, ordering, options));
    partition_by_key->set_key_name(partition_key_name);
    partition_by_key->set_order(ordering);
  }

  // Process Order by.
  for (SortBy* sort_elem :
       StructList<SortBy*>(create_search_index_stmt.order)) {
    google::spanner::emulator::backend::ddl::KeyPartClause* key_part = out.add_order_by();
    google::spanner::emulator::backend::ddl::KeyPartClause::Order ordering;
    GOOGLESQL_ASSIGN_OR_RETURN(absl::string_view column_name,
                     TranslateSortBy(*sort_elem, ordering, options));
    key_part->set_key_name(column_name);
    key_part->set_order(ordering);
  }

  // Process Where clause for null filtered conditions.
  if (create_search_index_stmt.null_filters != nullptr) {
    std::set<absl::string_view> null_filtered_columns;
    GOOGLESQL_RETURN_IF_ERROR(TranslateWhereNode(create_search_index_stmt.null_filters,
                                       &null_filtered_columns,
                                       "CREATE SEARCH INDEX"));

    for (absl::string_view key_name : null_filtered_columns) {
      out.add_null_filtered_column(key_name);
    }
  }

  // Process Interleave in.
  if (create_search_index_stmt.interleave != nullptr) {
    GOOGLESQL_RETURN_IF_ERROR(
        CheckInterleaveInParserOutput(create_search_index_stmt.interleave));
    GOOGLESQL_ASSIGN_OR_RETURN(
        std::string relname,
        ddl_translator_.GetTableName(
            *create_search_index_stmt.interleave->parent, "INTERLEAVE"));
    out.set_interleave_in_table(relname);
  }

  // Process Search Index options.
  if (create_search_index_stmt.options != nullptr) {
    GOOGLESQL_RETURN_IF_ERROR(PopulateSearchIndexOptions(
        create_search_index_stmt.options, "CREATE SEARCH INDEX",
        out.mutable_set_options(), options));
  }

  return absl::OkStatus();
}

absl::StatusOr<absl::string_view> PostgreSQLToSpannerDDLTranslatorImpl::
    CreateSearchIndexStatementTranslator::GetNodeColumnName(const Node* node) {
  if (NodeTag(node->type) != T_ColumnRef) {
    return OrderByTranslationError("CREATE SEARCH INDEX");
  }
  // TODO : Possible refactoring possible between this and
  // CreateIndex where column_ref is obtained.
  GOOGLESQL_ASSIGN_OR_RETURN(const ColumnRef* column_ref,
                   (DowncastNode<ColumnRef, T_ColumnRef>(node)));
  const List* column_list = column_ref->fields;
  if (list_length(column_list) != 1) {
    return OrderByTranslationError("CREATE SEARCH INDEX");
  }

  GOOGLESQL_ASSIGN_OR_RETURN(const String* value,
                   (SingleItemListAsNode<String, T_String>(column_list)));
  const char* column_name = value->sval;
  GOOGLESQL_RET_CHECK(column_name && *column_name != '\0');

  return column_name;
}

absl::StatusOr<absl::string_view> PostgreSQLToSpannerDDLTranslatorImpl::
    CreateSearchIndexStatementTranslator::TranslateSortBy(
        const SortBy& sort_by, google::spanner::emulator::backend::ddl::KeyPartClause::Order& ordering,
        const TranslationOptions& options) {
  GOOGLESQL_ASSIGN_OR_RETURN(ordering, ProcessOrdering(sort_by.sortby_dir,
                                             sort_by.sortby_nulls, options));
  GOOGLESQL_ASSIGN_OR_RETURN(absl::string_view name, GetNodeColumnName(sort_by.node));
  return name;
}

absl::StatusOr<absl::string_view> PostgreSQLToSpannerDDLTranslatorImpl::
    CreateSearchIndexStatementTranslator::ValidateAndGetColumnName(
        const IndexElem& index_elem) const {
  if (index_elem.expr != nullptr) {
    return ddl_search_translator_.UnsupportedTranslationError(
        "Expressions are not supported in <CREATE SEARCH INDEX> statement.");
  }
  GOOGLESQL_RET_CHECK(index_elem.name != nullptr && *index_elem.name != '\0');
  return index_elem.name;
}

absl::StatusOr<absl::string_view> PostgreSQLToSpannerDDLTranslatorImpl::
    CreateSearchIndexStatementTranslator::TranslatePartitionBy(
        const IndexElem& index_elem,
        google::spanner::emulator::backend::ddl::KeyPartClause::Order& ordering,
        const TranslationOptions& options) {
  // Defense in depth: the grammar currently restricts PARTITION BY to column
  // identifiers.
  GOOGLESQL_ASSIGN_OR_RETURN(absl::string_view column_name,
                   ValidateAndGetColumnName(index_elem));
  GOOGLESQL_ASSIGN_OR_RETURN(
      ordering,
      ProcessOrdering(index_elem.ordering, index_elem.nulls_ordering, options));
  return column_name;
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::
    CreateSearchIndexStatementTranslator::PopulateSearchIndexOptions(
        List* opt_options, absl::string_view parent_statement,
        OptionList* options_out, const TranslationOptions& options) const {
  ABSL_DCHECK(opt_options != nullptr);
  absl::flat_hash_set<absl::string_view> seen_options;
  for (DefElem* def_elem : StructList<DefElem*>(opt_options)) {
    if (def_elem == nullptr || def_elem->arg == nullptr || !def_elem->defname ||
        *def_elem->defname == '\0') {
      return absl::InvalidArgumentError(absl::Substitute(
          "Failed to parse search index option correctly in <$0> statement.",
          parent_statement));
    }
    if (seen_options.contains(def_elem->defname)) {
      return absl::InvalidArgumentError(absl::Substitute(
          "Contains duplicate search index option '$0' in <$1> statement.",
          def_elem->defname, parent_statement));
    }
    seen_options.insert(def_elem->defname);
    if (def_elem->defname ==
            internal::PostgreSQLConstants::kSearchIndexDisableUidOptionName ||
        def_elem->defname ==
            internal::PostgreSQLConstants::kSearchIndexSortOrderOptionName) {
      if (def_elem->arg->type != T_String) {
        return absl::InvalidArgumentError(absl::Substitute(
            "Failed to provide valid option value for '$0' in <$1> statement.",
            def_elem->defname, parent_statement));
      }

      GOOGLESQL_ASSIGN_OR_RETURN(const String* arg_value,
                       (DowncastNode<String, T_String>(def_elem->arg)));
      std::string value = arg_value->sval;
      google::spanner::emulator::backend::ddl::SetOption* option_out = options_out->Add();
      option_out->set_option_name(def_elem->defname);
      if (absl::AsciiStrToLower(value) == "null") {
        option_out->set_null_value(true);
      } else if (value == PGConstants::kPgTrueLiteral) {
        option_out->set_bool_value(true);
      } else if (value == PGConstants::kPgFalseLiteral) {
        option_out->set_bool_value(false);
      } else {
        return UnsupportedTranslationError(
            absl::Substitute("Unsupported option value in search index option "
                             "'$0' in <$1> statement.",
                             def_elem->defname, parent_statement));
      }
    } else {
      return absl::InvalidArgumentError(absl::Substitute(
          "Invalid search index option '$0' in <$1> statement.",
          def_elem->defname, parent_statement));
    }
  }
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateStorageOption(
    const LocalityGroupOption* const storage,
    google::spanner::emulator::backend::ddl::SetOption& option_out) const {
  option_out.set_option_name(
      internal::PostgreSQLConstants::kInternalLocalityGroupStorageOptionName);
  if (storage->is_null) {
    option_out.set_null_value(true);
  } else if (strcmp(storage->value, "ssd") == 0) {
    option_out.set_bool_value(true);
  } else if (strcmp(storage->value, "hdd") == 0) {
    option_out.set_bool_value(false);
  } else {
    return UnsupportedTranslationError(absl::Substitute(
        "Invalid storage value: '$0'. Must be either 'ssd', 'hdd' or NULL.",
        storage));
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateSpillTimespanOption(
    const LocalityGroupOption* const ssd_to_hdd_spill_timespan,
    google::spanner::emulator::backend::ddl::SetOption& option_out) const {
  option_out.set_option_name(internal::PostgreSQLConstants::
                                 kInternalLocalityGroupSpillTimeSpanOptionName);
  if (ssd_to_hdd_spill_timespan->is_null) {
    option_out.set_null_value(true);
  } else {
    if (internal::ParseSchemaTimeSpec(ssd_to_hdd_spill_timespan->value) == -1) {
      return UnsupportedTranslationError(
          absl::Substitute("Invalid ssd_to_hdd_spill_timespan '$0'. Must be "
                           "a valid timespan or NULL.",
                           ssd_to_hdd_spill_timespan));
    }
    *option_out.add_string_list_value() =
        absl::StrCat("disk:", ssd_to_hdd_spill_timespan->value);
  }
  return absl::OkStatus();
}
absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateCreateLocalityGroup(
    const CreateLocalityGroupStmt& create_locality_group_stmt,
    const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::CreateLocalityGroup& out) const {
  if (!options.enable_locality_groups) {
    return UnsupportedTranslationError(
        "<CREATE LOCALITY GROUP> statement is not supported.");
  }
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(create_locality_group_stmt));
  if (create_locality_group_stmt.if_not_exists) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_NOT_EXISTS);
  }
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::string locality_group_name,
      GetLocalityGroupName(*create_locality_group_stmt.locality_group_name,
                           "CREATE LOCALITY GROUP"));
  out.set_locality_group_name(locality_group_name);

  if (create_locality_group_stmt.storage != nullptr) {
    google::spanner::emulator::backend::ddl::SetOption* option_out = out.add_set_options();
    GOOGLESQL_RETURN_IF_ERROR(TranslateStorageOption(create_locality_group_stmt.storage,
                                           *option_out));
  }

  if (create_locality_group_stmt.ssd_to_hdd_spill_timespan != nullptr) {
    google::spanner::emulator::backend::ddl::SetOption* option_out = out.add_set_options();
    GOOGLESQL_RETURN_IF_ERROR(TranslateSpillTimespanOption(
        create_locality_group_stmt.ssd_to_hdd_spill_timespan, *option_out));
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateAlterLocalityGroup(
    const AlterLocalityGroupStmt& alter_locality_group_stmt,
    const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::AlterLocalityGroup& out) const {
  if (!options.enable_locality_groups) {
    return UnsupportedTranslationError(
        "<ALTER LOCALITY GROUP> statement is not supported.");
  }
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(alter_locality_group_stmt));
  if (alter_locality_group_stmt.if_exists) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_EXISTS);
  }
  GOOGLESQL_ASSIGN_OR_RETURN(
      std::string locality_group_name,
      GetLocalityGroupName(*alter_locality_group_stmt.locality_group_name,
                           "ALTER LOCALITY GROUP"));
  out.set_locality_group_name(locality_group_name);

  if (alter_locality_group_stmt.storage != nullptr) {
    google::spanner::emulator::backend::ddl::SetOption* option_out =
        out.mutable_set_options()->add_options();
    GOOGLESQL_RETURN_IF_ERROR(
        TranslateStorageOption(alter_locality_group_stmt.storage, *option_out));
  }

  if (alter_locality_group_stmt.ssd_to_hdd_spill_timespan != nullptr) {
    google::spanner::emulator::backend::ddl::SetOption* option_out =
        out.mutable_set_options()->add_options();
    GOOGLESQL_RETURN_IF_ERROR(TranslateSpillTimespanOption(
        alter_locality_group_stmt.ssd_to_hdd_spill_timespan, *option_out));
  }

  return absl::OkStatus();
}

absl::Status
PostgreSQLToSpannerDDLTranslatorImpl::TranslateAlterColumnLocalityGroup(
    const AlterColumnLocalityGroupStmt& alter_column_locality_group_stmt,
    const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::SetColumnOptions& out) const {
  if (!options.enable_locality_groups) {
    return UnsupportedTranslationError(
        "<ALTER TABLE ... SET LOCALITY GROUP> statement is not supported.");
  }
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(alter_column_locality_group_stmt));

  GOOGLESQL_ASSIGN_OR_RETURN(std::string table_name,
                   GetTableName(*alter_column_locality_group_stmt.relation,
                                "ALTER TABLE ALTER COLUMN"));
  google::spanner::emulator::backend::ddl::SetColumnOptions_ColumnPath* column_path =
      out.add_column_path();
  column_path->set_table_name(table_name);
  column_path->set_column_name(alter_column_locality_group_stmt.column);

  google::spanner::emulator::backend::ddl::SetOption* option = out.add_options();
  option->set_option_name("locality_group");
  if (alter_column_locality_group_stmt.locality_group_name->is_null) {
    option->set_null_value(true);
  } else {
    option->set_string_value(
        alter_column_locality_group_stmt.locality_group_name->value);
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::TranslateRenameStatement(
    const RenameStmt& rename_statement, const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::AlterTable& out) const {
  GOOGLESQL_RET_CHECK_EQ(rename_statement.renameType, OBJECT_TABLE);

  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(rename_statement, options));

  if (rename_statement.missing_ok) {
    out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_EXISTS);
  }

  GOOGLESQL_ASSIGN_OR_RETURN(*out.mutable_table_name(),
                   GetTableName(*rename_statement.relation, "RENAME TABLE"));

  *out.mutable_rename_to()->mutable_name() = rename_statement.newname;

  if (rename_statement.addSynonym) {
    *out.mutable_rename_to()->mutable_synonym() = out.table_name();
  }

  return absl::OkStatus();
}

absl::Status
PostgreSQLToSpannerDDLTranslatorImpl::TranslateTableChainedRenameStatement(
    const TableChainedRenameStmt& table_chained_rename_statement,
    const TranslationOptions& options, google::spanner::emulator::backend::ddl::RenameTable& out) const {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(table_chained_rename_statement, options));
  for (TableRenameOp* rename_op :
       StructList<TableRenameOp*>(table_chained_rename_statement.ops)) {
    auto op = out.add_rename_op();
    GOOGLESQL_ASSIGN_OR_RETURN(*op->mutable_from_name(),
                     GetTableName(*rename_op->fromName, "RENAME TABLE"));
    *op->mutable_to_name() = rename_op->toName;
  }
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::Visitor::Visit(
    const RawStmt& raw_statement) {
  // Make sure that if RawStmt structure changes we update the translator.
  AssertPGNodeConsistsOf(raw_statement,
                         FieldTypeChecker<Node*>(raw_statement.stmt),
                         FieldTypeChecker<int>(raw_statement.stmt_location),
                         FieldTypeChecker<int>(raw_statement.stmt_len),
                         FieldTypeChecker<List*>(raw_statement.statementHints));

  // Statement-level query hints are unsupported in DDL statements, but the
  // grammar doesn't differentiate. Check and reject them here.
  if (raw_statement.statementHints != nullptr) {
    return absl::InvalidArgumentError(
        "Statement hints are not supported in DDL.");
  }

  GOOGLESQL_RET_CHECK_EQ(raw_statement.type, T_RawStmt);
  GOOGLESQL_RET_CHECK_NE(raw_statement.stmt, nullptr);

  google::spanner::emulator::backend::ddl::DDLStatement result_statement;

  switch (raw_statement.stmt->type) {
    //LINT.IfChange
    case T_CreatedbStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const CreatedbStmt* statement,
          (DowncastNode<CreatedbStmt, T_CreatedbStmt>(raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateCreateDatabase(
          *statement, *result_statement.mutable_create_database()));

      break;
    }

    case T_CreateStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const CreateStmt* statement,
          (DowncastNode<CreateStmt, T_CreateStmt>(raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateCreateTable(
          *statement, options_, *result_statement.mutable_create_table()));

      break;
    }
    case T_ReindexStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const ReindexStmt* statement,
          (DowncastNode<ReindexStmt, T_ReindexStmt>(raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateReindex(
          *statement, options_,
          *result_statement.mutable_alter_vector_index()));
      break;
    }
    case T_AlterTableStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const AlterTableStmt* statement,
          (DowncastNode<AlterTableStmt, T_AlterTableStmt>(raw_statement.stmt)));

      switch (statement->objtype) {
        case OBJECT_TABLE: {
          GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateAlterTable(
              *statement, options_, *result_statement.mutable_alter_table()));
          break;
        }

        case OBJECT_INDEX: {
          GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateAlterIndex(
              *statement, options_, *result_statement.mutable_alter_index()));
          break;
        }

        default:
          return absl::InvalidArgumentError(
              "Object type is not supported in <ALTER> statement.");
      }
      break;
    }

    case T_DropStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const DropStmt* statement,
          (DowncastNode<DropStmt, T_DropStmt>(raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateDropStatement(
          *statement, options_, result_statement));

      break;
    }

    case T_AlterDatabaseSetStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const AlterDatabaseSetStmt* statement,
          (DowncastNode<AlterDatabaseSetStmt, T_AlterDatabaseSetStmt>(
              raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateAlterDatabase(
          *statement, options_, *result_statement.mutable_alter_database()));

      break;
    }

    case T_IndexStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const IndexStmt* statement,
          (DowncastNode<IndexStmt, T_IndexStmt>(raw_statement.stmt)));
      std::variant<google::spanner::emulator::backend::ddl::CreateIndex, google::spanner::emulator::backend::ddl::CreateVectorIndex>
          create_index_variant;
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateCreateIndex(
          *statement, options_, create_index_variant));
      if (std::holds_alternative<google::spanner::emulator::backend::ddl::CreateIndex>(
              create_index_variant)) {
        *result_statement.mutable_create_index() =
            std::get<google::spanner::emulator::backend::ddl::CreateIndex>(create_index_variant);
      } else {
        *result_statement.mutable_create_vector_index() =
            std::get<google::spanner::emulator::backend::ddl::CreateVectorIndex>(create_index_variant);
      }
      break;
    }

    case T_CreateSchemaStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const CreateSchemaStmt* statement,
          (DowncastNode<CreateSchemaStmt, T_CreateSchemaStmt>(
              raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateCreateSchema(
          *statement, *result_statement.mutable_create_schema()));

      break;
    }

    case T_VacuumStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const VacuumStmt* statement,
          (DowncastNode<VacuumStmt, T_VacuumStmt>(raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateVacuum(
          *statement, options_, *result_statement.mutable_analyze()));

      break;
    }

    case T_ViewStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const ViewStmt* statement,
          (DowncastNode<ViewStmt, T_ViewStmt>(raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateCreateView(
          *statement, options_, *result_statement.mutable_create_function()));

      break;
    }

    case T_CreateFunctionStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(const CreateFunctionStmt* statement,
                       (DowncastNode<CreateFunctionStmt, T_CreateFunctionStmt>(
                           raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateCreateFunction(
          *statement, options_, *result_statement.mutable_create_function()));
      break;
    }

    case T_CreateChangeStreamStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const CreateChangeStreamStmt* statement,
          (DowncastNode<CreateChangeStreamStmt, T_CreateChangeStreamStmt>(
              raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateCreateChangeStream(
          *statement, options_,
          *result_statement.mutable_create_change_stream()));

      break;
    }

    case T_AlterChangeStreamStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const AlterChangeStreamStmt* statement,
          (DowncastNode<AlterChangeStreamStmt, T_AlterChangeStreamStmt>(
              raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateAlterChangeStream(
          *statement, options_,
          *result_statement.mutable_alter_change_stream()));

      break;
    }

    case T_CreatePlacementStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const CreatePlacementStmt* statement,
          (DowncastNode<CreatePlacementStmt, T_CreatePlacementStmt>(
              raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateCreatePlacement(
          *statement, options_, *result_statement.mutable_create_placement()));

      break;
    }

    case T_AlterPlacementStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(const AlterPlacementStmt* statement,
                       (DowncastNode<AlterPlacementStmt, T_AlterPlacementStmt>(
                           raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateAlterPlacement(
          *statement, options_, *result_statement.mutable_alter_placement()));

      break;
    }
    case T_CreateSearchIndexStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const CreateSearchIndexStmt* statement,
          (DowncastNode<CreateSearchIndexStmt, T_CreateSearchIndexStmt>(
              raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateCreateSearchIndex(
          *statement, options_,
          *result_statement.mutable_create_search_index()));
      break;
    }

    case T_CreateLocalityGroupStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const CreateLocalityGroupStmt* statement,
          (DowncastNode<CreateLocalityGroupStmt, T_CreateLocalityGroupStmt>(
              raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateCreateLocalityGroup(
          *statement, options_,
          *result_statement.mutable_create_locality_group()));
      break;
    }

    case T_AlterLocalityGroupStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const AlterLocalityGroupStmt* statement,
          (DowncastNode<AlterLocalityGroupStmt, T_AlterLocalityGroupStmt>(
              raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateAlterLocalityGroup(
          *statement, options_,
          *result_statement.mutable_alter_locality_group()));
      break;
    }

    case T_AlterColumnLocalityGroupStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const AlterColumnLocalityGroupStmt* statement,
          (DowncastNode<AlterColumnLocalityGroupStmt,
                        T_AlterColumnLocalityGroupStmt>(raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateAlterColumnLocalityGroup(
          *statement, options_,
          *result_statement.mutable_set_column_options()));
      break;
    }

    case T_CreateSeqStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const CreateSeqStmt* statement,
          (DowncastNode<CreateSeqStmt, T_CreateSeqStmt>(raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateCreateSequence(
          *statement, options_, *result_statement.mutable_create_sequence()));
      break;
    }

    case T_CreateQueueStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const CreateQueueStmt* statement,
          (DowncastNode<CreateQueueStmt, T_CreateQueueStmt>(
              raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateCreateQueue(
          *statement, options_, *result_statement.mutable_create_queue()));
      break;
    }
    case T_AlterQueueStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const AlterQueueStmt* statement,
          (DowncastNode<AlterQueueStmt, T_AlterQueueStmt>(raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateAlterQueue(
          *statement, options_, *result_statement.mutable_alter_queue()));
      break;
    }

    case T_AlterSeqStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const AlterSeqStmt* statement,
          (DowncastNode<AlterSeqStmt, T_AlterSeqStmt>(raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateAlterSequence(
          *statement, options_, *result_statement.mutable_alter_sequence()));
      break;
    }

    case T_RenameStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const RenameStmt* statement,
          (DowncastNode<RenameStmt, T_RenameStmt>(raw_statement.stmt)));
      if (statement->renameType != ObjectType::OBJECT_TABLE) {
        return ddl_translator_.UnsupportedTranslationError(
            "Only <TABLE> is supported for renaming.");
      }
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateRenameStatement(
          *statement, options_, *result_statement.mutable_alter_table()));

      break;
    }
    case T_TableChainedRenameStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const TableChainedRenameStmt* statement,
          (DowncastNode<TableChainedRenameStmt, T_TableChainedRenameStmt>(
              raw_statement.stmt)));
      GOOGLESQL_RETURN_IF_ERROR(ddl_translator_.TranslateTableChainedRenameStatement(
          *statement, options_, *result_statement.mutable_rename_table()));

      break;
    }
    case T_AlterOwnerStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const AlterOwnerStmt* statement,
          (DowncastNode<AlterOwnerStmt, T_AlterOwnerStmt>(raw_statement.stmt)));
      GOOGLESQL_ASSIGN_OR_RETURN(std::string object_name,
                       internal::ObjectTypeToString(statement->objectType));
      return ddl_translator_.UnsupportedTranslationError(
          absl::StrCat("<ALTER ", object_name, " OWNER> is not supported"));
      break;
    }
    case T_AlterStatsStmt: {
      return ddl_translator_.UnsupportedTranslationError(
          "<ALTER STATISTICS SET STATISTICS> is not supported");
      break;
    }
    case T_AlterObjectSchemaStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const AlterObjectSchemaStmt* statement,
          (DowncastNode<AlterObjectSchemaStmt, T_AlterObjectSchemaStmt>(
              raw_statement.stmt)));
      GOOGLESQL_ASSIGN_OR_RETURN(std::string object_name,
                       internal::ObjectTypeToString(statement->objectType));
      return ddl_translator_.UnsupportedTranslationError(absl::StrCat(
          "<ALTER ", object_name, " SET SCHEMA> is not supported"));
      break;
    }
    case T_AlterObjectDependsStmt: {
      GOOGLESQL_ASSIGN_OR_RETURN(
          const AlterObjectDependsStmt* statement,
          (DowncastNode<AlterObjectDependsStmt, T_AlterObjectDependsStmt>(
              raw_statement.stmt)));
      GOOGLESQL_ASSIGN_OR_RETURN(std::string object_name,
                       internal::ObjectTypeToString(statement->objectType));
      return ddl_translator_.UnsupportedTranslationError(absl::StrCat(
          "<ALTER ", object_name, " ... DEPENDS ON> is not supported."));
      break;
    }
    default:
      return ddl_translator_.UnsupportedTranslationError(
          "Statement is not supported.");
    // LINT.ThenChange(../transformer/forward_query.cc)
  }

  AddStatementToOutput(std::move(result_statement));
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::Visitor::Visit(
    const List& parse_tree) {
  for (const RawStmt* raw_statement : StructList<RawStmt*>(&parse_tree)) {
    GOOGLESQL_RETURN_IF_ERROR(Visit(*raw_statement));
  }

  return absl::OkStatus();
}

absl::StatusOr<google::spanner::emulator::backend::ddl::KeyPartClause::Order>
PostgreSQLToSpannerDDLTranslatorImpl::CreateIndexStatementTranslator::
    ProcessOrdering(const SortByDir& index_elem_ordering,
                    const SortByNulls& index_elem_nulls_ordering,
                    const TranslationOptions& options) const {
  // This is a bit clunky, but ultimately more readable than checking if nulls
  // ordering enabled inside branches
  if (options.enable_nulls_ordering) {
    switch (index_elem_ordering) {
        // Spanner default nulls ordering is reverse to the PostgreSQL. This
        // means
        // that we cannot rely on defaults and have to explicitly set it.
      case SORTBY_DEFAULT:
      case SORTBY_ASC:
        switch (index_elem_nulls_ordering) {
          case SORTBY_NULLS_DEFAULT:
          case SORTBY_NULLS_LAST:
            return google::spanner::emulator::backend::ddl::KeyPartClause::ASC_NULLS_LAST;
          case SORTBY_NULLS_FIRST:
            return google::spanner::emulator::backend::ddl::KeyPartClause::ASC;
          default:
            return UnsupportedTranslationError(
                "NULLS order for index key is not supported in <CREATE INDEX> "
                "statement.");
        }
      case SORTBY_DESC:
        switch (index_elem_nulls_ordering) {
          case SORTBY_NULLS_DEFAULT:
          case SORTBY_NULLS_FIRST:
            return google::spanner::emulator::backend::ddl::KeyPartClause::DESC_NULLS_FIRST;
          case SORTBY_NULLS_LAST:
            return google::spanner::emulator::backend::ddl::KeyPartClause::DESC;
          default:
            return UnsupportedTranslationError(
                "NULLS order for index key is not supported in <CREATE INDEX> "
                "statement.");
        }
      default:
        return UnsupportedTranslationError(
            "Sort order for index key is not supported in <CREATE INDEX> "
            "statement.");
    }
  } else {
    switch (index_elem_ordering) {
        // Default sort order in Spanner is ASC
      case SORTBY_DEFAULT:
      case SORTBY_ASC:
        if (index_elem_nulls_ordering == SORTBY_NULLS_DEFAULT ||
            index_elem_nulls_ordering == SORTBY_NULLS_FIRST) {
          return google::spanner::emulator::backend::ddl::KeyPartClause::ASC;
        }
        return UnsupportedTranslationError(
            "<ASC NULLS LAST> is not supported in <CREATE INDEX> statement.");
      case SORTBY_DESC:
        if (index_elem_nulls_ordering == SORTBY_NULLS_DEFAULT ||
            index_elem_nulls_ordering == SORTBY_NULLS_LAST) {
          return google::spanner::emulator::backend::ddl::KeyPartClause::DESC;
        }
        return UnsupportedTranslationError(
            "<DESC NULLS FIRST> is not supported in <CREATE INDEX> statement.");
      default:
        return UnsupportedTranslationError(
            "Sort order for index key is not supported in <CREATE INDEX> "
            "statement.");
    }
  }
}

namespace {
absl::Status SetBoolOrNullOptionValue(const DefElem& elem,
                                      absl::string_view error_msg,
                                      google::spanner::emulator::backend::ddl::SetOption* set_option) {
  if (elem.arg == nullptr || elem.arg->type != T_String) {
    return absl::InvalidArgumentError(error_msg);
  }
  GOOGLESQL_ASSIGN_OR_RETURN(const String* arg_value,
                   (DowncastNode<String, T_String>(elem.arg)));
  const std::string value = arg_value->sval;
  if (absl::AsciiStrToLower(value) == "null") {
    set_option->set_null_value(true);
  } else if (value == PGConstants::kPgTrueLiteral) {
    set_option->set_bool_value(true);
  } else if (value == PGConstants::kPgFalseLiteral) {
    set_option->set_bool_value(false);
  } else {
    return absl::InvalidArgumentError(error_msg);
  }
  return absl::OkStatus();
}
}  // namespace

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::
    CreateIndexStatementTranslator::TranslateVectorIndexOptions(
        const IndexStmt& create_index_statement,
        google::spanner::emulator::backend::ddl::CreateVectorIndex& create_vector_index) {
  List* opts = create_index_statement.options;
  std::set<std::string> valid_options = {
      "distance_type", "tree_depth", "num_leaves", "num_branches",
      "disable_search",
  };
  absl::flat_hash_set<std::string> seen_options;
  for (int i = 0; i < list_length(opts); ++i) {
    DefElem* elem = ::postgres_translator::internal::PostgresCastNode(
        DefElem, opts->elements[i].ptr_value);
    std::string name = absl::AsciiStrToLower(elem->defname);
    if (!valid_options.contains(name)) {
      return absl::InvalidArgumentError(absl::Substitute(
          "Failed to provide valid option name for '$0' for vector indexes in "
          "<CREATE INDEX> statement.",
          elem->defname));
    }
    if (!seen_options.insert(name).second) {
      return absl::InvalidArgumentError(absl::Substitute(
          "Contains duplicate vector index option '$0' in <CREATE INDEX> "
          "statement.",
          elem->defname));
    }

    ::google::spanner::emulator::backend::ddl::SetOption* set_option =
        create_vector_index.add_set_options();
    set_option->set_option_name(name);

    if (name == "distance_type") {
      if (elem->arg->type != T_String) {
        return absl::InvalidArgumentError(absl::Substitute(
            "Failed to provide option value of type string for '$0' "
            "for vector indexes in "
            "<CREATE INDEX> statement.",
            elem->defname));
      }
      GOOGLESQL_ASSIGN_OR_RETURN(const String* arg_value,
                       (DowncastNode<String, T_String>(elem->arg)));
      std::string value = absl::AsciiStrToUpper(arg_value->sval);
      std::set<std::string> valid_distance_types = {"DOT_PRODUCT", "COSINE",
                                                    "EUCLIDEAN"};
      if (!valid_distance_types.contains(value)) {
        return absl::InvalidArgumentError(
            absl::Substitute("Failed to provide valid option value for '$0' "
                             "for vector indexes in "
                             "<CREATE INDEX> statement.",
                             elem->defname));
      }
      set_option->set_string_value(value);
    } else if (name == "disable_search"
    ) {
      const std::string value_error_msg = absl::Substitute(
          "Unsupported option value in vector index option '$0' in "
          "<CREATE INDEX> statement.",
          name);
      GOOGLESQL_RETURN_IF_ERROR(
          SetBoolOrNullOptionValue(*elem, value_error_msg, set_option));
    } else {
      GOOGLESQL_ASSIGN_OR_RETURN(int64_t value, CheckedPgDefGetInt64(elem));
      set_option->set_int64_value(value);
    }
  }

  return absl::OkStatus();
}

absl::StatusOr<google::spanner::emulator::backend::ddl::CreateVectorIndex>
PostgreSQLToSpannerDDLTranslatorImpl::CreateIndexStatementTranslator::
    TranslateVectorIndex(const IndexStmt& create_index_statement,
                         const TranslationOptions& options) {
  if (!options.enable_vector_index) {
    return UnsupportedTranslationError(
        "Vector indexes are not supported in <CREATE INDEX> statement.");
  }
  google::spanner::emulator::backend::ddl::CreateVectorIndex create_vector_index;

  GOOGLESQL_ASSIGN_OR_RETURN(std::string table_name,
                   ddl_translator_.GetTableName(
                       *create_index_statement.relation, "CREATE INDEX"));

  create_vector_index.set_index_name(create_index_statement.idxname);
  create_vector_index.set_index_base_name(table_name);

  // Process key column
  if (create_index_statement.indexParams->length != 1) {
    return UnsupportedTranslationError(
        "Only one key column is supported for vector indexes in <CREATE INDEX> "
        "statement.");
  }
  auto key_list = StructList<IndexElem*>(create_index_statement.indexParams);
  IndexElem* index_elem = *key_list.begin();

  if (index_elem->ordering != SORTBY_DEFAULT) {
    return UnsupportedTranslationError(
        "Sort order is not supported for vector index key in <CREATE INDEX> "
        "statement.");
  }

  google::spanner::emulator::backend::ddl::KeyPartClause::Order ordering;
  GOOGLESQL_ASSIGN_OR_RETURN(absl::string_view key_name,
                   TranslateIndexElem(*index_elem, ordering, options_));
  google::spanner::emulator::backend::ddl::KeyPartClause* key_part = create_vector_index.add_key();
  key_part->set_key_name(key_name);

  // Process INCLUDE columns that are translated into STORED columns
  for (IndexElem* index_elem :
       StructList<IndexElem*>(create_index_statement.indexIncludingParams)) {
    google::spanner::emulator::backend::ddl::KeyPartClause::Order ordering;
    GOOGLESQL_ASSIGN_OR_RETURN(absl::string_view key_name,
                     TranslateIndexElem(*index_elem, ordering, options_));
    google::spanner::emulator::backend::ddl::StoredColumnDefinition* stored_column =
        create_vector_index.add_stored_column_definition();
    stored_column->set_name(key_name);
  }

  GOOGLESQL_RETURN_IF_ERROR(ProcessLocalityGroup(create_index_statement,
                                       create_vector_index, options));

  GOOGLESQL_RETURN_IF_ERROR(
      TranslateVectorIndexOptions(create_index_statement, create_vector_index));

  if (create_index_statement.whereClause != nullptr) {
    GOOGLESQL_RETURN_IF_ERROR(TranslateWhereNode(create_index_statement.whereClause,
                                       &null_filtered_columns_,
                                       "CREATE INDEX"));
  }

  for (absl::string_view key_name : null_filtered_columns_) {
    create_vector_index.add_null_filtered_column(key_name);
  }

  return create_vector_index;
}

absl::StatusOr<google::spanner::emulator::backend::ddl::CreateIndex> PostgreSQLToSpannerDDLTranslatorImpl::
    CreateIndexStatementTranslator::TranslateCreateIndex(
        const IndexStmt& create_index_statement,
        const TranslationOptions& options) {
  google::spanner::emulator::backend::ddl::CreateIndex create_index_out;

  if (create_index_statement.nulls_not_distinct) {
    return UnsupportedTranslationError(
        "<NULLS NOT DISTINCT> is not supported in <CREATE INDEX> statement.");
  }

  create_index_out.set_unique(create_index_statement.unique);

  GOOGLESQL_ASSIGN_OR_RETURN(std::string table_name,
                   ddl_translator_.GetTableName(
                       *create_index_statement.relation, "CREATE INDEX"));
  create_index_out.set_index_base_name(table_name);
  if (create_index_statement.relation->schemaname != nullptr &&
      strcmp(create_index_statement.relation->schemaname, "public") != 0) {
    create_index_out.set_index_name(
        absl::Substitute("$0.$1", create_index_statement.relation->schemaname,
                         create_index_statement.idxname));
  } else {
    create_index_out.set_index_name(create_index_statement.idxname);
  }
  bool has_hash_partition_key = false;
  // Process key columns
  for (IndexElem* index_elem :
       StructList<IndexElem*>(create_index_statement.indexParams)) {
    google::spanner::emulator::backend::ddl::KeyPartClause::Order ordering;
    GOOGLESQL_ASSIGN_OR_RETURN(absl::string_view key_name,
                     TranslateIndexElem(*index_elem, ordering, options_));
    google::spanner::emulator::backend::ddl::KeyPartClause* key_part = create_index_out.add_key();
    key_part->set_key_name(key_name);
    key_part->set_order(ordering);

    if (index_elem->expr != nullptr) {
      google::spanner::emulator::backend::ddl::KeyPartClause::Expression* expression_index =
          key_part->mutable_expression_index();

      google::spanner::emulator::backend::ddl::SQLExpressionOrigin* expression_origin =
          expression_index->mutable_expression_origin();
      expression_origin->set_original_expression(index_elem->expr_string);
    }

    // UNIQUE indexes should have all the keys as null filtered to account for
    // PG treating NULLs as not equal
    if (create_index_statement.unique) {
      null_filtered_columns_.insert(key_name);
    }
  }

  // Process INCLUDE columns that are translated into STORED columns
  for (IndexElem* index_elem :
       StructList<IndexElem*>(create_index_statement.indexIncludingParams)) {
    google::spanner::emulator::backend::ddl::KeyPartClause::Order ordering;
    GOOGLESQL_ASSIGN_OR_RETURN(absl::string_view key_name,
                     TranslateIndexElem(*index_elem, ordering, options_));
    google::spanner::emulator::backend::ddl::StoredColumnDefinition* stored_column =
        create_index_out.add_stored_column_definition();
    stored_column->set_name(key_name);
  }

  if (create_index_statement.whereClause != nullptr) {
    GOOGLESQL_RETURN_IF_ERROR(TranslateWhereNode(create_index_statement.whereClause,
                                       &null_filtered_columns_,
                                       "CREATE INDEX"));
  }

  for (absl::string_view key_name : null_filtered_columns_) {
    create_index_out.add_null_filtered_column(key_name);
  }

  if (create_index_statement.interleavespec != nullptr) {
    GOOGLESQL_RETURN_IF_ERROR(
        CheckInterleaveInParserOutput(create_index_statement.interleavespec));
    GOOGLESQL_ASSIGN_OR_RETURN(std::string relname, ddl_translator_.GetTableName(
        *create_index_statement.interleavespec->parent, "INTERLEAVE"));
    create_index_out.set_interleave_in_table(relname);
  }

  GOOGLESQL_RETURN_IF_ERROR(
      ProcessLocalityGroup(create_index_statement, create_index_out, options));
  GOOGLESQL_RETURN_IF_ERROR(
      ProcessColumnarPolicy(create_index_statement, create_index_out, options));

  if (create_index_statement.if_not_exists && options.enable_if_not_exists) {
    create_index_out.set_existence_modifier(google::spanner::emulator::backend::ddl::IF_NOT_EXISTS);
  }

  return create_index_out;
}

absl::Status
PostgreSQLToSpannerDDLTranslatorImpl::CreateIndexStatementTranslator::Translate(
    const IndexStmt& create_index_statement,
    std::variant<google::spanner::emulator::backend::ddl::CreateIndex, google::spanner::emulator::backend::ddl::CreateVectorIndex>&
        create_index_out,
    const TranslationOptions& options) {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(create_index_statement, options));

  if (strcmp(create_index_statement.accessMethod, VECTOR_INDEX_TYPE) == 0) {
    GOOGLESQL_ASSIGN_OR_RETURN(create_index_out,
                     TranslateVectorIndex(create_index_statement, options));
  } else {
    GOOGLESQL_ASSIGN_OR_RETURN(create_index_out,
                     TranslateCreateIndex(create_index_statement, options));
  }

  return absl::OkStatus();
}

absl::Status
PostgreSQLToSpannerDDLTranslatorImpl::CreateIndexStatementTranslator::Translate(
    const AlterTableStmt& alter_index_statement,
    google::spanner::emulator::backend::ddl::AlterIndex& out) {
  // alter_index_statement has been verified
  GOOGLESQL_RET_CHECK_EQ(list_length(alter_index_statement.cmds), 1);
  GOOGLESQL_ASSIGN_OR_RETURN(const AlterTableCmd* first_cmd,
                   (GetListItemAsNode<AlterTableCmd, T_AlterTableCmd>(
                       alter_index_statement.cmds, 0)));
  GOOGLESQL_ASSIGN_OR_RETURN(std::string relname,
                   ddl_translator_.GetTableName(*alter_index_statement.relation,
                                                "ALTER INDEX"));

  out.set_index_name(relname);
  switch (first_cmd->subtype) {
    case AT_AddIndexIncludeColumn: {
      *out.mutable_add_stored_column()->mutable_column_name() = first_cmd->name;
      break;
    }
    case AT_DropIndexIncludeColumn: {
      *out.mutable_drop_stored_column() = first_cmd->name;
      break;
    }
    case AT_SetLocalityGroup: {
      google::spanner::emulator::backend::ddl::SetOption* set_option =
          out.mutable_set_options()->add_options();
      set_option->set_option_name("locality_group");
      if (first_cmd->locality_group_name->is_null) {
        set_option->set_null_value(true);
      } else {
        set_option->set_string_value(first_cmd->locality_group_name->value);
      }
      break;
    }
    case AT_SetColumnarPolicy: {
      google::spanner::emulator::backend::ddl::SetOption* set_option =
          out.mutable_set_options()->add_options();
      set_option->set_option_name("columnar_policy");
      if (first_cmd->columnar_policy_name->is_null) {
        set_option->set_null_value(true);
      } else {
        set_option->set_string_value(first_cmd->columnar_policy_name->value);
      }
      break;
    }
    default:
      return UnsupportedTranslationError(
          "<ALTER INDEX> only supports actions to add or drop an include "
          "column, or to set the locality group.");
  }

  return absl::OkStatus();
}

absl::StatusOr<absl::string_view> PostgreSQLToSpannerDDLTranslatorImpl::
    CreateIndexStatementTranslator::TranslateIndexElem(
        const IndexElem& index_elem,
        google::spanner::emulator::backend::ddl::KeyPartClause::Order& ordering,
        const TranslationOptions& options) {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(index_elem));

  GOOGLESQL_ASSIGN_OR_RETURN(
      ordering,
      ProcessOrdering(index_elem.ordering, index_elem.nulls_ordering, options));

  return (index_elem.expr == nullptr) ? index_elem.name
                                      : index_elem.expr_string;
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::
    CreateIndexStatementTranslator::TranslateBoolExpr(
        const BoolExpr* bool_expr,
        std::set<absl::string_view>* null_filtered_columns,
        absl::string_view parent_statement) {
  GOOGLESQL_RET_CHECK_NE(bool_expr, nullptr);
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(*bool_expr));

  // Only support conjunction of <column IS NOT NULL> expressions using <AND>
  if (bool_expr->boolop != AND_EXPR) {
    return WhereClauseTranslationError(parent_statement);
  }

  for (Node* node : StructList<Node*>(bool_expr->args)) {
    GOOGLESQL_RETURN_IF_ERROR(
        TranslateWhereNode(node, null_filtered_columns, parent_statement));
  }

  return absl::OkStatus();
}

absl::StatusOr<absl::string_view> PostgreSQLToSpannerDDLTranslatorImpl::
    CreateIndexStatementTranslator::GetColumnName(
        const NullTest& null_test, absl::string_view parent_statement) const {
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(null_test));

  const Expr* column_expr = null_test.arg;
  if (nodeTag(column_expr) != T_ColumnRef) {
    return WhereClauseTranslationError(parent_statement);
  }

  GOOGLESQL_ASSIGN_OR_RETURN(const ColumnRef* column_ref,
                   (DowncastNode<ColumnRef, T_ColumnRef, Expr>(column_expr)));
  const List* column_list = column_ref->fields;
  if (list_length(column_list) != 1) {
    return WhereClauseTranslationError(parent_statement);
  }

  GOOGLESQL_ASSIGN_OR_RETURN(const String* value,
                   (SingleItemListAsNode<String, T_String>(column_list)));
  const char* column_name = value->sval;
  GOOGLESQL_RET_CHECK(column_name && *column_name != '\0');

  return column_name;
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::
    CreateIndexStatementTranslator::TranslateNullTest(
        const NullTest* null_test,
        std::set<absl::string_view>* null_filtered_columns,
        absl::string_view parent_statement) {
  GOOGLESQL_RET_CHECK_NE(null_test, nullptr);
  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(*null_test));

  // Only support IS_NOT_NULL
  if (null_test->nulltesttype != IS_NOT_NULL) {
    return WhereClauseTranslationError(parent_statement);
  }

  GOOGLESQL_ASSIGN_OR_RETURN(absl::string_view column_name,
                   GetColumnName(*null_test, parent_statement));
  null_filtered_columns->insert(column_name);

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::
    CreateIndexStatementTranslator::CheckInterleaveInParserOutput(
        const InterleaveSpec* pg_interleave) const {
  GOOGLESQL_RET_CHECK_NE(pg_interleave, nullptr);

  GOOGLESQL_RETURN_IF_ERROR(ValidateParseTreeNode(*pg_interleave, "CREATE INDEX"));

  GOOGLESQL_ASSIGN_OR_RETURN(google::spanner::emulator::backend::ddl::InterleaveClause::Type type,
                   GetInterleaveClauseType(pg_interleave->interleavetype));

  switch (type) {
    case google::spanner::emulator::backend::ddl::InterleaveClause::IN_PARENT: {
      return UnsupportedTranslationError(
          "<INTERLEAVE IN PARENT> clause is not supported for index, Consider "
          "using <INTERLEAVE IN>.");
      break;
    }
    case google::spanner::emulator::backend::ddl::InterleaveClause::IN: {
      break;
    }
    default:
      // Should never get here
      GOOGLESQL_RET_CHECK_FAIL() << "Unknown interleave type.";
  }

  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::
    CreateIndexStatementTranslator::TranslateWhereNode(
        const Node* node, std::set<absl::string_view>* null_filtered_columns,
        absl::string_view parent_statement) {
  GOOGLESQL_RET_CHECK_NE(node, nullptr);

  switch (nodeTag(node)) {
    case T_BoolExpr: {
      GOOGLESQL_ASSIGN_OR_RETURN(const BoolExpr* bool_expr,
                       (DowncastNode<BoolExpr, T_BoolExpr>(node)));
      GOOGLESQL_RETURN_IF_ERROR(TranslateBoolExpr(bool_expr, null_filtered_columns,
                                        parent_statement));
      break;
    }
    case T_NullTest: {
      GOOGLESQL_ASSIGN_OR_RETURN(const NullTest* null_test,
                       (DowncastNode<NullTest, T_NullTest>(node)));
      GOOGLESQL_RETURN_IF_ERROR(TranslateNullTest(null_test, null_filtered_columns,
                                        parent_statement));
      break;
    }
    default:
      return WhereClauseTranslationError(parent_statement);
  }
  return absl::OkStatus();
}

absl::Status PostgreSQLToSpannerDDLTranslatorImpl::Translate(
    const interfaces::ParserOutput& parser_output,
    const TranslationOptions& options,
    google::spanner::emulator::backend::ddl::DDLStatementList& out_statements) const {
  Visitor visitor(*this, options, out_statements);

  const List* parse_tree = parser_output.parse_tree();
  GOOGLESQL_RET_CHECK_NE(parse_tree, nullptr);
  return visitor.Visit(*parse_tree);
}

}  // namespace

absl::StatusOr<std::unique_ptr<PostgreSQLToSpannerDDLTranslator>>
CreatePostgreSQLToSpannerDDLTranslator() {
  return std::make_unique<PostgreSQLToSpannerDDLTranslatorImpl>();
}

}  // namespace postgres_translator::spangres
