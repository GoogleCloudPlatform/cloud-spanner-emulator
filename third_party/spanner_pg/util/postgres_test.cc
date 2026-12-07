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

#include "third_party/spanner_pg/util/postgres.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "googlesql/base/testing/status_matchers.h"
#include "third_party/spanner_pg/bootstrap_catalog/bootstrap_catalog.h"
#include "third_party/spanner_pg/postgres_includes/all.h"
#include "third_party/spanner_pg/src/backend/catalog/pg_namespace_d.h"
#include "third_party/spanner_pg/src/backend/catalog/pg_type_d.h"

namespace postgres_translator::internal {
namespace {

TEST(PostgresUtilsTest, ArrayUnnestProcOid) {
  // Verify that the returned OID maps to the expected proc.
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(Oid array_unnest_oid, GetArrayUnnestProcOid());
  GOOGLESQL_ASSERT_OK_AND_ASSIGN(
      const PgProcData* proc_proto,
      PgBootstrapCatalog::Default()->GetProcProto(array_unnest_oid));
  EXPECT_EQ(proc_proto->pronamespace(), PG_CATALOG_NAMESPACE);
  EXPECT_EQ(proc_proto->proname(), "unnest");
  EXPECT_EQ(proc_proto->proargtypes(0), ANYARRAYOID);
  EXPECT_EQ(proc_proto->proargtypes().size(), 1);  // Single arg.
  EXPECT_EQ(proc_proto->prorettype(), ANYELEMENTOID);
}

TEST(PostgresUtilsTest, JsonExprNodesAreRecognizedAsExpr) {
  JsonIsPredicate is_json{};
  is_json.type = T_JsonIsPredicate;
  EXPECT_TRUE(IsExpr(*PostgresCastToNode(&is_json)));
  EXPECT_EQ(PostgresCastToExpr(&is_json), reinterpret_cast<Expr*>(&is_json));
  EXPECT_EQ(PostgresConstCastToExpr(&is_json),
            reinterpret_cast<const Expr*>(&is_json));

  JsonConstructorExpr ctor{};
  ctor.xpr.type = T_JsonConstructorExpr;
  EXPECT_TRUE(IsExpr(*PostgresCastToNode(&ctor)));
  EXPECT_EQ(PostgresCastToExpr(&ctor), &ctor.xpr);
  EXPECT_EQ(PostgresConstCastToExpr(&ctor), &ctor.xpr);

  JsonValueExpr val{};
  val.type = T_JsonValueExpr;
  EXPECT_TRUE(IsExpr(*PostgresCastToNode(&val)));
  EXPECT_EQ(PostgresCastToExpr(&val), reinterpret_cast<Expr*>(&val));
  EXPECT_EQ(PostgresConstCastToExpr(&val), reinterpret_cast<const Expr*>(&val));
}

}  // namespace
}  // namespace postgres_translator::internal
