/*-------------------------------------------------------------------------
 *
 * readfuncs.c
 *	  Reader functions for Postgres tree nodes.
 *
 * Portions Copyright (c) 1996-2023, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 *
 * IDENTIFICATION
 *	  src/backend/nodes/readfuncs.c
 *
 * NOTES
 *	  Parse location fields are written out by outfuncs.c, but only for
 *	  debugging use.  When reading a location field, we normally discard
 *	  the stored value and set the location field to -1 (ie, "unknown").
 *	  This is because nodes coming from a stored rule should not be thought
 *	  to have a known location in the current query's text.
 *
 *	  However, if restore_location_fields is true, we do restore location
 *	  fields from the string.  This is currently intended only for use by the
 *	  WRITE_READ_PARSE_PLAN_TREES test code, which doesn't want to cause
 *	  any change in the node contents.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <math.h>

#include "miscadmin.h"
#include "nodes/bitmapset.h"
/* SPANGRES BEGIN */
#include "nodes/pg_list.h"
/* SPANGRES END */
#include "nodes/readfuncs.h"
/* SPANGRES BEGIN */
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "varatt.h"
/* SPANGRES END */

/*
 * Macros to simplify reading of different kinds of fields.  Use these
 * wherever possible to reduce the chance for silly typos.  Note that these
 * hard-wire conventions about the names of the local variables in a Read
 * routine.
 */

/* Macros for declaring appropriate local variables */

/* A few guys need only local_node */
#define READ_LOCALS_NO_FIELDS(nodeTypeName) \
	nodeTypeName *local_node = makeNode(nodeTypeName)

/* And a few guys need only the pg_strtok support fields */
#define READ_TEMP_LOCALS()	\
	const char *token;		\
	int			length

/* ... but most need both */
#define READ_LOCALS(nodeTypeName)			\
	READ_LOCALS_NO_FIELDS(nodeTypeName);	\
	READ_TEMP_LOCALS()

/* SPANGRES BEGIN */
static inline const char *
pg_strtok_or_error(int *length)
{
	const char *token = pg_strtok(length);

	if (token == NULL)
		elog(ERROR, "unexpected end of node string");
	return token;
}

static inline int
checked_list_length(const void *node)
{
	if (node == NULL)
		return 0;
	if (!IsA(node, List) && !IsA(node, IntList) &&
		!IsA(node, OidList) && !IsA(node, XidList))
		elog(ERROR, "expected List node, got %d", (int) nodeTag(node));
	return list_length((const List *) node);
}

/* Read an integer field (anything written as ":fldname %d") */
#define READ_INT_FIELD(fldname) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	token = pg_strtok_or_error(&length);	/* get field value */ \
	local_node->fldname = atoi(token)

/* Read an unsigned integer field (anything written as ":fldname %u") */
#define READ_UINT_FIELD(fldname) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	token = pg_strtok_or_error(&length);	/* get field value */ \
	local_node->fldname = atoui(token)

/* Read an unsigned integer field (anything written using UINT64_FORMAT) */
#define READ_UINT64_FIELD(fldname) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	token = pg_strtok_or_error(&length);	/* get field value */ \
	local_node->fldname = strtou64(token, NULL, 10)

/* Read a long integer field (anything written as ":fldname %ld") */
#define READ_LONG_FIELD(fldname) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	token = pg_strtok_or_error(&length);	/* get field value */ \
	local_node->fldname = atol(token)

/* Read an OID field (don't hard-wire assumption that OID is same as uint) */
#define READ_OID_FIELD(fldname) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	token = pg_strtok_or_error(&length);	/* get field value */ \
	local_node->fldname = atooid(token)

/* Read a char field (ie, one ascii character) */
#define READ_CHAR_FIELD(fldname) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	token = pg_strtok_or_error(&length);	/* get field value */ \
	/* avoid overhead of calling debackslash() for one char */ \
	local_node->fldname = (length == 0) ? '\0' : (token[0] == '\\' ? token[1] : token[0])

/* Read an enumerated-type field that was written as an integer code */
#define READ_ENUM_FIELD(fldname, enumtype) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	token = pg_strtok_or_error(&length);	/* get field value */ \
	local_node->fldname = (enumtype) atoi(token)

/* Read a float field */
#define READ_FLOAT_FIELD(fldname) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	token = pg_strtok_or_error(&length);	/* get field value */ \
	local_node->fldname = atof(token)

/* Read a boolean field */
#define READ_BOOL_FIELD(fldname) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	token = pg_strtok_or_error(&length);	/* get field value */ \
	local_node->fldname = strtobool(token)

/* Read a character-string field */
#define READ_STRING_FIELD(fldname) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	token = pg_strtok_or_error(&length);	/* get field value */ \
	local_node->fldname = nullable_string(token, length)

/* Read a parse location field (and possibly throw away the value) */
#ifdef WRITE_READ_PARSE_PLAN_TREES
#define READ_LOCATION_FIELD(fldname) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	token = pg_strtok_or_error(&length);	/* get field value */ \
	local_node->fldname = restore_location_fields ? atoi(token) : -1
#else
#define READ_LOCATION_FIELD(fldname) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	token = pg_strtok_or_error(&length);	/* get field value */ \
	(void) token;				/* in case not used elsewhere */ \
	local_node->fldname = atoi(token)
#endif

/* Read a Node field */
#define READ_NODE_FIELD(fldname) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	(void) token;				/* in case not used elsewhere */ \
	local_node->fldname = nodeRead(NULL, 0)

static inline void *
castTypedNodeImpl(NodeTag expected_type, void *ptr)
{
	if (unlikely(ptr != NULL && nodeTag(ptr) != expected_type))
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg_internal("unexpected node type: expected %d, got %d",
								 (int) expected_type, (int) nodeTag(ptr))));
	return ptr;
}

/* Read a Node field of a specific concrete NodeTag */
#define READ_TYPED_NODE_FIELD(fldname, nodetype) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	(void) token;				/* in case not used elsewhere */ \
	local_node->fldname = (nodetype *) castTypedNodeImpl(T_##nodetype, nodeRead(NULL, 0))

static inline struct List *
castTypedListImpl(NodeTag expected_type, void *ptr)
{
	if (unlikely(ptr != NULL && nodeTag(ptr) != expected_type))
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg_internal("unexpected node type for List: expected %d, got %d",
								 (int) expected_type, (int) nodeTag(ptr))));
	return (struct List *) ptr;
}

static inline struct List *
castGroupingSetContentListImpl(bool allow_int_list, void *ptr)
{
	if (unlikely(ptr != NULL && !IsA(ptr, List) &&
				 !(allow_int_list && IsA(ptr, IntList))))
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg_internal("unexpected node type for List: got %d",
								 (int) nodeTag(ptr))));
	return (struct List *) ptr;
}

/* Read a pointer List field (T_List) */
#define READ_LIST_FIELD(fldname) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	(void) token;				/* in case not used elsewhere */ \
	local_node->fldname = castTypedListImpl(T_List, nodeRead(NULL, 0))

/* Read an integer List field (T_IntList) */
#define READ_INT_LIST_FIELD(fldname) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	(void) token;				/* in case not used elsewhere */ \
	local_node->fldname = castTypedListImpl(T_IntList, nodeRead(NULL, 0))

/* Read an OID List field (T_OidList) */
#define READ_OID_LIST_FIELD(fldname) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	(void) token;				/* in case not used elsewhere */ \
	local_node->fldname = castTypedListImpl(T_OidList, nodeRead(NULL, 0))

/* Read a GroupingSet.content field (T_List, or T_IntList when SIMPLE) */
#define READ_GROUPING_SET_CONTENT_FIELD(fldname) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	(void) token;				/* in case not used elsewhere */ \
	local_node->fldname = castGroupingSetContentListImpl(local_node->kind == GROUPING_SET_SIMPLE, nodeRead(NULL, 0))

/* Read a bitmapset field */
#define READ_BITMAPSET_FIELD(fldname) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	(void) token;				/* in case not used elsewhere */ \
	local_node->fldname = _readBitmapset()

/* Read an attribute number array */
#define READ_ATTRNUMBER_ARRAY(fldname, len) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	local_node->fldname = readAttrNumberCols(len)

/* Read an oid array */
#define READ_OID_ARRAY(fldname, len) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	local_node->fldname = readOidCols(len)

/* Read an int array */
#define READ_INT_ARRAY(fldname, len) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	local_node->fldname = readIntCols(len)

/* Read a bool array */
#define READ_BOOL_ARRAY(fldname, len) \
	token = pg_strtok_or_error(&length);	/* skip :fldname */ \
	local_node->fldname = readBoolCols(len)
/* SPANGRES END */

/* Routine exit */
#define READ_DONE() \
	return local_node


/*
 * NOTE: use atoi() to read values written with %d, or atoui() to read
 * values written with %u in outfuncs.c.  An exception is OID values,
 * for which use atooid().  (As of 7.1, outfuncs.c writes OIDs as %u,
 * but this will probably change in the future.)
 */
#define atoui(x)  ((unsigned int) strtoul((x), NULL, 10))

#define strtobool(x)  ((*(x) == 't') ? true : false)

static char *
nullable_string(const char *token, int length)
{
	/* outToken emits <> for NULL, and pg_strtok makes that an empty string */
	if (length == 0)
		return NULL;
	/* outToken emits "" for empty string */
	if (length == 2 && token[0] == '"' && token[1] == '"')
		return pstrdup("");
	/* otherwise, we must remove protective backslashes added by outToken */
	return debackslash(token, length);
}


/*
 * _readBitmapset
 *
 * Note: this code is used in contexts where we know that a Bitmapset
 * is expected.  There is equivalent code in nodeRead() that can read a
 * Bitmapset when we come across one in other contexts.
 */
static Bitmapset *
_readBitmapset(void)
{
	Bitmapset  *result = NULL;

	READ_TEMP_LOCALS();

	token = pg_strtok(&length);
	if (token == NULL)
		elog(ERROR, "incomplete Bitmapset structure");
	if (length != 1 || token[0] != '(')
		/* SPANGRES BEGIN */
		elog(ERROR, "unrecognized token: \"%.*s\"",
			 Min(length, PG_STRTOK_ERRMSG_MAXLEN), token);
		/* SPANGRES END */

	token = pg_strtok(&length);
	if (token == NULL)
		elog(ERROR, "incomplete Bitmapset structure");
	if (length != 1 || token[0] != 'b')
		/* SPANGRES BEGIN */
		elog(ERROR, "unrecognized token: \"%.*s\"",
			 Min(length, PG_STRTOK_ERRMSG_MAXLEN), token);
		/* SPANGRES END */

	for (;;)
	{
		int			val;
		char	   *endptr;

		token = pg_strtok(&length);
		if (token == NULL)
			elog(ERROR, "unterminated Bitmapset structure");
		if (length == 1 && token[0] == ')')
			break;
		val = (int) strtol(token, &endptr, 10);
		if (endptr != token + length)
			/* SPANGRES BEGIN */
			elog(ERROR, "unrecognized integer: \"%.*s\"",
				 Min(length, PG_STRTOK_ERRMSG_MAXLEN), token);
			/* SPANGRES END */
		result = bms_add_member(result, val);
	}

	return result;
}

/*
 * We export this function for use by extensions that define extensible nodes.
 * That's somewhat historical, though, because calling nodeRead() will work.
 */
Bitmapset *
readBitmapset(void)
{
	return _readBitmapset();
}

#include "readfuncs.funcs.c"

/* SPANGRES BEGIN */
static Datum readDatumInternal(bool typbyval, Size *out_length);
/* SPANGRES END */

/*
 * _readConst
 */
static Const *
_readConst(void)
{
	READ_LOCALS(Const);

	READ_OID_FIELD(consttype);
	READ_INT_FIELD(consttypmod);
	READ_OID_FIELD(constcollid);
	READ_INT_FIELD(constlen);
	READ_BOOL_FIELD(constbyval);
	READ_BOOL_FIELD(constisnull);
	READ_LOCATION_FIELD(location);

	/* SPANGRES BEGIN */
	token = pg_strtok_or_error(&length); /* skip :constvalue */
	if (local_node->constisnull)
		token = pg_strtok_or_error(&length); /* skip "<>" */
	/* SPANGRES END */
	else
	/* SPANGRES BEGIN */
	{
		int16		typlen;
		bool		typbyval;
		char		typalign;
		Size		datum_length = 0;

		get_typlenbyvalalign(local_node->consttype,
							 &typlen, &typbyval, &typalign);
		if (local_node->constbyval != typbyval ||
			local_node->constlen != (int) typlen)
			elog(ERROR,
				 "Const metadata (constlen=%d, constbyval=%d) does not match type %u (typlen=%d, typbyval=%d)",
				 local_node->constlen, (int) local_node->constbyval,
				 local_node->consttype, (int) typlen, (int) typbyval);

		local_node->constvalue = readDatumInternal(local_node->constbyval,
												   &datum_length);
		if (local_node->constlen > 0)
		{
			if (datum_length != (Size) local_node->constlen)
				elog(ERROR, "datum length %zu does not match constlen %d",
					 datum_length, local_node->constlen);
		}
		else if (local_node->constlen == -1)
		{
			struct varlena *v =
				(struct varlena *) DatumGetPointer(local_node->constvalue);

			if (datum_length < VARHDRSZ || VARATT_IS_EXTENDED(v))
				elog(ERROR, "invalid varlena datum in Const");
			if ((Size) VARSIZE(v) != datum_length)
				elog(ERROR,
					 "varlena header size %zu does not match datum length %zu",
					 (Size) VARSIZE(v), datum_length);
		}
		else if (local_node->constlen == -2)
		{
			const char *str = DatumGetCString(local_node->constvalue);

			if (datum_length < 1 ||
				strnlen(str, datum_length) + 1 != datum_length)
				elog(ERROR, "invalid cstring datum length %zu", datum_length);
		}
	}
	/* SPANGRES END */

	READ_DONE();
}

static BoolExpr *
_readBoolExpr(void)
{
	READ_LOCALS(BoolExpr);

	/* do-it-yourself enum representation */
	/* SPANGRES BEGIN */
	token = pg_strtok_or_error(&length); /* skip :boolop */
	token = pg_strtok_or_error(&length); /* get field value */
	/* SPANGRES END */
	if (length == 3 && strncmp(token, "and", 3) == 0)
		local_node->boolop = AND_EXPR;
	else if (length == 2 && strncmp(token, "or", 2) == 0)
		local_node->boolop = OR_EXPR;
	else if (length == 3 && strncmp(token, "not", 3) == 0)
		local_node->boolop = NOT_EXPR;
	else
		/* SPANGRES BEGIN */
		elog(ERROR, "unrecognized boolop \"%.*s\"",
			 Min(length, PG_STRTOK_ERRMSG_MAXLEN), token);
		/* SPANGRES END */

	/* SPANGRES BEGIN */
	READ_LIST_FIELD(args);
	/* SPANGRES END */
	READ_LOCATION_FIELD(location);

	READ_DONE();
}

static A_Const *
_readA_Const(void)
{
	READ_LOCALS(A_Const);

	/* We expect either NULL or :val here */
	/* SPANGRES BEGIN */
	token = pg_strtok_or_error(&length);
	/* SPANGRES END */
	if (length == 4 && strncmp(token, "NULL", 4) == 0)
		local_node->isnull = true;
	else
	{
		union ValUnion *tmp = nodeRead(NULL, 0);

		/* SPANGRES BEGIN */
		if (tmp == NULL)
			elog(ERROR, "unexpected null value in A_Const");
		/* SPANGRES END */

		/* To forestall valgrind complaints, copy only the valid data */
		switch (nodeTag(tmp))
		{
			case T_Integer:
				memcpy(&local_node->val, tmp, sizeof(Integer));
				break;
			case T_Float:
				memcpy(&local_node->val, tmp, sizeof(Float));
				break;
			case T_Boolean:
				memcpy(&local_node->val, tmp, sizeof(Boolean));
				break;
			case T_String:
				memcpy(&local_node->val, tmp, sizeof(String));
				break;
			case T_BitString:
				memcpy(&local_node->val, tmp, sizeof(BitString));
				break;
			default:
				elog(ERROR, "unrecognized node type: %d",
					 (int) nodeTag(tmp));
				break;
		}
	}

	READ_LOCATION_FIELD(location);

	READ_DONE();
}

static RangeTblEntry *
_readRangeTblEntry(void)
{
	READ_LOCALS(RangeTblEntry);

	/* put alias + eref first to make dump more legible */
	/* SPANGRES BEGIN */
	READ_TYPED_NODE_FIELD(alias, Alias);
	READ_TYPED_NODE_FIELD(eref, Alias);
	/* SPANGRES END */
	READ_ENUM_FIELD(rtekind, RTEKind);

	switch (local_node->rtekind)
	{
		case RTE_RELATION:
			READ_OID_FIELD(relid);
			READ_CHAR_FIELD(relkind);
			READ_INT_FIELD(rellockmode);
			/* SPANGRES BEGIN */
			READ_TYPED_NODE_FIELD(tablesample, TableSampleClause);
			/* SPANGRES END */
			READ_UINT_FIELD(perminfoindex);
			break;
		case RTE_SUBQUERY:
			/* SPANGRES BEGIN */
			READ_TYPED_NODE_FIELD(subquery, Query);
			/* SPANGRES END */
			READ_BOOL_FIELD(security_barrier);
			/* we re-use these RELATION fields, too: */
			READ_OID_FIELD(relid);
			READ_CHAR_FIELD(relkind);
			READ_INT_FIELD(rellockmode);
			READ_UINT_FIELD(perminfoindex);
			break;
		case RTE_JOIN:
			READ_ENUM_FIELD(jointype, JoinType);
			READ_INT_FIELD(joinmergedcols);
			/* SPANGRES BEGIN */
			READ_LIST_FIELD(joinaliasvars);
			READ_INT_LIST_FIELD(joinleftcols);
			READ_INT_LIST_FIELD(joinrightcols);
			READ_TYPED_NODE_FIELD(join_using_alias, Alias);
			/* SPANGRES END */
			break;
		case RTE_FUNCTION:
			/* SPANGRES BEGIN */
			READ_LIST_FIELD(functions);
			/* SPANGRES END */
			READ_BOOL_FIELD(funcordinality);
			break;
		case RTE_TABLEFUNC:
			/* SPANGRES BEGIN */
			READ_TYPED_NODE_FIELD(tablefunc, TableFunc);
			/* SPANGRES END */
			/* The RTE must have a copy of the column type info, if any */
			if (local_node->tablefunc)
			{
				TableFunc  *tf = local_node->tablefunc;

				local_node->coltypes = tf->coltypes;
				local_node->coltypmods = tf->coltypmods;
				local_node->colcollations = tf->colcollations;
			}
			break;
		case RTE_VALUES:
			/* SPANGRES BEGIN */
			READ_LIST_FIELD(values_lists);
			READ_OID_LIST_FIELD(coltypes);
			READ_INT_LIST_FIELD(coltypmods);
			READ_OID_LIST_FIELD(colcollations);
			/* SPANGRES END */
			break;
		case RTE_CTE:
			READ_STRING_FIELD(ctename);
			READ_UINT_FIELD(ctelevelsup);
			READ_BOOL_FIELD(self_reference);
			/* SPANGRES BEGIN */
			READ_OID_LIST_FIELD(coltypes);
			READ_INT_LIST_FIELD(coltypmods);
			READ_OID_LIST_FIELD(colcollations);
			/* SPANGRES END */
			break;
		case RTE_NAMEDTUPLESTORE:
			READ_STRING_FIELD(enrname);
			READ_FLOAT_FIELD(enrtuples);
			/* SPANGRES BEGIN */
			READ_OID_LIST_FIELD(coltypes);
			READ_INT_LIST_FIELD(coltypmods);
			READ_OID_LIST_FIELD(colcollations);
			/* SPANGRES END */
			/* we re-use these RELATION fields, too: */
			READ_OID_FIELD(relid);
			break;
		case RTE_RESULT:
			/* no extra fields */
			break;
		default:
			elog(ERROR, "unrecognized RTE kind: %d",
				 (int) local_node->rtekind);
			break;
	}

	READ_BOOL_FIELD(lateral);
	READ_BOOL_FIELD(inh);
	READ_BOOL_FIELD(inFromCl);
	/* SPANGRES BEGIN */
	READ_LIST_FIELD(securityQuals);
	READ_LIST_FIELD(tableHints);
	/* SPANGRES END */

	READ_DONE();
}

static A_Expr *
_readA_Expr(void)
{
	READ_LOCALS(A_Expr);

	/* SPANGRES BEGIN */
	READ_ENUM_FIELD(kind, A_Expr_Kind);

	token = pg_strtok_or_error(&length);
	/* SPANGRES END */

	if (length == 3 && strncmp(token, "ANY", 3) == 0)
	{
		local_node->kind = AEXPR_OP_ANY;
		/* SPANGRES BEGIN */
		READ_LIST_FIELD(name);
		/* SPANGRES END */
	}
	else if (length == 3 && strncmp(token, "ALL", 3) == 0)
	{
		local_node->kind = AEXPR_OP_ALL;
		/* SPANGRES BEGIN */
		READ_LIST_FIELD(name);
		/* SPANGRES END */
	}
	else if (length == 8 && strncmp(token, "DISTINCT", 8) == 0)
	{
		local_node->kind = AEXPR_DISTINCT;
		/* SPANGRES BEGIN */
		READ_LIST_FIELD(name);
		/* SPANGRES END */
	}
	else if (length == 12 && strncmp(token, "NOT_DISTINCT", 12) == 0)
	{
		local_node->kind = AEXPR_NOT_DISTINCT;
		/* SPANGRES BEGIN */
		READ_LIST_FIELD(name);
		/* SPANGRES END */
	}
	else if (length == 6 && strncmp(token, "NULLIF", 6) == 0)
	{
		local_node->kind = AEXPR_NULLIF;
		/* SPANGRES BEGIN */
		READ_LIST_FIELD(name);
		/* SPANGRES END */
	}
	else if (length == 2 && strncmp(token, "IN", 2) == 0)
	{
		local_node->kind = AEXPR_IN;
		/* SPANGRES BEGIN */
		READ_LIST_FIELD(name);
		/* SPANGRES END */
	}
	else if (length == 4 && strncmp(token, "LIKE", 4) == 0)
	{
		local_node->kind = AEXPR_LIKE;
		/* SPANGRES BEGIN */
		READ_LIST_FIELD(name);
		/* SPANGRES END */
	}
	else if (length == 5 && strncmp(token, "ILIKE", 5) == 0)
	{
		local_node->kind = AEXPR_ILIKE;
		/* SPANGRES BEGIN */
		READ_LIST_FIELD(name);
		/* SPANGRES END */
	}
	else if (length == 7 && strncmp(token, "SIMILAR", 7) == 0)
	{
		local_node->kind = AEXPR_SIMILAR;
		/* SPANGRES BEGIN */
		READ_LIST_FIELD(name);
		/* SPANGRES END */
	}
	else if (length == 7 && strncmp(token, "BETWEEN", 7) == 0)
	{
		local_node->kind = AEXPR_BETWEEN;
		/* SPANGRES BEGIN */
		READ_LIST_FIELD(name);
		/* SPANGRES END */
	}
	else if (length == 11 && strncmp(token, "NOT_BETWEEN", 11) == 0)
	{
		local_node->kind = AEXPR_NOT_BETWEEN;
		/* SPANGRES BEGIN */
		READ_LIST_FIELD(name);
		/* SPANGRES END */
	}
	else if (length == 11 && strncmp(token, "BETWEEN_SYM", 11) == 0)
	{
		local_node->kind = AEXPR_BETWEEN_SYM;
		/* SPANGRES BEGIN */
		READ_LIST_FIELD(name);
		/* SPANGRES END */
	}
	else if (length == 15 && strncmp(token, "NOT_BETWEEN_SYM", 15) == 0)
	{
		local_node->kind = AEXPR_NOT_BETWEEN_SYM;
		/* SPANGRES BEGIN */
		READ_LIST_FIELD(name);
		/* SPANGRES END */
	}
	else if (length == 5 && strncmp(token, ":name", 5) == 0)
	{
		local_node->kind = AEXPR_OP;
		/* SPANGRES BEGIN */
		local_node->name = castTypedListImpl(T_List, nodeRead(NULL, 0));
		/* SPANGRES END */
	}
	else
		/* SPANGRES BEGIN */
		elog(ERROR, "unrecognized A_Expr kind: \"%.*s\"",
			 Min(length, PG_STRTOK_ERRMSG_MAXLEN), token);
		/* SPANGRES END */

	READ_NODE_FIELD(lexpr);
	/* SPANGRES BEGIN */
	if (local_node->kind == AEXPR_IN ||
		local_node->kind == AEXPR_BETWEEN ||
		local_node->kind == AEXPR_NOT_BETWEEN ||
		local_node->kind == AEXPR_BETWEEN_SYM ||
		local_node->kind == AEXPR_NOT_BETWEEN_SYM)
	{
		token = pg_strtok_or_error(&length);	/* skip :rexpr */
		(void) token;
		local_node->rexpr =
			(Node *) castTypedListImpl(T_List, nodeRead(NULL, 0));
	}
	else
	{
		READ_NODE_FIELD(rexpr);
	}
	/* SPANGRES END */
	READ_LOCATION_FIELD(location);

	READ_DONE();
}

/*
 * _readExtensibleNode
 */
static ExtensibleNode *
_readExtensibleNode(void)
{
	const ExtensibleNodeMethods *methods;
	ExtensibleNode *local_node;
	const char *extnodename;

	READ_TEMP_LOCALS();

	/* SPANGRES BEGIN */
	token = pg_strtok_or_error(&length); /* skip :extnodename */
	token = pg_strtok_or_error(&length); /* get extnodename */
	/*
	 * `length` is the raw escaped token length before debackslash(), so allow
	 * up to 2x EXTNODENAME_MAX_LEN before rejecting early.
	 */
	if (length >= EXTNODENAME_MAX_LEN * 2)
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_OBJECT),
				 errmsg("ExtensibleNodeMethods \"%.*s\" was not registered",
						Min(length, PG_STRTOK_ERRMSG_MAXLEN), token)));
	/* SPANGRES END */

	extnodename = nullable_string(token, length);
	if (!extnodename)
		elog(ERROR, "extnodename has to be supplied");
	methods = GetExtensibleNodeMethods(extnodename, false);

	local_node = (ExtensibleNode *) newNode(methods->node_size,
											T_ExtensibleNode);
	local_node->extnodename = extnodename;

	/* deserialize the private fields */
	methods->nodeRead(local_node);

	READ_DONE();
}


/*
 * _readConstraint
 */
static Constraint *
_readConstraint(void)
{
	READ_LOCALS(Constraint);

	READ_STRING_FIELD(access_method);
	READ_STRING_FIELD(conname);
	READ_ENUM_FIELD(contype, ConstrType);
	READ_STRING_FIELD(cooked_expr);
	READ_BOOL_FIELD(deferrable);
	/* SPANGRES BEGIN */
	READ_LIST_FIELD(exclusions);
	READ_LIST_FIELD(fk_attrs);
	/* SPANGRES END */
	READ_CHAR_FIELD(fk_del_action);
	/* SPANGRES BEGIN */
	READ_LIST_FIELD(fk_del_set_cols);
	/* SPANGRES END */
	READ_CHAR_FIELD(fk_matchtype);
	READ_CHAR_FIELD(fk_upd_action);
	READ_CHAR_FIELD(generated_when);
	READ_STRING_FIELD(indexname);
	READ_STRING_FIELD(indexspace);
	READ_BOOL_FIELD(reset_default_tblspc);
	READ_BOOL_FIELD(initdeferred);
	READ_BOOL_FIELD(initially_valid);
	READ_BOOL_FIELD(is_no_inherit);
	/* SPANGRES BEGIN */
	READ_LIST_FIELD(keys);
	READ_LIST_FIELD(including);
	/* SPANGRES END */
	READ_LOCATION_FIELD(location);
	READ_BOOL_FIELD(nulls_not_distinct);
	/* SPANGRES BEGIN */
	READ_OID_LIST_FIELD(old_conpfeqop);
	/* SPANGRES END */
	READ_OID_FIELD(old_pktable_oid);
	/* SPANGRES BEGIN */
	READ_LIST_FIELD(options);
	READ_LIST_FIELD(pk_attrs);
	READ_TYPED_NODE_FIELD(pktable, RangeVar);
	/* SPANGRES END */
	READ_NODE_FIELD(raw_expr);
	READ_BOOL_FIELD(skip_validation);
	READ_ENUM_FIELD(stored_kind, GeneratedColStoreOpt);
	READ_INT_FIELD(vector_length);
	READ_NODE_FIELD(where_clause);
	READ_STRING_FIELD(constraint_expr_string);

	READ_DONE();
}

/*
 * parseNodeString
 *
 * Given a character string representing a node tree, parseNodeString creates
 * the internal node structure.
 *
 * The string to be read must already have been loaded into pg_strtok().
 */
Node *
parseNodeString(void)
{
	READ_TEMP_LOCALS();

	/* Guard against stack overflow due to overly complex expressions */
	check_stack_depth();

	/* SPANGRES BEGIN */
	token = pg_strtok_or_error(&length);
	/* SPANGRES END */

#define MATCH(tokname, namelen) \
	(length == namelen && memcmp(token, tokname, namelen) == 0)

#include "readfuncs.switch.c"
	/* SPANGRES BEGIN */
	elog(WARNING, "badly formatted node string \"%.*s\"...",
		 Min(length, PG_STRTOK_ERRMSG_MAXLEN), token);

	ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
		errmsg("statement type is not supported")));
	/* SPANGRES END */
	return NULL;				/* keep compiler quiet */
}


/*
 * readDatum
 *
 * Given a string representation of a constant, recreate the appropriate
 * Datum.  The string representation embeds length info, but not byValue,
 * so we must be told that.
 */
/* SPANGRES BEGIN */
static Datum
readDatumInternal(bool typbyval, Size *out_length)
/* SPANGRES END */
{
	Size		length,
				i;
	int			tokenLength;
	const char *token;
	Datum		res;
	char	   *s;

	/*
	 * read the actual length of the value
	 */
	/* SPANGRES BEGIN */
	token = pg_strtok_or_error(&tokenLength);
	/* SPANGRES END */
	length = atoui(token);

	token = pg_strtok(&tokenLength);	/* read the '[' */
	if (token == NULL || token[0] != '[')
		/* SPANGRES BEGIN */
		elog(ERROR,
			 "expected \"[\" to start datum, but got \"%.*s\"; length = %zu",
			 token ? Min(tokenLength, PG_STRTOK_ERRMSG_MAXLEN) : 6,
			 token ? token : "[NULL]", length);
		/* SPANGRES END */

	if (typbyval)
	{
		if (length > (Size) sizeof(Datum))
			elog(ERROR, "byval datum but length = %zu", length);
		res = (Datum) 0;
		s = (char *) (&res);
		for (i = 0; i < (Size) sizeof(Datum); i++)
		{
			/* SPANGRES BEGIN */
			token = pg_strtok_or_error(&tokenLength);
			s[i] = (char) atoi(token);
			/* SPANGRES END */
		}
	}
	else if (length <= 0)
		res = (Datum) NULL;
	else
	{
		/* SPANGRES BEGIN */
		if (!AllocSizeIsValid(length) ||
			strnlen(token + 1, length * 2) < length * 2)
			elog(ERROR, "unexpected end of node string");
		/* SPANGRES END */
		s = (char *) palloc(length);
		for (i = 0; i < length; i++)
		{
			/* SPANGRES BEGIN */
			token = pg_strtok_or_error(&tokenLength);
			s[i] = (char) atoi(token);
			/* SPANGRES END */
		}
		res = PointerGetDatum(s);
	}

	token = pg_strtok(&tokenLength);	/* read the ']' */
	if (token == NULL || token[0] != ']')
		/* SPANGRES BEGIN */
		elog(ERROR,
			 "expected \"]\" to end datum, but got \"%.*s\"; length = %zu",
			 token ? Min(tokenLength, PG_STRTOK_ERRMSG_MAXLEN) : 6,
			 token ? token : "[NULL]", length);

	if (out_length != NULL)
		*out_length = length;
	/* SPANGRES END */

	return res;
}

/* SPANGRES BEGIN */
Datum
readDatum(bool typbyval)
{
	return readDatumInternal(typbyval, NULL);
}
/* SPANGRES END */

/*
 * common implementation for scalar-array-reading functions
 *
 * The data format is either "<>" for a NULL pointer (in which case numCols
 * is ignored) or "(item item item)" where the number of items must equal
 * numCols.  The convfunc must be okay with stopping at whitespace or a
 * right parenthesis, since pg_strtok won't null-terminate the token.
 */
#define READ_SCALAR_ARRAY(fnname, datatype, convfunc) \
datatype * \
fnname(int numCols) \
{ \
	datatype   *vals; \
	READ_TEMP_LOCALS(); \
	token = pg_strtok(&length); \
	if (token == NULL) \
		elog(ERROR, "incomplete scalar array"); \
	if (length == 0) \
		return NULL;			/* it was "<>", so return NULL pointer */ \
	if (length != 1 || token[0] != '(') \
		/* SPANGRES BEGIN */ \
		elog(ERROR, "unrecognized token: \"%.*s\"", \
			 Min(length, PG_STRTOK_ERRMSG_MAXLEN), token); \
	if (numCols < 0) \
		elog(ERROR, "invalid scalar array length: %d", numCols); \
	/* SPANGRES END */ \
	vals = (datatype *) palloc(numCols * sizeof(datatype)); \
	for (int i = 0; i < numCols; i++) \
	{ \
		token = pg_strtok(&length); \
		if (token == NULL || token[0] == ')') \
			elog(ERROR, "incomplete scalar array"); \
		vals[i] = convfunc(token); \
	} \
	token = pg_strtok(&length); \
	if (token == NULL || length != 1 || token[0] != ')') \
		elog(ERROR, "incomplete scalar array"); \
	return vals; \
}

/*
 * Note: these functions are exported in nodes.h for possible use by
 * extensions, so don't mess too much with their names or API.
 */
READ_SCALAR_ARRAY(readAttrNumberCols, int16, atoi)
READ_SCALAR_ARRAY(readOidCols, Oid, atooid)
/* outfuncs.c has writeIndexCols, but we don't yet need that here */
/* READ_SCALAR_ARRAY(readIndexCols, Index, atoui) */
READ_SCALAR_ARRAY(readIntCols, int, atoi)
READ_SCALAR_ARRAY(readBoolCols, bool, strtobool)
