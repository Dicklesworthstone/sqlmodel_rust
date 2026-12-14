//! SQL expressions for query building.
//!
//! This module provides a type-safe expression system for building
//! WHERE clauses, ORDER BY, computed columns, and other SQL expressions.

use crate::clause::{OrderBy, OrderDirection};
use crate::select::{ModelSubquery, Select};
use crate::subquery::{SelectQuery, SetSubquery};
use sqlmodel_core::{Model, Value};
use std::sync::Arc;

/// SQL dialect for generating dialect-specific SQL.
///
/// Re-exported from `sqlmodel_core` to ensure consistency across the ecosystem.
pub use sqlmodel_core::Dialect;

/// Compare a stored referenced key with its foreign-key column. SQLite uses
/// the referenced column's collation and affinity for foreign-key equality;
/// unary plus removes the referencing column's competing affinity.
pub(crate) fn build_referenced_key_equality(
    dialect: Dialect,
    referenced: &str,
    referencing: &str,
) -> String {
    if dialect == Dialect::Sqlite {
        format!("{referenced} = +({referencing})")
    } else {
        format!("{referenced} = {referencing}")
    }
}

/// A SQL expression that can be used in WHERE, HAVING, etc.
#[derive(Debug, Clone)]
pub enum Expr {
    /// Column reference with optional table qualifier
    Column {
        /// Optional single table name or alias (dots are literal).
        table: Option<String>,
        /// Column name
        name: String,
    },

    /// Column of a physical table, which may be schema-qualified.
    ///
    /// Each segment of `table` is quoted independently. Use [`Expr::qualified`]
    /// for a SQL alias, including an alias that contains a literal dot.
    TableColumn {
        /// Physical table reference, such as `app.users`.
        table: String,
        /// Column name, quoted as one identifier.
        name: String,
    },

    /// Literal value
    Literal(Value),

    /// A row value with at least two scalar fields, compared in field order.
    ///
    /// Use [`Expr::tuple`] to construct composite keys for comparisons and
    /// membership predicates. Nested row values are not portable.
    Tuple(Vec<Expr>),

    /// Explicit placeholder for bound parameters
    Placeholder(usize),

    /// Binary operation (e.g., a = b, a > b)
    Binary {
        left: Box<Expr>,
        op: BinaryOp,
        right: Box<Expr>,
    },

    /// Unary operation (e.g., NOT a, -a)
    Unary { op: UnaryOp, expr: Box<Expr> },

    /// Function call (e.g., COUNT(*), UPPER(name))
    Function { name: String, args: Vec<Expr> },

    /// An aggregate with per-measure DISTINCT or FILTER modifiers.
    Aggregate(Box<crate::Aggregate>),

    /// CASE WHEN ... THEN ... ELSE ... END
    Case {
        /// List of (condition, result) pairs
        when_clauses: Vec<(Expr, Expr)>,
        /// Optional ELSE clause
        else_clause: Option<Box<Expr>>,
    },

    /// IN expression
    In {
        expr: Box<Expr>,
        values: Vec<Expr>,
        negated: bool,
    },

    /// BETWEEN expression
    Between {
        expr: Box<Expr>,
        low: Box<Expr>,
        high: Box<Expr>,
        negated: bool,
    },

    /// IS NULL / IS NOT NULL
    IsNull { expr: Box<Expr>, negated: bool },

    /// IS DISTINCT FROM / IS NOT DISTINCT FROM (NULL-safe comparison)
    IsDistinctFrom {
        left: Box<Expr>,
        right: Box<Expr>,
        negated: bool,
    },

    /// CAST(expr AS type)
    Cast { expr: Box<Expr>, type_name: String },

    /// LIKE / NOT LIKE pattern
    Like {
        expr: Box<Expr>,
        pattern: String,
        negated: bool,
        case_insensitive: bool,
    },

    /// Subquery (stores the SQL string)
    Subquery(String),

    /// EXISTS (subquery) / NOT EXISTS (subquery)
    ///
    /// Used for subquery existence checks in WHERE clauses.
    Exists {
        /// The subquery SQL string
        subquery: String,
        /// Parameters for the subquery
        params: Vec<Value>,
        /// Whether this is NOT EXISTS
        negated: bool,
    },

    /// EXISTS (subquery) / NOT EXISTS (subquery) built from a query builder.
    ///
    /// Used to defer SQL generation until a specific dialect is known.
    ExistsQuery {
        /// The subquery builder
        subquery: Box<SelectQuery>,
        /// Whether this is NOT EXISTS
        negated: bool,
    },

    /// A scalar or row model SELECT rendered in the enclosing statement's dialect.
    ModelScalar(Box<ModelSubquery>),

    /// A single column of a completed typed projection, compound query or CTE.
    SetScalar(Arc<SetSubquery>),

    /// Test a complete typed result, including its grouping and pagination.
    SetExists {
        subquery: Arc<SetSubquery>,
        negated: bool,
    },

    /// Scalar or composite membership in a completed typed result.
    InSet {
        expr: Box<Expr>,
        subquery: Arc<SetSubquery>,
        negated: bool,
    },

    /// An eager model query tested for existence after deduplicating parent identities.
    EagerExists {
        /// Owned model query and relationship includes.
        subquery: Box<ModelSubquery>,
        /// Whether this is NOT EXISTS.
        negated: bool,
    },

    /// `expr IN (SELECT ...)` / `expr NOT IN (SELECT ...)` built from a query
    /// builder, rendered for the dialect of the enclosing statement.
    InQuery {
        /// The tested expression (usually a column)
        expr: Box<Expr>,
        /// The subquery builder
        subquery: Box<SelectQuery>,
        /// Whether this is NOT IN
        negated: bool,
    },

    /// Membership in a scalar or tuple model projection, including relationship joins.
    InModelSelect {
        /// Left operand to test.
        expr: Box<Expr>,
        /// Model SELECT and its projected expression.
        subquery: Box<ModelSubquery>,
        /// Whether this is NOT IN.
        negated: bool,
    },

    /// Raw SQL fragment (escape hatch)
    Raw(String),

    /// Parenthesized expression
    Paren(Box<Expr>),

    /// Special aggregate: COUNT(*)
    CountStar,

    /// Window function with OVER clause
    Window {
        /// The function expression (aggregate or window function)
        function: Box<Expr>,
        /// PARTITION BY expressions
        partition_by: Vec<Expr>,
        /// ORDER BY clauses within the window
        order_by: Vec<OrderBy>,
        /// Frame specification (ROWS or RANGE)
        frame: Option<WindowFrame>,
    },

    /// JSON path extraction (returns JSON value)
    ///
    /// - PostgreSQL: `expr -> 'path'` or `expr -> path_expr`
    /// - MySQL: `JSON_EXTRACT(expr, '$.path')`
    /// - SQLite: `expr -> '$.path'` (SQLite 3.38.0+)
    JsonExtract {
        /// The JSON expression to extract from
        expr: Box<Expr>,
        /// The path to extract (can be a key name or array index)
        path: JsonPath,
    },

    /// JSON path extraction as text (returns text/string)
    ///
    /// - PostgreSQL: `expr ->> 'path'`
    /// - MySQL: `JSON_UNQUOTE(JSON_EXTRACT(expr, '$.path'))`
    /// - SQLite: `json_extract(expr, '$.path')` (returns native SQL scalars)
    JsonExtractText {
        /// The JSON expression to extract from
        expr: Box<Expr>,
        /// The path to extract
        path: JsonPath,
    },

    /// JSON path extraction with nested path (returns JSON)
    ///
    /// - PostgreSQL: `expr #> '{path, to, value}'`
    /// - MySQL: `JSON_EXTRACT(expr, '$.path.to.value')`
    /// - SQLite: `expr -> '$.path.to.value'` (SQLite 3.38.0+)
    JsonExtractPath {
        /// The JSON expression
        expr: Box<Expr>,
        /// Nested path segments
        path: Vec<String>,
    },

    /// JSON path extraction with nested path as text
    ///
    /// - PostgreSQL: `expr #>> '{path, to, value}'`
    /// - MySQL: `JSON_UNQUOTE(JSON_EXTRACT(expr, '$.path.to.value'))`
    /// - SQLite: `json_extract(expr, '$.path.to.value')`
    JsonExtractPathText {
        /// The JSON expression
        expr: Box<Expr>,
        /// Nested path segments
        path: Vec<String>,
    },

    /// JSON containment check (left contains right)
    ///
    /// - PostgreSQL: `expr @> other` (JSONB only)
    /// - MySQL: `JSON_CONTAINS(expr, other)`
    /// - SQLite: Recursive JSON1 structural containment (SQLite 3.38.0+)
    JsonContains {
        /// The JSON expression to check
        expr: Box<Expr>,
        /// The JSON value to check for
        other: Box<Expr>,
    },

    /// JSON contained-by check (left is contained by right)
    ///
    /// - PostgreSQL: `expr <@ other` (JSONB only)
    /// - MySQL: `JSON_CONTAINS(other, expr)`
    /// - SQLite: Reversed recursive JSON1 structural containment (SQLite 3.38.0+)
    JsonContainedBy {
        /// The JSON expression to check
        expr: Box<Expr>,
        /// The containing JSON value
        other: Box<Expr>,
    },

    /// JSON key existence check
    ///
    /// - PostgreSQL: `expr ? 'key'` (JSONB only)
    /// - MySQL: `JSON_CONTAINS_PATH(expr, 'one', '$.key')`
    /// - SQLite: `json_type(expr, '$.key') IS NOT NULL`
    JsonHasKey {
        /// The JSON expression
        expr: Box<Expr>,
        /// The key to check for
        key: String,
    },

    /// JSON any key existence (has any of the keys)
    ///
    /// - PostgreSQL: `expr ?| array['key1', 'key2']` (JSONB only)
    /// - MySQL: `JSON_CONTAINS_PATH(expr, 'one', '$.key1', '$.key2')`
    /// - SQLite: Requires OR of json_type checks
    JsonHasAnyKey {
        /// The JSON expression
        expr: Box<Expr>,
        /// The keys to check for
        keys: Vec<String>,
    },

    /// JSON all keys existence (has all of the keys)
    ///
    /// - PostgreSQL: `expr ?& array['key1', 'key2']` (JSONB only)
    /// - MySQL: `JSON_CONTAINS_PATH(expr, 'all', '$.key1', '$.key2')`
    /// - SQLite: Requires AND of json_type checks
    JsonHasAllKeys {
        /// The JSON expression
        expr: Box<Expr>,
        /// The keys to check for
        keys: Vec<String>,
    },

    /// JSON array length
    ///
    /// - PostgreSQL: `jsonb_array_length(expr)`
    /// - MySQL: `JSON_LENGTH(expr)`
    /// - SQLite: `json_array_length(expr)`
    JsonArrayLength {
        /// The JSON array expression
        expr: Box<Expr>,
    },

    /// JSON typeof (returns the type of the JSON value)
    ///
    /// - PostgreSQL: `jsonb_typeof(expr)`
    /// - MySQL: `JSON_TYPE(expr)`
    /// - SQLite: `json_type(expr)`
    JsonTypeof {
        /// The JSON expression
        expr: Box<Expr>,
    },

    /// Atomically set or replace one JSON value at a mixed object/array path.
    /// Use the constructors to choose SQL scalar or parsed JSON value semantics.
    JsonSet {
        /// The JSON document to modify.
        expr: Box<Expr>,
        /// Nonempty path of object keys and nonnegative array indexes.
        path: Vec<JsonPath>,
        /// The replacement SQL scalar or JSON expression.
        value: Box<Expr>,
        /// Whether the final path component may be created.
        create_missing: bool,
        /// Parse the replacement as JSON instead of converting its SQL type.
        parse_value: bool,
    },

    /// Remove one member or array element from a JSON document.
    JsonRemove {
        /// The JSON document to modify.
        expr: Box<Expr>,
        /// Nonempty path of object keys and nonnegative array indexes.
        path: Vec<JsonPath>,
    },
}

/// A JSON object key or array index.
///
/// Mutation paths accept nonnegative indexes through `i32::MAX`; extraction
/// also supports negative indexes. Each mutation retains the database's native
/// container rules. PostgreSQL interprets text-array path components according
/// to the actual document, so `Index(0)` can address an object member named `0`.
#[derive(Debug, Clone)]
pub enum JsonPath {
    /// Object key access (e.g., `-> 'name'`)
    Key(String),
    /// Array index access (e.g., `-> 0`)
    Index(i64),
}

pub(crate) fn validate_json_mutation_path(path: &[JsonPath]) -> Result<(), &'static str> {
    if path.is_empty() {
        return Err(
            "JSON mutation requires a nonempty path; replacing or removing the document root is unsupported",
        );
    }
    for part in path {
        match part {
            JsonPath::Key(key) if key.contains('\0') => {
                return Err("JSON mutation object keys cannot contain NUL");
            }
            JsonPath::Index(index) if !(0..=i64::from(i32::MAX)).contains(index) => {
                return Err("JSON mutation array indexes must be between zero and i32::MAX");
            }
            _ => {}
        }
    }
    Ok(())
}

pub(crate) fn embed_query(
    (sql, inner): (String, Vec<Value>),
    dialect: Dialect,
    params: &mut Vec<Value>,
    offset: usize,
) -> String {
    let sql = if inner.is_empty() || offset + params.len() == 0 {
        sql
    } else {
        adjust_placeholder_indices(&sql, offset + params.len(), dialect)
    };
    params.extend(inner);
    sql
}

fn render_exists(
    negated: bool,
    (sql, inner): (String, Vec<Value>),
    dialect: Dialect,
    params: &mut Vec<Value>,
    offset: usize,
) -> String {
    let sql = embed_query((sql, inner), dialect, params, offset);
    let keyword = if negated { "NOT EXISTS" } else { "EXISTS" };
    format!("{keyword} ({sql})")
}

// SQLite and MySQL accept JSON strings as member labels in a bound path.
fn json_object_path<'a>(keys: impl IntoIterator<Item = &'a str>) -> String {
    let mut path = String::from("$");
    for key in keys {
        path.push('.');
        path.push_str(&serde_json::to_string(key).expect("strings serialize to JSON"));
    }
    path
}

fn bind_json_text(
    value: String,
    dialect: Dialect,
    params: &mut Vec<Value>,
    offset: usize,
) -> String {
    params.push(Value::Text(value));
    dialect.placeholder(offset + params.len())
}

fn bind_pg_keys(keys: &[String], params: &mut Vec<Value>, offset: usize) -> String {
    let items = keys
        .iter()
        .map(|key| bind_json_text(key.clone(), Dialect::Postgres, params, offset))
        .collect::<Vec<_>>()
        .join(", ");
    format!("ARRAY[{items}]::text[]")
}

fn bind_json_mutation_path(
    path: &[JsonPath],
    dialect: Dialect,
    params: &mut Vec<Value>,
    offset: usize,
) -> String {
    // Infallible build methods follow the same contract as row expressions:
    // checked query/DML entry points report invalid public variants as errors.
    validate_json_mutation_path(path).expect("invalid JSON mutation path");
    if dialect == Dialect::Postgres {
        let keys = path
            .iter()
            .map(|part| match part {
                JsonPath::Key(key) => key.clone(),
                JsonPath::Index(index) => index.to_string(),
            })
            .collect::<Vec<_>>();
        bind_pg_keys(&keys, params, offset)
    } else {
        let mut value = String::from("$");
        for part in path {
            match part {
                JsonPath::Key(key) => {
                    value.push('.');
                    value.push_str(&serde_json::to_string(key).expect("strings serialize to JSON"));
                }
                JsonPath::Index(index) => value.push_str(&format!("[{index}]")),
            }
        }
        bind_json_text(value, dialect, params, offset)
    }
}

fn json_mutation_literal(expr: &Expr) -> Option<&Value> {
    match expr {
        Expr::Literal(value) => Some(value),
        Expr::Paren(expr) => json_mutation_literal(expr),
        _ => None,
    }
}

fn parsed_json_mutation_value(sql: &str, dialect: Dialect) -> String {
    match dialect {
        Dialect::Postgres => format!("COALESCE(CAST({sql} AS jsonb), 'null'::jsonb)"),
        Dialect::Sqlite => format!("json(COALESCE({sql}, 'null'))"),
        // JSON_EXTRACT parses JSON on both MySQL and MariaDB. MariaDB does
        // not implement MySQL's CAST(... AS JSON).
        Dialect::Mysql => format!("JSON_EXTRACT(COALESCE({sql}, 'null'), '$')"),
    }
}

fn build_json_mutation_value(
    value: &Expr,
    parse: bool,
    dialect: Dialect,
    params: &mut Vec<Value>,
    offset: usize,
) -> String {
    let literal = json_mutation_literal(value);
    // SQLite and MySQL bind booleans as integers and SQLite binds JSON as
    // text. Preserve the type that the Rust literal actually declared.
    let json_literal = match literal {
        Some(Value::Null) => Some("null".to_owned()),
        Some(Value::Bool(value)) => Some(value.to_string()),
        Some(Value::Json(value)) => Some(value.to_string()),
        Some(Value::Array(values)) => Some(sqlmodel_core::value::array_json_text(values)),
        Some(Value::TinyInt(value)) if parse => Some(value.to_string()),
        Some(Value::SmallInt(value)) if parse => Some(value.to_string()),
        Some(Value::Int(value)) if parse => Some(value.to_string()),
        Some(Value::BigInt(value)) if parse => Some(value.to_string()),
        Some(Value::Float(value)) if parse => Some(value.to_string()),
        Some(Value::Double(value)) if parse => Some(value.to_string()),
        Some(Value::Decimal(value)) if parse => Some(value.clone()),
        _ => None,
    };
    if let Some(json) = json_literal {
        let bound = bind_json_text(json, dialect, params, offset);
        return parsed_json_mutation_value(&bound, dialect);
    }
    let mut sql = value.build_with_dialect(dialect, params, offset);
    if parse {
        return parsed_json_mutation_value(&sql, dialect);
    }
    match dialect {
        Dialect::Postgres => {
            // A prepared statement is parsed before its parameter values are
            // available. Give polymorphic to_jsonb a concrete literal type.
            let ty = match literal {
                Some(Value::TinyInt(_) | Value::SmallInt(_)) => Some("smallint"),
                Some(Value::Int(_)) => Some("integer"),
                Some(Value::BigInt(_)) => Some("bigint"),
                Some(Value::Float(_)) => Some("real"),
                Some(Value::Double(_)) => Some("double precision"),
                Some(Value::Decimal(_)) => Some("numeric"),
                Some(Value::Text(_)) => Some("text"),
                Some(Value::Bytes(_)) => Some("bytea"),
                Some(Value::Date(_)) => Some("date"),
                Some(Value::Time(_)) => Some("time"),
                Some(Value::Timestamp(_)) => Some("timestamp"),
                Some(Value::TimestampTz(_)) => Some("timestamptz"),
                Some(Value::Uuid(_)) => Some("uuid"),
                _ => None,
            };
            if let Some(ty) = ty {
                sql = format!("CAST({sql} AS {ty})");
            }
            format!("COALESCE(to_jsonb({sql}), 'null'::jsonb)")
        }
        Dialect::Sqlite => sql,
        // In particular, a nullable SQL expression becomes a JSON null value
        // before JSON_SET/JSON_REPLACE sees it, also on MariaDB.
        Dialect::Mysql => format!("JSON_EXTRACT(JSON_ARRAY({sql}), '$[0]')"),
    }
}

fn json_extract_sql(expr: &str, path: &str, dialect: Dialect, text: bool) -> String {
    match dialect {
        Dialect::Mysql if text => format!("JSON_UNQUOTE(JSON_EXTRACT({expr}, {path}))"),
        Dialect::Mysql => format!("JSON_EXTRACT({expr}, {path})"),
        // json_extract strips JSON string quoting and converts JSON null to
        // SQL NULL. The JSON-valued API must remain valid input to subsequent
        // JSON operations and distinguish a null member from a missing path.
        Dialect::Sqlite if !text => format!("{expr} -> {path}"),
        _ => format!("json_extract({expr}, {path})"),
    }
}

/// Evaluate structural containment using SQLite's JSON1 scalar representation.
///
/// A non-flattenable derived row evaluates each operand once, including
/// correlated/volatile operands. A correlated MATERIALIZED CTE alone is not
/// sufficient: SQLite can rematerialize it at each reference. Container matches
/// are computed from children to parents; comparing
/// leaves independently would incorrectly combine fields from different array
/// elements. Array positions and duplicates do not constrain containment.
///
/// The recursion has one step per candidate container, not one branch per
/// possible tree embedding. Only completed container matches enter the map.
/// Depth comes from parent links because JSON1 only guarantees that node IDs are
/// unique, not that they encode traversal order. Map keys are those integer IDs,
/// never user-supplied JSON labels or paths.
fn sqlite_json_contains_sql(target: &str, candidate: &str) -> String {
    format!(
        r#"(SELECT (WITH RECURSIVE
__sqlmodel_json_target AS MATERIALIZED (
 SELECT j.id, j.parent, j.key, j.type, j.atom
 FROM json_tree(__sqlmodel_json_args.target) AS j
),
__sqlmodel_json_candidate AS MATERIALIZED (
 SELECT j.id, j.parent, j.key, j.type, j.atom
 FROM json_tree(__sqlmodel_json_args.candidate) AS j
),
__sqlmodel_json_depth(id, depth) AS (
 SELECT id, 0 FROM __sqlmodel_json_candidate WHERE parent IS NULL
 UNION ALL
 SELECT c.id, d.depth + 1
 FROM __sqlmodel_json_candidate AS c JOIN __sqlmodel_json_depth AS d ON c.parent = d.id
 WHERE c.type IN ('array', 'object')
),
__sqlmodel_json_ordered AS MATERIALIZED (
 SELECT c.id, c.type, row_number() OVER (ORDER BY d.depth DESC, c.id) AS step
 FROM __sqlmodel_json_candidate AS c JOIN __sqlmodel_json_depth AS d ON c.id = d.id
 WHERE c.type IN ('array', 'object')
),
__sqlmodel_json_matches(step, matches) AS (
 SELECT 0, '{{}}'
 UNION ALL
 SELECT o.step, json_set(m.matches, '$."' || o.id || '"', json((
  SELECT json_group_array(t.id) FROM __sqlmodel_json_target AS t
  WHERE t.type = o.type AND NOT EXISTS (
   SELECT 1 FROM __sqlmodel_json_candidate AS cc WHERE cc.parent = o.id AND NOT EXISTS (
    SELECT 1 FROM __sqlmodel_json_target AS tc WHERE tc.parent = t.id
    AND (o.type = 'array' OR tc.key = cc.key COLLATE BINARY)
    AND CASE WHEN cc.type IN ('array', 'object') THEN EXISTS (
     SELECT 1 FROM json_each(json_extract(m.matches, '$."' || cc.id || '"')) AS hit
     WHERE hit.value = tc.id
    ) ELSE
     (tc.type = cc.type OR (tc.type IN ('integer', 'real') AND cc.type IN ('integer', 'real')))
     AND tc.atom IS cc.atom COLLATE BINARY
    END
   )
  )
 ))) FROM __sqlmodel_json_matches AS m JOIN __sqlmodel_json_ordered AS o ON o.step = m.step + 1
)
SELECT CASE
 WHEN __sqlmodel_json_args.target IS NULL OR __sqlmodel_json_args.candidate IS NULL THEN NULL
 WHEN EXISTS (
  SELECT 1 FROM __sqlmodel_json_target WHERE typeof(key) = 'text'
  GROUP BY parent, key COLLATE BINARY HAVING COUNT(*) > 1
 ) OR EXISTS (
  SELECT 1 FROM __sqlmodel_json_candidate WHERE typeof(key) = 'text'
  GROUP BY parent, key COLLATE BINARY HAVING COUNT(*) > 1
 ) THEN json('SQLModel JSON containment requires unique object keys')
 WHEN (SELECT type FROM __sqlmodel_json_candidate WHERE parent IS NULL) NOT IN ('array', 'object')
 THEN EXISTS (
  SELECT 1 FROM __sqlmodel_json_candidate AS cc, __sqlmodel_json_target AS t,
   __sqlmodel_json_target AS root
  WHERE cc.parent IS NULL AND root.parent IS NULL
  AND (t.parent IS NULL OR (root.type = 'array' AND t.parent = root.id))
  AND (t.type = cc.type OR (t.type IN ('integer', 'real') AND cc.type IN ('integer', 'real')))
  AND t.atom IS cc.atom COLLATE BINARY
 )
 ELSE (
  SELECT EXISTS (
   SELECT 1 FROM __sqlmodel_json_candidate AS root,
    json_each(json_extract(m.matches, '$."' || root.id || '"')) AS hit,
    __sqlmodel_json_target AS t
   WHERE root.parent IS NULL AND t.parent IS NULL AND hit.value = t.id
  ) FROM __sqlmodel_json_matches AS m
  WHERE m.step = (SELECT COUNT(*) FROM __sqlmodel_json_ordered)
 )
END) FROM (
 SELECT {target} AS target, {candidate} AS candidate LIMIT -1 OFFSET 0
) AS __sqlmodel_json_args)"#
    )
}

/// Binary operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOp {
    // Comparison
    /// Equal (=)
    Eq,
    /// Foreign-key equality, with the referenced key on the left.
    /// SQLite applies only that column's affinity to the right operand.
    ReferencedKeyEq,
    /// Not equal (<>)
    Ne,
    /// Less than (<)
    Lt,
    /// Less than or equal (<=)
    Le,
    /// Greater than (>)
    Gt,
    /// Greater than or equal (>=)
    Ge,

    // Logical
    /// Logical AND
    And,
    /// Logical OR
    Or,

    // Arithmetic
    /// Addition (+)
    Add,
    /// Subtraction (-)
    Sub,
    /// Multiplication (*)
    Mul,
    /// Division (/)
    Div,
    /// Modulo (%)
    Mod,

    // Bitwise
    /// Bitwise AND (&)
    BitAnd,
    /// Bitwise OR (|)
    BitOr,
    /// Bitwise XOR (^)
    BitXor,

    // String
    /// String concatenation (||)
    Concat,

    // Array (PostgreSQL)
    /// Array contains (@>)
    ArrayContains,
    /// Array is contained by (<@)
    ArrayContainedBy,
    /// Array overlap (&&)
    ArrayOverlap,
}

impl BinaryOp {
    /// Get the SQL representation of this operator.
    pub const fn as_str(self) -> &'static str {
        match self {
            BinaryOp::Eq | BinaryOp::ReferencedKeyEq => "=",
            BinaryOp::Ne => "<>",
            BinaryOp::Lt => "<",
            BinaryOp::Le => "<=",
            BinaryOp::Gt => ">",
            BinaryOp::Ge => ">=",
            BinaryOp::And => "AND",
            BinaryOp::Or => "OR",
            BinaryOp::Add => "+",
            BinaryOp::Sub => "-",
            BinaryOp::Mul => "*",
            BinaryOp::Div => "/",
            BinaryOp::Mod => "%",
            BinaryOp::BitAnd => "&",
            BinaryOp::BitOr => "|",
            BinaryOp::BitXor => "^",
            BinaryOp::Concat => "||",
            BinaryOp::ArrayContains => "@>",
            BinaryOp::ArrayContainedBy => "<@",
            BinaryOp::ArrayOverlap => "&&",
        }
    }

    /// Get this operator's PostgreSQL precedence (higher = binds tighter).
    pub const fn precedence(self) -> u8 {
        self.precedence_with_dialect(Dialect::Postgres)
    }

    const fn precedence_with_dialect(self, dialect: Dialect) -> u8 {
        match self {
            BinaryOp::Or => 10,
            BinaryOp::And => 20,
            BinaryOp::Eq
            | BinaryOp::ReferencedKeyEq
            | BinaryOp::Ne
            | BinaryOp::Lt
            | BinaryOp::Le
            | BinaryOp::Gt
            | BinaryOp::Ge => match (dialect, self) {
                (Dialect::Sqlite, BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge) => 45,
                _ => 40,
            },
            BinaryOp::ArrayContains
            | BinaryOp::ArrayContainedBy
            | BinaryOp::ArrayOverlap
            | BinaryOp::BitAnd => 60,
            BinaryOp::BitOr => match dialect {
                Dialect::Mysql => 50,
                _ => 60,
            },
            BinaryOp::BitXor => match dialect {
                Dialect::Postgres => 60,
                Dialect::Mysql => 90,
                // SQLite uses a scalar subquery rather than an infix operator.
                Dialect::Sqlite => u8::MAX,
            },
            BinaryOp::Concat => match dialect {
                Dialect::Postgres => 60,
                Dialect::Sqlite => 90,
                Dialect::Mysql => u8::MAX,
            },
            BinaryOp::Add | BinaryOp::Sub => 70,
            BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => 80,
        }
    }
}

/// Unary operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    Not,
    Neg,
    BitwiseNot,
}

impl UnaryOp {
    /// Get the SQL representation of this operator.
    pub const fn as_str(&self) -> &'static str {
        match self {
            UnaryOp::Not => "NOT",
            UnaryOp::Neg => "-",
            UnaryOp::BitwiseNot => "~",
        }
    }
}

// ==================== Window Frame ====================

/// Window frame specification for OVER clause.
#[derive(Debug, Clone)]
pub struct WindowFrame {
    /// Frame type: ROWS or RANGE
    pub frame_type: WindowFrameType,
    /// Frame start bound
    pub start: WindowFrameBound,
    /// Frame end bound (if BETWEEN is used)
    pub end: Option<WindowFrameBound>,
}

/// Window frame type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowFrameType {
    /// ROWS - physical rows
    Rows,
    /// RANGE - logical range based on ORDER BY values
    Range,
    /// GROUPS - groups of peer rows (PostgreSQL 11+)
    Groups,
}

impl WindowFrameType {
    /// Get the SQL keyword for this frame type.
    pub const fn as_str(self) -> &'static str {
        match self {
            WindowFrameType::Rows => "ROWS",
            WindowFrameType::Range => "RANGE",
            WindowFrameType::Groups => "GROUPS",
        }
    }
}

/// Window frame bound specification.
#[derive(Debug, Clone)]
pub enum WindowFrameBound {
    /// UNBOUNDED PRECEDING
    UnboundedPreceding,
    /// UNBOUNDED FOLLOWING
    UnboundedFollowing,
    /// CURRENT ROW
    CurrentRow,
    /// N PRECEDING
    Preceding(u64),
    /// N FOLLOWING
    Following(u64),
}

impl WindowFrameBound {
    /// Generate SQL for this frame bound.
    pub fn to_sql(&self) -> String {
        match self {
            WindowFrameBound::UnboundedPreceding => "UNBOUNDED PRECEDING".to_string(),
            WindowFrameBound::UnboundedFollowing => "UNBOUNDED FOLLOWING".to_string(),
            WindowFrameBound::CurrentRow => "CURRENT ROW".to_string(),
            WindowFrameBound::Preceding(n) => format!("{n} PRECEDING"),
            WindowFrameBound::Following(n) => format!("{n} FOLLOWING"),
        }
    }
}

impl Expr {
    // ==================== Constructors ====================

    /// Create a column reference expression.
    pub fn col(name: impl Into<String>) -> Self {
        Expr::Column {
            table: None,
            name: name.into(),
        }
    }

    /// Create a column reference qualified by a single table name or SQL alias.
    ///
    /// Dots in the qualifier are literal parts of that identifier. For a
    /// physical table with a schema, use [`Expr::table_column`] instead.
    pub fn qualified(table: impl Into<String>, column: impl Into<String>) -> Self {
        Expr::Column {
            table: Some(table.into()),
            name: column.into(),
        }
    }

    /// Create a column reference to a physical, optionally schema-qualified table.
    ///
    /// For example, `Expr::table_column("app.users", "id")` renders as
    /// `"app"."users"."id"` on PostgreSQL and SQLite. The table follows the
    /// same quoting rules as FROM/JOIN targets. Once a table has a SQL alias,
    /// reference that alias with [`Expr::qualified`] instead.
    pub fn table_column(table: impl Into<String>, column: impl Into<String>) -> Self {
        Expr::TableColumn {
            table: table.into(),
            name: column.into(),
        }
    }

    /// Create a literal value expression.
    pub fn lit(value: impl Into<Value>) -> Self {
        Expr::Literal(value.into())
    }

    /// Construct a row value for composite-key comparisons and membership.
    ///
    /// Comparisons such as `<` and `>` are lexicographic: the first unequal
    /// field determines the result. SQL NULL semantics apply to each field.
    /// Use the same field order in the corresponding ORDER BY for keyset
    /// pagination. An IN list contains other tuples of the same width.
    ///
    /// ```ignore
    /// let key = Expr::tuple([Expr::col("tenant_id"), Expr::col("id")]);
    /// let after = key.clone().gt(Expr::tuple([Expr::lit(7), Expr::lit(42)]));
    /// let selected = key.in_list(vec![
    ///     Expr::tuple([Expr::lit(7), Expr::lit(42)]),
    ///     Expr::tuple([Expr::lit(8), Expr::lit(10)]),
    /// ]);
    /// ```
    ///
    /// # Panics
    ///
    /// Panics if there are fewer than two fields or a field is itself a row
    /// value. Rendering a comparison or IN list with unequal widths also
    /// panics; use a scalar expression for a one-column key.
    pub fn tuple(fields: impl IntoIterator<Item = Expr>) -> Self {
        let tuple = Self::Tuple(fields.into_iter().collect());
        let _ = tuple.value_arity();
        tuple
    }

    /// Create a NULL literal.
    pub fn null() -> Self {
        Expr::Literal(Value::Null)
    }

    /// Create a raw SQL expression (escape hatch).
    pub fn raw(sql: impl Into<String>) -> Self {
        Expr::Raw(sql.into())
    }

    /// Create a placeholder for bound parameters.
    pub fn placeholder(index: usize) -> Self {
        Expr::Placeholder(index)
    }

    // ==================== Comparison Operators ====================

    /// Equal to (=)
    pub fn eq(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::Eq,
            right: Box::new(other.into()),
        }
    }

    /// Generated joins retain referenced-key semantics until their dialect is
    /// known. Ordinary comparisons and explicit user joins keep `eq` semantics.
    pub(crate) fn referenced_key_eq(self, referencing: Expr) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::ReferencedKeyEq,
            right: Box::new(referencing),
        }
    }

    /// Not equal to (<>)
    pub fn ne(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::Ne,
            right: Box::new(other.into()),
        }
    }

    /// Less than (<)
    pub fn lt(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::Lt,
            right: Box::new(other.into()),
        }
    }

    /// Less than or equal to (<=)
    pub fn le(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::Le,
            right: Box::new(other.into()),
        }
    }

    /// Greater than (>)
    pub fn gt(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::Gt,
            right: Box::new(other.into()),
        }
    }

    /// Greater than or equal to (>=)
    pub fn ge(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::Ge,
            right: Box::new(other.into()),
        }
    }

    // ==================== Logical Operators ====================

    /// Logical AND
    pub fn and(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::And,
            right: Box::new(other.into()),
        }
    }

    /// Logical OR
    pub fn or(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::Or,
            right: Box::new(other.into()),
        }
    }

    /// Logical NOT
    pub fn not(self) -> Self {
        Expr::Unary {
            op: UnaryOp::Not,
            expr: Box::new(self),
        }
    }

    // ==================== Null Checks ====================

    /// IS NULL. For a tuple, TRUE only when every field is NULL.
    /// Rendering a multi-column scalar subquery's NULL test panics before
    /// collecting parameters; that form is not portable across dialects.
    pub fn is_null(self) -> Self {
        Expr::IsNull {
            expr: Box::new(self),
            negated: false,
        }
    }

    /// IS NOT NULL. For a tuple, TRUE only when every field is non-NULL.
    /// A tuple containing both NULL and non-NULL fields satisfies neither test.
    /// Multi-column scalar subqueries have the same restriction as [`Self::is_null`].
    pub fn is_not_null(self) -> Self {
        Expr::IsNull {
            expr: Box::new(self),
            negated: true,
        }
    }

    /// IS DISTINCT FROM (NULL-safe comparison: returns TRUE/FALSE, never NULL)
    ///
    /// Unlike `!=`, this returns TRUE when comparing NULL to a non-NULL value,
    /// and FALSE when comparing NULL to NULL.
    pub fn is_distinct_from(self, other: impl Into<Expr>) -> Self {
        Expr::IsDistinctFrom {
            left: Box::new(self),
            right: Box::new(other.into()),
            negated: false,
        }
    }

    /// IS NOT DISTINCT FROM (NULL-safe equality: returns TRUE/FALSE, never NULL)
    ///
    /// Unlike `=`, this returns TRUE when comparing NULL to NULL,
    /// and FALSE when comparing NULL to a non-NULL value.
    pub fn is_not_distinct_from(self, other: impl Into<Expr>) -> Self {
        Expr::IsDistinctFrom {
            left: Box::new(self),
            right: Box::new(other.into()),
            negated: true,
        }
    }

    // ==================== Type Casting ====================

    /// CAST expression to a specific SQL type.
    ///
    /// # Example
    /// ```ignore
    /// Expr::col("price").cast("DECIMAL(10, 2)")
    /// // Generates: CAST("price" AS DECIMAL(10, 2))
    /// ```
    pub fn cast(self, type_name: impl Into<String>) -> Self {
        Expr::Cast {
            expr: Box::new(self),
            type_name: type_name.into(),
        }
    }

    // ==================== Pattern Matching ====================

    /// LIKE pattern match
    pub fn like(self, pattern: impl Into<String>) -> Self {
        Expr::Like {
            expr: Box::new(self),
            pattern: pattern.into(),
            negated: false,
            case_insensitive: false,
        }
    }

    /// NOT LIKE pattern match
    pub fn not_like(self, pattern: impl Into<String>) -> Self {
        Expr::Like {
            expr: Box::new(self),
            pattern: pattern.into(),
            negated: true,
            case_insensitive: false,
        }
    }

    /// ILIKE (case-insensitive) pattern match (PostgreSQL)
    pub fn ilike(self, pattern: impl Into<String>) -> Self {
        Expr::Like {
            expr: Box::new(self),
            pattern: pattern.into(),
            negated: false,
            case_insensitive: true,
        }
    }

    /// NOT ILIKE pattern match (PostgreSQL)
    pub fn not_ilike(self, pattern: impl Into<String>) -> Self {
        Expr::Like {
            expr: Box::new(self),
            pattern: pattern.into(),
            negated: true,
            case_insensitive: true,
        }
    }

    /// Check if column contains the given substring (LIKE '%pattern%').
    ///
    /// # Example
    /// ```ignore
    /// Expr::col("name").contains("man")
    /// // Generates: "name" LIKE '%man%'
    /// ```
    pub fn contains(self, pattern: impl AsRef<str>) -> Self {
        let pattern = format!("%{}%", pattern.as_ref());
        Expr::Like {
            expr: Box::new(self),
            pattern,
            negated: false,
            case_insensitive: false,
        }
    }

    /// Check if column starts with the given prefix (LIKE 'pattern%').
    ///
    /// # Example
    /// ```ignore
    /// Expr::col("name").starts_with("Spider")
    /// // Generates: "name" LIKE 'Spider%'
    /// ```
    pub fn starts_with(self, pattern: impl AsRef<str>) -> Self {
        let pattern = format!("{}%", pattern.as_ref());
        Expr::Like {
            expr: Box::new(self),
            pattern,
            negated: false,
            case_insensitive: false,
        }
    }

    /// Check if column ends with the given suffix (LIKE '%pattern').
    ///
    /// # Example
    /// ```ignore
    /// Expr::col("name").ends_with("man")
    /// // Generates: "name" LIKE '%man'
    /// ```
    pub fn ends_with(self, pattern: impl AsRef<str>) -> Self {
        let pattern = format!("%{}", pattern.as_ref());
        Expr::Like {
            expr: Box::new(self),
            pattern,
            negated: false,
            case_insensitive: false,
        }
    }

    /// Case-insensitive contains (ILIKE '%pattern%' or LOWER fallback).
    pub fn icontains(self, pattern: impl AsRef<str>) -> Self {
        let pattern = format!("%{}%", pattern.as_ref());
        Expr::Like {
            expr: Box::new(self),
            pattern,
            negated: false,
            case_insensitive: true,
        }
    }

    /// Case-insensitive starts_with (ILIKE 'pattern%' or LOWER fallback).
    pub fn istarts_with(self, pattern: impl AsRef<str>) -> Self {
        let pattern = format!("{}%", pattern.as_ref());
        Expr::Like {
            expr: Box::new(self),
            pattern,
            negated: false,
            case_insensitive: true,
        }
    }

    /// Case-insensitive ends_with (ILIKE '%pattern' or LOWER fallback).
    pub fn iends_with(self, pattern: impl AsRef<str>) -> Self {
        let pattern = format!("%{}", pattern.as_ref());
        Expr::Like {
            expr: Box::new(self),
            pattern,
            negated: false,
            case_insensitive: true,
        }
    }

    // ==================== IN Expressions ====================

    /// IN list of values. Composite keys use tuples of the same width;
    /// SQLite renders their list as a VALUES subquery. An empty list is FALSE.
    pub fn in_list(self, values: Vec<impl Into<Expr>>) -> Self {
        Expr::In {
            expr: Box::new(self),
            values: values.into_iter().map(Into::into).collect(),
            negated: false,
        }
    }

    /// NOT IN list of values. Composite keys use tuples of the same width.
    /// SQL NULL semantics apply; an empty list is TRUE even for NULL fields.
    pub fn not_in_list(self, values: Vec<impl Into<Expr>>) -> Self {
        Expr::In {
            expr: Box::new(self),
            values: values.into_iter().map(Into::into).collect(),
            negated: true,
        }
    }

    // ==================== BETWEEN ====================

    /// BETWEEN low AND high.
    ///
    /// Tuple bounds are supported on PostgreSQL and SQLite. Rendering row
    /// BETWEEN on MySQL/MariaDB panics before collecting parameters.
    pub fn between(self, low: impl Into<Expr>, high: impl Into<Expr>) -> Self {
        Expr::Between {
            expr: Box::new(self),
            low: Box::new(low.into()),
            high: Box::new(high.into()),
            negated: false,
        }
    }

    /// NOT BETWEEN low AND high. Tuple bounds have the same dialect
    /// restrictions as [`Self::between`].
    pub fn not_between(self, low: impl Into<Expr>, high: impl Into<Expr>) -> Self {
        Expr::Between {
            expr: Box::new(self),
            low: Box::new(low.into()),
            high: Box::new(high.into()),
            negated: true,
        }
    }

    // ==================== Arithmetic Operators ====================

    /// Addition (+)
    pub fn add(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::Add,
            right: Box::new(other.into()),
        }
    }

    /// Subtraction (-)
    pub fn sub(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::Sub,
            right: Box::new(other.into()),
        }
    }

    /// Multiplication (*)
    pub fn mul(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::Mul,
            right: Box::new(other.into()),
        }
    }

    /// Division (/)
    pub fn div(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::Div,
            right: Box::new(other.into()),
        }
    }

    /// Modulo (%)
    pub fn modulo(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::Mod,
            right: Box::new(other.into()),
        }
    }

    /// Negation (unary -)
    pub fn neg(self) -> Self {
        Expr::Unary {
            op: UnaryOp::Neg,
            expr: Box::new(self),
        }
    }

    // ==================== String Operations ====================

    /// String concatenation (||)
    pub fn concat(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::Concat,
            right: Box::new(other.into()),
        }
    }

    // ==================== Array Operations (PostgreSQL) ====================

    /// Array contains (@>). Tests if this array contains all elements of `other`.
    pub fn array_contains(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::ArrayContains,
            right: Box::new(other.into()),
        }
    }

    /// Array contained by (<@). Tests if this array is contained by `other`.
    pub fn array_contained_by(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::ArrayContainedBy,
            right: Box::new(other.into()),
        }
    }

    /// Array overlap (&&). Tests if this array has any elements in common with `other`.
    pub fn array_overlap(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::ArrayOverlap,
            right: Box::new(other.into()),
        }
    }

    /// ANY(array) = value. Tests if any element of the array equals the value.
    ///
    /// Generates: `value = ANY(array_column)`
    pub fn array_any_eq(self, value: impl Into<Expr>) -> Self {
        let val = value.into();
        Expr::Binary {
            left: Box::new(val),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Function {
                name: "ANY".to_string(),
                args: vec![self],
            }),
        }
    }

    // ==================== Bitwise Operators ====================

    /// Bitwise AND (&)
    pub fn bit_and(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::BitAnd,
            right: Box::new(other.into()),
        }
    }

    /// Bitwise OR (|)
    pub fn bit_or(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::BitOr,
            right: Box::new(other.into()),
        }
    }

    /// Bitwise XOR (`#` on PostgreSQL, `^` on MySQL).
    ///
    /// SQLite lowers this to `(left | right) & ~(left & right)`, evaluating
    /// each operand once and retaining signed integer and NULL semantics.
    pub fn bit_xor(self, other: impl Into<Expr>) -> Self {
        Expr::Binary {
            left: Box::new(self),
            op: BinaryOp::BitXor,
            right: Box::new(other.into()),
        }
    }

    /// Bitwise NOT (~)
    pub fn bit_not(self) -> Self {
        Expr::Unary {
            op: UnaryOp::BitwiseNot,
            expr: Box::new(self),
        }
    }

    // ==================== CASE Expression ====================

    /// Start building a CASE expression.
    ///
    /// # Example
    /// ```ignore
    /// Expr::case()
    ///     .when(Expr::col("status").eq("active"), "Yes")
    ///     .when(Expr::col("status").eq("pending"), "Maybe")
    ///     .otherwise("No")
    /// ```
    pub fn case() -> CaseBuilder {
        CaseBuilder {
            when_clauses: Vec::new(),
        }
    }

    // ==================== Aggregate Functions ====================

    /// COUNT(*) aggregate function.
    pub fn count_star() -> Self {
        Expr::CountStar
    }

    /// COUNT(expr) aggregate function.
    pub fn count(self) -> Self {
        Expr::Function {
            name: "COUNT".to_string(),
            args: vec![self],
        }
    }

    /// Count distinct non-NULL values of this expression.
    pub fn count_distinct(self) -> Self {
        crate::Aggregate::count(self).distinct().build()
    }

    /// Count rows matching a predicate, including rows whose columns are NULL.
    pub fn count_where(predicate: Expr) -> Self {
        crate::Aggregate::count_where(predicate)
    }

    /// SUM(expr) aggregate function.
    pub fn sum(self) -> Self {
        Expr::Function {
            name: "SUM".to_string(),
            args: vec![self],
        }
    }

    /// AVG(expr) aggregate function.
    pub fn avg(self) -> Self {
        Expr::Function {
            name: "AVG".to_string(),
            args: vec![self],
        }
    }

    /// MIN(expr) aggregate function.
    pub fn min(self) -> Self {
        Expr::Function {
            name: "MIN".to_string(),
            args: vec![self],
        }
    }

    /// MAX(expr) aggregate function.
    pub fn max(self) -> Self {
        Expr::Function {
            name: "MAX".to_string(),
            args: vec![self],
        }
    }

    /// Create a generic function call.
    pub fn function(name: impl Into<String>, args: Vec<Expr>) -> Self {
        Expr::Function {
            name: name.into(),
            args,
        }
    }

    // ==================== Window Functions ====================

    /// ROW_NUMBER() window function.
    /// Returns the sequential number of a row within a partition.
    pub fn row_number() -> Self {
        Expr::Function {
            name: "ROW_NUMBER".to_string(),
            args: vec![],
        }
    }

    /// RANK() window function.
    /// Returns the rank of the current row with gaps.
    pub fn rank() -> Self {
        Expr::Function {
            name: "RANK".to_string(),
            args: vec![],
        }
    }

    /// DENSE_RANK() window function.
    /// Returns the rank of the current row without gaps.
    pub fn dense_rank() -> Self {
        Expr::Function {
            name: "DENSE_RANK".to_string(),
            args: vec![],
        }
    }

    /// PERCENT_RANK() window function.
    /// Returns the relative rank of the current row.
    pub fn percent_rank() -> Self {
        Expr::Function {
            name: "PERCENT_RANK".to_string(),
            args: vec![],
        }
    }

    /// CUME_DIST() window function.
    /// Returns the cumulative distribution of a value.
    pub fn cume_dist() -> Self {
        Expr::Function {
            name: "CUME_DIST".to_string(),
            args: vec![],
        }
    }

    /// NTILE(n) window function.
    /// Divides rows into n groups and returns the group number.
    pub fn ntile(n: i64) -> Self {
        Expr::Function {
            name: "NTILE".to_string(),
            args: vec![Expr::Literal(Value::BigInt(n))],
        }
    }

    /// LAG(expr) window function with default offset of 1.
    /// Returns the value of expr from the row that precedes the current row.
    pub fn lag(self) -> Self {
        Expr::Function {
            name: "LAG".to_string(),
            args: vec![self],
        }
    }

    /// LAG(expr, offset) window function.
    /// Returns the value of expr from the row at the given offset before current row.
    pub fn lag_offset(self, offset: i64) -> Self {
        Expr::Function {
            name: "LAG".to_string(),
            args: vec![self, Expr::Literal(Value::BigInt(offset))],
        }
    }

    /// LAG(expr, offset, default) window function.
    /// Returns the value of expr or default if the offset row doesn't exist.
    pub fn lag_with_default(self, offset: i64, default: impl Into<Expr>) -> Self {
        Expr::Function {
            name: "LAG".to_string(),
            args: vec![self, Expr::Literal(Value::BigInt(offset)), default.into()],
        }
    }

    /// LEAD(expr) window function with default offset of 1.
    /// Returns the value of expr from the row that follows the current row.
    pub fn lead(self) -> Self {
        Expr::Function {
            name: "LEAD".to_string(),
            args: vec![self],
        }
    }

    /// LEAD(expr, offset) window function.
    /// Returns the value of expr from the row at the given offset after current row.
    pub fn lead_offset(self, offset: i64) -> Self {
        Expr::Function {
            name: "LEAD".to_string(),
            args: vec![self, Expr::Literal(Value::BigInt(offset))],
        }
    }

    /// LEAD(expr, offset, default) window function.
    /// Returns the value of expr or default if the offset row doesn't exist.
    pub fn lead_with_default(self, offset: i64, default: impl Into<Expr>) -> Self {
        Expr::Function {
            name: "LEAD".to_string(),
            args: vec![self, Expr::Literal(Value::BigInt(offset)), default.into()],
        }
    }

    /// FIRST_VALUE(expr) window function.
    /// Returns the first value within the window frame.
    pub fn first_value(self) -> Self {
        Expr::Function {
            name: "FIRST_VALUE".to_string(),
            args: vec![self],
        }
    }

    /// LAST_VALUE(expr) window function.
    /// Returns the last value within the window frame.
    pub fn last_value(self) -> Self {
        Expr::Function {
            name: "LAST_VALUE".to_string(),
            args: vec![self],
        }
    }

    /// NTH_VALUE(expr, n) window function.
    /// Returns the nth value within the window frame.
    pub fn nth_value(self, n: i64) -> Self {
        Expr::Function {
            name: "NTH_VALUE".to_string(),
            args: vec![self, Expr::Literal(Value::BigInt(n))],
        }
    }

    // ==================== Window OVER Clause ====================

    /// Start building a window function with OVER clause.
    ///
    /// # Example
    /// ```ignore
    /// // ROW_NUMBER() OVER (PARTITION BY department ORDER BY salary DESC)
    /// Expr::row_number()
    ///     .over()
    ///     .partition_by(Expr::col("department"))
    ///     .order_by(Expr::col("salary").desc())
    ///     .build()
    ///
    /// // SUM(amount) OVER (PARTITION BY customer_id)
    /// Expr::col("amount").sum()
    ///     .over()
    ///     .partition_by(Expr::col("customer_id"))
    ///     .build()
    /// ```
    pub fn over(self) -> WindowBuilder {
        WindowBuilder {
            function: self,
            partition_by: Vec::new(),
            order_by: Vec::new(),
            frame: None,
        }
    }

    // ==================== NULL Handling Functions ====================

    /// COALESCE function: returns the first non-NULL argument.
    ///
    /// # Example
    /// ```ignore
    /// Expr::coalesce(vec![Expr::col("nickname"), Expr::col("name"), Expr::lit("Anonymous")])
    /// // Generates: COALESCE("nickname", "name", 'Anonymous')
    /// ```
    pub fn coalesce(args: Vec<impl Into<Expr>>) -> Self {
        Expr::Function {
            name: "COALESCE".to_string(),
            args: args.into_iter().map(Into::into).collect(),
        }
    }

    /// NULLIF function: returns NULL if both arguments are equal, otherwise returns the first.
    ///
    /// # Example
    /// ```ignore
    /// Expr::nullif(Expr::col("value"), Expr::lit(0))
    /// // Generates: NULLIF("value", 0)
    /// ```
    pub fn nullif(expr1: impl Into<Expr>, expr2: impl Into<Expr>) -> Self {
        Expr::Function {
            name: "NULLIF".to_string(),
            args: vec![expr1.into(), expr2.into()],
        }
    }

    /// IFNULL/NVL function (dialect-specific): returns expr2 if expr1 is NULL.
    ///
    /// This generates IFNULL for SQLite/MySQL or COALESCE for PostgreSQL.
    pub fn ifnull(expr1: impl Into<Expr>, expr2: impl Into<Expr>) -> Self {
        // Use COALESCE as it's more portable
        Expr::Function {
            name: "COALESCE".to_string(),
            args: vec![expr1.into(), expr2.into()],
        }
    }

    // ==================== String Functions ====================

    /// UPPER function: converts string to uppercase.
    pub fn upper(self) -> Self {
        Expr::Function {
            name: "UPPER".to_string(),
            args: vec![self],
        }
    }

    /// LOWER function: converts string to lowercase.
    pub fn lower(self) -> Self {
        Expr::Function {
            name: "LOWER".to_string(),
            args: vec![self],
        }
    }

    /// LENGTH function: returns the length of a string.
    pub fn length(self) -> Self {
        Expr::Function {
            name: "LENGTH".to_string(),
            args: vec![self],
        }
    }

    /// TRIM function: removes leading and trailing whitespace.
    pub fn trim(self) -> Self {
        Expr::Function {
            name: "TRIM".to_string(),
            args: vec![self],
        }
    }

    /// LTRIM function: removes leading whitespace.
    pub fn ltrim(self) -> Self {
        Expr::Function {
            name: "LTRIM".to_string(),
            args: vec![self],
        }
    }

    /// RTRIM function: removes trailing whitespace.
    pub fn rtrim(self) -> Self {
        Expr::Function {
            name: "RTRIM".to_string(),
            args: vec![self],
        }
    }

    /// SUBSTR/SUBSTRING function: extracts a substring.
    ///
    /// # Arguments
    /// * `start` - 1-based start position
    /// * `length` - Optional length of substring
    pub fn substr(self, start: impl Into<Expr>, length: Option<impl Into<Expr>>) -> Self {
        let mut args = vec![self, start.into()];
        if let Some(len) = length {
            args.push(len.into());
        }
        Expr::Function {
            name: "SUBSTR".to_string(),
            args,
        }
    }

    /// REPLACE function: replaces occurrences of a substring.
    pub fn replace(self, from: impl Into<Expr>, to: impl Into<Expr>) -> Self {
        Expr::Function {
            name: "REPLACE".to_string(),
            args: vec![self, from.into(), to.into()],
        }
    }

    // ==================== Numeric Functions ====================

    /// ABS function: returns absolute value.
    pub fn abs(self) -> Self {
        Expr::Function {
            name: "ABS".to_string(),
            args: vec![self],
        }
    }

    /// ROUND function: rounds to specified decimal places.
    pub fn round(self, decimals: impl Into<Expr>) -> Self {
        Expr::Function {
            name: "ROUND".to_string(),
            args: vec![self, decimals.into()],
        }
    }

    /// FLOOR function: rounds down to nearest integer.
    pub fn floor(self) -> Self {
        Expr::Function {
            name: "FLOOR".to_string(),
            args: vec![self],
        }
    }

    /// CEIL/CEILING function: rounds up to nearest integer.
    pub fn ceil(self) -> Self {
        Expr::Function {
            name: "CEIL".to_string(),
            args: vec![self],
        }
    }

    // ==================== Ordering ====================

    /// Create an ascending ORDER BY expression.
    pub fn asc(self) -> OrderBy {
        OrderBy {
            expr: self,
            direction: OrderDirection::Asc,
            nulls: None,
        }
    }

    /// Create a descending ORDER BY expression.
    pub fn desc(self) -> OrderBy {
        OrderBy {
            expr: self,
            direction: OrderDirection::Desc,
            nulls: None,
        }
    }

    // ==================== Utility ====================

    /// Wrap expression in parentheses.
    pub fn paren(self) -> Self {
        Expr::Paren(Box::new(self))
    }

    /// Create a subquery expression.
    pub fn subquery(sql: impl Into<String>) -> Self {
        Expr::Subquery(sql.into())
    }

    // ==================== EXISTS Expressions ====================

    /// Create an EXISTS subquery expression.
    ///
    /// # Arguments
    /// * `subquery_sql` - The SELECT subquery SQL (without outer parentheses)
    /// * `params` - Parameters for the subquery
    ///
    /// # Example
    /// ```ignore
    /// // EXISTS (SELECT 1 FROM orders WHERE orders.customer_id = customers.id)
    /// Expr::exists(
    ///     "SELECT 1 FROM orders WHERE orders.customer_id = customers.id",
    ///     vec![]
    /// )
    /// ```
    pub fn exists(subquery_sql: impl Into<String>, params: Vec<Value>) -> Self {
        Expr::Exists {
            subquery: subquery_sql.into(),
            params,
            negated: false,
        }
    }

    /// Create a NOT EXISTS subquery expression.
    ///
    /// # Arguments
    /// * `subquery_sql` - The SELECT subquery SQL (without outer parentheses)
    /// * `params` - Parameters for the subquery
    ///
    /// # Example
    /// ```ignore
    /// // NOT EXISTS (SELECT 1 FROM orders WHERE orders.customer_id = customers.id)
    /// Expr::not_exists(
    ///     "SELECT 1 FROM orders WHERE orders.customer_id = customers.id",
    ///     vec![]
    /// )
    /// ```
    pub fn not_exists(subquery_sql: impl Into<String>, params: Vec<Value>) -> Self {
        Expr::Exists {
            subquery: subquery_sql.into(),
            params,
            negated: true,
        }
    }

    /// Create an EXISTS subquery expression from a query builder.
    pub fn exists_query(subquery: SelectQuery) -> Self {
        Expr::ExistsQuery {
            subquery: Box::new(subquery),
            negated: false,
        }
    }

    /// Create a NOT EXISTS subquery expression from a query builder.
    pub fn not_exists_query(subquery: SelectQuery) -> Self {
        Expr::ExistsQuery {
            subquery: Box::new(subquery),
            negated: true,
        }
    }

    /// `self IN (SELECT ...)` from a query builder (`Select::into_query`).
    ///
    /// The subquery's parameters are carried along and renumbered for the
    /// enclosing statement.
    pub fn in_query(self, subquery: SelectQuery) -> Self {
        Expr::InQuery {
            expr: Box::new(self),
            subquery: Box::new(subquery),
            negated: false,
        }
    }

    /// `self NOT IN (SELECT ...)` from a query builder.
    pub fn not_in_query(self, subquery: SelectQuery) -> Self {
        Expr::InQuery {
            expr: Box::new(self),
            subquery: Box::new(subquery),
            negated: true,
        }
    }

    /// Test scalar or tuple membership in a completed projection, compound
    /// query, CTE or derived table. The query must project one result column
    /// for each field of the left operand, in the same order.
    /// MySQL/MariaDB require a separate scope for paginated membership.
    /// MariaDB cannot resolve outer references from inside that scope.
    ///
    /// ```ignore
    /// let ids = select!(Order).filter(Expr::col("open").eq(true))
    ///     .project("id", Expr::col("customer_id"));
    /// let customers = select!(Customer).filter(Expr::col("id").in_set(ids));
    /// ```
    pub fn in_set(self, query: impl crate::SetQuery) -> Self {
        Self::InSet {
            expr: Box::new(self),
            subquery: SetSubquery::new(query),
            negated: false,
        }
    }

    /// Negated [`Self::in_set`]. SQL's three-valued NOT IN semantics apply,
    /// including when a projected value is NULL.
    pub fn not_in_set(self, query: impl crate::SetQuery) -> Self {
        Self::InSet {
            expr: Box::new(self),
            subquery: SetSubquery::new(query),
            negated: true,
        }
    }

    /// Test membership in the values projected by a model SELECT. The
    /// subquery can return any number of rows and use included relationships.
    /// For composite keys, pass a tuple of projected expressions matching
    /// the width and field order of this tuple.
    pub fn in_select<M: Model>(self, select: Select<M>, value: Expr) -> Self {
        self.model_membership(select, value, false)
    }

    /// Test that this value or tuple is absent from the projected SELECT.
    /// SQL's normal three-valued NOT IN semantics apply to NULLs.
    pub fn not_in_select<M: Model>(self, select: Select<M>, value: Expr) -> Self {
        self.model_membership(select, value, true)
    }

    fn model_membership<M: Model>(self, select: Select<M>, value: Expr, negated: bool) -> Self {
        Self::InModelSelect {
            expr: Box::new(self),
            subquery: Box::new(select.model_subquery(Some(value))),
            negated,
        }
    }

    // ==================== JSON Functions ====================

    /// Extract a JSON value by key (returns JSON).
    ///
    /// SQL equivalent (keys and paths are bound at execution):
    /// - PostgreSQL: `expr -> 'key'`
    /// - MySQL: `JSON_EXTRACT(expr, '$.key')`
    /// - SQLite: `expr -> '$.key'` (SQLite 3.38.0+)
    ///
    /// JSON strings retain their quotes, and JSON null remains distinct from
    /// SQL NULL (a missing key). Use [`Self::json_get_text`] for a SQL scalar.
    ///
    /// # Example
    /// ```ignore
    /// Expr::col("data").json_get("name")
    /// // PostgreSQL: "data" -> 'name'
    /// // MySQL: JSON_EXTRACT("data", '$.name')
    /// ```
    pub fn json_get(self, key: impl Into<String>) -> Self {
        Expr::JsonExtract {
            expr: Box::new(self),
            path: JsonPath::Key(key.into()),
        }
    }

    /// Extract a JSON value by array index (returns JSON). Negative indices count from the end.
    ///
    /// SQL equivalent (keys and paths are bound at execution):
    /// - PostgreSQL: `expr -> 0`
    /// - MySQL: `JSON_EXTRACT(expr, '$[0]')`
    /// - SQLite: `expr -> '$[0]'` (SQLite 3.38.0+)
    ///
    /// # Example
    /// ```ignore
    /// Expr::col("items").json_get_index(0)
    /// // PostgreSQL: "items" -> 0
    /// ```
    pub fn json_get_index(self, index: i64) -> Self {
        Expr::JsonExtract {
            expr: Box::new(self),
            path: JsonPath::Index(index),
        }
    }

    /// Extract a JSON value as text by key.
    ///
    /// SQL equivalent (keys and paths are bound at execution):
    /// - PostgreSQL: `expr ->> 'key'`
    /// - MySQL: `JSON_UNQUOTE(JSON_EXTRACT(expr, '$.key'))`
    /// - SQLite: `json_extract(expr, '$.key')` (native SQL text/number/null)
    ///
    /// # Example
    /// ```ignore
    /// Expr::col("data").json_get_text("name")
    /// // PostgreSQL: "data" ->> 'name'
    /// ```
    pub fn json_get_text(self, key: impl Into<String>) -> Self {
        Expr::JsonExtractText {
            expr: Box::new(self),
            path: JsonPath::Key(key.into()),
        }
    }

    /// Extract a JSON value as text by array index. Negative indices count from the end.
    ///
    /// # Example
    /// ```ignore
    /// Expr::col("items").json_get_text_index(0)
    /// // PostgreSQL: "items" ->> 0
    /// ```
    pub fn json_get_text_index(self, index: i64) -> Self {
        Expr::JsonExtractText {
            expr: Box::new(self),
            path: JsonPath::Index(index),
        }
    }

    /// Extract a nested JSON value by path (returns JSON).
    ///
    /// SQL equivalent (keys and paths are bound at execution):
    /// - PostgreSQL: `expr #> '{path, to, value}'`
    /// - MySQL: `JSON_EXTRACT(expr, '$.path.to.value')`
    /// - SQLite: `expr -> '$.path.to.value'` (SQLite 3.38.0+)
    ///
    /// # Example
    /// ```ignore
    /// Expr::col("data").json_path(&["address", "city"])
    /// // PostgreSQL: "data" #> '{address, city}'
    /// ```
    pub fn json_path(self, path: &[&str]) -> Self {
        Expr::JsonExtractPath {
            expr: Box::new(self),
            path: path.iter().map(|s| (*s).to_string()).collect(),
        }
    }

    /// Extract a nested JSON value by path as text.
    ///
    /// SQL equivalent (keys and paths are bound at execution):
    /// - PostgreSQL: `expr #>> '{path, to, value}'`
    /// - MySQL: `JSON_UNQUOTE(JSON_EXTRACT(expr, '$.path.to.value'))`
    /// - SQLite: `json_extract(expr, '$.path.to.value')`
    ///
    /// # Example
    /// ```ignore
    /// Expr::col("data").json_path_text(&["address", "city"])
    /// // PostgreSQL: "data" #>> '{address, city}'
    /// ```
    pub fn json_path_text(self, path: &[&str]) -> Self {
        Expr::JsonExtractPathText {
            expr: Box::new(self),
            path: path.iter().map(|s| (*s).to_string()).collect(),
        }
    }

    /// Check if JSON contains another JSON value.
    ///
    /// Generates dialect-specific SQL:
    /// - PostgreSQL: `expr @> other` (JSONB only)
    /// - MySQL: `JSON_CONTAINS(expr, other)`
    /// - SQLite: a recursive JSON1 expression for structural containment
    ///
    /// SQLite requires version 3.38 or newer with JSON1 enabled.
    /// SQLite follows PostgreSQL's structural rules: object keys must match at
    /// the same nesting level, and arrays ignore element order and duplicates.
    /// A top-level array can also contain a primitive value. JSON numbers use
    /// SQLite's INTEGER/REAL comparison; JSON booleans remain distinct from numbers.
    /// SQL NULL yields SQL NULL, while JSON `null` is a value. Invalid JSON and
    /// objects with duplicate keys produce a SQLite JSON error. The latter are
    /// rejected instead of choosing a database-specific key normalization.
    /// MySQL retains its native, more permissive nested-array containment rules.
    ///
    /// # Example
    /// ```ignore
    /// Expr::col("tags").json_contains(Expr::lit(r#"["rust"]"#))
    /// // PostgreSQL: "tags" @> '["rust"]'
    /// ```
    pub fn json_contains(self, other: impl Into<Expr>) -> Self {
        Expr::JsonContains {
            expr: Box::new(self),
            other: Box::new(other.into()),
        }
    }

    /// Check if JSON is contained by another JSON value.
    ///
    /// Generates dialect-specific SQL:
    /// - PostgreSQL: `expr <@ other` (JSONB only)
    /// - MySQL: `JSON_CONTAINS(other, expr)`
    /// - SQLite: the reverse of [`Expr::json_contains`], with the same JSON1
    ///   type, SQL NULL, and duplicate-key rules
    ///
    /// # Example
    /// ```ignore
    /// Expr::col("tags").json_contained_by(Expr::lit(r#"["rust", "python", "go"]"#))
    /// ```
    pub fn json_contained_by(self, other: impl Into<Expr>) -> Self {
        Expr::JsonContainedBy {
            expr: Box::new(self),
            other: Box::new(other.into()),
        }
    }

    /// Check if JSON object has a specific key.
    ///
    /// SQL equivalent (keys and paths are bound at execution):
    /// - PostgreSQL: `expr ? 'key'` (JSONB only)
    /// - MySQL: `JSON_CONTAINS_PATH(expr, 'one', '$.key')`
    /// - SQLite: `json_type(expr, '$.key') IS NOT NULL`
    ///
    /// # Example
    /// ```ignore
    /// Expr::col("data").json_has_key("email")
    /// // PostgreSQL: "data" ? 'email'
    /// ```
    pub fn json_has_key(self, key: impl Into<String>) -> Self {
        Expr::JsonHasKey {
            expr: Box::new(self),
            key: key.into(),
        }
    }

    /// Check if JSON object has any of the specified keys. An empty set yields false.
    ///
    /// SQL equivalent (keys and paths are bound at execution):
    /// - PostgreSQL: `expr ?| array['key1', 'key2']` (JSONB only)
    /// - MySQL: `JSON_CONTAINS_PATH(expr, 'one', '$.key1', '$.key2')`
    ///
    /// # Example
    /// ```ignore
    /// Expr::col("data").json_has_any_key(&["email", "phone"])
    /// // PostgreSQL: "data" ?| array['email', 'phone']
    /// ```
    pub fn json_has_any_key(self, keys: &[&str]) -> Self {
        Expr::JsonHasAnyKey {
            expr: Box::new(self),
            keys: keys.iter().map(|s| (*s).to_string()).collect(),
        }
    }

    /// Check if JSON object has all of the specified keys. An empty set yields true.
    ///
    /// SQL equivalent (keys and paths are bound at execution):
    /// - PostgreSQL: `expr ?& array['key1', 'key2']` (JSONB only)
    /// - MySQL: `JSON_CONTAINS_PATH(expr, 'all', '$.key1', '$.key2')`
    ///
    /// # Example
    /// ```ignore
    /// Expr::col("data").json_has_all_keys(&["email", "phone"])
    /// // PostgreSQL: "data" ?& array['email', 'phone']
    /// ```
    pub fn json_has_all_keys(self, keys: &[&str]) -> Self {
        Expr::JsonHasAllKeys {
            expr: Box::new(self),
            keys: keys.iter().map(|s| (*s).to_string()).collect(),
        }
    }

    /// Get the length of a JSON array.
    ///
    /// Generates dialect-specific SQL:
    /// - PostgreSQL: `jsonb_array_length(expr)`
    /// - MySQL: `JSON_LENGTH(expr)`
    /// - SQLite: `json_array_length(expr)`
    ///
    /// # Example
    /// ```ignore
    /// Expr::col("items").json_array_length()
    /// ```
    pub fn json_array_length(self) -> Self {
        Expr::JsonArrayLength {
            expr: Box::new(self),
        }
    }

    /// Get the type of a JSON value.
    ///
    /// Generates dialect-specific SQL:
    /// - PostgreSQL: `jsonb_typeof(expr)`
    /// - MySQL: `JSON_TYPE(expr)`
    /// - SQLite: `json_type(expr)`
    ///
    /// # Example
    /// ```ignore
    /// Expr::col("data").json_typeof()
    /// ```
    pub fn json_typeof(self) -> Self {
        Expr::JsonTypeof {
            expr: Box::new(self),
        }
    }

    /// Set a JSON member or array element from an SQL scalar expression.
    ///
    /// SQL text is inserted as a JSON string, even if it looks like JSON.
    /// Rust `bool`, `Value::Json`, and `Value::Array` literals retain their
    /// JSON types. For a column or expression containing serialized JSON,
    /// use [`Self::json_set_json`] to preserve its structure. Dynamic SQL
    /// booleans retain the database's SQL type: SQLite and MySQL can represent
    /// them as integer zero/one. Use a JSON-valued expression when that
    /// distinction matters. Other SQL scalar types use native JSON conversion.
    /// Cast computed values explicitly when their SQL type matters, especially
    /// CASE/COALESCE parameters in an independently prepared PostgreSQL query.
    ///
    /// A SQL NULL replacement becomes JSON null; a SQL NULL document remains
    /// SQL NULL. Paths must be nonempty, keys cannot contain NUL, and indexes
    /// must be between zero and `i32::MAX`. Checked query/DML builders reject
    /// invalid paths before executing SQL or collecting bindings.
    ///
    /// These operations retain native path semantics. SQLite may create
    /// missing intermediate containers. PostgreSQL requires earlier path
    /// components to exist; MySQL/MariaDB retain their own missing-parent
    /// behavior. PostgreSQL/MySQL can append out-of-range array indexes;
    /// SQLite only appends at the next index. MySQL may also wrap a scalar as
    /// an array. Use existing containers and in-range indexes for portable
    /// behavior, and see [`JsonPath`] for PostgreSQL container interpretation.
    ///
    /// The database evaluates the expression within the UPDATE, so concurrent
    /// writers do not replace a document using an obsolete client-side copy.
    ///
    /// ```ignore
    /// let visits = [JsonPath::Key("visits".into())];
    /// let increment = Expr::col("data")
    ///     .json_get_text("visits")
    ///     .cast("bigint")
    ///     .add(1_i64);
    /// UpdateBuilder::<Profile>::empty()
    ///     .set_expr("data", Expr::col("data").json_set(&visits, increment))
    ///     .filter(Expr::col("id").eq(42_i64))
    ///     .execute(&cx, &conn).await;
    /// ```
    pub fn json_set(self, path: &[JsonPath], value: impl Into<Expr>) -> Self {
        self.json_mutation(path, value.into(), true, false)
    }

    /// Set a JSON member or array element from a JSON-valued expression.
    ///
    /// The value must produce JSON or text containing a complete JSON value;
    /// objects, arrays, booleans, numbers, quoted strings, and JSON null are
    /// preserved. SQL NULL writes JSON null. Invalid JSON follows the engine's
    /// error behavior. Unlike [`Self::json_set`], text is parsed as JSON.
    /// Typed numeric and `Value::Array` literals are encoded as JSON before
    /// binding; nonfinite numeric literals are rejected by checked builders.
    ///
    /// Uses `jsonb_set` on PostgreSQL, `json_set` on SQLite, and `JSON_SET`
    /// on MySQL/MariaDB. See [`Self::json_set`] for supported paths and native
    /// differences in missing-parent and array-index behavior.
    ///
    /// ```ignore
    /// let path = [
    ///     JsonPath::Key("items".into()),
    ///     JsonPath::Index(0),
    ///     JsonPath::Key("options".into()),
    /// ];
    /// let changed = Expr::col("data")
    ///     .json_set_json(&path, Expr::col("incoming_options"));
    /// ```
    pub fn json_set_json(self, path: &[JsonPath], value: impl Into<Expr>) -> Self {
        self.json_mutation(path, value.into(), true, true)
    }

    /// Replace an existing JSON member or array element from an SQL scalar.
    ///
    /// A missing path leaves the document unchanged. Value conversion, SQL
    /// NULL handling, and supported paths follow [`Self::json_set`].
    pub fn json_replace(self, path: &[JsonPath], value: impl Into<Expr>) -> Self {
        self.json_mutation(path, value.into(), false, false)
    }

    /// Replace an existing JSON member or array element from a JSON value.
    ///
    /// A missing path leaves the document unchanged. JSON parsing, SQL NULL
    /// handling, and supported paths follow [`Self::json_set_json`].
    pub fn json_replace_json(self, path: &[JsonPath], value: impl Into<Expr>) -> Self {
        self.json_mutation(path, value.into(), false, true)
    }

    /// Remove a JSON object member or array element, leaving a missing path
    /// unchanged. Removing an array element closes the gap between indexes.
    ///
    /// SQL NULL documents remain SQL NULL. Supported paths and native
    /// container semantics follow [`Self::json_set`]. Removing the document
    /// root is deliberately excluded because engines disagree on its meaning.
    pub fn json_remove(self, path: &[JsonPath]) -> Self {
        Expr::JsonRemove {
            expr: Box::new(self),
            path: path.to_vec(),
        }
    }

    fn json_mutation(
        self,
        path: &[JsonPath],
        value: Expr,
        create_missing: bool,
        parse_value: bool,
    ) -> Self {
        Expr::JsonSet {
            expr: Box::new(self),
            path: path.to_vec(),
            value: Box::new(value),
            create_missing,
            parse_value,
        }
    }

    // ==================== SQL Generation ====================

    pub(crate) fn tuple_fields(&self) -> Option<&[Self]> {
        match self {
            Self::Tuple(fields) => Some(fields),
            Self::Paren(expr) => expr.tuple_fields(),
            _ => None,
        }
    }

    /// Raw SQL may describe either a scalar or a row; its author owns the
    /// shape. Builder-owned rows have a known, validated number of fields.
    pub(crate) fn value_arity(&self) -> Option<usize> {
        match self {
            Self::Tuple(fields) => {
                assert!(fields.len() >= 2, "row values require at least two fields");
                assert!(
                    fields
                        .iter()
                        .all(|field| field.value_arity().is_none_or(|width| width == 1)),
                    "row values must contain scalar fields, not nested tuples"
                );
                Some(fields.len())
            }
            Self::Paren(expr) => expr.value_arity(),
            Self::ModelScalar(query) => query.value_arity(),
            Self::Raw(_) | Self::Subquery(_) => None,
            _ => Some(1),
        }
    }

    fn assert_same_arity(left: Option<usize>, right: Option<usize>) {
        if let (Some(left), Some(right)) = (left, right) {
            assert_eq!(
                left, right,
                "row-value operands must have the same number of fields"
            );
        }
    }

    fn assert_membership_arity(&self, values: &[Self]) -> bool {
        let width = self.value_arity();
        if let [Self::Subquery(_)] = values {
            return false;
        }
        let rows = width.is_some_and(|width| width > 1)
            || values.iter().any(|value| value.tuple_fields().is_some());
        for value in values {
            Self::assert_same_arity(width, value.value_arity());
            if rows {
                assert!(
                    value.tuple_fields().is_some(),
                    "row-value IN lists require tuples; use in_select or in_query for subqueries"
                );
            }
        }
        if let Some(first) = values.first() {
            for value in &values[1..] {
                Self::assert_same_arity(first.value_arity(), value.value_arity());
            }
        }
        rows
    }

    fn render_membership(
        &self,
        query: (String, Vec<Value>),
        negated: bool,
        precedence: u8,
        dialect: Dialect,
        params: &mut Vec<Value>,
        offset: usize,
    ) -> String {
        let left = self.build_operand(dialect, params, offset, precedence, false);
        let inner = embed_query(query, dialect, params, offset);
        let keyword = if negated { "NOT IN" } else { "IN" };
        format!("{left} {keyword} ({inner})")
    }

    /// Binding strength of the SQL this expression actually emits. Raw SQL is
    /// an escape hatch whose caller remains responsible for its own grouping.
    fn sql_precedence(&self, dialect: Dialect) -> u8 {
        match self {
            Expr::Binary { op, .. } => op.precedence_with_dialect(dialect),
            Expr::Unary {
                op: UnaryOp::Not, ..
            }
            | Expr::Exists { negated: true, .. }
            | Expr::ExistsQuery { negated: true, .. }
            | Expr::EagerExists { negated: true, .. }
            | Expr::SetExists { negated: true, .. } => 25,
            Expr::Unary {
                op: UnaryOp::BitwiseNot,
                ..
            } if dialect == Dialect::Postgres => 60,
            Expr::Unary { .. } => 100,
            // Empty membership emits a constant comparison, whose precedence
            // must still compose correctly with a later predicate.
            Expr::In { values, .. } if values.is_empty() => {
                BinaryOp::Eq.precedence_with_dialect(dialect)
            }
            Expr::In { .. }
            | Expr::InQuery { .. }
            | Expr::InModelSelect { .. }
            | Expr::InSet { .. }
            | Expr::Like { .. } => match dialect {
                Dialect::Postgres => 50,
                Dialect::Sqlite => 30,
                Dialect::Mysql => 40,
            },
            Expr::Between { .. } => match dialect {
                Dialect::Postgres => 50,
                _ => 35,
            },
            Expr::IsNull { .. } | Expr::IsDistinctFrom { .. } => match dialect {
                Dialect::Postgres => 35,
                _ => 40,
            },
            Expr::JsonExtract { .. } | Expr::JsonExtractPath { .. }
                if dialect == Dialect::Sqlite =>
            {
                // SQLite groups -> with string concatenation, above arithmetic.
                90
            }
            Expr::JsonExtract { .. }
            | Expr::JsonExtractText { .. }
            | Expr::JsonExtractPath { .. }
            | Expr::JsonExtractPathText { .. }
            | Expr::JsonContains { .. }
            | Expr::JsonContainedBy { .. }
            | Expr::JsonHasKey { .. }
            | Expr::JsonHasAnyKey { .. }
            | Expr::JsonHasAllKeys { .. }
            | Expr::JsonRemove { .. }
                if dialect == Dialect::Postgres =>
            {
                60
            }
            Expr::JsonHasKey { .. } if dialect == Dialect::Sqlite => 40,
            _ => u8::MAX,
        }
    }

    fn build_operand(
        &self,
        dialect: Dialect,
        params: &mut Vec<Value>,
        offset: usize,
        enclosing_precedence: u8,
        allow_equal: bool,
    ) -> String {
        let sql = self.build_with_dialect(dialect, params, offset);
        let precedence = self.sql_precedence(dialect);
        if precedence < enclosing_precedence || (!allow_equal && precedence == enclosing_precedence)
        {
            format!("({sql})")
        } else {
            sql
        }
    }

    /// Build SQL string and collect parameters (default PostgreSQL dialect).
    pub fn build(&self, params: &mut Vec<Value>, offset: usize) -> String {
        self.build_with_dialect(Dialect::Postgres, params, offset)
    }

    /// Validate embedded typed queries before collecting any outer bindings.
    /// Invalid result widths and unsupported nested query plans return an error.
    #[allow(clippy::result_large_err)]
    pub fn try_build_with_dialect(
        &self,
        dialect: Dialect,
        params: &mut Vec<Value>,
        offset: usize,
    ) -> sqlmodel_core::Result<String> {
        self.validate_for_query(dialect)?;
        Ok(self.build_with_dialect(dialect, params, offset))
    }

    #[allow(clippy::result_large_err)]
    pub(crate) fn validate_for_query(&self, dialect: Dialect) -> sqlmodel_core::Result<()> {
        crate::builder::validate_expression(self, dialect, None, false)
    }

    /// A nested SELECT has its own aggregate/window scope; its measures do
    /// not prevent the enclosing physical table from being locked.
    #[allow(clippy::result_large_err)]
    pub(crate) fn validate_locking_projection(&self) -> sqlmodel_core::Result<()> {
        if self.has_scoped_measure() {
            Err(sqlmodel_core::Error::Custom(
                "PostgreSQL row locks cannot lock aggregate or window results".into(),
            ))
        } else {
            Ok(())
        }
    }

    fn has_scoped_measure(&self) -> bool {
        match self {
            Self::Aggregate(_) | Self::CountStar | Self::Window { .. } => true,
            Self::Function { name, args } => {
                ["AVG", "COUNT", "SUM", "MIN", "MAX"]
                    .iter()
                    .any(|aggregate| name.eq_ignore_ascii_case(aggregate))
                    || args.iter().any(Self::has_scoped_measure)
            }
            Self::Binary { left, right, .. } | Self::IsDistinctFrom { left, right, .. } => {
                left.has_scoped_measure() || right.has_scoped_measure()
            }
            Self::Paren(expr)
            | Self::Unary { expr, .. }
            | Self::IsNull { expr, .. }
            | Self::Cast { expr, .. }
            | Self::Like { expr, .. }
            | Self::JsonExtract { expr, .. }
            | Self::JsonExtractText { expr, .. }
            | Self::JsonExtractPath { expr, .. }
            | Self::JsonExtractPathText { expr, .. }
            | Self::JsonHasKey { expr, .. }
            | Self::JsonHasAnyKey { expr, .. }
            | Self::JsonHasAllKeys { expr, .. }
            | Self::JsonArrayLength { expr }
            | Self::JsonTypeof { expr }
            | Self::JsonRemove { expr, .. }
            | Self::InQuery { expr, .. }
            | Self::InModelSelect { expr, .. }
            | Self::InSet { expr, .. } => expr.has_scoped_measure(),
            Self::Tuple(fields) => fields.iter().any(Self::has_scoped_measure),
            Self::Case {
                when_clauses,
                else_clause,
            } => {
                when_clauses.iter().any(|(condition, value)| {
                    condition.has_scoped_measure() || value.has_scoped_measure()
                }) || else_clause
                    .as_ref()
                    .is_some_and(|expr| expr.has_scoped_measure())
            }
            Self::In { expr, values, .. } => {
                expr.has_scoped_measure() || values.iter().any(Self::has_scoped_measure)
            }
            Self::Between {
                expr, low, high, ..
            } => expr.has_scoped_measure() || low.has_scoped_measure() || high.has_scoped_measure(),
            Self::JsonContains { expr, other } | Self::JsonContainedBy { expr, other } => {
                expr.has_scoped_measure() || other.has_scoped_measure()
            }
            Self::JsonSet { expr, value, .. } => {
                expr.has_scoped_measure() || value.has_scoped_measure()
            }
            Self::Column { .. }
            | Self::TableColumn { .. }
            | Self::Literal(_)
            | Self::Placeholder(_)
            | Self::Raw(_)
            | Self::Subquery(_)
            | Self::Exists { .. }
            | Self::ExistsQuery { .. }
            | Self::ModelScalar(_)
            | Self::EagerExists { .. }
            | Self::SetScalar(_)
            | Self::SetExists { .. } => false,
        }
    }

    /// Build SQL string with specific dialect. Use [`Self::try_build_with_dialect`]
    /// to report invalid embedded typed queries as errors instead of panicking.
    pub fn build_with_dialect(
        &self,
        dialect: Dialect,
        params: &mut Vec<Value>,
        offset: usize,
    ) -> String {
        match self {
            Expr::Column { table, name } => {
                if let Some(t) = table {
                    format!(
                        "{}.{}",
                        dialect.quote_identifier(t),
                        dialect.quote_identifier(name)
                    )
                } else {
                    dialect.quote_identifier(name)
                }
            }

            Expr::TableColumn { table, name } => format!(
                "{}.{}",
                dialect.quote_table(table),
                dialect.quote_identifier(name)
            ),

            Expr::Literal(value) => {
                if matches!(value, Value::Default) {
                    "DEFAULT".to_string()
                } else {
                    params.push(value.clone());
                    dialect.placeholder(offset + params.len())
                }
            }

            Expr::Tuple(fields) => {
                let _ = self.value_arity();
                let fields = fields
                    .iter()
                    .map(|field| field.build_with_dialect(dialect, params, offset))
                    .collect::<Vec<_>>();
                format!("({})", fields.join(", "))
            }

            Expr::Placeholder(idx) => dialect.placeholder(*idx),

            Expr::Binary { left, op, right } => {
                if *op == BinaryOp::Concat && dialect == Dialect::Mysql {
                    let left_sql = left.build_with_dialect(dialect, params, offset);
                    let right_sql = right.build_with_dialect(dialect, params, offset);
                    return format!("CONCAT({left_sql}, {right_sql})");
                }
                if *op == BinaryOp::BitXor && dialect == Dialect::Sqlite {
                    let left_sql = left.build_with_dialect(dialect, params, offset);
                    let right_sql = right.build_with_dialect(dialect, params, offset);
                    // OFFSET prevents flattening the one-row input and keeps
                    // volatile operands from being evaluated twice. Bitwise
                    // operations also avoid overflow at signed-i64 boundaries.
                    return format!(
                        "(SELECT (xor_left | xor_right) & ~(xor_left & xor_right) FROM (SELECT {left_sql} AS xor_left, {right_sql} AS xor_right LIMIT 1 OFFSET 0) AS xor_values)"
                    );
                }

                let precedence = op.precedence_with_dialect(dialect);
                let comparison = matches!(
                    op,
                    BinaryOp::Eq
                        | BinaryOp::ReferencedKeyEq
                        | BinaryOp::Ne
                        | BinaryOp::Lt
                        | BinaryOp::Le
                        | BinaryOp::Gt
                        | BinaryOp::Ge
                );
                if comparison {
                    Self::assert_same_arity(left.value_arity(), right.value_arity());
                }
                let left_sql = left.build_operand(dialect, params, offset, precedence, !comparison);
                // Even multiplication/addition cannot flatten a right child:
                // `7 * (5 / 2)` differs from `7 * 5 / 2` for integers, and
                // floating-point addition is not associative either.
                let associative_boolean = matches!(op, BinaryOp::And | BinaryOp::Or)
                    && matches!(right.as_ref(), Expr::Binary { op: child, .. } if child == op);
                let right_sql =
                    right.build_operand(dialect, params, offset, precedence, associative_boolean);
                if *op == BinaryOp::ReferencedKeyEq {
                    return build_referenced_key_equality(dialect, &left_sql, &right_sql);
                }
                let operator = if *op == BinaryOp::BitXor && dialect == Dialect::Postgres {
                    "#"
                } else {
                    op.as_str()
                };
                format!("{left_sql} {operator} {right_sql}")
            }

            Expr::Unary { op, expr } => {
                let mut expr_sql = expr.build_with_dialect(dialect, params, offset);
                if expr.sql_precedence(dialect) != u8::MAX {
                    // Keep predicates intact, and never emit adjacent unary
                    // minus signs: SQL would parse `--value` as a comment.
                    expr_sql = format!("({expr_sql})");
                }
                match op {
                    UnaryOp::Not => format!("NOT {expr_sql}"),
                    UnaryOp::Neg => format!("-{expr_sql}"),
                    UnaryOp::BitwiseNot => format!("~{expr_sql}"),
                }
            }

            Expr::Function { name, args } => {
                let arg_sqls: Vec<_> = args
                    .iter()
                    .map(|a| a.build_with_dialect(dialect, params, offset))
                    .collect();
                format!("{name}({})", arg_sqls.join(", "))
            }

            Expr::Case {
                when_clauses,
                else_clause,
            } => {
                let mut sql = String::from("CASE");
                for (condition, result) in when_clauses {
                    let cond_sql = condition.build_with_dialect(dialect, params, offset);
                    let result_sql = result.build_with_dialect(dialect, params, offset);
                    sql.push_str(&format!(" WHEN {cond_sql} THEN {result_sql}"));
                }
                if let Some(else_expr) = else_clause {
                    let else_sql = else_expr.build_with_dialect(dialect, params, offset);
                    sql.push_str(&format!(" ELSE {else_sql}"));
                }
                sql.push_str(" END");
                sql
            }

            Expr::In {
                expr,
                values,
                negated,
            } => {
                let rows = expr.assert_membership_arity(values);
                if values.is_empty() {
                    return if *negated { "1 = 1" } else { "1 = 0" }.to_owned();
                }
                let expr_sql = expr.build_operand(
                    dialect,
                    params,
                    offset,
                    self.sql_precedence(dialect),
                    false,
                );
                let not_str = if *negated { "NOT " } else { "" };
                // `x IN (SELECT ...)`: a lone subquery is the IN list itself.
                // Wrapping it again (`IN ((SELECT ...))`) turns it into a
                // scalar subquery, which fails as soon as it yields two rows.
                if let [Expr::Subquery(sql)] = values.as_slice() {
                    return format!("{expr_sql} {not_str}IN ({sql})");
                }
                let value_sqls: Vec<_> = values
                    .iter()
                    .map(|value| {
                        // VALUES expects one pair of parentheses per row,
                        // even when the caller explicitly parenthesized it.
                        if rows && dialect == Dialect::Sqlite {
                            let fields = value
                                .tuple_fields()
                                .expect("row-value IN list was validated above");
                            let fields = fields
                                .iter()
                                .map(|field| field.build_with_dialect(dialect, params, offset))
                                .collect::<Vec<_>>();
                            format!("({})", fields.join(", "))
                        } else {
                            value.build_with_dialect(dialect, params, offset)
                        }
                    })
                    .collect();
                let values = if rows && dialect == Dialect::Sqlite {
                    "VALUES "
                } else {
                    ""
                };
                format!("{expr_sql} {not_str}IN ({values}{})", value_sqls.join(", "))
            }

            Expr::Between {
                expr,
                low,
                high,
                negated,
            } => {
                let widths = [expr.value_arity(), low.value_arity(), high.value_arity()];
                Self::assert_same_arity(widths[0], widths[1]);
                Self::assert_same_arity(widths[0], widths[2]);
                assert!(
                    dialect != Dialect::Mysql
                        || !widths.into_iter().flatten().any(|width| width > 1),
                    "MySQL/MariaDB do not support row-value BETWEEN; use tuple comparisons"
                );
                let expr_sql = expr.build_operand(
                    dialect,
                    params,
                    offset,
                    self.sql_precedence(dialect),
                    false,
                );
                // BETWEEN's separating AND must not absorb a bound expression.
                let low_sql = low.build_operand(dialect, params, offset, u8::MAX, true);
                let high_sql = high.build_operand(dialect, params, offset, u8::MAX, true);
                let not_str = if *negated { "NOT " } else { "" };
                format!("{expr_sql} {not_str}BETWEEN {low_sql} AND {high_sql}")
            }

            Expr::IsNull { expr, negated } => {
                if let Some(fields) = expr.tuple_fields() {
                    let _ = expr.value_arity();
                    let not = if *negated { " NOT" } else { "" };
                    let tests = fields
                        .iter()
                        .map(|field| {
                            let sql = field.build_operand(
                                dialect,
                                params,
                                offset,
                                self.sql_precedence(dialect),
                                false,
                            );
                            format!("{sql} IS{not} NULL")
                        })
                        .collect::<Vec<_>>();
                    return format!("({})", tests.join(" AND "));
                }
                assert!(
                    !expr.value_arity().is_some_and(|width| width > 1),
                    "NULL tests of row-valued scalar subqueries are not portable; test their projected fields explicitly"
                );
                let expr_sql = expr.build_operand(
                    dialect,
                    params,
                    offset,
                    self.sql_precedence(dialect),
                    false,
                );
                let not_str = if *negated { " NOT" } else { "" };
                format!("{expr_sql} IS{not_str} NULL")
            }

            Expr::IsDistinctFrom {
                left,
                right,
                negated,
            } => {
                Self::assert_same_arity(left.value_arity(), right.value_arity());
                if dialect == Dialect::Mysql {
                    // MySQL's NULL-safe equality is <=>. Keep each operand
                    // intact and evaluate/bind it once, including expressions
                    // whose precedence is lower than the comparison.
                    let left_sql = left.build_with_dialect(dialect, params, offset);
                    let right_sql = right.build_with_dialect(dialect, params, offset);
                    let left_sql = if left.value_arity().is_some_and(|width| width > 1) {
                        left_sql
                    } else {
                        format!("({left_sql})")
                    };
                    let right_sql = if right.value_arity().is_some_and(|width| width > 1) {
                        right_sql
                    } else {
                        format!("({right_sql})")
                    };
                    let equality = format!("({left_sql} <=> {right_sql})");
                    return if *negated {
                        equality
                    } else {
                        format!("(NOT {equality})")
                    };
                }
                let left_sql = left.build_operand(
                    dialect,
                    params,
                    offset,
                    self.sql_precedence(dialect),
                    false,
                );
                let right_sql = right.build_operand(
                    dialect,
                    params,
                    offset,
                    self.sql_precedence(dialect),
                    false,
                );
                let not_str = if *negated { " NOT" } else { "" };
                // PostgreSQL and SQLite support the standard SQL spelling.
                format!("{left_sql} IS{not_str} DISTINCT FROM {right_sql}")
            }

            Expr::Cast { expr, type_name } => {
                let expr_sql = expr.build_with_dialect(dialect, params, offset);
                format!("CAST({expr_sql} AS {type_name})")
            }

            Expr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => {
                let expr_sql = expr.build_operand(
                    dialect,
                    params,
                    offset,
                    self.sql_precedence(dialect),
                    false,
                );
                params.push(Value::Text(pattern.clone()));
                let param = dialect.placeholder(offset + params.len());
                let not_str = if *negated { "NOT " } else { "" };
                let op = if *case_insensitive && dialect.supports_ilike() {
                    "ILIKE"
                } else if *case_insensitive {
                    // Fallback for dialects without ILIKE
                    return format!("LOWER({expr_sql}) {not_str}LIKE LOWER({param})");
                } else {
                    "LIKE"
                };
                format!("{expr_sql} {not_str}{op} {param}")
            }

            Expr::Subquery(sql) => format!("({sql})"),
            Expr::SetScalar(subquery) => {
                let query = subquery
                    .prepare(dialect, Some(1))
                    .expect("invalid scalar subquery");
                let inner = embed_query(query.clone(), dialect, params, offset);
                format!("({inner})")
            }
            Expr::SetExists { subquery, negated } => {
                let (sql, inner) = subquery
                    .prepare(dialect, None)
                    .expect("invalid EXISTS subquery");
                // Some engines discard DISTINCT before OFFSET in EXISTS.
                // Keep ordinary correlated projections in their original scope:
                // MariaDB cannot reach an outer table through a derived table.
                let sql = if subquery.exists_scope {
                    format!("SELECT 1 FROM ({sql}) AS exists_rows")
                } else {
                    sql.clone()
                };
                render_exists(*negated, (sql, inner.clone()), dialect, params, offset)
            }
            Expr::InSet {
                expr,
                subquery,
                negated,
            } => {
                let width = expr
                    .value_arity()
                    .expect("IN requires a left operand of known width");
                let mut query = subquery
                    .prepare(dialect, Some(width))
                    .expect("invalid IN subquery")
                    .clone();
                if dialect == Dialect::Mysql && subquery.membership_scope {
                    // MySQL/MariaDB reject LIMIT at the top of an IN operand.
                    // The separate scope keeps the completed page intact.
                    query.0 = format!("SELECT * FROM ({}) AS membership_rows", query.0);
                }
                expr.render_membership(
                    query,
                    *negated,
                    self.sql_precedence(dialect),
                    dialect,
                    params,
                    offset,
                )
            }
            Expr::ModelScalar(query) => {
                let subquery = embed_query(query.build(dialect), dialect, params, offset);
                format!("({subquery})")
            }

            Expr::Exists {
                subquery,
                params: inner,
                negated,
            } => render_exists(
                *negated,
                (subquery.clone(), inner.clone()),
                dialect,
                params,
                offset,
            ),
            Expr::ExistsQuery { subquery, negated } => render_exists(
                *negated,
                subquery.build_exists_subquery_with_dialect(dialect),
                dialect,
                params,
                offset,
            ),
            Expr::EagerExists { subquery, negated } => {
                render_exists(*negated, subquery.build(dialect), dialect, params, offset)
            }

            Expr::InQuery {
                expr,
                subquery,
                negated,
            } => expr.render_membership(
                subquery.build_with_dialect(dialect),
                *negated,
                self.sql_precedence(dialect),
                dialect,
                params,
                offset,
            ),
            Expr::InModelSelect {
                expr,
                subquery,
                negated,
            } => {
                Self::assert_same_arity(expr.value_arity(), subquery.value_arity());
                expr.render_membership(
                    subquery.build(dialect),
                    *negated,
                    self.sql_precedence(dialect),
                    dialect,
                    params,
                    offset,
                )
            }

            Expr::Raw(sql) => sql.clone(),

            Expr::Paren(expr) => {
                let expr_sql = expr.build_with_dialect(dialect, params, offset);
                format!("({expr_sql})")
            }

            Expr::CountStar => "COUNT(*)".to_string(),
            Expr::Aggregate(aggregate) => aggregate.render(dialect, params, offset),

            Expr::Window {
                function,
                partition_by,
                order_by,
                frame,
            } => {
                assert!(
                    !matches!(function.as_ref(), Expr::Aggregate(a) if a.is_distinct()),
                    "DISTINCT window aggregates are unsupported; group the distinct values before applying a window"
                );
                let func_sql = function.build_with_dialect(dialect, params, offset);
                let mut over_parts: Vec<String> = Vec::new();

                // PARTITION BY clause
                if !partition_by.is_empty() {
                    let partition_sqls: Vec<_> = partition_by
                        .iter()
                        .map(|e| e.build_with_dialect(dialect, params, offset))
                        .collect();
                    over_parts.push(format!("PARTITION BY {}", partition_sqls.join(", ")));
                }

                // ORDER BY clause
                if !order_by.is_empty() {
                    let order_sqls: Vec<_> = order_by
                        .iter()
                        .map(|o| o.build(dialect, params, offset))
                        .collect();
                    over_parts.push(format!("ORDER BY {}", order_sqls.join(", ")));
                }

                // Frame specification
                if let Some(f) = frame {
                    let frame_sql = if let Some(end) = &f.end {
                        format!(
                            "{} BETWEEN {} AND {}",
                            f.frame_type.as_str(),
                            f.start.to_sql(),
                            end.to_sql()
                        )
                    } else {
                        format!("{} {}", f.frame_type.as_str(), f.start.to_sql())
                    };
                    over_parts.push(frame_sql);
                }

                if over_parts.is_empty() {
                    format!("{func_sql} OVER ()")
                } else {
                    format!("{func_sql} OVER ({})", over_parts.join(" "))
                }
            }

            // ==================== JSON Expressions ====================
            Expr::JsonExtract { expr, path } | Expr::JsonExtractText { expr, path } => {
                let text = matches!(self, Expr::JsonExtractText { .. });
                let expr_sql = if dialect == Dialect::Postgres {
                    expr.build_operand(dialect, params, offset, 60, true)
                } else if dialect == Dialect::Sqlite && !text {
                    expr.build_operand(dialect, params, offset, 90, true)
                } else {
                    expr.build_with_dialect(dialect, params, offset)
                };
                if dialect == Dialect::Postgres {
                    let op = if text { "->>" } else { "->" };
                    let arg = match path {
                        JsonPath::Key(key) => {
                            let key = bind_json_text(key.clone(), dialect, params, offset);
                            format!("{key}::text")
                        }
                        // PostgreSQL's JSON index overload takes an int4.
                        // A larger absolute subscript cannot address an element.
                        JsonPath::Index(index) => i32::try_from(*index)
                            .map_or_else(|_| "NULL::integer".to_owned(), |i| i.to_string()),
                    };
                    format!("{expr_sql} {op} {arg}")
                } else {
                    let path = match path {
                        JsonPath::Key(key) => json_object_path([key.as_str()]),
                        JsonPath::Index(index) if *index < 0 => match dialect {
                            Dialect::Sqlite => format!("$[#{index}]"),
                            _ => format!("$[last-{}]", index.unsigned_abs() - 1),
                        },
                        JsonPath::Index(index) => format!("$[{index}]"),
                    };
                    let path = bind_json_text(path, dialect, params, offset);
                    json_extract_sql(&expr_sql, &path, dialect, text)
                }
            }

            Expr::JsonExtractPath { expr, path } | Expr::JsonExtractPathText { expr, path } => {
                let text = matches!(self, Expr::JsonExtractPathText { .. });
                let expr_sql = if dialect == Dialect::Postgres {
                    expr.build_operand(dialect, params, offset, 60, true)
                } else if dialect == Dialect::Sqlite && !text {
                    expr.build_operand(dialect, params, offset, 90, true)
                } else {
                    expr.build_with_dialect(dialect, params, offset)
                };
                if dialect == Dialect::Postgres {
                    let op = if text { "#>>" } else { "#>" };
                    let keys = bind_pg_keys(path, params, offset);
                    format!("{expr_sql} {op} {keys}")
                } else {
                    let path = json_object_path(path.iter().map(String::as_str));
                    let path = bind_json_text(path, dialect, params, offset);
                    json_extract_sql(&expr_sql, &path, dialect, text)
                }
            }

            Expr::JsonSet {
                expr,
                path,
                value,
                create_missing,
                parse_value,
            } => {
                validate_json_mutation_path(path).expect("invalid JSON mutation path");
                let document = expr.build_with_dialect(dialect, params, offset);
                let path = bind_json_mutation_path(path, dialect, params, offset);
                let value =
                    build_json_mutation_value(value, *parse_value, dialect, params, offset);
                match dialect {
                    Dialect::Postgres => format!(
                        "jsonb_set(CAST({document} AS jsonb), {path}, {value}, {create_missing})"
                    ),
                    Dialect::Sqlite => {
                        let function = if *create_missing { "json_set" } else { "json_replace" };
                        format!("{function}({document}, {path}, {value})")
                    }
                    Dialect::Mysql => {
                        let function = if *create_missing { "JSON_SET" } else { "JSON_REPLACE" };
                        format!("{function}({document}, {path}, {value})")
                    }
                }
            }

            Expr::JsonRemove { expr, path } => {
                validate_json_mutation_path(path).expect("invalid JSON mutation path");
                let document = expr.build_with_dialect(dialect, params, offset);
                let path = bind_json_mutation_path(path, dialect, params, offset);
                match dialect {
                    Dialect::Postgres => format!("CAST({document} AS jsonb) #- {path}"),
                    Dialect::Sqlite => format!("json_remove({document}, {path})"),
                    Dialect::Mysql => format!("JSON_REMOVE({document}, {path})"),
                }
            }

            Expr::JsonContains { expr, other } => {
                if dialect == Dialect::Postgres {
                    let expr_sql = expr.build_operand(dialect, params, offset, 60, true);
                    let other_sql = other.build_operand(dialect, params, offset, 60, false);
                    return format!("{expr_sql} @> {other_sql}");
                }
                let expr_sql = expr.build_with_dialect(dialect, params, offset);
                let other_sql = other.build_with_dialect(dialect, params, offset);
                if dialect == Dialect::Mysql {
                    format!("JSON_CONTAINS({expr_sql}, {other_sql})")
                } else {
                    sqlite_json_contains_sql(&expr_sql, &other_sql)
                }
            }

            Expr::JsonContainedBy { expr, other } => {
                if dialect == Dialect::Mysql {
                    // MySQL binds '?' in textual order. The target is emitted
                    // first even though this API is called on the candidate.
                    let other_sql = other.build_with_dialect(dialect, params, offset);
                    let expr_sql = expr.build_with_dialect(dialect, params, offset);
                    return format!("JSON_CONTAINS({other_sql}, {expr_sql})");
                }
                if dialect == Dialect::Postgres {
                    let expr_sql = expr.build_operand(dialect, params, offset, 60, true);
                    let other_sql = other.build_operand(dialect, params, offset, 60, false);
                    return format!("{expr_sql} <@ {other_sql}");
                }
                let expr_sql = expr.build_with_dialect(dialect, params, offset);
                let other_sql = other.build_with_dialect(dialect, params, offset);
                sqlite_json_contains_sql(&other_sql, &expr_sql)
            }

            Expr::JsonHasKey { expr, key } => {
                if dialect == Dialect::Postgres {
                    let expr_sql = expr.build_operand(dialect, params, offset, 60, true);
                    let key = bind_json_text(key.clone(), dialect, params, offset);
                    format!("{expr_sql} ? {key}::text")
                } else {
                    let expr_sql = expr.build_with_dialect(dialect, params, offset);
                    let path =
                        bind_json_text(json_object_path([key.as_str()]), dialect, params, offset);
                    if dialect == Dialect::Mysql {
                        format!("JSON_CONTAINS_PATH({expr_sql}, 'one', {path})")
                    } else {
                        format!("json_type({expr_sql}, {path}) IS NOT NULL")
                    }
                }
            }

            Expr::JsonHasAnyKey { expr, keys } | Expr::JsonHasAllKeys { expr, keys } => {
                let all = matches!(self, Expr::JsonHasAllKeys { .. });
                if keys.is_empty() {
                    return if all { "TRUE" } else { "FALSE" }.to_owned();
                }
                if dialect == Dialect::Postgres {
                    let expr_sql = expr.build_operand(dialect, params, offset, 60, true);
                    let keys = bind_pg_keys(keys, params, offset);
                    let op = if all { "?&" } else { "?|" };
                    format!("{expr_sql} {op} {keys}")
                } else {
                    let expr_sql = expr.build_with_dialect(dialect, params, offset);
                    let paths = keys.iter().map(|key| {
                        bind_json_text(json_object_path([key.as_str()]), dialect, params, offset)
                    });
                    if dialect == Dialect::Mysql {
                        let paths = paths.collect::<Vec<_>>().join(", ");
                        let mode = if all { "all" } else { "one" };
                        format!("JSON_CONTAINS_PATH({expr_sql}, '{mode}', {paths})")
                    } else {
                        let checks = paths
                            .map(|path| format!("json_type({expr_sql}, {path}) IS NOT NULL"))
                            .collect::<Vec<_>>();
                        let op = if all { " AND " } else { " OR " };
                        format!("({})", checks.join(op))
                    }
                }
            }

            Expr::JsonArrayLength { expr } => {
                let expr_sql = expr.build_with_dialect(dialect, params, offset);
                match dialect {
                    Dialect::Postgres => format!("jsonb_array_length({expr_sql})"),
                    Dialect::Mysql => format!("JSON_LENGTH({expr_sql})"),
                    Dialect::Sqlite => format!("json_array_length({expr_sql})"),
                }
            }

            Expr::JsonTypeof { expr } => {
                let expr_sql = expr.build_with_dialect(dialect, params, offset);
                match dialect {
                    Dialect::Postgres => format!("jsonb_typeof({expr_sql})"),
                    Dialect::Mysql => format!("JSON_TYPE({expr_sql})"),
                    Dialect::Sqlite => format!("json_type({expr_sql})"),
                }
            }
        }
    }
}

// ==================== CASE Builder ====================

/// Builder for CASE WHEN expressions.
#[derive(Debug, Clone)]
pub struct CaseBuilder {
    when_clauses: Vec<(Expr, Expr)>,
}

impl CaseBuilder {
    /// Add a WHEN condition with its THEN result.
    pub fn when(mut self, condition: impl Into<Expr>, result: impl Into<Expr>) -> Self {
        self.when_clauses.push((condition.into(), result.into()));
        self
    }

    /// Finalize with an ELSE clause (optional).
    pub fn otherwise(self, else_result: impl Into<Expr>) -> Expr {
        Expr::Case {
            when_clauses: self.when_clauses,
            else_clause: Some(Box::new(else_result.into())),
        }
    }

    /// Finalize without an ELSE clause.
    pub fn end(self) -> Expr {
        Expr::Case {
            when_clauses: self.when_clauses,
            else_clause: None,
        }
    }
}

// ==================== Window Builder ====================

/// Builder for window functions with OVER clause.
#[derive(Debug, Clone)]
pub struct WindowBuilder {
    function: Expr,
    partition_by: Vec<Expr>,
    order_by: Vec<OrderBy>,
    frame: Option<WindowFrame>,
}

impl WindowBuilder {
    /// Add a PARTITION BY expression.
    ///
    /// Can be called multiple times to partition by multiple columns.
    pub fn partition_by(mut self, expr: impl Into<Expr>) -> Self {
        self.partition_by.push(expr.into());
        self
    }

    /// Add multiple PARTITION BY expressions at once.
    pub fn partition_by_many(mut self, exprs: Vec<impl Into<Expr>>) -> Self {
        self.partition_by.extend(exprs.into_iter().map(Into::into));
        self
    }

    /// Add an ORDER BY clause within the window.
    ///
    /// Can be called multiple times to order by multiple columns.
    pub fn order_by(mut self, order: OrderBy) -> Self {
        self.order_by.push(order);
        self
    }

    /// Add ORDER BY with ascending direction.
    pub fn order_by_asc(mut self, expr: impl Into<Expr>) -> Self {
        self.order_by.push(OrderBy {
            expr: expr.into(),
            direction: OrderDirection::Asc,
            nulls: None,
        });
        self
    }

    /// Add ORDER BY with descending direction.
    pub fn order_by_desc(mut self, expr: impl Into<Expr>) -> Self {
        self.order_by.push(OrderBy {
            expr: expr.into(),
            direction: OrderDirection::Desc,
            nulls: None,
        });
        self
    }

    /// Set frame specification: ROWS BETWEEN start AND end.
    ///
    /// # Example
    /// ```ignore
    /// // ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
    /// .rows_between(WindowFrameBound::Preceding(2), WindowFrameBound::CurrentRow)
    /// ```
    pub fn rows_between(mut self, start: WindowFrameBound, end: WindowFrameBound) -> Self {
        self.frame = Some(WindowFrame {
            frame_type: WindowFrameType::Rows,
            start,
            end: Some(end),
        });
        self
    }

    /// Set frame specification: ROWS start (no end bound).
    ///
    /// # Example
    /// ```ignore
    /// // ROWS UNBOUNDED PRECEDING
    /// .rows(WindowFrameBound::UnboundedPreceding)
    /// ```
    pub fn rows(mut self, start: WindowFrameBound) -> Self {
        self.frame = Some(WindowFrame {
            frame_type: WindowFrameType::Rows,
            start,
            end: None,
        });
        self
    }

    /// Set frame specification: RANGE BETWEEN start AND end.
    ///
    /// On MySQL, a RANGE frame with a numeric or temporal offset requires one
    /// sort expression. Explicit NULL placement that differs from MySQL's
    /// native ordering adds a null-ranking sort key and cannot be combined
    /// with such a frame. Use native NULL placement or a ROWS frame there.
    ///
    /// # Example
    /// ```ignore
    /// // RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    /// .range_between(WindowFrameBound::UnboundedPreceding, WindowFrameBound::CurrentRow)
    /// ```
    pub fn range_between(mut self, start: WindowFrameBound, end: WindowFrameBound) -> Self {
        self.frame = Some(WindowFrame {
            frame_type: WindowFrameType::Range,
            start,
            end: Some(end),
        });
        self
    }

    /// Set frame specification: RANGE start (no end bound).
    pub fn range(mut self, start: WindowFrameBound) -> Self {
        self.frame = Some(WindowFrame {
            frame_type: WindowFrameType::Range,
            start,
            end: None,
        });
        self
    }

    /// Set frame specification: GROUPS BETWEEN start AND end (PostgreSQL 11+).
    pub fn groups_between(mut self, start: WindowFrameBound, end: WindowFrameBound) -> Self {
        self.frame = Some(WindowFrame {
            frame_type: WindowFrameType::Groups,
            start,
            end: Some(end),
        });
        self
    }

    /// Finalize and build the window expression.
    pub fn build(self) -> Expr {
        Expr::Window {
            function: Box::new(self.function),
            partition_by: self.partition_by,
            order_by: self.order_by,
            frame: self.frame,
        }
    }
}

// Conversion from Value to Expr
impl From<Value> for Expr {
    fn from(v: Value) -> Self {
        Expr::Literal(v)
    }
}

impl From<&str> for Expr {
    fn from(s: &str) -> Self {
        Expr::Literal(Value::Text(s.to_string()))
    }
}

impl From<String> for Expr {
    fn from(s: String) -> Self {
        Expr::Literal(Value::Text(s))
    }
}

impl From<i32> for Expr {
    fn from(n: i32) -> Self {
        Expr::Literal(Value::Int(n))
    }
}

impl From<i64> for Expr {
    fn from(n: i64) -> Self {
        Expr::Literal(Value::BigInt(n))
    }
}

impl From<bool> for Expr {
    fn from(b: bool) -> Self {
        Expr::Literal(Value::Bool(b))
    }
}

impl From<f64> for Expr {
    fn from(n: f64) -> Self {
        Expr::Literal(Value::Double(n))
    }
}

impl From<f32> for Expr {
    fn from(n: f32) -> Self {
        Expr::Literal(Value::Float(n))
    }
}

// ==================== Helper Functions ====================

/// Adjust placeholder indices in a SQL string.
///
/// Rewrites $1, $2, etc. to $offset+1, $offset+2, etc. for PostgreSQL,
/// or ?1, ?2, etc. for SQLite. MySQL always uses ? so no adjustment needed.
/// SQL strings, identifiers, dollar-quoted bodies, and comments are preserved.
pub(crate) fn adjust_placeholder_indices(sql: &str, offset: usize, dialect: Dialect) -> String {
    if offset == 0 || dialect == Dialect::Mysql {
        return sql.to_string();
    }

    let postgres = dialect == Dialect::Postgres;
    let marker = if postgres { b'$' } else { b'?' };
    let bytes = sql.as_bytes();
    let mut result = String::with_capacity(sql.len());
    let mut copied_until = 0;
    let mut i = 0;

    while i < bytes.len() {
        let byte = bytes[i];
        if let Some(end) = opaque_sql_token_end(sql, i, dialect) {
            i = end;
            continue;
        }

        // An unquoted PostgreSQL identifier may contain '$', including digits
        // after it. Such bytes are part of the name, not bind placeholders.
        if postgres && (byte.is_ascii_alphabetic() || byte == b'_' || byte >= 0x80) {
            i += 1;
            while i < bytes.len() && sql_identifier_byte(bytes[i]) {
                i += 1;
            }
            continue;
        }

        if byte == marker {
            let mut end = i + 1;
            while end < bytes.len() && bytes[end].is_ascii_digit() {
                end += 1;
            }
            if end > i + 1 {
                if let Some(index) = sql[i + 1..end]
                    .parse::<usize>()
                    .ok()
                    .and_then(|index| index.checked_add(offset))
                {
                    result.push_str(&sql[copied_until..=i]);
                    result.push_str(&index.to_string());
                    copied_until = end;
                }
                i = end;
                continue;
            }
        }
        i += 1;
    }
    result.push_str(&sql[copied_until..]);
    result
}

/// End of a quoted literal, quoted identifier or SQL comment beginning at `i`.
pub(crate) fn opaque_sql_token_end(sql: &str, mut i: usize, dialect: Dialect) -> Option<usize> {
    let bytes = sql.as_bytes();
    let byte = bytes[i];
    let postgres = dialect == Dialect::Postgres;
    if matches!(byte, b'\'' | b'"') || (!postgres && matches!(byte, b'`' | b'[')) {
        let close = if byte == b'[' { b']' } else { byte };
        let escape_string = (dialect == Dialect::Mysql && matches!(byte, b'\'' | b'"'))
            || (postgres
                && byte == b'\''
                && i > 0
                && matches!(bytes[i - 1], b'e' | b'E')
                && (i < 2 || !sql_identifier_byte(bytes[i - 2])));
        i += 1;
        while i < bytes.len() {
            if escape_string && bytes[i] == b'\\' {
                i = (i + 2).min(bytes.len());
            } else if bytes[i] == close {
                i += 1;
                if byte != b'[' && bytes.get(i) == Some(&close) {
                    i += 1;
                } else {
                    break;
                }
            } else {
                i += 1;
            }
        }
        return Some(i);
    }

    let hash_comment = dialect == Dialect::Mysql && byte == b'#';
    if hash_comment
        || (bytes[i..].starts_with(b"--")
            && (dialect != Dialect::Mysql || bytes.get(i + 2).is_none_or(u8::is_ascii_whitespace)))
    {
        i += if hash_comment { 1 } else { 2 };
        while i < bytes.len() && !matches!(bytes[i], b'\r' | b'\n') {
            i += 1;
        }
        return Some(i);
    }

    if bytes[i..].starts_with(b"/*") {
        i += 2;
        let mut depth = 1;
        while i < bytes.len() && depth > 0 {
            if postgres && bytes[i..].starts_with(b"/*") {
                depth += 1;
                i += 2;
            } else if bytes[i..].starts_with(b"*/") {
                depth -= 1;
                i += 2;
            } else {
                i += 1;
            }
        }
        return Some(i);
    }

    if postgres && byte == b'$' && (i == 0 || !sql_identifier_byte(bytes[i - 1])) {
        let mut tag_end = i + 1;
        if bytes
            .get(tag_end)
            .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_' || *b >= 0x80)
        {
            tag_end += 1;
            while tag_end < bytes.len()
                && (bytes[tag_end].is_ascii_alphanumeric()
                    || bytes[tag_end] == b'_'
                    || bytes[tag_end] >= 0x80)
            {
                tag_end += 1;
            }
        }
        if bytes.get(tag_end) == Some(&b'$') {
            let delimiter = &sql[i..=tag_end];
            let body_start = tag_end + 1;
            i = sql[body_start..]
                .find(delimiter)
                .map_or(bytes.len(), |end| body_start + end + delimiter.len());
            return Some(i);
        }
    }
    None
}

fn sql_identifier_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$') || byte >= 0x80
}

// ==================== Tests ====================

#[cfg(test)]
mod tests {
    use super::*;

    // ==================== Column Tests ====================

    #[test]
    fn test_column_simple() {
        let expr = Expr::col("name");
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "\"name\"");
        assert!(params.is_empty());
    }

    #[test]
    fn test_column_qualified() {
        let expr = Expr::qualified("users", "name");
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "\"users\".\"name\"");
        assert!(params.is_empty());
    }

    #[test]
    fn physical_table_columns_preserve_namespaces_and_literal_aliases() {
        for (dialect, physical, alias) in [
            (
                Dialect::Postgres,
                "\"app\".\"users\".\"id\" = $1",
                "\"app.users\".\"id\" = $1",
            ),
            (
                Dialect::Sqlite,
                "\"app\".\"users\".\"id\" = ?1",
                "\"app.users\".\"id\" = ?1",
            ),
            (
                Dialect::Mysql,
                "`app`.`users`.`id` = ?",
                "`app.users`.`id` = ?",
            ),
        ] {
            let mut params = Vec::new();
            assert_eq!(
                Expr::table_column("app.users", "id")
                    .eq(7)
                    .build_with_dialect(dialect, &mut params, 0),
                physical
            );
            assert_eq!(params, vec![Value::Int(7)]);
            params.clear();
            assert_eq!(
                Expr::qualified("app.users", "id").eq(7).build_with_dialect(
                    dialect,
                    &mut params,
                    0
                ),
                alias
            );
            assert_eq!(params, vec![Value::Int(7)]);
        }
        assert_eq!(
            Expr::table_column("\"app.archive\".\"user.list\"", "a\"b").build_with_dialect(
                Dialect::Postgres,
                &mut Vec::new(),
                0
            ),
            "\"app.archive\".\"user.list\".\"a\"\"b\""
        );
        assert_eq!(
            Expr::table_column("app`archive.users", "a`b").build_with_dialect(
                Dialect::Mysql,
                &mut Vec::new(),
                0
            ),
            "`app``archive`.`users`.`a``b`"
        );
    }

    // ==================== Literal Tests ====================

    #[test]
    fn test_literal_int() {
        let expr = Expr::lit(42);
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "$1");
        assert_eq!(params.len(), 1);
        assert_eq!(params[0], Value::Int(42));
    }

    #[test]
    fn test_literal_string() {
        let expr = Expr::lit("hello");
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "$1");
        assert_eq!(params[0], Value::Text("hello".to_string()));
    }

    #[test]
    fn test_literal_null() {
        let expr = Expr::null();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "$1");
        assert_eq!(params[0], Value::Null);
    }

    // ==================== Tuple Tests ====================

    #[test]
    fn tuple_membership_uses_dialect_rows_and_dense_bindings() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            for negated in [false, true] {
                let key = Expr::tuple([Expr::qualified("scope", "tenant"), Expr::col("id").add(4)]);
                let values = vec![
                    Expr::tuple([Expr::lit(7), Expr::lit(42)]),
                    Expr::tuple([Expr::lit(8), Expr::null()]),
                ];
                let expr = if negated {
                    key.not_in_list(values)
                } else {
                    key.in_list(values)
                };
                let mut params = vec![Value::Text("earlier".into())];
                let sql = expr.build_with_dialect(dialect, &mut params, 3);
                let q = |name| dialect.quote_identifier(name);
                let p = |index| dialect.placeholder(index);
                let not = if negated { "NOT " } else { "" };
                let values = if dialect == Dialect::Sqlite {
                    "VALUES "
                } else {
                    ""
                };
                assert_eq!(
                    sql,
                    format!(
                        "({}.{}, {} + {}) {not}IN ({values}({}, {}), ({}, {}))",
                        q("scope"),
                        q("tenant"),
                        q("id"),
                        p(5),
                        p(6),
                        p(7),
                        p(8),
                        p(9)
                    )
                );
                assert_eq!(
                    params,
                    vec![
                        Value::Text("earlier".into()),
                        Value::Int(4),
                        Value::Int(7),
                        Value::Int(42),
                        Value::Int(8),
                        Value::Null,
                    ]
                );
            }
        }
        let mut params = Vec::new();
        let expr = Expr::tuple([Expr::col("tenant"), Expr::col("id")])
            .paren()
            .in_list(vec![Expr::tuple([Expr::lit(1), Expr::lit(2)]).paren()]);
        assert_eq!(
            expr.build_with_dialect(Dialect::Sqlite, &mut params, 0),
            "((\"tenant\", \"id\")) IN (VALUES (?1, ?2))"
        );
    }

    #[test]
    fn tuple_seek_and_null_checks_keep_their_expression_boundaries() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let q = |name| dialect.quote_identifier(name);
            let p = |index| dialect.placeholder(index);
            let key = Expr::tuple([Expr::col("tenant"), Expr::col("id")]);
            let mut params = Vec::new();
            let sql = key
                .gt(Expr::tuple([Expr::lit(7), Expr::lit(40).add(2)]))
                .and(Expr::col("active").eq(true))
                .build_with_dialect(dialect, &mut params, 0);
            assert_eq!(
                sql,
                format!(
                    "({}, {}) > ({}, {} + {}) AND {} = {}",
                    q("tenant"),
                    q("id"),
                    p(1),
                    p(2),
                    p(3),
                    q("active"),
                    p(4)
                )
            );
            assert_eq!(
                params,
                vec![
                    Value::Int(7),
                    Value::Int(40),
                    Value::Int(2),
                    Value::Bool(true)
                ]
            );
            for negated in [false, true] {
                let fields = Expr::tuple([Expr::col("nullable"), Expr::null()]);
                let check = if negated {
                    fields.is_not_null()
                } else {
                    fields.is_null()
                };
                let mut params = Vec::new();
                let not = if negated { " NOT" } else { "" };
                assert_eq!(
                    check.build_with_dialect(dialect, &mut params, 0),
                    format!("({} IS{not} NULL AND {} IS{not} NULL)", q("nullable"), p(1))
                );
                assert_eq!(params, vec![Value::Null]);
            }
        }
    }

    #[test]
    fn empty_tuple_membership_composes_without_binding_its_fields() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            for negated in [false, true] {
                let key = Expr::tuple([Expr::lit(987), Expr::null()]);
                let membership = if negated {
                    key.not_in_list(Vec::<Expr>::new())
                } else {
                    key.in_list(Vec::<Expr>::new())
                };
                let mut params = Vec::new();
                let equality = if negated { "1 = 1" } else { "1 = 0" };
                assert_eq!(
                    membership
                        .eq(false)
                        .build_with_dialect(dialect, &mut params, 0),
                    format!("({equality}) = {}", dialect.placeholder(1))
                );
                assert_eq!(params, vec![Value::Bool(false)]);
            }
        }
    }

    #[test]
    fn mysql_tuple_between_refuses_before_binding_operands() {
        for negated in [false, true] {
            let value = Expr::tuple([Expr::lit(7), Expr::lit(42)]);
            let low = Expr::tuple([Expr::lit(7), Expr::lit(1)]);
            let high = Expr::tuple([Expr::lit(8), Expr::lit(1)]);
            let expression = if negated {
                value.not_between(low, high)
            } else {
                value.between(low, high)
            };
            let mut params = vec![Value::Int(99)];
            let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                expression.build_with_dialect(Dialect::Mysql, &mut params, 0)
            }));
            assert!(failure.is_err());
            assert_eq!(params, vec![Value::Int(99)]);
            for dialect in [Dialect::Postgres, Dialect::Sqlite] {
                let mut params = Vec::new();
                let sql = expression.build_with_dialect(dialect, &mut params, 0);
                assert!(sql.contains(if negated { "NOT BETWEEN" } else { "BETWEEN" }));
                assert_eq!(
                    params,
                    vec![
                        Value::Int(7),
                        Value::Int(42),
                        Value::Int(7),
                        Value::Int(1),
                        Value::Int(8),
                        Value::Int(1),
                    ]
                );
            }
        }
    }

    #[test]
    fn tuple_arity_errors_precede_parameter_collection() {
        let pair = || Expr::tuple([Expr::lit(1), Expr::lit(2)]);
        let triple = || Expr::tuple([Expr::lit(1), Expr::lit(2), Expr::lit(3)]);
        let invalid = [
            Expr::Tuple(Vec::new()),
            Expr::Tuple(vec![Expr::lit(1)]),
            Expr::Tuple(vec![pair(), Expr::lit(3)]),
            pair().eq(triple()),
            pair().gt(Expr::lit(1)),
            Expr::lit(1).le(pair()),
            pair().is_distinct_from(triple()),
            pair().between(pair(), triple()),
            pair().in_list(vec![triple()]),
            pair().not_in_list(vec![Expr::lit(1)]),
            Expr::lit(1).in_list(vec![pair()]),
            Expr::raw("(a, b)").in_list(vec![pair(), triple()]),
        ];
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            for expression in &invalid {
                let mut params = vec![Value::Int(99)];
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    expression.build_with_dialect(dialect, &mut params, 0)
                }));
                assert!(result.is_err(), "{dialect:?}: {expression:?}");
                assert_eq!(params, vec![Value::Int(99)]);
            }
        }
    }

    #[test]
    #[should_panic(expected = "row values require at least two fields")]
    fn tuple_constructor_refuses_empty_rows() {
        let _ = Expr::tuple([]);
    }

    #[test]
    #[should_panic(expected = "row values require at least two fields")]
    fn tuple_constructor_refuses_single_field_rows() {
        let _ = Expr::tuple([Expr::lit(1)]);
    }

    #[test]
    #[should_panic(expected = "row values must contain scalar fields")]
    fn tuple_constructor_refuses_nested_rows() {
        let _ = Expr::tuple([Expr::tuple([Expr::lit(1), Expr::lit(2)]), Expr::lit(3)]);
    }

    // ==================== Comparison Tests ====================

    #[test]
    fn test_eq() {
        let expr = Expr::col("age").eq(18);
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "\"age\" = $1");
        assert_eq!(params[0], Value::Int(18));
    }

    #[test]
    fn generated_key_equality_is_dialect_aware_without_rewriting_explicit_equality() {
        let referenced = Expr::table_column("main.parents", "code");
        let referencing = Expr::qualified("child.role", "parent_code");
        let generated = referenced.clone().referenced_key_eq(referencing.clone());
        let explicit = referencing.eq(referenced);
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let parent = format!(
                "{}.{}",
                dialect.quote_table("main.parents"),
                dialect.quote_identifier("code")
            );
            let child = format!(
                "{}.{}",
                dialect.quote_identifier("child.role"),
                dialect.quote_identifier("parent_code")
            );
            let expected = match dialect {
                Dialect::Sqlite => format!("{parent} = +({child})"),
                _ => format!("{parent} = {child}"),
            };
            let mut params = vec![Value::Int(99)];
            assert_eq!(
                generated.build_with_dialect(dialect, &mut params, 0),
                expected
            );
            assert_eq!(
                explicit.build_with_dialect(dialect, &mut params, 0),
                format!("{child} = {parent}")
            );
            assert_eq!(params, [Value::Int(99)]);
        }
    }

    #[test]
    fn test_ne() {
        let expr = Expr::col("status").ne("deleted");
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "\"status\" <> $1");
    }

    #[test]
    fn test_lt_le_gt_ge() {
        let mut params = Vec::new();

        let lt = Expr::col("age").lt(18).build(&mut params, 0);
        assert_eq!(lt, "\"age\" < $1");

        params.clear();
        let le = Expr::col("age").le(18).build(&mut params, 0);
        assert_eq!(le, "\"age\" <= $1");

        params.clear();
        let gt = Expr::col("age").gt(18).build(&mut params, 0);
        assert_eq!(gt, "\"age\" > $1");

        params.clear();
        let ge = Expr::col("age").ge(18).build(&mut params, 0);
        assert_eq!(ge, "\"age\" >= $1");
    }

    // ==================== Logical Tests ====================

    #[test]
    fn test_and() {
        let expr = Expr::col("a").eq(1).and(Expr::col("b").eq(2));
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "\"a\" = $1 AND \"b\" = $2");
    }

    #[test]
    fn test_or() {
        let expr = Expr::col("a").eq(1).or(Expr::col("b").eq(2));
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "\"a\" = $1 OR \"b\" = $2");
    }

    #[test]
    fn test_not() {
        let expr = Expr::col("active").not();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "NOT \"active\"");
    }

    /// Found by the e2e expression scenario (2026-09): `a.or(b).and(c)`
    /// rendered `a OR b AND c`, which every database reads as `a OR (b AND c)`.
    #[test]
    fn looser_binding_children_are_parenthesized() {
        let expr = Expr::col("a")
            .eq(1)
            .or(Expr::col("b").eq(2))
            .and(Expr::col("c").eq(3));
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "(\"a\" = $1 OR \"b\" = $2) AND \"c\" = $3");

        // Same precedence on the left never needs parentheses.
        let expr = Expr::col("a")
            .eq(1)
            .and(Expr::col("b").eq(2))
            .and(Expr::col("c").eq(3));
        let mut params = Vec::new();
        assert_eq!(
            expr.build(&mut params, 0),
            "\"a\" = $1 AND \"b\" = $2 AND \"c\" = $3"
        );

        // A looser child on the right, and a same-precedence right child of a
        // non-associative operator.
        let expr = Expr::col("a").mul(Expr::col("b").add(1));
        let mut params = Vec::new();
        assert_eq!(expr.build(&mut params, 0), "\"a\" * (\"b\" + $1)");
        let expr = Expr::col("a").sub(Expr::col("b").sub(1));
        let mut params = Vec::new();
        assert_eq!(expr.build(&mut params, 0), "\"a\" - (\"b\" - $1)");

        // NOT applies to the whole binary operand.
        let expr = Expr::col("a").eq(1).and(Expr::col("b").eq(2)).not();
        let mut params = Vec::new();
        assert_eq!(
            expr.build(&mut params, 0),
            "NOT (\"a\" = $1 AND \"b\" = $2)"
        );
    }

    #[test]
    fn nested_arithmetic_and_predicates_retain_their_expression_tree() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let marker = |n| dialect.placeholder(n);
            for (expr, expected, values) in [
                (
                    Expr::lit(7).mul(Expr::lit(5).modulo(2)),
                    format!("{} * ({} % {})", marker(1), marker(2), marker(3)),
                    vec![Value::Int(7), Value::Int(5), Value::Int(2)],
                ),
                (
                    Expr::lit(1).eq(2).eq(false),
                    format!("({} = {}) = {}", marker(1), marker(2), marker(3)),
                    vec![Value::Int(1), Value::Int(2), Value::Bool(false)],
                ),
                (
                    Expr::lit(1).eq(2).or(Expr::lit(3).eq(4)).is_null(),
                    format!(
                        "({} = {} OR {} = {}) IS NULL",
                        marker(1),
                        marker(2),
                        marker(3),
                        marker(4)
                    ),
                    vec![Value::Int(1), Value::Int(2), Value::Int(3), Value::Int(4)],
                ),
                (
                    Expr::lit(7).neg().neg(),
                    format!("-(-{})", marker(1)),
                    vec![Value::Int(7)],
                ),
            ] {
                let mut params = Vec::new();
                assert_eq!(expr.build_with_dialect(dialect, &mut params, 0), expected);
                assert_eq!(params, values);
            }
        }
    }

    #[test]
    fn bitwise_and_concatenation_grouping_obeys_each_database_parser() {
        for (dialect, bitwise, concat) in [
            (Dialect::Postgres, "$1 | ($2 & $3)", "$1 + $2 || $3"),
            (Dialect::Sqlite, "?1 | (?2 & ?3)", "(?1 + ?2) || ?3"),
            (Dialect::Mysql, "? | ? & ?", "CONCAT(? + ?, ?)"),
        ] {
            let mut params = Vec::new();
            assert_eq!(
                Expr::lit(8)
                    .bit_or(Expr::lit(4).bit_and(2))
                    .build_with_dialect(dialect, &mut params, 0),
                bitwise
            );
            assert_eq!(params, [Value::Int(8), Value::Int(4), Value::Int(2)]);
            params.clear();
            assert_eq!(
                Expr::lit(1)
                    .add(2)
                    .concat("x")
                    .build_with_dialect(dialect, &mut params, 0),
                concat
            );
            assert_eq!(
                params,
                [Value::Int(1), Value::Int(2), Value::Text("x".into())]
            );
        }
    }

    // ==================== Null Tests ====================

    #[test]
    fn null_safe_comparisons_use_dialect_syntax_and_bind_each_operand_once() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            for negated in [false, true] {
                let left = Expr::lit(7);
                let expr = if negated {
                    left.is_not_distinct_from(Expr::null())
                } else {
                    left.is_distinct_from(Expr::null())
                };
                let mut params = vec![Value::Text("outer parameter".to_string())];
                let sql = expr.build_with_dialect(dialect, &mut params, 3);
                let expected = match (dialect, negated) {
                    (Dialect::Postgres, false) => "$5 IS DISTINCT FROM $6",
                    (Dialect::Postgres, true) => "$5 IS NOT DISTINCT FROM $6",
                    (Dialect::Sqlite, false) => "?5 IS DISTINCT FROM ?6",
                    (Dialect::Sqlite, true) => "?5 IS NOT DISTINCT FROM ?6",
                    (Dialect::Mysql, false) => "(NOT ((?) <=> (?)))",
                    (Dialect::Mysql, true) => "((?) <=> (?))",
                };
                assert_eq!(sql, expected);
                assert_eq!(
                    params,
                    vec![
                        Value::Text("outer parameter".to_string()),
                        Value::Int(7),
                        Value::Null,
                    ]
                );
            }
        }
    }

    #[test]
    fn mysql_null_safe_comparisons_preserve_boolean_operand_precedence() {
        for negated in [false, true] {
            let left = Expr::col("a").eq(1).or(Expr::col("b").eq(2));
            let right = Expr::col("c").eq(3).and(Expr::col("d").eq(4));
            let expr = if negated {
                left.is_not_distinct_from(right)
            } else {
                left.is_distinct_from(right)
            };
            let mut params = Vec::new();
            let sql = expr.build_with_dialect(Dialect::Mysql, &mut params, 0);
            let expected = if negated {
                "((`a` = ? OR `b` = ?) <=> (`c` = ? AND `d` = ?))"
            } else {
                "(NOT ((`a` = ? OR `b` = ?) <=> (`c` = ? AND `d` = ?)))"
            };
            assert_eq!(sql, expected);
            assert_eq!(
                params,
                vec![Value::Int(1), Value::Int(2), Value::Int(3), Value::Int(4)]
            );
        }
    }

    #[test]
    fn test_is_null() {
        let expr = Expr::col("deleted_at").is_null();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "\"deleted_at\" IS NULL");
    }

    #[test]
    fn test_is_not_null() {
        let expr = Expr::col("name").is_not_null();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "\"name\" IS NOT NULL");
    }

    // ==================== Pattern Matching Tests ====================

    #[test]
    fn test_like() {
        let expr = Expr::col("name").like("%john%");
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "\"name\" LIKE $1");
        assert_eq!(params[0], Value::Text("%john%".to_string()));
    }

    #[test]
    fn test_not_like() {
        let expr = Expr::col("name").not_like("%test%");
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "\"name\" NOT LIKE $1");
    }

    #[test]
    fn test_ilike_postgres() {
        let expr = Expr::col("name").ilike("%JOHN%");
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"name\" ILIKE $1");
    }

    #[test]
    fn test_ilike_fallback_sqlite() {
        let expr = Expr::col("name").ilike("%JOHN%");
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Sqlite, &mut params, 0);
        assert_eq!(sql, "LOWER(\"name\") LIKE LOWER(?1)");
    }

    // ==================== IN Tests ====================

    #[test]
    fn test_in_list() {
        let expr = Expr::col("status").in_list(vec![1, 2, 3]);
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "\"status\" IN ($1, $2, $3)");
        assert_eq!(params.len(), 3);
    }

    #[test]
    fn test_not_in_list() {
        let expr = Expr::col("status").not_in_list(vec![4, 5]);
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "\"status\" NOT IN ($1, $2)");
    }

    // ==================== BETWEEN Tests ====================

    #[test]
    fn test_between() {
        let expr = Expr::col("age").between(18, 65);
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "\"age\" BETWEEN $1 AND $2");
        assert_eq!(params[0], Value::Int(18));
        assert_eq!(params[1], Value::Int(65));
    }

    #[test]
    fn test_not_between() {
        let expr = Expr::col("age").not_between(0, 17);
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "\"age\" NOT BETWEEN $1 AND $2");
    }

    // ==================== Arithmetic Tests ====================

    #[test]
    fn test_arithmetic() {
        let mut params = Vec::new();

        let add = Expr::col("a").add(Expr::col("b")).build(&mut params, 0);
        assert_eq!(add, "\"a\" + \"b\"");

        let sub = Expr::col("a").sub(Expr::col("b")).build(&mut params, 0);
        assert_eq!(sub, "\"a\" - \"b\"");

        let mul = Expr::col("a").mul(Expr::col("b")).build(&mut params, 0);
        assert_eq!(mul, "\"a\" * \"b\"");

        let div = Expr::col("a").div(Expr::col("b")).build(&mut params, 0);
        assert_eq!(div, "\"a\" / \"b\"");

        let modulo = Expr::col("a").modulo(Expr::col("b")).build(&mut params, 0);
        assert_eq!(modulo, "\"a\" % \"b\"");
    }

    #[test]
    fn test_neg() {
        let expr = Expr::col("balance").neg();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "-\"balance\"");
    }

    // ==================== Bitwise Tests ====================

    #[test]
    fn test_bitwise() {
        let mut params = Vec::new();

        let bit_and = Expr::col("flags")
            .bit_and(Expr::lit(0xFF))
            .build(&mut params, 0);
        assert_eq!(bit_and, "\"flags\" & $1");

        params.clear();
        let or_sql = Expr::col("flags")
            .bit_or(Expr::lit(0x01))
            .build(&mut params, 0);
        assert_eq!(or_sql, "\"flags\" | $1");

        params.clear();
        let xor_sql = Expr::col("flags")
            .bit_xor(Expr::lit(0x0F))
            .build(&mut params, 0);
        assert_eq!(xor_sql, "\"flags\" # $1");

        let bit_not = Expr::col("flags").bit_not().build(&mut params, 0);
        assert_eq!(bit_not, "~\"flags\"");
    }

    #[test]
    fn xor_uses_native_operators_or_one_evaluation_per_sqlite_operand() {
        for (dialect, expected) in [
            (Dialect::Postgres, "$4 # $5"),
            (Dialect::Mysql, "? ^ ?"),
            (
                Dialect::Sqlite,
                "(SELECT (xor_left | xor_right) & ~(xor_left & xor_right) FROM (SELECT ?4 AS xor_left, ?5 AS xor_right LIMIT 1 OFFSET 0) AS xor_values)",
            ),
        ] {
            let mut params = vec![Value::Int(99)];
            assert_eq!(
                Expr::lit(17)
                    .bit_xor(5)
                    .build_with_dialect(dialect, &mut params, 2),
                expected
            );
            assert_eq!(params, [Value::Int(99), Value::Int(17), Value::Int(5)]);
        }
    }

    // ==================== CASE Tests ====================

    #[test]
    fn test_case_simple() {
        let expr = Expr::case()
            .when(Expr::col("status").eq("active"), "Yes")
            .when(Expr::col("status").eq("pending"), "Maybe")
            .otherwise("No");

        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(
            sql,
            "CASE WHEN \"status\" = $1 THEN $2 WHEN \"status\" = $3 THEN $4 ELSE $5 END"
        );
        assert_eq!(params.len(), 5);
    }

    #[test]
    fn test_case_without_else() {
        let expr = Expr::case().when(Expr::col("age").gt(18), "adult").end();

        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "CASE WHEN \"age\" > $1 THEN $2 END");
    }

    // ==================== Aggregate Tests ====================

    #[test]
    fn test_count_star() {
        let expr = Expr::count_star();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "COUNT(*)");
    }

    #[test]
    fn test_count() {
        let expr = Expr::col("id").count();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "COUNT(\"id\")");
    }

    #[test]
    fn test_aggregates() {
        let mut params = Vec::new();

        let sum = Expr::col("amount").sum().build(&mut params, 0);
        assert_eq!(sum, "SUM(\"amount\")");

        let avg = Expr::col("price").avg().build(&mut params, 0);
        assert_eq!(avg, "AVG(\"price\")");

        let min = Expr::col("age").min().build(&mut params, 0);
        assert_eq!(min, "MIN(\"age\")");

        let max = Expr::col("score").max().build(&mut params, 0);
        assert_eq!(max, "MAX(\"score\")");
    }

    // ==================== Function Tests ====================

    #[test]
    fn test_function() {
        let expr = Expr::function("UPPER", vec![Expr::col("name")]);
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "UPPER(\"name\")");
    }

    #[test]
    fn test_function_multiple_args() {
        let expr = Expr::function("COALESCE", vec![Expr::col("name"), Expr::lit("Unknown")]);
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "COALESCE(\"name\", $1)");
    }

    // ==================== Order Expression Tests ====================

    #[test]
    fn test_order_asc() {
        let order = Expr::col("name").asc();
        let mut params = Vec::new();
        let sql = order.build(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"name\" ASC");
    }

    #[test]
    fn test_order_desc() {
        let order = Expr::col("created_at").desc();
        let mut params = Vec::new();
        let sql = order.build(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"created_at\" DESC");
    }

    #[test]
    fn test_order_nulls() {
        let order_first = Expr::col("name").asc().nulls_first();
        let mut params = Vec::new();
        let sql = order_first.build(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"name\" ASC NULLS FIRST");

        let order_last = Expr::col("name").desc().nulls_last();
        let sql = order_last.build(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"name\" DESC NULLS LAST");
    }

    // ==================== Dialect Tests ====================

    #[test]
    fn test_dialect_postgres() {
        let expr = Expr::col("id").eq(1);
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"id\" = $1");
    }

    #[test]
    fn test_dialect_sqlite() {
        let expr = Expr::col("id").eq(1);
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Sqlite, &mut params, 0);
        assert_eq!(sql, "\"id\" = ?1");
    }

    #[test]
    fn test_dialect_mysql() {
        let expr = Expr::col("id").eq(1);
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Mysql, &mut params, 0);
        assert_eq!(sql, "`id` = ?");
    }

    // ==================== Complex Expression Tests ====================

    #[test]
    fn test_complex_nested() {
        // (age > 18 AND status = 'active') OR is_admin = true
        let expr = Expr::col("age")
            .gt(18)
            .and(Expr::col("status").eq("active"))
            .paren()
            .or(Expr::col("is_admin").eq(true));

        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(
            sql,
            "(\"age\" > $1 AND \"status\" = $2) OR \"is_admin\" = $3"
        );
    }

    #[test]
    fn test_parameter_offset() {
        let expr = Expr::col("name").eq("test");
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 5);
        assert_eq!(sql, "\"name\" = $6");
    }

    // ==================== String Concat Tests ====================

    #[test]
    fn test_concat() {
        let expr = Expr::col("first_name")
            .concat(" ")
            .concat(Expr::col("last_name"));
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "\"first_name\" || $1 || \"last_name\"");
    }

    // ==================== Placeholder Tests ====================

    #[test]
    fn test_placeholder() {
        let expr = Expr::col("id").eq(Expr::placeholder(1));
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "\"id\" = $1");
        assert!(params.is_empty()); // Placeholder doesn't add to params
    }

    // ==================== Subquery Tests ====================

    #[test]
    fn in_list_with_a_lone_subquery_is_the_in_list_itself() {
        // `IN ((SELECT ...))` is a scalar subquery on PostgreSQL and fails as
        // soon as it yields two rows; the lone subquery must be the list.
        let mut params = Vec::new();
        let sql = Expr::col("team_id")
            .in_list(vec![Expr::subquery(
                "SELECT id FROM teams WHERE name = 'red'",
            )])
            .build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(
            sql,
            "\"team_id\" IN (SELECT id FROM teams WHERE name = 'red')"
        );
        assert!(params.is_empty());

        // Two entries stay a value list, subquery or not.
        let sql = Expr::col("team_id")
            .not_in_list(vec![Expr::subquery("SELECT 1"), Expr::subquery("SELECT 2")])
            .build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"team_id\" NOT IN ((SELECT 1), (SELECT 2))");
    }

    #[test]
    fn test_subquery() {
        let expr = Expr::col("dept_id").in_list(vec![Expr::subquery(
            "SELECT id FROM departments WHERE active = true",
        )]);
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(
            sql,
            "\"dept_id\" IN (SELECT id FROM departments WHERE active = true)"
        );
    }

    // ==================== Raw SQL Tests ====================

    #[test]
    fn test_raw() {
        let expr = Expr::raw("NOW()");
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "NOW()");
    }

    // ==================== Precedence Tests ====================

    #[test]
    fn test_precedence() {
        assert!(BinaryOp::Mul.precedence() > BinaryOp::Add.precedence());
        assert!(BinaryOp::And.precedence() > BinaryOp::Or.precedence());
        assert!(BinaryOp::Eq.precedence() > BinaryOp::And.precedence());
    }

    // ==================== Quote Escaping Tests ====================

    #[test]
    fn test_quote_identifier_escapes_postgres() {
        // Postgres/SQLite: double-quotes must be escaped by doubling
        assert_eq!(Dialect::Postgres.quote_identifier("simple"), "\"simple\"");
        assert_eq!(
            Dialect::Postgres.quote_identifier("with\"quote"),
            "\"with\"\"quote\""
        );
        assert_eq!(
            Dialect::Postgres.quote_identifier("multi\"\"quotes"),
            "\"multi\"\"\"\"quotes\""
        );
    }

    #[test]
    fn test_quote_identifier_escapes_sqlite() {
        // SQLite also uses double-quotes
        assert_eq!(Dialect::Sqlite.quote_identifier("simple"), "\"simple\"");
        assert_eq!(
            Dialect::Sqlite.quote_identifier("with\"quote"),
            "\"with\"\"quote\""
        );
    }

    #[test]
    fn test_quote_identifier_escapes_mysql() {
        // MySQL: backticks must be escaped by doubling
        assert_eq!(Dialect::Mysql.quote_identifier("simple"), "`simple`");
        assert_eq!(
            Dialect::Mysql.quote_identifier("with`backtick"),
            "`with``backtick`"
        );
        assert_eq!(
            Dialect::Mysql.quote_identifier("multi``ticks"),
            "`multi````ticks`"
        );
    }

    // ==================== Window Function Tests ====================

    #[test]
    fn test_window_row_number_empty_over() {
        let expr = Expr::row_number().over().build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "ROW_NUMBER() OVER ()");
    }

    #[test]
    fn test_window_row_number_order_by() {
        let expr = Expr::row_number()
            .over()
            .order_by_desc(Expr::col("created_at"))
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "ROW_NUMBER() OVER (ORDER BY \"created_at\" DESC)");
    }

    #[test]
    fn test_window_partition_by() {
        let expr = Expr::row_number()
            .over()
            .partition_by(Expr::col("department"))
            .order_by_asc(Expr::col("hire_date"))
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(
            sql,
            "ROW_NUMBER() OVER (PARTITION BY \"department\" ORDER BY \"hire_date\" ASC)"
        );
    }

    #[test]
    fn test_window_multiple_partition_by() {
        let expr = Expr::rank()
            .over()
            .partition_by(Expr::col("region"))
            .partition_by(Expr::col("product"))
            .order_by_desc(Expr::col("sales"))
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(
            sql,
            "RANK() OVER (PARTITION BY \"region\", \"product\" ORDER BY \"sales\" DESC)"
        );
    }

    #[test]
    fn test_window_dense_rank() {
        let expr = Expr::dense_rank()
            .over()
            .order_by_asc(Expr::col("score"))
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "DENSE_RANK() OVER (ORDER BY \"score\" ASC)");
    }

    #[test]
    fn test_window_ntile() {
        let expr = Expr::ntile(4)
            .over()
            .order_by_asc(Expr::col("salary"))
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "NTILE($1) OVER (ORDER BY \"salary\" ASC)");
        assert_eq!(params[0], Value::BigInt(4));
    }

    #[test]
    fn test_window_lag() {
        let expr = Expr::col("price")
            .lag()
            .over()
            .order_by_asc(Expr::col("date"))
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "LAG(\"price\") OVER (ORDER BY \"date\" ASC)");
    }

    #[test]
    fn test_window_lag_with_offset() {
        let expr = Expr::col("price")
            .lag_offset(3)
            .over()
            .order_by_asc(Expr::col("date"))
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "LAG(\"price\", $1) OVER (ORDER BY \"date\" ASC)");
        assert_eq!(params[0], Value::BigInt(3));
    }

    #[test]
    fn test_window_lead_with_default() {
        let expr = Expr::col("price")
            .lead_with_default(1, 0)
            .over()
            .order_by_asc(Expr::col("date"))
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "LEAD(\"price\", $1, $2) OVER (ORDER BY \"date\" ASC)");
        assert_eq!(params[0], Value::BigInt(1));
        assert_eq!(params[1], Value::Int(0));
    }

    #[test]
    fn test_window_first_value() {
        let expr = Expr::col("salary")
            .first_value()
            .over()
            .partition_by(Expr::col("department"))
            .order_by_desc(Expr::col("salary"))
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(
            sql,
            "FIRST_VALUE(\"salary\") OVER (PARTITION BY \"department\" ORDER BY \"salary\" DESC)"
        );
    }

    #[test]
    fn test_window_last_value() {
        let expr = Expr::col("amount")
            .last_value()
            .over()
            .order_by_asc(Expr::col("created_at"))
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(
            sql,
            "LAST_VALUE(\"amount\") OVER (ORDER BY \"created_at\" ASC)"
        );
    }

    #[test]
    fn test_window_nth_value() {
        let expr = Expr::col("score")
            .nth_value(3)
            .over()
            .order_by_desc(Expr::col("score"))
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(
            sql,
            "NTH_VALUE(\"score\", $1) OVER (ORDER BY \"score\" DESC)"
        );
        assert_eq!(params[0], Value::BigInt(3));
    }

    #[test]
    fn test_window_aggregate_sum() {
        let expr = Expr::col("amount")
            .sum()
            .over()
            .partition_by(Expr::col("customer_id"))
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "SUM(\"amount\") OVER (PARTITION BY \"customer_id\")");
    }

    #[test]
    fn test_window_aggregate_avg_running() {
        let expr = Expr::col("price")
            .avg()
            .over()
            .order_by_asc(Expr::col("date"))
            .rows_between(
                WindowFrameBound::UnboundedPreceding,
                WindowFrameBound::CurrentRow,
            )
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(
            sql,
            "AVG(\"price\") OVER (ORDER BY \"date\" ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
        );
    }

    #[test]
    fn test_window_frame_rows_preceding() {
        let expr = Expr::col("value")
            .sum()
            .over()
            .order_by_asc(Expr::col("idx"))
            .rows_between(WindowFrameBound::Preceding(2), WindowFrameBound::CurrentRow)
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(
            sql,
            "SUM(\"value\") OVER (ORDER BY \"idx\" ASC ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)"
        );
    }

    #[test]
    fn test_window_frame_rows_following() {
        let expr = Expr::col("value")
            .avg()
            .over()
            .order_by_asc(Expr::col("idx"))
            .rows_between(WindowFrameBound::CurrentRow, WindowFrameBound::Following(3))
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(
            sql,
            "AVG(\"value\") OVER (ORDER BY \"idx\" ASC ROWS BETWEEN CURRENT ROW AND 3 FOLLOWING)"
        );
    }

    #[test]
    fn test_window_frame_range_unbounded() {
        let expr = Expr::col("total")
            .sum()
            .over()
            .partition_by(Expr::col("category"))
            .order_by_asc(Expr::col("date"))
            .range_between(
                WindowFrameBound::UnboundedPreceding,
                WindowFrameBound::UnboundedFollowing,
            )
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(
            sql,
            "SUM(\"total\") OVER (PARTITION BY \"category\" ORDER BY \"date\" ASC RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"
        );
    }

    #[test]
    fn test_window_frame_rows_single_bound() {
        let expr = Expr::col("value")
            .sum()
            .over()
            .order_by_asc(Expr::col("idx"))
            .rows(WindowFrameBound::UnboundedPreceding)
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(
            sql,
            "SUM(\"value\") OVER (ORDER BY \"idx\" ASC ROWS UNBOUNDED PRECEDING)"
        );
    }

    #[test]
    fn test_window_percent_rank() {
        let expr = Expr::percent_rank()
            .over()
            .order_by_asc(Expr::col("score"))
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "PERCENT_RANK() OVER (ORDER BY \"score\" ASC)");
    }

    #[test]
    fn test_window_cume_dist() {
        let expr = Expr::cume_dist()
            .over()
            .partition_by(Expr::col("group_id"))
            .order_by_asc(Expr::col("value"))
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(
            sql,
            "CUME_DIST() OVER (PARTITION BY \"group_id\" ORDER BY \"value\" ASC)"
        );
    }

    #[test]
    fn test_window_frame_groups() {
        let expr = Expr::col("amount")
            .sum()
            .over()
            .order_by_asc(Expr::col("group_rank"))
            .groups_between(
                WindowFrameBound::Preceding(1),
                WindowFrameBound::Following(1),
            )
            .build();
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(
            sql,
            "SUM(\"amount\") OVER (ORDER BY \"group_rank\" ASC GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING)"
        );
    }

    // ==================== EXISTS Tests ====================

    #[test]
    fn test_exists_basic() {
        // EXISTS (SELECT 1 FROM orders WHERE orders.customer_id = customers.id)
        let expr = Expr::exists(
            "SELECT 1 FROM orders WHERE orders.customer_id = customers.id",
            vec![],
        );
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(
            sql,
            "EXISTS (SELECT 1 FROM orders WHERE orders.customer_id = customers.id)"
        );
        assert!(params.is_empty());
    }

    #[test]
    fn test_not_exists() {
        // NOT EXISTS (SELECT 1 FROM orders WHERE orders.customer_id = customers.id)
        let expr = Expr::not_exists(
            "SELECT 1 FROM orders WHERE orders.customer_id = customers.id",
            vec![],
        );
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(
            sql,
            "NOT EXISTS (SELECT 1 FROM orders WHERE orders.customer_id = customers.id)"
        );
        assert!(params.is_empty());
    }

    #[test]
    fn test_exists_with_params() {
        // EXISTS (SELECT 1 FROM orders WHERE status = $1)
        let expr = Expr::exists(
            "SELECT 1 FROM orders WHERE status = $1",
            vec![Value::Text("active".to_string())],
        );
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(sql, "EXISTS (SELECT 1 FROM orders WHERE status = $1)");
        assert_eq!(params.len(), 1);
        assert_eq!(params[0], Value::Text("active".to_string()));
    }

    #[test]
    fn test_exists_with_params_offset() {
        // When there's an offset, placeholder indices should be adjusted
        let expr = Expr::exists(
            "SELECT 1 FROM orders WHERE status = $1 AND type = $2",
            vec![
                Value::Text("active".to_string()),
                Value::Text("online".to_string()),
            ],
        );
        let mut params = Vec::new();
        // Simulate offset of 3 (meaning params $1-$3 are already used by outer query)
        let sql = expr.build(&mut params, 3);
        assert_eq!(
            sql,
            "EXISTS (SELECT 1 FROM orders WHERE status = $4 AND type = $5)"
        );
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn test_exists_in_where_clause() {
        // Combining EXISTS with AND
        let exists_expr = Expr::exists("SELECT 1 FROM orders o WHERE o.customer_id = c.id", vec![]);
        let expr = Expr::col("active").eq(true).and(exists_expr);
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 0);
        assert_eq!(
            sql,
            "\"active\" = $1 AND EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id)"
        );
        assert_eq!(params[0], Value::Bool(true));
    }

    #[test]
    fn test_exists_sqlite_dialect() {
        let expr = Expr::exists(
            "SELECT 1 FROM orders WHERE status = ?1",
            vec![Value::Text("active".to_string())],
        );
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Sqlite, &mut params, 0);
        assert_eq!(sql, "EXISTS (SELECT 1 FROM orders WHERE status = ?1)");
        assert_eq!(params.len(), 1);
    }

    #[test]
    fn test_exists_sqlite_with_offset() {
        let expr = Expr::exists(
            "SELECT 1 FROM orders WHERE status = ?1",
            vec![Value::Text("active".to_string())],
        );
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Sqlite, &mut params, 2);
        assert_eq!(sql, "EXISTS (SELECT 1 FROM orders WHERE status = ?3)");
        assert_eq!(params.len(), 1);
    }

    #[test]
    fn test_exists_mysql_dialect() {
        // MySQL uses positional ? without numbers, so offset doesn't change the SQL
        let expr = Expr::exists(
            "SELECT 1 FROM orders WHERE status = ?",
            vec![Value::Text("active".to_string())],
        );
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Mysql, &mut params, 0);
        assert_eq!(sql, "EXISTS (SELECT 1 FROM orders WHERE status = ?)");
        assert_eq!(params.len(), 1);
    }

    #[test]
    fn test_not_exists_with_offset() {
        let expr = Expr::not_exists(
            "SELECT 1 FROM orders WHERE status = $1",
            vec![Value::Text("pending".to_string())],
        );
        let mut params = Vec::new();
        let sql = expr.build(&mut params, 5);
        assert_eq!(sql, "NOT EXISTS (SELECT 1 FROM orders WHERE status = $6)");
        assert_eq!(params.len(), 1);
    }

    // ==================== Placeholder Adjustment Tests ====================

    #[test]
    fn test_adjust_placeholder_indices_postgres() {
        let sql = "SELECT * FROM t WHERE a = $1 AND b = $2";
        let adjusted = super::adjust_placeholder_indices(sql, 3, Dialect::Postgres);
        assert_eq!(adjusted, "SELECT * FROM t WHERE a = $4 AND b = $5");
    }

    #[test]
    fn test_adjust_placeholder_indices_sqlite() {
        let sql = "SELECT * FROM t WHERE a = ?1 AND b = ?2";
        let adjusted = super::adjust_placeholder_indices(sql, 3, Dialect::Sqlite);
        assert_eq!(adjusted, "SELECT * FROM t WHERE a = ?4 AND b = ?5");
    }

    #[test]
    fn test_adjust_placeholder_indices_zero_offset() {
        let sql = "SELECT * FROM t WHERE a = $1";
        let adjusted = super::adjust_placeholder_indices(sql, 0, Dialect::Postgres);
        assert_eq!(adjusted, sql);
    }

    #[test]
    fn test_adjust_placeholder_indices_mysql() {
        // MySQL uses ? without indices, so no adjustment
        let sql = "SELECT * FROM t WHERE a = ? AND b = ?";
        let adjusted = super::adjust_placeholder_indices(sql, 3, Dialect::Mysql);
        assert_eq!(adjusted, sql);
    }

    #[test]
    fn test_adjust_placeholder_indices_postgres_ignores_quoted_literals() {
        let sql = "SELECT '$1' AS s, col FROM t WHERE a = $1 AND note = 'it''s $2'";
        let adjusted = super::adjust_placeholder_indices(sql, 3, Dialect::Postgres);
        assert_eq!(
            adjusted,
            "SELECT '$1' AS s, col FROM t WHERE a = $4 AND note = 'it''s $2'"
        );
    }

    #[test]
    fn test_adjust_placeholder_indices_sqlite_ignores_quoted_literals() {
        let sql = "SELECT '?1' AS s, col FROM t WHERE a = ?1 AND note = 'keep ?2'";
        let adjusted = super::adjust_placeholder_indices(sql, 3, Dialect::Sqlite);
        assert_eq!(
            adjusted,
            "SELECT '?1' AS s, col FROM t WHERE a = ?4 AND note = 'keep ?2'"
        );
    }

    #[test]
    fn placeholder_rebasing_preserves_comments_and_dollar_quoted_bodies() {
        let sql = "SELECT $1, $$literal $2 'quoted'$$, $body_1$keep $3$body_1$ \
                   /* outer $4 /* inner $5 */ still $6 */ + $2 -- comment $7\n, $3";
        assert_eq!(
            adjust_placeholder_indices(sql, 4, Dialect::Postgres),
            "SELECT $5, $$literal $2 'quoted'$$, $body_1$keep $3$body_1$ \
             /* outer $4 /* inner $5 */ still $6 */ + $6 -- comment $7\n, $7"
        );
    }

    #[test]
    fn placeholder_rebasing_preserves_postgres_identifiers_and_escape_strings() {
        let sql = r#"SELECT price$1, "quoted""$2", café$3, E'it\'s $4', $1, $é$literal $5$é$, $2"#;
        assert_eq!(
            adjust_placeholder_indices(sql, 5, Dialect::Postgres),
            r#"SELECT price$1, "quoted""$2", café$3, E'it\'s $4', $6, $é$literal $5$é$, $7"#
        );
    }

    #[test]
    fn placeholder_rebasing_preserves_sqlite_identifiers_and_comments() {
        let sql = "SELECT [value?1], `back``tick?2`, '?3', ?1 /* ?4 */ -- ?5\n, ?2";
        assert_eq!(
            adjust_placeholder_indices(sql, 6, Dialect::Sqlite),
            "SELECT [value?1], `back``tick?2`, '?3', ?7 /* ?4 */ -- ?5\n, ?8"
        );
    }

    #[test]
    fn placeholder_rebasing_does_not_panic_on_invalid_or_unterminated_sql() {
        let overflow = format!("SELECT ${}", usize::MAX);
        assert_eq!(
            adjust_placeholder_indices(&overflow, 1, Dialect::Postgres),
            overflow
        );
        for sql in [
            "SELECT $999999999999999999999999999999999999999",
            "SELECT $tag$unterminated $1",
            "SELECT 'unterminated $1",
            "SELECT /* unterminated $1",
        ] {
            assert_eq!(adjust_placeholder_indices(sql, 2, Dialect::Postgres), sql);
        }
    }

    // ==================== JSON Expression Tests ====================

    #[test]
    fn test_json_get_key_postgres() {
        let expr = Expr::col("data").json_get("name");
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"data\" -> $1::text");
        assert_eq!(params.len(), 1);
    }

    #[test]
    fn test_json_get_key_mysql() {
        let expr = Expr::col("data").json_get("name");
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Mysql, &mut params, 0);
        assert_eq!(sql, "JSON_EXTRACT(`data`, ?)");
        assert_eq!(params.len(), 1);
    }

    #[test]
    fn test_json_get_key_sqlite() {
        let expr = Expr::col("data").json_get("name");
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Sqlite, &mut params, 0);
        assert_eq!(sql, "\"data\" -> ?1");
        assert_eq!(params.len(), 1);
    }

    #[test]
    fn sqlite_json_extraction_preserves_grouping_and_parameter_order() {
        let document = r#"{"outer":{"message":"hello"}}"#;
        for (expression, expected_sql, expected_params) in [
            (
                Expr::lit(2).add(3).json_path(&[]),
                "(?5 + ?6) -> ?7",
                vec![Value::Int(2), Value::Int(3), Value::from("$")],
            ),
            (
                Expr::lit("prefix:").concat(Expr::lit(document).json_get("outer")),
                "?5 || (?6 -> ?7)",
                vec![
                    Value::from("prefix:"),
                    Value::from(document),
                    Value::from(r#"$."outer""#),
                ],
            ),
            (
                Expr::lit(document)
                    .json_get("outer")
                    .json_get("message")
                    .json_typeof(),
                "json_type(?5 -> ?6 -> ?7)",
                vec![
                    Value::from(document),
                    Value::from(r#"$."outer""#),
                    Value::from(r#"$."message""#),
                ],
            ),
            (
                Expr::lit(document)
                    .json_get("outer")
                    .json_get_text("message"),
                "json_extract(?5 -> ?6, ?7)",
                vec![
                    Value::from(document),
                    Value::from(r#"$."outer""#),
                    Value::from(r#"$."message""#),
                ],
            ),
        ] {
            let mut params = vec![Value::Int(99)];
            assert_eq!(
                expression.build_with_dialect(Dialect::Sqlite, &mut params, 3),
                expected_sql
            );
            assert_eq!(params[0], Value::Int(99));
            assert_eq!(&params[1..], expected_params);
        }
    }

    #[test]
    fn sqlite_json_extraction_keeps_json_and_scalar_forms_distinct() {
        for (json, scalar, path) in [
            (
                Expr::col("data").json_get("q\"\\key"),
                Expr::col("data").json_get_text("q\"\\key"),
                r#"$."q\"\\key""#,
            ),
            (
                Expr::col("data").json_path(&["outer", "a.b"]),
                Expr::col("data").json_path_text(&["outer", "a.b"]),
                r#"$."outer"."a.b""#,
            ),
            (
                Expr::col("data").json_get_index(-1),
                Expr::col("data").json_get_text_index(-1),
                "$[#-1]",
            ),
        ] {
            let mut params = Vec::new();
            assert_eq!(
                json.build_with_dialect(Dialect::Sqlite, &mut params, 0),
                r#""data" -> ?1"#
            );
            assert_eq!(params, [Value::from(path)]);
            params.clear();
            assert_eq!(
                scalar.build_with_dialect(Dialect::Sqlite, &mut params, 0),
                r#"json_extract("data", ?1)"#
            );
            assert_eq!(params, [Value::from(path)]);
        }
    }

    #[test]
    fn test_json_get_index_postgres() {
        let expr = Expr::col("items").json_get_index(0);
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"items\" -> 0");
    }

    #[test]
    fn test_json_get_index_mysql() {
        let expr = Expr::col("items").json_get_index(0);
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Mysql, &mut params, 0);
        assert_eq!(sql, "JSON_EXTRACT(`items`, ?)");
    }

    #[test]
    fn test_json_get_text_postgres() {
        let expr = Expr::col("data").json_get_text("name");
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"data\" ->> $1::text");
    }

    #[test]
    fn test_json_get_text_mysql() {
        let expr = Expr::col("data").json_get_text("name");
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Mysql, &mut params, 0);
        assert_eq!(sql, "JSON_UNQUOTE(JSON_EXTRACT(`data`, ?))");
    }

    #[test]
    fn test_json_path_postgres() {
        let expr = Expr::col("data").json_path(&["address", "city"]);
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"data\" #> ARRAY[$1, $2]::text[]");
    }

    #[test]
    fn test_json_path_mysql() {
        let expr = Expr::col("data").json_path(&["address", "city"]);
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Mysql, &mut params, 0);
        assert_eq!(sql, "JSON_EXTRACT(`data`, ?)");
    }

    #[test]
    fn test_json_path_text_postgres() {
        let expr = Expr::col("data").json_path_text(&["address", "city"]);
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"data\" #>> ARRAY[$1, $2]::text[]");
    }

    #[test]
    fn json_extraction_binds_literal_keys_and_paths_after_existing_params() {
        let key = "a.b's";
        for (dialect, key_sql, path_sql, key_arg, path_args) in [
            (
                Dialect::Postgres,
                r#""data" -> $3::text"#,
                r#""data" #>> ARRAY[$3, $4]::text[]"#,
                key,
                vec![key, "b\"\\c"],
            ),
            (
                Dialect::Sqlite,
                r#""data" -> ?3"#,
                r#"json_extract("data", ?3)"#,
                r#"$."a.b's""#,
                vec![r#"$."a.b's"."b\"\\c""#],
            ),
            (
                Dialect::Mysql,
                "JSON_EXTRACT(`data`, ?)",
                "JSON_UNQUOTE(JSON_EXTRACT(`data`, ?))",
                r#"$."a.b's""#,
                vec![r#"$."a.b's"."b\"\\c""#],
            ),
        ] {
            let mut params = vec![Value::Int(5)];
            let sql = Expr::col("data")
                .json_get(key)
                .build_with_dialect(dialect, &mut params, 1);
            assert_eq!(sql, key_sql);
            assert_eq!(params, [Value::Int(5), Value::Text(key_arg.into())]);
            params.truncate(1);
            let sql = Expr::col("data")
                .json_path_text(&[key, "b\"\\c"])
                .build_with_dialect(dialect, &mut params, 1);
            assert_eq!(sql, path_sql);
            assert_eq!(
                &params[1..],
                path_args.into_iter().map(Value::from).collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn negative_json_indices_count_from_the_end_in_each_dialect() {
        for (dialect, sql, args) in [
            (Dialect::Postgres, r#""items" ->> -2"#, vec![]),
            (
                Dialect::Sqlite,
                r#"json_extract("items", ?1)"#,
                vec![Value::from("$[#-2]")],
            ),
            (
                Dialect::Mysql,
                "JSON_UNQUOTE(JSON_EXTRACT(`items`, ?))",
                vec![Value::from("$[last-1]")],
            ),
        ] {
            let mut params = Vec::new();
            assert_eq!(
                Expr::col("items")
                    .json_get_text_index(-2)
                    .build_with_dialect(dialect, &mut params, 0),
                sql
            );
            assert_eq!(params, args);
        }
    }

    #[test]
    fn test_json_contains_postgres() {
        let expr = Expr::col("tags").json_contains(Expr::raw("'[\"rust\"]'"));
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"tags\" @> '[\"rust\"]'");
    }

    #[test]
    fn test_json_contains_mysql() {
        let expr = Expr::col("tags").json_contains(Expr::raw("'[\"rust\"]'"));
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Mysql, &mut params, 0);
        assert_eq!(sql, "JSON_CONTAINS(`tags`, '[\"rust\"]')");
    }

    #[test]
    fn sqlite_json_containment_preserves_bindings_and_evaluates_each_operand_once() {
        let target = r#"{"name":"Ada","active":true}"#;
        let candidate = r#"{"name":"Ada"}"#;
        for reverse in [false, true] {
            let predicate = if reverse {
                Expr::lit(candidate).json_contained_by(Expr::lit(target))
            } else {
                Expr::lit(target).json_contains(Expr::lit(candidate))
            };
            let mut params = vec![Value::Int(99)];
            let sql = predicate.and(Expr::lit(3).eq(3)).build_with_dialect(
                Dialect::Sqlite,
                &mut params,
                3,
            );
            let (left, right, arguments) = if reverse {
                ("?6", "?5", [candidate, target])
            } else {
                ("?5", "?6", [target, candidate])
            };
            assert!(sql.contains(&format!(
                "SELECT {left} AS target, {right} AS candidate LIMIT -1 OFFSET 0"
            )));
            assert!(sql.ends_with(" AND ?7 = ?8"), "{sql}");
            assert_eq!(
                params,
                [
                    Value::Int(99),
                    Value::Text(arguments[0].into()),
                    Value::Text(arguments[1].into()),
                    Value::Int(3),
                    Value::Int(3),
                ]
            );
        }

        let mut params = Vec::new();
        let sql = Expr::function("volatile_target", vec![])
            .json_contains(Expr::function("volatile_candidate", vec![]))
            .build_with_dialect(Dialect::Sqlite, &mut params, 0);
        assert_eq!(sql.matches("volatile_target()").count(), 1);
        assert_eq!(sql.matches("volatile_candidate()").count(), 1);
        assert!(params.is_empty());
    }

    #[test]
    fn json_contained_by_binds_operands_in_sql_order() {
        let candidate = r#"{"name":"Ada"}"#;
        let target = r#"{"name":"Ada","active":true}"#;
        for (dialect, expected, ordered) in [
            (
                Dialect::Postgres,
                "$5 <@ $6 AND $7 = $8",
                [candidate, target],
            ),
            (
                Dialect::Mysql,
                "JSON_CONTAINS(?, ?) AND ? = ?",
                [target, candidate],
            ),
        ] {
            let expression = Expr::lit(candidate)
                .json_contained_by(Expr::lit(target))
                .and(Expr::lit(3).eq(3));
            let mut params = vec![Value::Int(99)];
            assert_eq!(
                expression.build_with_dialect(dialect, &mut params, 3),
                expected
            );
            assert_eq!(
                params,
                [
                    Value::Int(99),
                    Value::Text(ordered[0].into()),
                    Value::Text(ordered[1].into()),
                    Value::Int(3),
                    Value::Int(3)
                ]
            );
        }
    }

    #[test]
    fn window_null_ordering_reuses_dialect_ordering_and_dense_bindings() {
        let expression = Expr::row_number()
            .over()
            .partition_by(Expr::col("group_id").add(2))
            .order_by(Expr::col("score").add(7).asc().nulls_last())
            .build();
        let mut params = vec![Value::Int(99)];
        assert_eq!(
            expression.build_with_dialect(Dialect::Mysql, &mut params, 3),
            "ROW_NUMBER() OVER (PARTITION BY `group_id` + ? ORDER BY (`score` + ?) IS NULL ASC, `score` + ? ASC)"
        );
        assert_eq!(
            params,
            [Value::Int(99), Value::Int(2), Value::Int(7), Value::Int(7)]
        );
    }

    #[test]
    fn test_json_has_key_postgres() {
        let expr = Expr::col("data").json_has_key("email");
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"data\" ? $1::text");
    }

    #[test]
    fn test_json_has_key_mysql() {
        let expr = Expr::col("data").json_has_key("email");
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Mysql, &mut params, 0);
        assert_eq!(sql, "JSON_CONTAINS_PATH(`data`, 'one', ?)");
    }

    #[test]
    fn test_json_has_key_sqlite() {
        let expr = Expr::col("data").json_has_key("email");
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Sqlite, &mut params, 0);
        assert_eq!(sql, "json_type(\"data\", ?1) IS NOT NULL");
    }

    #[test]
    fn test_json_has_any_key_postgres() {
        let expr = Expr::col("data").json_has_any_key(&["email", "phone"]);
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"data\" ?| ARRAY[$1, $2]::text[]");
    }

    #[test]
    fn test_json_has_all_keys_postgres() {
        let expr = Expr::col("data").json_has_all_keys(&["email", "phone"]);
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"data\" ?& ARRAY[$1, $2]::text[]");
    }

    #[test]
    fn json_key_sets_bind_all_keys_and_handle_empty_sets() {
        for (dialect, key_sql, any_sql, all_sql) in [
            (
                Dialect::Postgres,
                r#""data" ? $1::text"#,
                r#""data" ?| ARRAY[$1, $2]::text[]"#,
                r#""data" ?& ARRAY[$1, $2]::text[]"#,
            ),
            (
                Dialect::Mysql,
                "JSON_CONTAINS_PATH(`data`, 'one', ?)",
                "JSON_CONTAINS_PATH(`data`, 'one', ?, ?)",
                "JSON_CONTAINS_PATH(`data`, 'all', ?, ?)",
            ),
            (
                Dialect::Sqlite,
                r#"json_type("data", ?1) IS NOT NULL"#,
                r#"(json_type("data", ?1) IS NOT NULL OR json_type("data", ?2) IS NOT NULL)"#,
                r#"(json_type("data", ?1) IS NOT NULL AND json_type("data", ?2) IS NOT NULL)"#,
            ),
        ] {
            let keys = ["a.b", "x'y"];
            let arg = |k: &str| {
                if dialect == Dialect::Postgres {
                    k.to_owned()
                } else {
                    format!("$.\"{k}\"")
                }
            };
            for (expr, expected, args) in [
                (
                    Expr::col("data").json_has_key(keys[0]),
                    key_sql,
                    vec![arg(keys[0])],
                ),
                (
                    Expr::col("data").json_has_any_key(&keys),
                    any_sql,
                    keys.map(arg).to_vec(),
                ),
                (
                    Expr::col("data").json_has_all_keys(&keys),
                    all_sql,
                    keys.map(arg).to_vec(),
                ),
                (Expr::lit("unused").json_has_any_key(&[]), "FALSE", vec![]),
                (Expr::lit("unused").json_has_all_keys(&[]), "TRUE", vec![]),
            ] {
                let mut params = Vec::new();
                assert_eq!(expr.build_with_dialect(dialect, &mut params, 0), expected);
                assert_eq!(
                    params,
                    args.into_iter().map(Value::Text).collect::<Vec<_>>()
                );
            }
        }
    }

    #[test]
    fn test_json_array_length_postgres() {
        let expr = Expr::col("items").json_array_length();
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "jsonb_array_length(\"items\")");
    }

    #[test]
    fn test_json_array_length_mysql() {
        let expr = Expr::col("items").json_array_length();
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Mysql, &mut params, 0);
        assert_eq!(sql, "JSON_LENGTH(`items`)");
    }

    #[test]
    fn test_json_array_length_sqlite() {
        let expr = Expr::col("items").json_array_length();
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Sqlite, &mut params, 0);
        assert_eq!(sql, "json_array_length(\"items\")");
    }

    #[test]
    fn test_json_typeof_postgres() {
        let expr = Expr::col("data").json_typeof();
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "jsonb_typeof(\"data\")");
    }

    #[test]
    fn test_json_typeof_mysql() {
        let expr = Expr::col("data").json_typeof();
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Mysql, &mut params, 0);
        assert_eq!(sql, "JSON_TYPE(`data`)");
    }

    #[test]
    fn test_json_chained_extraction() {
        // Test chaining: data -> 'user' ->> 'name'
        let expr = Expr::col("data").json_get("user").json_get_text("name");
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        // The inner expression is first evaluated, then text extraction
        // This tests nested JSON expressions
        assert_eq!(sql, "\"data\" -> $1::text ->> $2::text");
        assert_eq!(params, [Value::from("user"), Value::from("name")]);
    }

    #[test]
    fn test_json_in_where_clause() {
        // Test JSON expression in a comparison
        let expr = Expr::col("data").json_get_text("status").eq("active");
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"data\" ->> $1::text = $2");
        assert_eq!(params, [Value::from("status"), Value::from("active")]);
    }

    #[test]
    fn json_mutations_keep_mixed_paths_and_nested_bindings_in_sql_order() {
        let path = [
            JsonPath::Key("items".into()),
            JsonPath::Index(2),
            JsonPath::Key("x.y".into()),
        ];
        let changed = Expr::lit("{}")
            .json_set(&path, "[1,true]")
            .json_remove(&[JsonPath::Key("obsolete".into())]);
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let mut params = vec![Value::from("outer")];
            let sql = changed
                .try_build_with_dialect(dialect, &mut params, 3)
                .unwrap();
            match dialect {
                Dialect::Postgres => {
                    assert_eq!(
                        sql,
                        "CAST(jsonb_set(CAST($5 AS jsonb), ARRAY[$6, $7, $8]::text[], COALESCE(to_jsonb(CAST($9 AS text)), 'null'::jsonb), true) AS jsonb) #- ARRAY[$10]::text[]"
                    );
                    assert_eq!(
                        params,
                        ["outer", "{}", "items", "2", "x.y", "[1,true]", "obsolete"]
                            .map(Value::from)
                    );
                }
                Dialect::Sqlite => {
                    assert_eq!(sql, "json_remove(json_set(?5, ?6, ?7), ?8)");
                    assert_eq!(
                        params,
                        [
                            "outer",
                            "{}",
                            "$.\"items\"[2].\"x.y\"",
                            "[1,true]",
                            "$.\"obsolete\""
                        ]
                        .map(Value::from)
                    );
                }
                Dialect::Mysql => {
                    assert_eq!(
                        sql,
                        "JSON_REMOVE(JSON_SET(?, ?, JSON_EXTRACT(JSON_ARRAY(?), '$[0]')), ?)"
                    );
                    assert_eq!(
                        params,
                        [
                            "outer",
                            "{}",
                            "$.\"items\"[2].\"x.y\"",
                            "[1,true]",
                            "$.\"obsolete\""
                        ]
                        .map(Value::from)
                    );
                }
            }
        }
    }

    #[test]
    fn json_mutations_distinguish_json_values_from_sql_text_and_preserve_typed_literals() {
        let path = [JsonPath::Key("value".into())];
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let mut scalar_params = Vec::new();
            let scalar = Expr::col("data")
                .json_replace(&path, "[1,true]")
                .try_build_with_dialect(dialect, &mut scalar_params, 0)
                .unwrap();
            let mut json_params = Vec::new();
            let parsed = Expr::col("data")
                .json_replace_json(&path, "[1,true]")
                .try_build_with_dialect(dialect, &mut json_params, 0)
                .unwrap();
            assert_ne!(scalar, parsed);
            assert_eq!(scalar_params, json_params);
            match dialect {
                Dialect::Postgres => {
                    assert!(scalar.contains("to_jsonb(CAST($2 AS text))"));
                    assert!(parsed.contains("CAST($2 AS jsonb)"));
                    assert!(parsed.ends_with(", false)"));
                }
                Dialect::Sqlite => assert_eq!(
                    parsed,
                    "json_replace(\"data\", ?1, json(COALESCE(?2, 'null')))"
                ),
                Dialect::Mysql => {
                    assert_eq!(
                        parsed,
                        "JSON_REPLACE(`data`, ?, JSON_EXTRACT(COALESCE(?, 'null'), '$'))"
                    );
                    assert!(!parsed.contains("AS JSON"));
                }
            }
            for (value, expected) in [
                (Value::Bool(true), "true"),
                (Value::Null, "null"),
                (
                    Value::Json(serde_json::json!({"x": [false, null]})),
                    "{\"x\":[false,null]}",
                ),
                (
                    Value::Array(vec![Value::Bool(false), Value::Null]),
                    "[false,null]",
                ),
            ] {
                let value = Expr::lit(value).paren();
                for expression in [
                    Expr::col("data").json_set(&path, value.clone()),
                    Expr::col("data").json_set_json(&path, value.clone()),
                ] {
                    let mut params = Vec::new();
                    expression
                        .try_build_with_dialect(dialect, &mut params, 0)
                        .unwrap();
                    assert_eq!(params.last(), Some(&Value::from(expected)));
                }
            }
            for (value, expected) in [
                (Value::BigInt(7), "7"),
                (Value::Double(1.5), "1.5"),
                (
                    Value::Decimal("12345678901234567890.5".into()),
                    "12345678901234567890.5",
                ),
            ] {
                let mut params = Vec::new();
                Expr::col("data")
                    .json_set_json(&path, value)
                    .try_build_with_dialect(dialect, &mut params, 0)
                    .unwrap();
                assert_eq!(params.last(), Some(&Value::from(expected)));
            }
        }
    }

    #[test]
    fn json_mutation_preflight_rejects_nested_invalid_paths_and_row_operands_without_binding() {
        let valid = [JsonPath::Key("x".into())];
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            for path in [
                vec![],
                vec![JsonPath::Index(-1)],
                vec![JsonPath::Index(i64::MAX)],
                vec![JsonPath::Key("nul\0key".into())],
            ] {
                let invalid = Expr::JsonRemove {
                    expr: Box::new(Expr::lit("{}")),
                    path,
                };
                for expression in [invalid.clone(), Expr::lit("{}").json_set(&valid, invalid)] {
                    let mut params = vec![Value::from("existing")];
                    assert!(
                        expression
                            .try_build_with_dialect(dialect, &mut params, 9)
                            .is_err()
                    );
                    assert_eq!(params, [Value::from("existing")]);
                }
            }
            for expression in [
                Expr::tuple([Expr::col("a"), Expr::col("b")]).json_remove(&valid),
                Expr::lit("{}").json_set(&valid, Expr::tuple([Expr::col("a"), Expr::col("b")])),
                Expr::lit("{}").json_set_json(&valid, Expr::lit(Value::Default)),
                Expr::lit("{}").json_set_json(&valid, f64::INFINITY),
                Expr::lit("{}").json_set_json(&valid, f32::NAN),
            ] {
                let mut params = Vec::new();
                assert!(
                    expression
                        .try_build_with_dialect(dialect, &mut params, 0)
                        .is_err()
                );
                assert!(params.is_empty());
            }
        }
    }

    #[test]
    fn json_mutations_preserve_operator_grouping_and_scoped_measure_detection() {
        let path = [JsonPath::Key("old".into())];
        let expr = Expr::col("data").json_remove(&path).json_get("current");
        let mut params = Vec::new();
        assert_eq!(
            expr.build_with_dialect(Dialect::Postgres, &mut params, 0),
            "CAST(\"data\" AS jsonb) #- ARRAY[$1]::text[] -> $2::text"
        );
        assert!(
            Expr::lit("{}")
                .json_set(&path, Expr::CountStar)
                .validate_locking_projection()
                .is_err()
        );
        assert!(
            Expr::CountStar
                .json_remove(&path)
                .validate_locking_projection()
                .is_err()
        );
        assert!(
            Expr::lit("{}")
                .json_set(&path, 1_i64)
                .validate_locking_projection()
                .is_ok()
        );
    }

    // ==================== Array Operations ====================

    #[test]
    fn test_array_contains() {
        let expr = Expr::col("tags").array_contains(Expr::col("other_tags"));
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"tags\" @> \"other_tags\"");
    }

    #[test]
    fn test_array_contained_by() {
        let expr = Expr::col("tags").array_contained_by(Expr::col("all_tags"));
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"tags\" <@ \"all_tags\"");
    }

    #[test]
    fn test_array_overlap() {
        let expr = Expr::col("tags").array_overlap(Expr::col("search_tags"));
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "\"tags\" && \"search_tags\"");
    }

    #[test]
    fn test_array_any_eq() {
        let expr = Expr::col("tags").array_any_eq("admin");
        let mut params = Vec::new();
        let sql = expr.build_with_dialect(Dialect::Postgres, &mut params, 0);
        assert_eq!(sql, "$1 = ANY(\"tags\")");
        assert_eq!(params.len(), 1);
    }
}
