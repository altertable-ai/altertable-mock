//! Emulates DuckLake object tags (`ALTER ... SET TAG` / `UNSET TAG`).
//!
//! Altertable's DuckLake accepts tags on schemas, tables, views and their columns. The public
//! DuckLake extension stores tags in `ducklake_tag` and `ducklake_column_tag`, but SQL only
//! reaches the `comment` key through `COMMENT ON`. Adding the syntax upstream is proposed in
//! <https://github.com/duckdb/ducklake/discussions/2000>. Until it lands, the mock parses these
//! statements itself and writes the tag rows into the catalog's metadata database, the way
//! `COMMENT ON` does.
//!
//! DuckLake already reads these rows, so table, view and table-column tags appear in the `tags`
//! column of `duckdb_tables()`, `duckdb_views()` and `duckdb_columns()`. Stock DuckDB never shows
//! schema and view-column tags, so [`install_catalog_functions`] shadows `duckdb_schemas()` and
//! `duckdb_columns()` with temporary macros that read them from the metadata.
//!
//! DuckDB refuses to write to two attached databases in one transaction. Inside an explicit
//! transaction, the statement is checked against the transaction's catalog, then applied after
//! the transaction commits.

use anyhow::{Context, anyhow, bail};
use duckdb::{Connection, OptionalExt, params};

use crate::utils::escape_identifier;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObjectKind {
    Schema,
    Table,
    View,
}

impl ObjectKind {
    fn label(self) -> &'static str {
        match self {
            Self::Schema => "Schema",
            Self::Table => "Table",
            Self::View => "View",
        }
    }
}

/// A parsed `ALTER {SCHEMA | TABLE | VIEW} ... {SET | UNSET} TAG ...` statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TagStatement {
    pub kind: ObjectKind,
    pub if_exists: bool,
    /// One to three name parts, as written.
    pub name: Vec<String>,
    pub column: Option<String>,
    /// Each key with its new value, or `None` to unset it.
    pub changes: Vec<(String, Option<String>)>,
}

/// A tag statement whose object was found in the catalog, with names as the catalog spells them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedTags {
    pub kind: ObjectKind,
    pub catalog: String,
    pub schema: String,
    /// The table or view name; `None` for a schema.
    pub object: Option<String>,
    pub column: Option<String>,
    pub changes: Vec<(String, Option<String>)>,
}

/// The result columns DuckDB reports for an `ALTER` statement, which returns no rows.
pub fn result_schema() -> arrow_schema::Schema {
    arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "Success",
        arrow_schema::DataType::Boolean,
        true,
    )])
}

// ── Reading schema and view-column tags ──────────────────────────────────────

/// Shadows `duckdb_schemas()` and `duckdb_columns()` on this connection with temporary table
/// macros that add the schema and view-column tags of DuckLake `catalog`.
///
/// DuckDB resolves an unqualified function in the `temp` catalog before the built-in one, which
/// the macros still call as `system.main.duckdb_*()`. The output keeps the built-in columns and
/// types. Temporary objects belong to one connection, so every connection needs its own copy.
pub fn install_catalog_functions(connection: &Connection, catalog: &str) -> anyhow::Result<()> {
    let meta = format!("\"__ducklake_metadata_{}\"", escape_identifier(catalog));
    let catalog = crate::utils::escape_literal(catalog);
    // Builds a MAP(VARCHAR, VARCHAR) from tag rows, or NULL when there are none.
    let tags_map = "map_from_entries(list({'key': t.key, 'value': t.value} ORDER BY t.key))";
    let live_tag = "t.end_snapshot IS NULL AND t.value IS NOT NULL AND t.key <> 'comment'";
    connection
        .execute_batch(&format!(
            "CREATE OR REPLACE TEMP MACRO duckdb_schemas() AS TABLE
               SELECT * REPLACE (coalesce((
                 SELECT {tags_map}
                 FROM {meta}.ducklake_tag t
                 JOIN {meta}.ducklake_schema sc
                   ON sc.schema_id = t.object_id AND sc.end_snapshot IS NULL
                 WHERE s.database_name = '{catalog}' AND sc.schema_name = s.schema_name
                   AND {live_tag}
               ), s.tags) AS tags)
               FROM system.main.duckdb_schemas() AS s;
             CREATE OR REPLACE TEMP MACRO duckdb_columns() AS TABLE
               SELECT * REPLACE (coalesce((
                 SELECT {tags_map}
                 FROM {meta}.ducklake_view_column_tag t
                 JOIN {meta}.ducklake_view v
                   ON v.view_id = t.view_id AND v.end_snapshot IS NULL
                 JOIN {meta}.ducklake_schema sc
                   ON sc.schema_id = v.schema_id AND sc.end_snapshot IS NULL
                 WHERE c.database_name = '{catalog}' AND sc.schema_name = c.schema_name
                   AND v.view_name = c.table_name AND t.column_name = c.column_name
                   AND {live_tag}
               ), c.tags) AS tags)
               FROM system.main.duckdb_columns() AS c;"
        ))
        .context("failed to install the tag-aware catalog functions")
}

// ── Parsing ──────────────────────────────────────────────────────────────────

#[derive(Clone, Debug, PartialEq, Eq)]
enum Token {
    /// An unquoted word, as written.
    Word(String),
    /// A double-quoted identifier, unescaped.
    Quoted(String),
    /// A single-quoted string literal, unescaped.
    Str(String),
    Punct(char),
}

impl Token {
    fn is_keyword(&self, keyword: &str) -> bool {
        matches!(self, Self::Word(w) if w.eq_ignore_ascii_case(keyword))
    }

    fn describe(&self) -> String {
        match self {
            Self::Word(w) => w.clone(),
            Self::Quoted(q) => format!("\"{q}\""),
            Self::Str(s) => format!("'{s}'"),
            Self::Punct(c) => c.to_string(),
        }
    }
}

fn tokenize(sql: &str) -> Option<Vec<Token>> {
    let chars: Vec<char> = sql.chars().collect();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
        } else if c == '-' && chars.get(i + 1) == Some(&'-') {
            while i < chars.len() && chars[i] != '\n' {
                i += 1;
            }
        } else if c == '/' && chars.get(i + 1) == Some(&'*') {
            i += 2;
            while i < chars.len() && !(chars[i] == '*' && chars.get(i + 1) == Some(&'/')) {
                i += 1;
            }
            if i >= chars.len() {
                return None;
            }
            i += 2;
        } else if c == '"' || c == '\'' {
            let (text, next) = quoted(&chars, i)?;
            tokens.push(if c == '"' {
                Token::Quoted(text)
            } else {
                Token::Str(text)
            });
            i = next;
        } else if c.is_alphanumeric() || c == '_' {
            let start = i;
            while i < chars.len()
                && (chars[i].is_alphanumeric() || chars[i] == '_' || chars[i] == '$')
            {
                i += 1;
            }
            tokens.push(Token::Word(chars[start..i].iter().collect()));
        } else {
            tokens.push(Token::Punct(c));
            i += 1;
        }
    }
    Some(tokens)
}

/// Reads a quoted token starting at `start`, where a doubled quote stands for one quote.
fn quoted(chars: &[char], start: usize) -> Option<(String, usize)> {
    let quote = chars[start];
    let mut text = String::new();
    let mut i = start + 1;
    loop {
        let c = *chars.get(i)?;
        if c == quote {
            if chars.get(i + 1) == Some(&quote) {
                text.push(quote);
                i += 2;
            } else {
                return Some((text, i + 1));
            }
        } else {
            text.push(c);
            i += 1;
        }
    }
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn peek_at(&self, offset: usize) -> Option<&Token> {
        self.tokens.get(self.pos + offset)
    }

    fn eat_keyword(&mut self, keyword: &str) -> bool {
        if self.peek().is_some_and(|t| t.is_keyword(keyword)) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn eat_punct(&mut self, punct: char) -> bool {
        if self.peek() == Some(&Token::Punct(punct)) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn identifier(&mut self) -> Option<String> {
        match self.peek()? {
            Token::Word(w) | Token::Quoted(w) => {
                let w = w.clone();
                self.pos += 1;
                Some(w)
            }
            Token::Str(_) | Token::Punct(_) => None,
        }
    }

    fn dotted_name(&mut self) -> Option<Vec<String>> {
        let mut parts = vec![self.identifier()?];
        while self.eat_punct('.') {
            parts.push(self.identifier()?);
        }
        Some(parts)
    }

    fn at_tag_clause(&self) -> bool {
        self.peek()
            .is_some_and(|t| t.is_keyword("SET") || t.is_keyword("UNSET"))
            && self.peek_at(1).is_some_and(|t| t.is_keyword("TAG"))
    }

    fn unexpected(&self, expected: &str) -> anyhow::Error {
        match self.peek() {
            Some(token) => anyhow!(
                "Parser Error: syntax error at or near \"{}\": expected {expected}",
                token.describe()
            ),
            None => anyhow!("Parser Error: syntax error at end of input: expected {expected}"),
        }
    }
}

/// Parses a tag statement.
///
/// Returns `None` when `sql` is not a tag statement, so it can be passed to DuckDB unchanged.
/// Returns an error when it is one but is malformed or breaks a tag rule.
pub fn parse(sql: &str) -> Option<anyhow::Result<TagStatement>> {
    let tokens = tokenize(sql)?;
    let mut p = Parser { tokens, pos: 0 };

    if !p.eat_keyword("ALTER") {
        return None;
    }
    let kind = if p.eat_keyword("TABLE") {
        ObjectKind::Table
    } else if p.eat_keyword("VIEW") {
        ObjectKind::View
    } else if p.eat_keyword("SCHEMA") {
        ObjectKind::Schema
    } else {
        return None;
    };
    let if_exists = p.peek().is_some_and(|t| t.is_keyword("IF"))
        && p.peek_at(1).is_some_and(|t| t.is_keyword("EXISTS"));
    if if_exists {
        p.pos += 2;
    }
    let name = p.dotted_name()?;

    let mut column = None;
    if kind != ObjectKind::Schema
        && p.peek()
            .is_some_and(|t| t.is_keyword("ALTER") || t.is_keyword("MODIFY"))
    {
        p.pos += 1;
        // `COLUMN` is optional, and `column` may also be the column's own name.
        let next_is_tag_clause = p
            .peek_at(1)
            .is_some_and(|t| t.is_keyword("SET") || t.is_keyword("UNSET"));
        if p.peek().is_some_and(|t| t.is_keyword("COLUMN")) && !next_is_tag_clause {
            p.pos += 1;
        }
        let parts = p.dotted_name()?;
        if !p.at_tag_clause() {
            return None;
        }
        if parts.len() > 1 {
            return Some(Err(anyhow!(
                "Not implemented Error: tags on nested fields are not supported"
            )));
        }
        column = parts.into_iter().next();
    }

    if !p.at_tag_clause() {
        return None;
    }
    let max_parts = if kind == ObjectKind::Schema { 2 } else { 3 };
    Some(parse_tag_clause(
        p, kind, if_exists, name, column, max_parts,
    ))
}

fn parse_tag_clause(
    mut p: Parser,
    kind: ObjectKind,
    if_exists: bool,
    name: Vec<String>,
    column: Option<String>,
    max_parts: usize,
) -> anyhow::Result<TagStatement> {
    if name.len() > max_parts {
        bail!(
            "Parser Error: {} name has too many parts: {}",
            kind.label().to_lowercase(),
            name.join(".")
        );
    }
    let set = p.eat_keyword("SET");
    if !set {
        p.pos += 1; // UNSET
    }
    p.pos += 1; // TAG

    let mut changes: Vec<(String, Option<String>)> = Vec::new();
    loop {
        let key = p
            .dotted_name()
            .ok_or_else(|| p.unexpected("a tag name"))?
            .join(".");
        let value = if set {
            if !p.eat_punct('=') {
                return Err(p.unexpected("="));
            }
            match p.peek() {
                Some(Token::Str(s)) => {
                    let s = s.clone();
                    p.pos += 1;
                    Some(s)
                }
                Some(t) if t.is_keyword("NULL") => bail!(
                    "Parser Error: tag \"{key}\" cannot be set to NULL, use UNSET TAG to remove it"
                ),
                _ => return Err(p.unexpected("a string literal")),
            }
        } else {
            None
        };
        if key.eq_ignore_ascii_case("comment") {
            bail!("Parser Error: the \"comment\" tag is reserved, use COMMENT ON instead");
        }
        if changes.iter().any(|(k, _)| k.eq_ignore_ascii_case(&key)) {
            bail!("Parser Error: tag \"{key}\" is given more than once");
        }
        changes.push((key, value));
        if !p.eat_punct(',') {
            break;
        }
    }
    while p.eat_punct(';') {}
    if p.peek().is_some() {
        return Err(p.unexpected("end of statement"));
    }

    Ok(TagStatement {
        kind,
        if_exists,
        name,
        column,
        changes,
    })
}

// ── Resolving names ──────────────────────────────────────────────────────────

impl TagStatement {
    /// Finds the object and column in the catalog that `connection` currently sees.
    ///
    /// Returns `None` when the object is missing and the statement says `IF EXISTS`. A missing
    /// column is always an error.
    pub fn resolve(&self, connection: &Connection) -> anyhow::Result<Option<ResolvedTags>> {
        let (current_catalog, current_schema): (String, String) =
            connection.query_row("SELECT current_database(), current_schema()", [], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?;

        let found = match self.kind {
            ObjectKind::Schema => {
                let candidates = match self.name.as_slice() {
                    [schema] => vec![(current_catalog, schema.clone())],
                    [catalog, schema] => vec![(catalog.clone(), schema.clone())],
                    _ => unreachable!("the parser limits schema names to two parts"),
                };
                find_schema(connection, &candidates)?
                    .map(|(catalog, schema)| (catalog, schema, None))
            }
            ObjectKind::Table | ObjectKind::View => {
                let candidates = match self.name.as_slice() {
                    [object] => vec![
                        (current_catalog.clone(), current_schema, object.clone()),
                        (current_catalog, "main".to_owned(), object.clone()),
                    ],
                    [schema, object] => vec![
                        (current_catalog, schema.clone(), object.clone()),
                        (schema.clone(), "main".to_owned(), object.clone()),
                    ],
                    [catalog, schema, object] => {
                        vec![(catalog.clone(), schema.clone(), object.clone())]
                    }
                    _ => unreachable!("the parser limits object names to three parts"),
                };
                find_relation(connection, self.kind, &candidates)?
                    .map(|(catalog, schema, object)| (catalog, schema, Some(object)))
            }
        };

        let Some((catalog, schema, object)) = found else {
            if self.if_exists {
                return Ok(None);
            }
            bail!(
                "Catalog Error: {} with name {} does not exist!",
                self.kind.label(),
                self.name.join(".")
            );
        };

        let is_ducklake = connection
            .query_row(
                "SELECT type = 'ducklake' FROM duckdb_databases() WHERE database_name = ?",
                params![catalog],
                |row| row.get::<_, bool>(0),
            )
            .optional()?
            .unwrap_or(false);
        if !is_ducklake {
            bail!(
                "Not implemented Error: tags are only supported in DuckLake catalogs, but {catalog} is not one"
            );
        }

        let column = match (&self.column, &object) {
            (Some(column), Some(object)) => Some(
                find_column(connection, &catalog, &schema, object, column)?.ok_or_else(|| {
                    anyhow!(
                        "Catalog Error: {} \"{object}\" does not have a column with name \"{column}\"",
                        self.kind.label()
                    )
                })?,
            ),
            _ => None,
        };

        Ok(Some(ResolvedTags {
            kind: self.kind,
            catalog,
            schema,
            object,
            column,
            changes: self.changes.clone(),
        }))
    }
}

fn find_schema(
    connection: &Connection,
    candidates: &[(String, String)],
) -> anyhow::Result<Option<(String, String)>> {
    for (catalog, schema) in candidates {
        let found = connection
            .query_row(
                "SELECT database_name, schema_name FROM duckdb_schemas() \
                 WHERE lower(database_name) = lower(?) AND lower(schema_name) = lower(?)",
                params![catalog, schema],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if found.is_some() {
            return Ok(found);
        }
    }
    Ok(None)
}

fn find_relation(
    connection: &Connection,
    kind: ObjectKind,
    candidates: &[(String, String, String)],
) -> anyhow::Result<Option<(String, String, String)>> {
    let sql = match kind {
        ObjectKind::Table => {
            "SELECT database_name, schema_name, table_name FROM duckdb_tables() \
             WHERE lower(database_name) = lower(?) AND lower(schema_name) = lower(?) \
             AND lower(table_name) = lower(?)"
        }
        ObjectKind::View => {
            "SELECT database_name, schema_name, view_name FROM duckdb_views() \
             WHERE NOT internal AND lower(database_name) = lower(?) \
             AND lower(schema_name) = lower(?) AND lower(view_name) = lower(?)"
        }
        ObjectKind::Schema => unreachable!("schemas are resolved by find_schema"),
    };
    for (catalog, schema, object) in candidates {
        let found = connection
            .query_row(sql, params![catalog, schema, object], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .optional()?;
        if found.is_some() {
            return Ok(found);
        }
    }
    Ok(None)
}

fn find_column(
    connection: &Connection,
    catalog: &str,
    schema: &str,
    object: &str,
    column: &str,
) -> anyhow::Result<Option<String>> {
    Ok(connection
        .query_row(
            "SELECT column_name FROM duckdb_columns() \
             WHERE database_name = ? AND schema_name = ? AND table_name = ? \
             AND lower(column_name) = lower(?)",
            params![catalog, schema, object, column],
            |row| row.get(0),
        )
        .optional()?)
}

// ── Writing the metadata ─────────────────────────────────────────────────────

/// How many times a write is retried when another commit took the same snapshot id.
const MAX_ATTEMPTS: usize = 5;

/// Writes the tags to each catalog's metadata database, in one new snapshot per catalog.
///
/// Objects are looked up again by name, so tags queued in a transaction land on the objects that
/// exist once it has committed. A tag that already has the requested value is not written, and
/// no snapshot is created when nothing changes.
pub fn apply(connection: &Connection, tags: &[ResolvedTags]) -> anyhow::Result<()> {
    let mut catalogs: Vec<&str> = tags.iter().map(|t| t.catalog.as_str()).collect();
    catalogs.sort_unstable();
    catalogs.dedup();
    for catalog in catalogs {
        let for_catalog: Vec<&ResolvedTags> =
            tags.iter().filter(|t| t.catalog == catalog).collect();
        let mut attempt = 1;
        loop {
            match apply_to_catalog(connection, catalog, &for_catalog) {
                Ok(()) => break,
                Err(e) if attempt < MAX_ATTEMPTS && is_conflict(&e) => attempt += 1,
                Err(e) => return Err(e),
            }
        }
    }
    Ok(())
}

fn is_conflict(e: &anyhow::Error) -> bool {
    let message = format!("{e:#}");
    message.contains("Constraint Error") || message.contains("Conflict")
}

/// One row to close and, unless the tag is unset, one row to add.
struct TagWrite {
    target: Target,
    key: String,
    value: Option<String>,
}

#[derive(Clone)]
enum Target {
    Object(i64),
    Column { table_id: i64, column_id: i64 },
    ViewColumn { view_id: i64, column: String },
}

fn apply_to_catalog(
    connection: &Connection,
    catalog: &str,
    tags: &[&ResolvedTags],
) -> anyhow::Result<()> {
    let meta = format!("\"__ducklake_metadata_{}\"", escape_identifier(catalog));
    connection.execute_batch("BEGIN TRANSACTION")?;
    let result = write_snapshot(connection, &meta, tags);
    match result {
        Ok(true) => connection
            .execute_batch("COMMIT")
            .context("failed to commit tag changes"),
        Ok(false) => connection.execute_batch("ROLLBACK").map_err(Into::into),
        Err(e) => {
            let _ = connection.execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

/// Returns whether anything was written.
fn write_snapshot(
    connection: &Connection,
    meta: &str,
    tags: &[&ResolvedTags],
) -> anyhow::Result<bool> {
    let mut writes = Vec::new();
    let mut changed_objects = Vec::new();
    for tag in tags {
        let Some((target, change)) = locate(connection, meta, tag)? else {
            continue;
        };
        let before = writes.len();
        for (key, value) in &tag.changes {
            if current_value(connection, meta, &target, key)? != *value {
                writes.push(TagWrite {
                    target: target.clone(),
                    key: key.clone(),
                    value: value.clone(),
                });
            }
        }
        if writes.len() > before && !change.is_empty() && !changed_objects.contains(&change) {
            changed_objects.push(change);
        }
    }
    if writes.is_empty() {
        return Ok(false);
    }

    let snapshot: i64 = connection.query_row(
        &format!("SELECT max(snapshot_id) + 1 FROM {meta}.ducklake_snapshot"),
        [],
        |row| row.get(0),
    )?;
    connection.execute(
        &format!(
            "INSERT INTO {meta}.ducklake_snapshot \
               (snapshot_id, snapshot_time, schema_version, next_catalog_id, next_file_id) \
             SELECT ?, now(), schema_version + 1, next_catalog_id, next_file_id \
             FROM {meta}.ducklake_snapshot WHERE snapshot_id = ? - 1"
        ),
        params![snapshot, snapshot],
    )?;
    // A schema-only change has no change type of its own, so it records no change.
    connection.execute(
        &format!(
            "INSERT INTO {meta}.ducklake_snapshot_changes (snapshot_id, changes_made) VALUES (?, ?)"
        ),
        params![snapshot, changed_objects.join(",")],
    )?;

    for write in writes {
        let (table, filter, insert_columns) = write.target.sql(meta);
        let mut close_params = write.target.params();
        close_params.push(duckdb::types::Value::Text(write.key.clone()));
        connection.execute(
            &format!(
                "UPDATE {table} SET end_snapshot = {snapshot} \
                 WHERE {filter} AND lower(key) = lower(?) AND end_snapshot IS NULL"
            ),
            duckdb::params_from_iter(close_params),
        )?;
        if let Some(value) = write.value {
            let mut insert_params = write.target.params();
            insert_params.push(duckdb::types::Value::Text(write.key));
            insert_params.push(duckdb::types::Value::Text(value));
            let placeholders = vec!["?"; insert_params.len() - 2].join(", ");
            connection.execute(
                &format!(
                    "INSERT INTO {table} ({insert_columns}, begin_snapshot, end_snapshot, key, value) \
                     VALUES ({placeholders}, {snapshot}, NULL, ?, ?)"
                ),
                duckdb::params_from_iter(insert_params),
            )?;
        }
    }
    Ok(true)
}

impl Target {
    /// The tag table, the filter that selects this target's rows, and its id columns.
    fn sql(&self, meta: &str) -> (String, &'static str, &'static str) {
        match self {
            Self::Object(_) => (format!("{meta}.ducklake_tag"), "object_id = ?", "object_id"),
            Self::Column { .. } => (
                format!("{meta}.ducklake_column_tag"),
                "table_id = ? AND column_id = ?",
                "table_id, column_id",
            ),
            Self::ViewColumn { .. } => (
                format!("{meta}.ducklake_view_column_tag"),
                "view_id = ? AND column_name = ?",
                "view_id, column_name",
            ),
        }
    }

    fn params(&self) -> Vec<duckdb::types::Value> {
        use duckdb::types::Value;
        match self {
            Self::Object(id) => vec![Value::BigInt(*id)],
            Self::Column {
                table_id,
                column_id,
            } => vec![Value::BigInt(*table_id), Value::BigInt(*column_id)],
            Self::ViewColumn { view_id, column } => {
                vec![Value::BigInt(*view_id), Value::Text(column.clone())]
            }
        }
    }
}

fn current_value(
    connection: &Connection,
    meta: &str,
    target: &Target,
    key: &str,
) -> anyhow::Result<Option<String>> {
    let (table, filter, _) = target.sql(meta);
    let mut values = target.params();
    values.push(duckdb::types::Value::Text(key.to_owned()));
    Ok(connection
        .query_row(
            &format!(
                "SELECT value FROM {table} \
                 WHERE {filter} AND lower(key) = lower(?) AND end_snapshot IS NULL \
                 ORDER BY begin_snapshot DESC LIMIT 1"
            ),
            duckdb::params_from_iter(values),
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten())
}

/// Finds the ids a tag row points at, and the snapshot change it records.
///
/// Returns `None` when the object no longer exists, for example because the transaction that
/// tagged it dropped it later.
fn locate(
    connection: &Connection,
    meta: &str,
    tag: &ResolvedTags,
) -> anyhow::Result<Option<(Target, String)>> {
    let schema_id: Option<i64> = connection
        .query_row(
            &format!(
                "SELECT schema_id FROM {meta}.ducklake_schema \
                 WHERE schema_name = ? AND end_snapshot IS NULL"
            ),
            params![tag.schema],
            |row| row.get(0),
        )
        .optional()?;
    let Some(schema_id) = schema_id else {
        return Ok(None);
    };
    let Some(object) = &tag.object else {
        return Ok(Some((Target::Object(schema_id), String::new())));
    };

    let (table, id_column, name_column, change) = match tag.kind {
        ObjectKind::Table => ("ducklake_table", "table_id", "table_name", "altered_table"),
        ObjectKind::View => ("ducklake_view", "view_id", "view_name", "altered_view"),
        ObjectKind::Schema => unreachable!("schemas have no object name"),
    };
    let object_id: Option<i64> = connection
        .query_row(
            &format!(
                "SELECT {id_column} FROM {meta}.{table} \
                 WHERE schema_id = ? AND {name_column} = ? AND end_snapshot IS NULL"
            ),
            params![schema_id, object],
            |row| row.get(0),
        )
        .optional()?;
    let Some(object_id) = object_id else {
        return Ok(None);
    };
    let change = format!("{change}:{object_id}");

    let target = match (&tag.column, tag.kind) {
        (None, _) => Target::Object(object_id),
        (Some(column), ObjectKind::View) => Target::ViewColumn {
            view_id: object_id,
            column: column.clone(),
        },
        (Some(column), _) => {
            let column_id: Option<i64> = connection
                .query_row(
                    &format!(
                        "SELECT column_id FROM {meta}.ducklake_column \
                         WHERE table_id = ? AND column_name = ? AND parent_column IS NULL \
                         AND end_snapshot IS NULL"
                    ),
                    params![object_id, column],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(column_id) = column_id else {
                return Ok(None);
            };
            Target::Column {
                table_id: object_id,
                column_id,
            }
        }
    };
    Ok(Some((target, change)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(sql: &str) -> TagStatement {
        parse(sql)
            .unwrap_or_else(|| panic!("not a tag statement: {sql}"))
            .unwrap()
    }

    fn parse_error(sql: &str) -> String {
        parse(sql)
            .unwrap_or_else(|| panic!("not a tag statement: {sql}"))
            .unwrap_err()
            .to_string()
    }

    fn set(pairs: &[(&str, &str)]) -> Vec<(String, Option<String>)> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), Some((*v).to_owned())))
            .collect()
    }

    #[test]
    fn parses_table_tags() {
        assert_eq!(
            parsed(
                r#"alter table "memory"."Sales".orders set tag owner = 'alice', governance.tags.pii = 'it''s';"#
            ),
            TagStatement {
                kind: ObjectKind::Table,
                if_exists: false,
                name: vec!["memory".into(), "Sales".into(), "orders".into()],
                column: None,
                changes: set(&[("owner", "alice"), ("governance.tags.pii", "it's")]),
            }
        );
    }

    #[test]
    fn parses_column_and_unset_forms() {
        for sql in [
            "ALTER TABLE IF EXISTS t ALTER COLUMN email UNSET TAG pii, \"Owner\"",
            "ALTER TABLE IF EXISTS t MODIFY email UNSET TAG pii, \"Owner\"",
            "ALTER TABLE IF EXISTS t alter column \"email\" unset tag pii, \"Owner\"",
        ] {
            assert_eq!(
                parsed(sql),
                TagStatement {
                    kind: ObjectKind::Table,
                    if_exists: true,
                    name: vec!["t".into()],
                    column: Some("email".into()),
                    changes: vec![("pii".into(), None), ("Owner".into(), None)],
                },
                "{sql}"
            );
        }
        let column_named_column = parsed("ALTER VIEW v ALTER column SET TAG a = 'b'");
        assert_eq!(column_named_column.kind, ObjectKind::View);
        assert_eq!(column_named_column.column.as_deref(), Some("column"));
        assert_eq!(
            parsed("ALTER SCHEMA lake.s SET TAG t = 'x'").kind,
            ObjectKind::Schema
        );
    }

    #[test]
    fn leaves_other_statements_to_duckdb() {
        for sql in [
            "SELECT 'set tag'",
            "ALTER TABLE t ADD COLUMN tag VARCHAR",
            "ALTER TABLE t ALTER COLUMN c SET DEFAULT 'tag'",
            "ALTER TABLE t RENAME COLUMN set TO tag",
            "ALTER SEQUENCE s SET TAG a = 'b'",
            "-- ALTER TABLE t SET TAG a = 'b'\nSELECT 1",
            "ALTER TABLE t SET TAG a = 'unterminated",
        ] {
            assert!(parse(sql).is_none(), "{sql}");
        }
    }

    #[test]
    fn rejects_invalid_tags() {
        assert!(parse_error("ALTER TABLE t SET TAG a = NULL").contains("UNSET TAG"));
        assert!(parse_error("ALTER TABLE t SET TAG a = 1").contains("string literal"));
        assert!(parse_error("ALTER TABLE t SET TAG Comment = 'x'").contains("COMMENT ON"));
        assert!(parse_error("ALTER TABLE t SET TAG a = 'x', A = 'y'").contains("more than once"));
        assert!(parse_error("ALTER TABLE t ALTER s.f SET TAG a = 'x'").contains("nested"));
        assert!(parse_error("ALTER TABLE t SET TAG a = 'x' b").contains("end of statement"));
        assert!(parse_error("ALTER SCHEMA a.b.c SET TAG a = 'x'").contains("too many parts"));
    }

    struct Lake {
        connection: Connection,
        _data_dir: crate::ducklake::DataDir,
    }

    fn lake() -> Lake {
        let (connection, data_dir) = crate::ducklake::open().unwrap();
        connection
            .execute_batch(
                "CREATE SCHEMA sales;
                 CREATE TABLE sales.orders (id INTEGER, \"Email\" VARCHAR);
                 CREATE VIEW sales.v_orders AS SELECT * FROM sales.orders;
                 COMMENT ON TABLE sales.orders IS 'all orders';",
            )
            .unwrap();
        Lake {
            connection,
            _data_dir: data_dir,
        }
    }

    fn run(connection: &Connection, sql: &str) -> anyhow::Result<()> {
        let statement = parse(sql).expect("a tag statement")?;
        if let Some(tags) = statement.resolve(connection)? {
            apply(connection, &[tags])?;
        }
        Ok(())
    }

    fn query(connection: &Connection, sql: &str) -> Vec<String> {
        let mut statement = connection.prepare(sql).unwrap();
        statement
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    fn snapshot_count(connection: &Connection) -> i64 {
        connection
            .query_row(
                "SELECT count(*) FROM __ducklake_metadata_memory.ducklake_snapshot",
                [],
                |row| row.get(0),
            )
            .unwrap()
    }

    #[test]
    fn tags_show_in_the_duckdb_catalog_functions() {
        let Lake { connection, .. } = &lake();
        run(
            connection,
            "ALTER TABLE sales.orders SET TAG owner = 'alice', tier = 'gold'",
        )
        .unwrap();
        run(
            connection,
            "ALTER TABLE orders ALTER COLUMN email SET TAG pii = 'true'",
        )
        .unwrap_err();
        connection.execute_batch("USE sales").unwrap();
        run(
            connection,
            "ALTER TABLE orders ALTER COLUMN email SET TAG pii = 'true'",
        )
        .unwrap();
        run(
            connection,
            "ALTER VIEW memory.sales.v_orders SET TAG layer = 'presentation'",
        )
        .unwrap();

        assert_eq!(
            query(
                connection,
                "SELECT tags::VARCHAR || ' ' || comment FROM duckdb_tables() WHERE table_name = 'orders'"
            ),
            ["{owner=alice, tier=gold} all orders"]
        );
        assert_eq!(
            query(
                connection,
                "SELECT column_name || ' ' || tags::VARCHAR FROM duckdb_columns() \
                 WHERE table_name = 'orders' ORDER BY column_index"
            ),
            ["id {}", "Email {pii=true}"]
        );
        assert_eq!(
            query(
                connection,
                "SELECT tags::VARCHAR FROM duckdb_views() WHERE view_name = 'v_orders'"
            ),
            ["{layer=presentation}"]
        );
    }

    #[test]
    fn overwrites_unsets_and_skips_unchanged_tags() {
        let Lake { connection, .. } = &lake();
        let tags = || {
            query(
                connection,
                "SELECT array_to_string(list_sort(list_transform(map_entries(tags), lambda e: e.key || '=' || e.value)), ', ') \
                 FROM duckdb_tables() WHERE table_name = 'orders'",
            )
        };
        run(
            connection,
            "ALTER TABLE sales.orders SET TAG owner = 'alice', tier = 'gold'",
        )
        .unwrap();
        run(connection, "ALTER TABLE sales.orders SET TAG OWNER = 'bob'").unwrap();
        assert_eq!(tags(), ["OWNER=bob, tier=gold"]);

        let before = snapshot_count(connection);
        run(connection, "ALTER TABLE sales.orders SET TAG owner = 'bob'").unwrap();
        run(connection, "ALTER TABLE sales.orders UNSET TAG missing").unwrap();
        assert_eq!(snapshot_count(connection), before);

        run(connection, "ALTER TABLE sales.orders UNSET TAG owner").unwrap();
        assert_eq!(tags(), ["tier=gold"]);
        assert_eq!(snapshot_count(connection), before + 1);

        // DuckLake keeps working on top of the hand-written snapshots.
        connection
            .execute_batch(
                "INSERT INTO sales.orders VALUES (1, 'a@example.com');
                 ALTER TABLE sales.orders RENAME COLUMN \"Email\" TO mail;",
            )
            .unwrap();
        assert_eq!(tags(), ["tier=gold"]);
    }

    #[test]
    fn reports_missing_objects_unless_if_exists() {
        let Lake { connection, .. } = &lake();
        let error = run(connection, "ALTER TABLE sales.nope SET TAG a = 'b'").unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Table with name sales.nope does not exist"),
            "{error}"
        );
        let error = run(connection, "ALTER TABLE sales.v_orders SET TAG a = 'b'").unwrap_err();
        assert!(error.to_string().contains("does not exist"), "{error}");
        run(
            connection,
            "ALTER TABLE IF EXISTS sales.nope SET TAG a = 'b'",
        )
        .unwrap();

        let error = run(
            connection,
            "ALTER TABLE IF EXISTS sales.orders ALTER COLUMN nope SET TAG a = 'b'",
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("does not have a column with name \"nope\""),
            "{error}"
        );
    }

    #[test]
    fn rejects_catalogs_that_are_not_ducklake() {
        let Lake { connection, .. } = &lake();
        connection
            .execute_batch("CREATE TEMP TABLE scratch (id INTEGER)")
            .unwrap();
        let error = run(connection, "ALTER TABLE temp.main.scratch SET TAG a = 'b'").unwrap_err();
        assert!(
            error.to_string().contains("only supported in DuckLake"),
            "{error}"
        );
    }

    #[test]
    fn shows_schema_and_view_column_tags() {
        let Lake { connection, .. } = &lake();
        run(connection, "ALTER SCHEMA sales SET TAG team = 'data'").unwrap();
        run(
            connection,
            "ALTER VIEW sales.v_orders ALTER COLUMN email SET TAG pii = 'true'",
        )
        .unwrap();

        // Every connection gets the macros, including the clones Flight sessions use.
        let clone = crate::ducklake::clone_connection(connection).unwrap();
        for connection in [connection, &clone] {
            assert_eq!(
                query(
                    connection,
                    "SELECT schema_name || ' ' || tags::VARCHAR FROM duckdb_schemas() \
                     WHERE database_name = 'memory' ORDER BY schema_name"
                ),
                ["main {}", "sales {team=data}"]
            );
            assert_eq!(
                query(
                    connection,
                    "SELECT table_name || '.' || column_name || ' ' || tags::VARCHAR \
                     FROM duckdb_columns() WHERE schema_name = 'sales' \
                     ORDER BY table_name, column_index"
                ),
                [
                    "orders.id {}",
                    "orders.Email {}",
                    "v_orders.id {}",
                    "v_orders.Email {pii=true}",
                ]
            );
        }

        // The macros keep the built-in functions' columns and types.
        for function in ["duckdb_schemas", "duckdb_columns"] {
            let describe = |name: &str| {
                query(
                    connection,
                    &format!(
                        "SELECT string_agg(column_name || ' ' || column_type, ', ') \
                         FROM (DESCRIBE SELECT * FROM {name}())"
                    ),
                )
            };
            assert_eq!(
                describe(function),
                describe(&format!("system.main.{function}"))
            );
        }
    }
}
