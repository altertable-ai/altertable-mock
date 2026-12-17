use std::path::Path;
use std::sync::OnceLock;

use anyhow::Context;
use duckdb::{Config, Connection};

/// The `--duckdb-init-sql` file, read once at startup.
static INIT_SQL: OnceLock<String> = OnceLock::new();

/// Reads the `--duckdb-init-sql` file. Call it once, before any lakehouse opens.
pub fn set_init_sql_file(path: &Path) -> anyhow::Result<()> {
    let sql = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read DuckDB init SQL {}", path.display()))?;
    INIT_SQL
        .set(sql)
        .map_err(|_| anyhow::anyhow!("the DuckDB init SQL is already set"))
}

/// The `--duckdb-init-sql` file's contents, when one was given.
pub fn init_sql() -> Option<&'static str> {
    INIT_SQL.get().map(String::as_str)
}

/// Configuration of a lakehouse database. An init SQL loads extensions by path, and those are
/// not signed, as with the extensions Altertable builds itself.
pub fn lakehouse_config(init_sql: Option<&str>) -> anyhow::Result<Config> {
    let config = Config::default();
    match init_sql {
        Some(_) => config
            .allow_unsigned_extensions()
            .context("failed to allow unsigned extensions"),
        None => Ok(config),
    }
}

/// Loads a lakehouse's extensions: runs the init SQL when one is given, and otherwise installs
/// and loads DuckLake and semantic_layer.
pub fn load_lakehouse_extensions(
    connection: &Connection,
    init_sql: Option<&str>,
) -> anyhow::Result<()> {
    if let Some(sql) = init_sql {
        return connection
            .execute_batch(sql)
            .context("failed to run the DuckDB init SQL");
    }
    load_ducklake(connection)?;
    load_semantic_layer(connection)
}

/// Loads JSON, which DuckDB builds in: `INSTALL` runs only when it is not.
pub fn load_json(connection: &Connection) -> anyhow::Result<()> {
    install_and_load(connection, "json", "INSTALL json")
}

pub fn load_ducklake(connection: &Connection) -> anyhow::Result<()> {
    install_and_load(connection, "ducklake", "INSTALL ducklake")
}

pub fn load_semantic_layer(connection: &Connection) -> anyhow::Result<()> {
    install_and_load(
        connection,
        "semantic_layer",
        "INSTALL semantic_layer FROM community",
    )
}

/// Loads an extension, installing it first when it is not already present.
///
/// A pre-downloaded extension makes `LOAD` succeed, so `INSTALL` does not run.
fn install_and_load(connection: &Connection, extension: &str, install: &str) -> anyhow::Result<()> {
    if connection
        .execute_batch(&format!("LOAD {extension};"))
        .is_ok()
    {
        return Ok(());
    }
    connection
        .execute_batch(&format!("{install}; LOAD {extension};"))
        .with_context(|| format!("failed to install and load the {extension} extension"))
}

#[cfg(test)]
mod tests {
    use duckdb::Connection;

    use super::*;

    #[test]
    fn semantic_view_sums_revenue_by_region() {
        let connection = Connection::open_in_memory().unwrap();
        load_semantic_layer(&connection).unwrap();

        let loaded: bool = connection
            .query_row(
                "SELECT loaded FROM duckdb_extensions() WHERE extension_name = 'semantic_layer'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(loaded);

        connection
            .execute_batch(
                "CREATE TABLE orders (region VARCHAR, amount INTEGER);
                 INSERT INTO orders VALUES ('US', 100), ('US', 50), ('EU', 40);
                 CREATE SEMANTIC VIEW sales
                   TABLES (
                     orders AS orders
                   )
                   DIMENSIONS (
                     orders.region AS region
                   )
                   METRICS (
                     orders.revenue AS SUM(orders.amount)
                   );",
            )
            .unwrap();

        let mut statement = connection
            .prepare(
                "SELECT region, CAST(revenue AS BIGINT)
                 FROM SEMANTIC_VIEW(
                   sales
                   DIMENSIONS orders.region
                   METRICS orders.revenue
                 )
                 ORDER BY region",
            )
            .unwrap();
        let rows: Vec<(String, i64)> = statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .map(|row| row.unwrap())
            .collect();
        assert_eq!(rows, vec![("EU".to_owned(), 40), ("US".to_owned(), 150)]);
    }
}
