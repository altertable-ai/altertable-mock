use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::Context;
use duckdb::Connection;

use crate::utils::{MEMORY_DB, escape_identifier, escape_literal};

/// Keeps the temporary DuckLake directory alive for as long as it is held.
///
/// Dropping the last owner removes the session database file and data files.
#[must_use = "dropping this deletes the DuckLake data directory"]
pub struct DataDir {
    path: PathBuf,
}

impl Drop for DataDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// A lakehouse connection plus the temp directory its files live in.
pub struct SharedLakehouse {
    pub connection: std::sync::Arc<Mutex<Connection>>,
    _data_dir: DataDir,
}

impl SharedLakehouse {
    pub fn open() -> anyhow::Result<Self> {
        let (connection, data_dir) = open()?;
        Ok(Self {
            connection: std::sync::Arc::new(Mutex::new(connection)),
            _data_dir: data_dir,
        })
    }
}

/// Opens a DuckDB session and attaches a DuckLake named `memory`.
///
/// The catalog metadata is an in-memory DuckDB database (`ducklake::memory:`).
/// Table data is written under a temporary directory. The session database itself
/// is a normal file in that directory: a path such as `:memory:session` is not
/// an in-memory database and DuckDB creates a file with that name.
pub fn open() -> anyhow::Result<(Connection, DataDir)> {
    open_with(crate::extensions::init_sql())
}

/// Opens a lakehouse whose extensions the given init SQL loads, or the built-in ones without it.
fn open_with(init_sql: Option<&str>) -> anyhow::Result<(Connection, DataDir)> {
    let root = std::env::temp_dir().join(format!("altertable-mock-{}", uuid::Uuid::now_v7()));
    let data_path = root.join("data");
    std::fs::create_dir_all(&data_path).with_context(|| {
        format!(
            "failed to create DuckLake data directory {}",
            data_path.display()
        )
    })?;

    let shell_path = root.join("session.duckdb");
    let config = crate::extensions::lakehouse_config(init_sql)?;
    let connection = Connection::open_with_flags(&shell_path, config).with_context(|| {
        format!(
            "failed to open DuckDB session database {}",
            shell_path.display()
        )
    })?;

    if let Err(err) = attach(&connection, &data_path, init_sql) {
        drop(connection);
        let _ = std::fs::remove_dir_all(&root);
        return Err(err);
    }

    Ok((connection, DataDir { path: root }))
}

fn attach(connection: &Connection, data_path: &Path, init_sql: Option<&str>) -> anyhow::Result<()> {
    crate::extensions::load_lakehouse_extensions(connection, init_sql)?;

    let catalog = escape_identifier(MEMORY_DB);
    let data_path = escape_literal(&data_path.to_string_lossy());
    connection
        .execute_batch(&format!(
            "ATTACH 'ducklake::memory:' AS \"{catalog}\" (DATA_PATH '{data_path}', DATA_INLINING_ROW_LIMIT 0);
             USE \"{catalog}\";"
        ))
        .context("failed to attach in-memory DuckLake")?;
    crate::object_tags::install_catalog_functions(connection, MEMORY_DB)
}

/// Opens another connection to the same database, with the lakehouse's per-connection setup.
pub fn clone_connection(connection: &Connection) -> anyhow::Result<Connection> {
    let clone = connection
        .try_clone()
        .context("failed to clone connection")?;
    crate::object_tags::install_catalog_functions(&clone, MEMORY_DB)?;
    Ok(clone)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_files_in_the_temp_directory() {
        let cwd = std::env::current_dir().unwrap();
        let (connection, data_dir) = open().unwrap();
        connection
            .execute_batch("CREATE TABLE t (id INTEGER); INSERT INTO t VALUES (1);")
            .unwrap();

        assert!(data_dir.path.starts_with(std::env::temp_dir()));
        assert!(data_dir.path.join("session.duckdb").is_file());
        assert!(data_dir.path.join("data").is_dir());
        for name in [":memory:session", ":memory:engine", ":memory:"] {
            assert!(
                !cwd.join(name).exists(),
                "{name} was created in {}",
                cwd.display()
            );
        }
    }

    #[test]
    fn cloned_connection_sees_ducklake_rows() {
        let (connection, _data_dir) = open().unwrap();
        connection
            .execute_batch("CREATE TABLE shared (id INTEGER); INSERT INTO shared VALUES (7);")
            .unwrap();

        let clone = connection.try_clone().unwrap();
        clone.execute_batch("USE memory;").unwrap();
        let id: i32 = clone
            .query_row("SELECT id FROM shared", [], |row| row.get(0))
            .unwrap();
        assert_eq!(id, 7);
    }

    #[test]
    fn rejects_primary_key_and_unique() {
        let (connection, _data_dir) = open().unwrap();
        let primary_key = connection
            .execute_batch("CREATE TABLE pk_t (id INTEGER PRIMARY KEY);")
            .unwrap_err()
            .to_string();
        assert!(
            primary_key.contains("not supported in DuckLake"),
            "{primary_key}"
        );

        let unique = connection
            .execute_batch("CREATE TABLE uniq_t (name VARCHAR UNIQUE);")
            .unwrap_err()
            .to_string();
        assert!(unique.contains("not supported in DuckLake"), "{unique}");
    }

    #[test]
    fn init_sql_replaces_the_built_in_extension_loads() {
        // Stock DuckDB can fail to parse the statements that follow the first load of
        // semantic_layer in a batch, so the marker comes first.
        let init_sql = "SET VARIABLE init_sql_ran = 42;
                        INSTALL ducklake; LOAD ducklake;
                        INSTALL semantic_layer FROM community; LOAD semantic_layer;";
        let (connection, _data_dir) = open_with(Some(init_sql)).unwrap();

        let ran: i32 = connection
            .query_row("SELECT getvariable('init_sql_ran')", [], |row| row.get(0))
            .unwrap();
        assert_eq!(ran, 42);
        let unsigned: bool = connection
            .query_row(
                "SELECT current_setting('allow_unsigned_extensions')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(unsigned);
    }

    #[test]
    fn keeps_signed_extensions_without_init_sql() {
        let (connection, _data_dir) = open_with(None).unwrap();
        let unsigned: bool = connection
            .query_row(
                "SELECT current_setting('allow_unsigned_extensions')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(!unsigned);
    }

    #[test]
    fn reports_a_failing_init_sql() {
        let Err(err) = open_with(Some("LOAD '/nonexistent/missing.duckdb_extension';")) else {
            panic!("the init SQL should fail");
        };
        assert!(
            format!("{err:#}").contains("failed to run the DuckDB init SQL"),
            "{err:#}"
        );
    }
}
