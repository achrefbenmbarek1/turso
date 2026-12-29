//! The stress server: the one place that has the database open.
//!
//! A test command talks to the server through a session. The server gives each
//! session one database connection, runs the statements of the session on that
//! connection, and rolls back the open transaction when the session ends.
//!
//! The server keeps the connection of a session that ends. A later session
//! can continue with it, as a client of a connection pool does. Thus the
//! state that one test command leaves in a connection is part of the test of
//! the next command: the page cache, and what a statement that failed left
//! behind.
//!
//! This file has no IPC. `tcp.rs` puts a TCP listener in front of the server,
//! and the local mode calls the server directly.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use turso::{Builder, Connection, Database};
use turso_core::clear_database_registry;
use turso_stress::sync::atomic::{AtomicU64, Ordering};
use turso_stress::sync::{Arc, AsyncRwLock, Mutex};

use crate::checks;
use crate::protocol::{
    Check, ErrorKind, Request, Response, Schema, Setup, SqlError, SqliteCheck, StatementOutcome,
    TxMode, Value, Workload,
};
use crate::sql_logging::SqlLogger;

/// The session name in the SQL log of the statements that the server runs for
/// itself.
const SERVER_LABEL: &str = "server";

/// The session name in the SQL log of the statements that the server runs on
/// the copy of the database that SQLite examines.
const COPY_LABEL: &str = "copy";

/// The server gives at most this number of rows to a request that fetches
/// rows. The server reads the other rows and discards them.
const MAX_FETCHED_ROWS: usize = 1000;

/// The number of times that the setup tries a statement that fails with a
/// busy error.
const SETUP_BUSY_TRIES: usize = 10;

/// The server writes at most this number of characters of the rows of a
/// statement to the SQL log.
const MAX_LOGGED_ROW_CHARS: usize = 200;

/// The start of the text of `LimboError::CheckpointFailed` for an IO error.
const CHECKPOINT_IO_ERROR: &str = "Checkpoint failed: I/O error (";

/// The server keeps at most this number of connections of sessions that
/// ended. Each connection has its own page cache, so the limit also limits
/// the memory of the server.
const MAX_KEPT_CONNECTIONS: usize = 8;

/// Identifies a session of the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct SessionId(u64);

pub(crate) struct Server {
    db_file: String,
    /// True if the server keeps the setup in a file, so that a new server
    /// process continues with the database of the process before it.
    durable: bool,
    /// The time when this server started. A request can stop only a server
    /// process that is old enough.
    started: Instant,
    sql_logger: SqlLogger,
    /// A statement holds this lock for reading while it runs. An operation
    /// that closes the database holds it for writing. Thus no statement runs
    /// on a connection of a database that the server closed.
    gate: AsyncRwLock<Store>,
    /// The map has a fixed order, so that a run with a seed closes the
    /// connections of the sessions in the same order each time.
    sessions: Mutex<BTreeMap<SessionId, SessionState>>,
    next_session: AtomicU64,
    next_connection: AtomicU64,
    /// The database handle holds a lock of the standard library while it
    /// makes a connection, and Shuttle cannot see that lock. If two tasks
    /// connect at the same time, the Shuttle run stops and does not continue.
    /// Thus a task holds this lock, which Shuttle can see, while it connects.
    connecting: Mutex<()>,
}

/// The database and what the server knows about it.
struct Store {
    /// `None` until a setup completes.
    setup: Option<Setup>,
    /// `None` while the database is closed. The next statement opens it.
    db: Option<Database>,
    /// The IO object of a backend that keeps its files in memory. The files
    /// are in this object, so the server keeps it while the database is
    /// closed.
    memory_io: Option<Arc<dyn turso_core::IO>>,
    /// True while the database does not have the schema of the setup. The
    /// server makes the schema when it opens the database.
    schema_missing: bool,
    /// True if an earlier server process made the database, and its files
    /// are on the disk. The first open of this process then recovers what
    /// the earlier process left.
    from_earlier_process: bool,
    /// The connections to `db` of the sessions that ended. The connection
    /// that waited longest is first. A task that holds the read lock of the
    /// store can change this queue. A task that needs this lock and the lock
    /// of the sessions takes the lock of the sessions first.
    kept: Mutex<VecDeque<NumberedConnection>>,
}

struct SessionState {
    /// The name of the session in the SQL log, without its connection.
    name: String,
    conn: Option<NumberedConnection>,
    /// True if the server closed the database after the session got a
    /// connection. The next statement of the session fails one time.
    reset: bool,
}

/// What the server does with the rows of a statement.
#[derive(Clone, Copy, PartialEq)]
enum Rows {
    /// Read all the rows and discard them.
    Discard,
    /// Read all the rows and give the first `MAX_FETCHED_ROWS` of them.
    Give,
    /// Give the first row, and drop the statement before it reads more.
    First,
}

struct NumberedConnection {
    conn: Connection,
    /// The SQL log shows this number, so that a reader of the log sees which
    /// sessions used the same connection. The numbers start at 0 in each
    /// server process.
    number: u64,
}

impl Server {
    pub(crate) fn new(db_file: String, durable: bool) -> std::io::Result<Arc<Self>> {
        if let Some(parent) = Path::new(&db_file).parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let setup = if durable { load_setup(&db_file)? } else { None };
        let memory_io = setup
            .as_ref()
            .and_then(|setup| memory_io(setup.workload.vfs.as_deref()));
        let sql_logger = SqlLogger::new(&format!("{db_file}.sql"), setup.is_some())?;
        // The numbers of the sessions and of the connections start again in
        // each server process. This line shows where the lines of a process
        // start.
        sql_logger.log(SERVER_LABEL, "-- the server process starts", "OK");
        Ok(Arc::new(Self {
            sql_logger,
            db_file,
            durable,
            started: Instant::now(),
            gate: AsyncRwLock::new(Store {
                // The files of a memory backend went away with the earlier
                // process. This process has an empty database, and it makes
                // the schema again.
                schema_missing: memory_io.is_some(),
                from_earlier_process: setup.is_some() && memory_io.is_none(),
                kept: Mutex::new(VecDeque::new()),
                setup,
                db: None,
                memory_io,
            }),
            sessions: Mutex::new(BTreeMap::new()),
            next_session: AtomicU64::new(0),
            next_connection: AtomicU64::new(0),
            connecting: Mutex::new(()),
        }))
    }

    /// Start a session. `label` is the name of the session in the SQL log.
    pub(crate) fn open_session(&self, label: &str) -> SessionId {
        let id = SessionId(self.next_session.fetch_add(1, Ordering::Relaxed));
        self.sessions.lock().unwrap().insert(
            id,
            SessionState {
                name: format!("{}:{label}", id.0),
                conn: None,
                reset: false,
            },
        );
        id
    }

    /// End a session. The server rolls back the open transaction of the
    /// session, as a database server does when a client disconnects, and
    /// keeps the connection for a later session.
    pub(crate) async fn close_session(&self, session: SessionId) {
        // No request closes the database while this task holds the lock.
        // Thus each connection that the server keeps is a connection to the
        // open database.
        let store = self.gate.read().await;
        let closed = self
            .sessions
            .lock()
            .unwrap()
            .remove(&session)
            .expect("a session closes one time");
        let label = closed.label();
        let Some(conn) = closed.conn else {
            return;
        };
        if !autocommit(&conn.conn) {
            let _ = self
                .run(&label, &conn.conn, "ROLLBACK", Rows::Discard)
                .await;
        }
        if !autocommit(&conn.conn) {
            // The rollback failed. The connection goes away, and that rolls
            // back the transaction too.
            return;
        }
        let removed = {
            let mut kept = store.kept.lock().unwrap();
            kept.push_back(conn);
            (kept.len() > MAX_KEPT_CONNECTIONS)
                .then(|| kept.pop_front())
                .flatten()
        };
        // The close of a connection can do IO, so it happens after the
        // unlock.
        drop(removed);
    }

    pub(crate) async fn handle(&self, session: SessionId, request: Request) -> Response {
        match request {
            Request::Describe => self.describe().await,
            Request::Setup(setup) => self.setup(session, setup).await,
            Request::SwitchMode { tx_mode, vfs } => self.switch_mode(session, tx_mode, vfs).await,
            Request::KeptConnection { choice } => self.kept_connection(session, choice).await,
            Request::Statement { sql, fetch, check } => {
                self.statement(session, &sql, fetch, check.as_ref()).await
            }
            Request::Reopen => self.reopen(session).await,
            Request::SqliteIntegrityCheck => self.sqlite_integrity_check(session).await,
            Request::Crash { min_uptime_secs } => {
                self.crash(Duration::from_secs(min_uptime_secs)).await
            }
        }
    }

    /// Stop the process without a close of the database, as a kill does.
    async fn crash(&self, min_uptime: Duration) -> Response {
        if !self.durable {
            return Response::Refused("only a server process can stop itself".to_string());
        }
        if self.gate.read().await.memory_io.is_some() {
            // A stop erases files that are in memory, so the new process
            // has no database to recover. Thus the server continues.
            return Response::Done;
        }
        if self.started.elapsed() < min_uptime {
            // The next server process writes the catalog of its assertions
            // and their first results to the output of Antithesis again,
            // and Antithesis limits that output. The random numbers of the
            // fuzzer select the commands that ask for a stop, so only this
            // limit keeps the number of server processes small.
            return Response::Done;
        }
        eprintln!("the stress server stops because a test command asked for it");
        // If this property never holds in a run, no test command stopped a
        // server process, for example because each process was too new.
        turso_macros::turso_assert_reachable!("a test command stops the stress server process");
        // An exit runs no destructor of Rust, so the files stay as a process
        // that the system kills leaves them. An abort does the same, but it
        // can also write a core file.
        std::process::exit(1);
    }

    async fn describe(&self) -> Response {
        match self.gate.read().await.workload() {
            Some(workload) => Response::Workload(workload.clone()),
            None => Response::NotSetUp,
        }
    }

    async fn setup(&self, session: SessionId, setup: Setup) -> Response {
        let mut store = self.gate.write().await;
        if store.setup.is_some() {
            return Response::Refused("the server has a database".to_string());
        }
        store.memory_io = memory_io(setup.workload.vfs.as_deref());
        store.schema_missing = true;
        let setup = store.setup.insert(setup).clone();
        let created = match self.ensure_open(&mut store).await {
            // A new server process must find this database. If the server
            // cannot save the setup, a new process starts without a database,
            // and the test commands of the timeline then do nothing.
            Ok(()) => self.save_setup(&setup),
            Err(error) => Err(sql_error(&error)),
        };
        match created {
            Ok(()) => Response::Done,
            Err(error) => {
                // The setup is not complete. The server forgets the
                // database, so that no test command uses it.
                self.close_database(&mut store, session);
                store.setup = None;
                store.memory_io = None;
                store.schema_missing = false;
                Response::Failed(error)
            }
        }
    }

    async fn switch_mode(
        &self,
        session: SessionId,
        tx_mode: TxMode,
        vfs: Option<String>,
    ) -> Response {
        let mut store = self.gate.write().await;
        let Some(mut setup) = store.setup.clone() else {
            return Response::NotSetUp;
        };
        if setup.workload.vfs != vfs
            && (store.memory_io.is_some() || memory_io(vfs.as_deref()).is_some())
        {
            return Response::Refused(
                "a memory backend cannot give its files to a different backend".to_string(),
            );
        }
        self.close_database(&mut store, session);
        setup.workload.tx_mode = tx_mode;
        setup.workload.vfs = vfs;
        // The server keeps the mode that a new server process continues
        // with. Thus it changes its mode only after it saved the new mode.
        if let Err(error) = self.save_setup(&setup) {
            return Response::Failed(error);
        }
        store.setup = Some(setup);
        // The database file has the new mode only after the server opens it.
        // If that fails, the next statement tries again.
        match self.ensure_open(&mut store).await {
            Ok(()) => Response::Done,
            Err(error) => Response::Failed(sql_error(&error)),
        }
    }

    async fn reopen(&self, session: SessionId) -> Response {
        let mut store = self.gate.write().await;
        if store.setup.is_none() {
            return Response::NotSetUp;
        }
        self.close_database(&mut store, session);
        match self.ensure_open(&mut store).await {
            Ok(()) => {
                turso_macros::turso_assert_reachable!("the database opened again after a close");
                Response::Done
            }
            Err(error) => Response::Failed(sql_error(&error)),
        }
    }

    async fn sqlite_integrity_check(&self, session: SessionId) -> Response {
        let mut store = self.gate.write().await;
        let Some(workload) = store.workload().cloned() else {
            return Response::NotSetUp;
        };
        if store.memory_io.is_some() {
            return Response::SqliteCheck(SqliteCheck::Skipped(
                "the files of the database are in memory".to_string(),
            ));
        }
        if matches!(*workload.schema, Schema::Fts { .. }) {
            return Response::SqliteCheck(SqliteCheck::Skipped(
                "SQLite cannot read a schema that has an FTS index".to_string(),
            ));
        }
        if cfg!(miri) {
            return Response::SqliteCheck(SqliteCheck::Skipped(
                "Miri cannot run SQLite".to_string(),
            ));
        }
        // Turso writes no file of a closed database. Thus the copy has all
        // of each transaction that committed.
        self.close_database(&mut store, session);
        let rows = match tempfile::tempdir() {
            Ok(dir) => match self.copy_for_sqlite(&workload, dir.path()).await {
                Ok(copy) => sqlite_integrity_check(&copy),
                Err(error) => return Response::Failed(error),
            },
            Err(error) => return Response::Failed(copy_error(&error)),
        };
        self.sql_logger.log(
            SERVER_LABEL,
            "-- SQLite: PRAGMA integrity_check of a copy",
            &format!("{rows:?}"),
        );
        match rows {
            Ok(rows) => match checks::sqlite_integrity(&rows) {
                Ok(()) => Response::SqliteCheck(SqliteCheck::Passed),
                Err(cause) => Response::CheckFailed(cause),
            },
            Err(error) => Response::Failed(SqlError {
                kind: sqlite_error_kind(&error),
                message: format!("SQLite: {error}"),
            }),
        }
    }

    /// Make a copy of the files of the closed database in `dir` that SQLite
    /// can read, and give the path of the copy.
    ///
    /// SQLite gets a copy for these reasons:
    ///
    /// - SQLite makes a checkpoint when it closes a database, and it cannot
    ///   read the MVCC log. A check must not change the database that it
    ///   examines, and a change of the journal mode is a large change.
    /// - A disk fault of Antithesis makes a read of SQLite fail, and SQLite
    ///   then reports damage. The faults are only on the volume of the
    ///   database, and the temporary directory is not on that volume. Thus
    ///   damage that SQLite reports is in the bytes of the files.
    async fn copy_for_sqlite(&self, workload: &Workload, dir: &Path) -> Result<PathBuf, SqlError> {
        let copy = dir.join("copy.db");
        copy_database_files(Path::new(&self.db_file), &copy).map_err(|error| copy_error(&error))?;
        if workload.tx_mode == TxMode::Concurrent {
            // Turso moves the MVCC log into the database file when it
            // changes the journal mode to WAL.
            let switched = self.switch_copy_to_wal(&copy, workload).await;
            // The registry of the engine keeps a database that closes.
            clear_database_registry();
            switched.map_err(|error| sql_error(&error))?;
        }
        Ok(copy)
    }

    async fn switch_copy_to_wal(&self, copy: &Path, workload: &Workload) -> turso::Result<()> {
        let path = copy
            .to_str()
            .expect("the path of the temporary directory is UTF-8 text");
        let mut builder = Builder::new_local(path);
        if let Some(vfs) = &workload.vfs {
            builder = builder.with_io(vfs.clone());
        }
        let opened = builder.build().await;
        self.sql_logger
            .log_result(COPY_LABEL, "-- open the copy of the database", &opened);
        if let Err(error) = &opened {
            assert_not_engine_bug(COPY_LABEL, "open the copy of the database", error);
        }
        let db = opened?;
        let conn = {
            let _connecting = self.connecting.lock().unwrap();
            db.connect()?
        };
        self.align_journal_mode(COPY_LABEL, &conn, TxMode::SQLite)
            .await
    }

    /// Give the session one of the connections that the server keeps. If
    /// the server keeps none, the session gets a new connection for its
    /// first statement.
    async fn kept_connection(&self, session: SessionId, choice: u64) -> Response {
        // No request closes the database while this task holds the lock.
        // Thus a session does not get a connection to a closed database.
        let store = self.gate.read().await;
        let label = {
            let mut sessions = self.sessions.lock().unwrap();
            let entry = sessions
                .get_mut(&session)
                .expect("a request comes from an open session");
            if entry.conn.is_some() || entry.reset {
                return Response::Done;
            }
            let mut kept = store.kept.lock().unwrap();
            if kept.is_empty() {
                return Response::Done;
            }
            let index = (choice % kept.len() as u64) as usize;
            entry.conn = kept.remove(index);
            entry.label()
        };
        self.sql_logger
            .log(&label, "-- continue with a kept connection", "OK");
        Response::Done
    }

    async fn statement(
        &self,
        session: SessionId,
        sql: &str,
        fetch: bool,
        check: Option<&Check>,
    ) -> Response {
        loop {
            let store = self.gate.read().await;
            if store.setup.is_none() {
                return Response::NotSetUp;
            }
            if store.db.is_none() {
                drop(store);
                let mut store = self.gate.write().await;
                if store.setup.is_none() {
                    return Response::NotSetUp;
                }
                if let Err(error) = self.ensure_open(&mut store).await {
                    return Response::Statement(StatementOutcome {
                        result: Err(sql_error(&error)),
                        autocommit: true,
                    });
                }
                // A different request can close the database again before
                // this request has the lock for reading.
                continue;
            }
            let (label, conn) = match self.session_connection(&store, session).await {
                Ok(connection) => connection,
                Err(error) => {
                    return Response::Statement(StatementOutcome {
                        result: Err(error),
                        autocommit: true,
                    })
                }
            };
            let rows = match check {
                Some(check) if checks::examines_one_row(check) => Rows::First,
                Some(_) => Rows::Give,
                None if fetch => Rows::Give,
                None => Rows::Discard,
            };
            let mut result = self.run(&label, &conn, sql, rows).await;
            if let (Some(check), Ok(rows)) = (check, &mut result) {
                let tx_mode = store
                    .workload()
                    .expect("a statement runs on a database with a setup")
                    .tx_mode;
                if let Err(cause) = checks::examine(check, tx_mode, rows) {
                    return Response::CheckFailed(cause);
                }
                if !fetch {
                    // The server read these rows for the check. The client
                    // did not ask for them.
                    rows.clear();
                }
            }
            return Response::Statement(StatementOutcome {
                result: result.map_err(|error| sql_error(&error)),
                autocommit: autocommit(&conn),
            });
        }
    }

    /// Give the database connection of a session, and the name of the
    /// session in the SQL log. A session that has no connection gets a new
    /// one when it runs its first statement.
    async fn session_connection(
        &self,
        store: &Store,
        session: SessionId,
    ) -> Result<(String, Connection), SqlError> {
        let name = {
            let mut sessions = self.sessions.lock().unwrap();
            let entry = sessions
                .get_mut(&session)
                .expect("a request comes from an open session");
            if std::mem::take(&mut entry.reset) {
                return Err(SqlError {
                    kind: ErrorKind::SessionReset,
                    message: "the server closed the database of this session".to_string(),
                });
            }
            if let Some(conn) = &entry.conn {
                return Ok((entry.label(), conn.conn.clone()));
            }
            entry.name.clone()
        };
        let number = self.next_connection.fetch_add(1, Ordering::Relaxed);
        let label = session_label(&name, number);
        let conn = self
            .connect(store, &label)
            .await
            .map_err(|error| sql_error(&error))?;
        self.sessions
            .lock()
            .unwrap()
            .get_mut(&session)
            .expect("a request comes from an open session")
            .conn = Some(NumberedConnection {
            conn: conn.clone(),
            number,
        });
        Ok((label, conn))
    }

    /// Open the database if it is closed. Make its schema if the database
    /// does not have it, and give the file the journal mode of the workload
    /// if it has a different one. The modes differ after a change of the
    /// workload.
    async fn ensure_open(&self, store: &mut Store) -> turso::Result<()> {
        if store.db.is_some() {
            return Ok(());
        }
        self.open_database(store).await?;
        let prepared = self.prepare_database(store).await;
        if prepared.is_err() {
            store.close();
        }
        prepared
    }

    async fn open_database(&self, store: &mut Store) -> turso::Result<()> {
        let workload = store
            .workload()
            .expect("only a database with a setup opens");
        let fts = matches!(*workload.schema, Schema::Fts { .. });
        let mut builder = Builder::new_local(&self.db_file).experimental_index_method(fts);
        if let Some(io) = &store.memory_io {
            builder = builder.with_io_impl(io.clone());
        } else if let Some(vfs) = &workload.vfs {
            builder = builder.with_io(vfs.clone());
        }
        let result = builder.build().await;
        self.sql_logger
            .log_result(SERVER_LABEL, "-- open the database", &result);
        if let Err(error) = &result {
            assert_not_engine_bug(SERVER_LABEL, "open the database", error);
        }
        store.db = Some(result?);
        // If this property never holds in a run, nothing stopped the server,
        // and the run did not exercise recovery after a crash. The server
        // reports the property here, and not at its start: the first report
        // of a process writes the catalog of all the assertions to the
        // output of Antithesis, and a server process that starts again and
        // gets no request must not do that.
        turso_macros::turso_assert_sometimes!(
            store.from_earlier_process,
            "the stress server opens the database of an earlier process"
        );
        Ok(())
    }

    /// Make the schema of an open database that does not have it, and give
    /// the file the journal mode of the workload.
    async fn prepare_database(&self, store: &mut Store) -> turso::Result<()> {
        let conn = self.connect(store, SERVER_LABEL).await?;
        let setup = store
            .setup
            .as_ref()
            .expect("only a database with a setup opens");
        let tx_mode = setup.workload.tx_mode;
        if store.schema_missing {
            self.create_schema(&conn, setup).await?;
            store.schema_missing = false;
        }
        self.align_journal_mode(SERVER_LABEL, &conn, tx_mode).await
    }

    async fn create_schema(&self, conn: &Connection, setup: &Setup) -> turso::Result<()> {
        // The page size can only change while the database is empty.
        if let Some(page_size) = setup.page_size {
            let sql = format!("PRAGMA page_size = {page_size}");
            self.run(SERVER_LABEL, conn, &sql, Rows::Discard).await?;
        }
        for sql in &setup.ddl {
            self.run_with_busy_retry(conn, sql).await?;
        }
        Ok(())
    }

    async fn run_with_busy_retry(&self, conn: &Connection, sql: &str) -> turso::Result<()> {
        let mut tries = 0;
        loop {
            tries += 1;
            match self.run(SERVER_LABEL, conn, sql, Rows::Discard).await {
                Err(turso::Error::Busy(_) | turso::Error::BusySnapshot(_))
                    if tries < SETUP_BUSY_TRIES => {}
                result => return result.map(|_| ()),
            }
        }
    }

    /// Make a database connection with the settings that each connection of
    /// the workload has.
    async fn connect(&self, store: &Store, label: &str) -> turso::Result<Connection> {
        let (Some(db), Some(workload)) = (&store.db, store.workload()) else {
            panic!("a connection needs an open database");
        };
        let conn = {
            let _connecting = self.connecting.lock().unwrap();
            db.connect()?
        };
        conn.busy_timeout(Duration::from_millis(workload.busy_timeout_ms))?;
        self.run(label, &conn, "PRAGMA data_sync_retry = 1", Rows::Discard)
            .await?;
        Ok(conn)
    }

    async fn align_journal_mode(
        &self,
        label: &str,
        conn: &Connection,
        tx_mode: TxMode,
    ) -> turso::Result<()> {
        let wanted = tx_mode.journal_mode();
        let current = self
            .run(label, conn, "PRAGMA journal_mode", Rows::Give)
            .await?;
        if journal_mode_is(&current, wanted) {
            return Ok(());
        }
        let sql = format!("PRAGMA journal_mode = {wanted}");
        let changed = self.run(label, conn, &sql, Rows::Give).await?;
        if journal_mode_is(&changed, wanted) {
            Ok(())
        } else {
            Err(turso::Error::Error(format!(
                "the journal mode is {changed:?} after a change to {wanted}"
            )))
        }
    }

    /// Run one statement, write it to the SQL log, and fail the run if its
    /// error shows an engine bug.
    async fn run(
        &self,
        label: &str,
        conn: &Connection,
        sql: &str,
        rows: Rows,
    ) -> turso::Result<Vec<Vec<Value>>> {
        let result = async {
            let mut statement = conn.query(sql, ()).await?;
            let mut fetched = Vec::new();
            // The server reads all rows, so that it also sees the errors
            // that a scan hits after its first row.
            while let Some(row) = statement.next().await? {
                if rows != Rows::Discard && fetched.len() < MAX_FETCHED_ROWS {
                    fetched.push(
                        (0..row.column_count())
                            .map(|column| row.get_value(column).map(value))
                            .collect::<turso::Result<Vec<Value>>>()?,
                    );
                }
                if rows == Rows::First {
                    // The statement did not come to its end, and the engine
                    // must end it when the server drops it. The tool did
                    // this before it had a server, also in an open
                    // transaction and in a savepoint.
                    break;
                }
            }
            Ok(fetched)
        }
        .await;
        match &result {
            // The rows of a check are what a reader of the log looks for.
            Ok(fetched) if rows != Rows::Discard => {
                let mut text = format!("OK {fetched:?}");
                if let Some((end, _)) = text.char_indices().nth(MAX_LOGGED_ROW_CHARS) {
                    text.truncate(end);
                    text.push_str("...");
                }
                self.sql_logger.log(label, sql, &text);
            }
            _ => self.sql_logger.log_result(label, sql, &result),
        }
        if let Err(error) = &result {
            assert_not_engine_bug(label, sql, error);
        }
        result
    }

    /// Close the database and forget it, so that the next open reads the
    /// files again. The sessions lose their connections. Each session other
    /// than `requester` gets an error for its next statement, because its
    /// open transaction is gone.
    fn close_database(&self, store: &mut Store, requester: SessionId) {
        for (id, session) in self.sessions.lock().unwrap().iter_mut() {
            if session.conn.take().is_some() && *id != requester {
                session.reset = true;
            }
        }
        store.close();
    }

    /// Save the setup, so that a new server process continues with the
    /// database of this process.
    fn save_setup(&self, setup: &Setup) -> Result<(), SqlError> {
        if !self.durable {
            return Ok(());
        }
        save_setup(&self.db_file, setup).map_err(|error| SqlError {
            kind: ErrorKind::Storage,
            message: format!("the server cannot save the setup of the database: {error}"),
        })
    }
}

impl Store {
    fn workload(&self) -> Option<&Workload> {
        self.setup.as_ref().map(|setup| &setup.workload)
    }

    /// Close the database, and the connections to it that the server keeps.
    fn close(&mut self) {
        self.kept.lock().unwrap().clear();
        self.db = None;
        // This is what triggers MVCC recovery
        clear_database_registry();
    }
}

impl SessionState {
    /// Give the name of the session and of its connection in the SQL log.
    fn label(&self) -> String {
        match &self.conn {
            Some(conn) => session_label(&self.name, conn.number),
            None => self.name.clone(),
        }
    }
}

/// True if the connection has no open transaction.
fn autocommit(conn: &Connection) -> bool {
    conn.is_autocommit()
        .expect("the server holds only open connections")
}

/// Give the name in the SQL log of a session that uses the connection with
/// this number.
fn session_label(name: &str, connection: u64) -> String {
    format!("{name} conn:{connection}")
}

/// Give the IO object of `vfs` if that backend keeps its files in memory. If
/// the name of the backend is wrong, the open of the database gives the error.
fn memory_io(vfs: Option<&str>) -> Option<Arc<dyn turso_core::IO>> {
    let io = turso_core::Database::io_for_vfs(vfs?).ok()?;
    io.is_memory().then_some(io)
}

fn journal_mode_is(rows: &[Vec<Value>], wanted: &str) -> bool {
    matches!(rows, [row] if matches!(row.as_slice(), [Value::Text(mode)] if mode.eq_ignore_ascii_case(wanted)))
}

fn value(value: turso::Value) -> Value {
    match value {
        turso::Value::Null => Value::Null,
        turso::Value::Integer(value) => Value::Integer(value),
        // JSON has no text for these numbers.
        turso::Value::Real(value) if !value.is_finite() => Value::Text(value.to_string()),
        turso::Value::Real(value) => Value::Real(value),
        turso::Value::Text(value) => Value::Text(value),
        turso::Value::Blob(value) => Value::Blob(value),
    }
}

fn sql_error(error: &turso::Error) -> SqlError {
    let kind = match error {
        turso::Error::Busy(_) | turso::Error::BusySnapshot(_) => ErrorKind::Busy,
        turso::Error::DatabaseFull(_) | turso::Error::IoError(..) => ErrorKind::Storage,
        // The engine gives a different error for an IO error that arrives
        // while the pager makes a checkpoint, and the SDK gives that error
        // as its text. A backend that completes its IO later, as io_uring
        // does, reports each IO error of a checkpoint in this way.
        turso::Error::Error(message) if message.starts_with(CHECKPOINT_IO_ERROR) => {
            ErrorKind::Storage
        }
        _ => ErrorKind::Other,
    };
    SqlError {
        kind,
        message: error.to_string(),
    }
}

/// Fail the run on errors that only a broken engine returns. Busy, constraint,
/// conflict and I/O errors are normal under this workload and pass through.
fn assert_not_engine_bug(session: &str, sql: &str, error: &turso::Error) {
    if is_engine_bug(error) {
        turso_macros::turso_assert_unreachable!("statement failed with an engine bug error", { "session": session, "sql": sql, "error": error });
    }
}

fn is_engine_bug(error: &turso::Error) -> bool {
    match error {
        turso::Error::Corrupt(_) | turso::Error::NotAdb(_) => true,
        turso::Error::Error(message) => message.starts_with("Internal error:"),
        _ => false,
    }
}

fn copy_error(error: &std::io::Error) -> SqlError {
    SqlError {
        kind: ErrorKind::Storage,
        message: format!("the server cannot copy the database for SQLite: {error}"),
    }
}

/// Copy the file of a database to `copy`, with the two files that have the
/// newest transactions of a database that did not close with a checkpoint.
fn copy_database_files(db_path: &Path, copy: &Path) -> std::io::Result<()> {
    std::fs::copy(db_path, copy)?;
    for path_of in [wal_path, mvcc_log_path] {
        match std::fs::copy(path_of(db_path), path_of(copy)) {
            // A database in WAL mode has no MVCC log, and a new database has
            // no WAL.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            result => {
                result?;
            }
        }
    }
    Ok(())
}

fn wal_path(db_path: &Path) -> PathBuf {
    let mut path = db_path.as_os_str().to_owned();
    path.push("-wal");
    PathBuf::from(path)
}

/// Give the path that `open_mv_store` of the engine gives to the MVCC log of
/// a database.
fn mvcc_log_path(db_path: &Path) -> PathBuf {
    db_path.with_extension("db-log")
}

fn sqlite_error_kind(error: &rusqlite::Error) -> ErrorKind {
    use rusqlite::ErrorCode;

    match error.sqlite_error_code() {
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => ErrorKind::Busy,
        // SQLite gives `CannotOpen` for each error of the open of a file, and
        // an IO error is one of them.
        Some(ErrorCode::SystemIoFailure | ErrorCode::DiskFull | ErrorCode::CannotOpen) => {
            ErrorKind::Storage
        }
        _ => ErrorKind::Other,
    }
}

/// The rows of the integrity check of SQLite, or the error of the check.
type SqliteRows = Result<Vec<String>, rusqlite::Error>;

fn sqlite_integrity_check(db_path: &Path) -> SqliteRows {
    // Without this flag, SQLite makes an empty database if the file is not
    // there, and the check of an empty database passes.
    let conn = rusqlite::Connection::open_with_flags(
        db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
    )?;
    let mut stmt = conn.prepare("SELECT * FROM pragma_integrity_check;")?;
    let rows = stmt.query_map((), |row| row.get(0))?;
    rows.collect()
}

/// Give the setup that an earlier server process saved, or `None` if no
/// process saved one.
fn load_setup(db_file: &str) -> std::io::Result<Option<Setup>> {
    let text = match std::fs::read_to_string(setup_path(db_file)) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        // The file is there, so an earlier process has a database. A server
        // that starts without that database hides it from the checks. Thus
        // the server does not start, and the next try can read the file.
        Err(error) => return Err(error),
    };
    Ok(Some(serde_json::from_str(&text)?))
}

/// Write the setup so that a stop of the process at any moment leaves the
/// old file or the new file, and not a part of a file.
fn save_setup(db_file: &str, setup: &Setup) -> std::io::Result<()> {
    use std::io::Write;

    let path = setup_path(db_file);
    let temporary = path.with_extension("json.tmp");
    let mut file = std::fs::File::create(&temporary)?;
    file.write_all(serde_json::to_string(setup)?.as_bytes())?;
    file.sync_all()?;
    std::fs::rename(&temporary, &path)?;
    // The new name is durable only after a sync of the directory. Windows
    // cannot open a directory as a file.
    #[cfg(unix)]
    {
        let parent = path.parent().filter(|p| !p.as_os_str().is_empty());
        std::fs::File::open(parent.unwrap_or_else(|| Path::new(".")))?.sync_all()?;
    }
    Ok(())
}

fn setup_path(db_file: &str) -> PathBuf {
    PathBuf::from(format!("{db_file}.setup.json"))
}

#[cfg(test)]
mod tests {
    use super::{is_engine_bug, sql_error};
    use crate::protocol::ErrorKind;

    #[test]
    fn internal_and_corruption_errors_are_engine_bugs() {
        assert!(is_engine_bug(&turso::Error::Error(
            "Internal error: page not loaded".into()
        )));
        assert!(is_engine_bug(&turso::Error::Corrupt(
            "Invalid page type: 0".into()
        )));
        assert!(is_engine_bug(&turso::Error::NotAdb(
            "file is not a database".into()
        )));
    }

    #[test]
    fn errors_the_workload_expects_are_not_engine_bugs() {
        assert!(!is_engine_bug(&turso::Error::Busy(
            "database is locked".into()
        )));
        assert!(!is_engine_bug(&turso::Error::Constraint(
            "UNIQUE constraint failed".into()
        )));
        assert!(!is_engine_bug(&turso::Error::Error(
            "Write-write conflict".into()
        )));
        assert!(!is_engine_bug(&turso::Error::Error(
            "Transaction error: cannot start a transaction within a transaction".into()
        )));
    }

    #[test]
    fn an_io_error_in_a_checkpoint_is_a_storage_error() {
        let io_error = turso_core::CompletionError::IOError(std::io::ErrorKind::Other, "pwrite");
        let in_checkpoint = turso_core::LimboError::CheckpointFailed(io_error.to_string());
        // The SDK gives this error of the engine as its text.
        let error = turso::Error::Error(in_checkpoint.to_string());

        assert_eq!(sql_error(&error).kind, ErrorKind::Storage, "{error}");
    }

    #[test]
    fn a_checkpoint_that_fails_without_an_io_error_is_not_a_storage_error() {
        let mismatch = turso_core::CompletionError::WalFramePageMismatch {
            frame_id: 1,
            expected: 2,
            actual: 3,
        };
        let in_checkpoint = turso_core::LimboError::CheckpointFailed(mismatch.to_string());
        let error = turso::Error::Error(in_checkpoint.to_string());

        assert_eq!(sql_error(&error).kind, ErrorKind::Other, "{error}");
    }
}

#[cfg(all(test, not(shuttle)))]
mod copy_tests {
    use super::{copy_database_files, mvcc_log_path, wal_path};

    #[test]
    fn the_copy_has_the_database_its_wal_and_its_mvcc_log() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db");
        std::fs::write(&db_file, b"database").unwrap();
        std::fs::write(dir.path().join("test.db-wal"), b"wal").unwrap();
        std::fs::write(dir.path().join("test.db-log"), b"log").unwrap();
        let copy = dir.path().join("copy.db");

        copy_database_files(&db_file, &copy).unwrap();

        assert_eq!(std::fs::read(&copy).unwrap(), b"database");
        assert_eq!(std::fs::read(wal_path(&copy)).unwrap(), b"wal");
        assert_eq!(std::fs::read(mvcc_log_path(&copy)).unwrap(), b"log");
        assert_eq!(wal_path(&copy), dir.path().join("copy.db-wal"));
        assert_eq!(mvcc_log_path(&copy), dir.path().join("copy.db-log"));
    }

    #[test]
    fn a_database_without_a_wal_and_a_log_has_a_copy_without_them() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db");
        std::fs::write(&db_file, b"database").unwrap();
        let copy = dir.path().join("copy.db");

        copy_database_files(&db_file, &copy).unwrap();

        assert_eq!(std::fs::read(&copy).unwrap(), b"database");
        assert!(!wal_path(&copy).exists());
        assert!(!mvcc_log_path(&copy).exists());
    }

    #[test]
    fn a_copy_of_a_database_that_is_not_there_is_an_io_error() {
        let dir = tempfile::tempdir().unwrap();

        let copied = copy_database_files(&dir.path().join("test.db"), &dir.path().join("copy.db"));

        assert_eq!(copied.unwrap_err().kind(), std::io::ErrorKind::NotFound);
    }
}

#[cfg(all(test, not(shuttle)))]
mod session_tests {
    use std::path::Path;

    use turso_stress::sync::Arc;

    use super::{Server, SessionId};
    use crate::protocol::{
        Check, ErrorKind, Request, Response, Schema, Setup, SqliteCheck, TxMode, Value, Workload,
    };

    #[tokio::test]
    async fn a_statement_before_the_setup_has_no_database() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        let server = Server::new(db_file, false).unwrap();
        let session = server.open_session("early");
        let request = Request::Statement {
            sql: "SELECT 1".to_string(),
            fetch: true,
            check: None,
        };
        let response = server.handle(session, request).await;
        assert!(matches!(response, Response::NotSetUp), "{response:?}");
        let response = server.handle(session, Request::Describe).await;
        assert!(matches!(response, Response::NotSetUp), "{response:?}");
    }

    #[tokio::test]
    async fn the_server_examines_the_rows_of_a_statement_with_a_check() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let session = server.open_session("check");
        let check = Check::Integrity {
            after_faults: false,
        };
        let statement = |sql: &str, fetch: bool| Request::Statement {
            sql: sql.to_string(),
            fetch,
            check: Some(check.clone()),
        };

        // The rows of a check are for the server. The answer has them only
        // if the client asks for rows.
        for (fetch, rows) in [
            (false, Vec::new()),
            (true, vec![vec![Value::Text("ok".to_string())]]),
        ] {
            let response = server
                .handle(session, statement("PRAGMA integrity_check", fetch))
                .await;
            let Response::Statement(outcome) = response else {
                panic!("the check gave {response:?}");
            };
            assert_eq!(outcome.result, Ok(rows), "fetch: {fetch}");
        }

        // These rows are not the rows of a database without damage.
        let response = server
            .handle(session, statement("SELECT 'page 7 is never used'", false))
            .await;
        let Response::CheckFailed(cause) = response else {
            panic!("the check gave {response:?}");
        };
        assert!(cause.contains("page 7 is never used"), "{cause}");

        // A statement that fails has no rows to examine.
        let response = server
            .handle(session, statement("SELECT * FROM no_such_table", false))
            .await;
        let Response::Statement(outcome) = response else {
            panic!("the check gave {response:?}");
        };
        assert!(outcome.result.is_err(), "{outcome:?}");
    }

    #[tokio::test]
    async fn the_server_drops_the_statement_of_a_one_row_check_after_its_first_row() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let session = server.open_session("check");
        // The second row of this statement is an error.
        let sql = "SELECT 0, 0, 0 UNION ALL SELECT abs(-9223372036854775808), 0, 0";
        assert!(run(&server, session, sql).await.is_err());
        let one_row_check = Request::Statement {
            sql: sql.to_string(),
            fetch: true,
            check: Some(Check::Checkpoint {
                mode: "PASSIVE".to_string(),
            }),
        };
        let first_row = Ok(vec![vec![Value::Integer(0); 3]]);

        let response = server.handle(session, one_row_check.clone()).await;
        let Response::Statement(outcome) = response else {
            panic!("the check gave {response:?}");
        };
        assert_eq!(outcome.result, first_row);

        // A transaction continues after a statement that the server dropped.
        run(&server, session, "BEGIN").await.unwrap();
        run(&server, session, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();
        let response = server.handle(session, one_row_check).await;
        let Response::Statement(outcome) = response else {
            panic!("the check gave {response:?}");
        };
        assert_eq!(outcome.result, first_row);
        assert!(!outcome.autocommit);
        run(&server, session, "COMMIT").await.unwrap();
        assert_eq!(
            values(&server, session).await,
            vec![vec![Value::Integer(1)]]
        );
    }

    #[tokio::test]
    async fn a_session_that_closes_rolls_back_its_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let writer = server.open_session("writer");
        run(&server, writer, "BEGIN").await.unwrap();
        run(&server, writer, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();

        server.close_session(writer).await;

        let reader = server.open_session("reader");
        assert_eq!(values(&server, reader).await, Vec::<Vec<Value>>::new());
        // The write lock of the transaction is gone too.
        run(&server, reader, "INSERT INTO t (value) VALUES (2)")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_session_continues_with_the_connection_of_an_earlier_session() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let first = server.open_session("first");
        // The cache size is a setting of one connection.
        run(&server, first, "PRAGMA cache_size = 777")
            .await
            .unwrap();
        server.close_session(first).await;

        // A session that does not ask gets a new connection.
        let second = server.open_session("second");
        assert_ne!(cache_size(&server, second).await, 777);

        let third = server.open_session("third");
        let response = server
            .handle(third, Request::KeptConnection { choice: 5 })
            .await;
        assert!(matches!(response, Response::Done), "{response:?}");
        assert_eq!(cache_size(&server, third).await, 777);

        // The server gave its only kept connection to the third session.
        let fourth = server.open_session("fourth");
        server
            .handle(fourth, Request::KeptConnection { choice: 5 })
            .await;
        assert_ne!(cache_size(&server, fourth).await, 777);

        let sql_log = std::fs::read_to_string(dir.path().join("test.db.sql")).unwrap();
        // The log shows that the two sessions used the same connection.
        assert!(sql_log.contains("[session:1:first conn:0]"), "{sql_log}");
        assert!(sql_log.contains("[session:3:third conn:0]"), "{sql_log}");
    }

    #[tokio::test]
    async fn a_kept_connection_has_no_open_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let writer = server.open_session("writer");
        run(&server, writer, "PRAGMA cache_size = 777")
            .await
            .unwrap();
        run(&server, writer, "BEGIN").await.unwrap();
        run(&server, writer, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();
        server.close_session(writer).await;

        let next = server.open_session("next");
        server
            .handle(next, Request::KeptConnection { choice: 0 })
            .await;
        assert_eq!(cache_size(&server, next).await, 777);
        assert_eq!(values(&server, next).await, Vec::<Vec<Value>>::new());
        // A connection that has an open transaction refuses this statement.
        run(&server, next, "BEGIN").await.unwrap();
    }

    #[tokio::test]
    async fn a_close_of_the_database_closes_the_kept_connections() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let first = server.open_session("first");
        run(&server, first, "PRAGMA cache_size = 777")
            .await
            .unwrap();
        server.close_session(first).await;
        assert_eq!(kept_connections(&server).await, vec![0]);

        let closer = server.open_session("closer");
        let response = server.handle(closer, Request::Reopen).await;
        assert!(matches!(response, Response::Done), "{response:?}");
        assert_eq!(kept_connections(&server).await, Vec::<u64>::new());

        let next = server.open_session("next");
        server
            .handle(next, Request::KeptConnection { choice: 0 })
            .await;
        assert_ne!(cache_size(&server, next).await, 777);
    }

    #[tokio::test]
    async fn the_server_keeps_a_limited_number_of_connections() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let sessions: Vec<SessionId> = (0..super::MAX_KEPT_CONNECTIONS + 2)
            .map(|number| server.open_session(&format!("session-{number}")))
            .collect();
        for session in &sessions {
            run(&server, *session, "SELECT 1").await.unwrap();
        }
        for session in &sessions {
            server.close_session(*session).await;
        }

        // The server closed the two connections that waited longest.
        let newest: Vec<u64> = (2..sessions.len() as u64).collect();
        assert_eq!(kept_connections(&server).await, newest);
    }

    #[tokio::test]
    async fn a_session_selects_the_kept_connection_that_it_gets() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let sessions: Vec<SessionId> = (0..3)
            .map(|number| server.open_session(&format!("session-{number}")))
            .collect();
        for (session, cache_size) in sessions.iter().zip([700, 701, 702]) {
            let sql = format!("PRAGMA cache_size = {cache_size}");
            run(&server, *session, &sql).await.unwrap();
        }
        for session in &sessions {
            server.close_session(*session).await;
        }

        // The choice is a position in the queue of the kept connections. A
        // choice that is too large starts again at the first connection.
        for (choice, cache_size_of_choice) in [(1, 701), (5, 702), (0, 700)] {
            let session = server.open_session("next");
            server
                .handle(session, Request::KeptConnection { choice })
                .await;
            assert_eq!(cache_size(&server, session).await, cache_size_of_choice);
        }
    }

    #[tokio::test]
    async fn a_reopen_ends_the_transactions_of_the_other_sessions() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let writer = server.open_session("writer");
        run(&server, writer, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();
        run(&server, writer, "BEGIN").await.unwrap();
        run(&server, writer, "INSERT INTO t (value) VALUES (2)")
            .await
            .unwrap();
        let other = server.open_session("other");

        let response = server.handle(other, Request::Reopen).await;
        assert!(matches!(response, Response::Done), "{response:?}");

        // The writer learns one time that its transaction is gone.
        assert_eq!(
            run(&server, writer, "INSERT INTO t (value) VALUES (3)").await,
            Err(ErrorKind::SessionReset)
        );
        assert_eq!(values(&server, writer).await, vec![vec![Value::Integer(1)]]);
        // The session that asked for the reopen gets no error.
        assert_eq!(values(&server, other).await, vec![vec![Value::Integer(1)]]);
    }

    #[tokio::test]
    async fn a_memory_database_keeps_its_rows_after_a_reopen() {
        for vfs in ["memory", "memory_yield"] {
            let dir = tempfile::tempdir().unwrap();
            let server = server_with_table(dir.path(), TxMode::SQLite, Some(vfs), false).await;
            let session = server.open_session("writer");
            run(&server, session, "INSERT INTO t (value) VALUES (1)")
                .await
                .unwrap();

            let response = server.handle(session, Request::Reopen).await;
            assert!(matches!(response, Response::Done), "{vfs}: {response:?}");

            assert_eq!(
                values(&server, session).await,
                vec![vec![Value::Integer(1)]],
                "{vfs}"
            );
            // SQLite cannot read files that are in the memory of Turso.
            let response = server.handle(session, Request::SqliteIntegrityCheck).await;
            assert!(
                matches!(response, Response::SqliteCheck(SqliteCheck::Skipped(_))),
                "{vfs}: {response:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_mode_switch_keeps_the_rows() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let session = server.open_session("writer");
        run(&server, session, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();

        for (tx_mode, journal_mode) in [(TxMode::Concurrent, "mvcc"), (TxMode::SQLite, "wal")] {
            let request = Request::SwitchMode { tx_mode, vfs: None };
            let response = server.handle(session, request).await;
            assert!(matches!(response, Response::Done), "{response:?}");

            assert_eq!(
                run(&server, session, "PRAGMA journal_mode").await.unwrap(),
                vec![vec![Value::Text(journal_mode.to_string())]]
            );
            assert_eq!(
                values(&server, session).await,
                vec![vec![Value::Integer(1)]]
            );
            let Response::Workload(workload) = server.handle(session, Request::Describe).await
            else {
                panic!("the server has a workload");
            };
            assert_eq!(workload.tx_mode, tx_mode);
        }
    }

    #[tokio::test]
    async fn a_memory_database_cannot_change_its_backend() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, Some("memory"), false).await;
        let session = server.open_session("switch");
        let request = Request::SwitchMode {
            tx_mode: TxMode::SQLite,
            vfs: None,
        };
        let response = server.handle(session, request).await;
        assert!(matches!(response, Response::Refused(_)), "{response:?}");
    }

    #[tokio::test]
    async fn the_sqlite_check_reads_a_database_in_mvcc_mode() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::Concurrent, None, false).await;
        let session = server.open_session("writer");
        run(&server, session, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();

        let response = server.handle(session, Request::SqliteIntegrityCheck).await;
        assert!(
            matches!(response, Response::SqliteCheck(SqliteCheck::Passed)),
            "{response:?}"
        );

        let sql_log = std::fs::read_to_string(dir.path().join("test.db.sql")).unwrap();
        assert!(
            sql_log.contains("PRAGMA journal_mode = wal; -- [session:copy] OK"),
            "{sql_log}"
        );
        // The database of the workload stays in MVCC mode.
        assert_eq!(
            run(&server, session, "PRAGMA journal_mode").await.unwrap(),
            vec![vec![Value::Text("mvcc".to_string())]]
        );
        assert_eq!(
            values(&server, session).await,
            vec![vec![Value::Integer(1)]]
        );
    }

    #[tokio::test]
    async fn the_copy_for_sqlite_has_the_rows_of_the_mvcc_log() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::Concurrent, None, false).await;
        let session = server.open_session("writer");
        run(&server, session, "INSERT INTO t (value) VALUES (7)")
            .await
            .unwrap();
        let workload = {
            let mut store = server.gate.write().await;
            server.close_database(&mut store, session);
            store.workload().cloned().unwrap()
        };
        // The row is only in the MVCC log, because no checkpoint ran.
        let log = std::fs::metadata(dir.path().join("test.db-log")).unwrap();
        assert!(log.len() > 0);
        let copies = tempfile::tempdir().unwrap();

        let copy = server
            .copy_for_sqlite(&workload, copies.path())
            .await
            .unwrap();

        let sqlite = rusqlite::Connection::open(copy).unwrap();
        let value: i64 = sqlite
            .query_row("SELECT value FROM t", [], |row| row.get(0))
            .unwrap();
        assert_eq!(value, 7);
    }

    #[tokio::test]
    async fn the_sqlite_check_does_not_change_the_files_of_the_database() {
        for tx_mode in [TxMode::SQLite, TxMode::Concurrent] {
            let dir = tempfile::tempdir().unwrap();
            let server = server_with_table(dir.path(), tx_mode, None, false).await;
            let session = server.open_session("writer");
            run(&server, session, "INSERT INTO t (value) VALUES (1)")
                .await
                .unwrap();
            // Turso writes no file of a closed database, so each change
            // after this close is a change that the check made.
            {
                let mut store = server.gate.write().await;
                server.close_database(&mut store, session);
            }
            let before = database_files(dir.path());

            let response = server.handle(session, Request::SqliteIntegrityCheck).await;

            assert!(
                matches!(response, Response::SqliteCheck(SqliteCheck::Passed)),
                "{tx_mode:?}: {response:?}"
            );
            let after = database_files(dir.path());
            for ((name, before), (_, after)) in before.iter().zip(&after) {
                assert!(
                    before == after,
                    "{tx_mode:?}: the check changed {name}: {:?} bytes before, {:?} bytes after",
                    before.as_ref().map(Vec::len),
                    after.as_ref().map(Vec::len)
                );
            }
        }
    }

    #[tokio::test]
    async fn a_database_that_the_server_cannot_copy_is_a_storage_error() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let session = server.open_session("check");
        std::fs::remove_file(dir.path().join("test.db")).unwrap();

        let response = server.handle(session, Request::SqliteIntegrityCheck).await;

        // An injected IO error stops the copy as a file that is not there
        // does. Thus only the check after the faults reports it.
        let Response::Failed(error) = response else {
            panic!("the check gave {response:?}");
        };
        assert_eq!(error.kind, ErrorKind::Storage, "{error:?}");
    }

    #[tokio::test]
    async fn the_sqlite_check_reports_damage_in_the_bytes_of_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, false).await;
        let session = server.open_session("check");
        run(
            &server,
            session,
            "INSERT INTO t (value) SELECT value FROM generate_series(1, 2000)",
        )
        .await
        .unwrap();
        // A checkpoint in this mode removes the frames of the WAL, so the
        // file of the database has all the pages.
        run(&server, session, "PRAGMA wal_checkpoint(TRUNCATE)")
            .await
            .unwrap();
        let response = server.handle(session, Request::Reopen).await;
        assert!(matches!(response, Response::Done), "{response:?}");

        // Fill each page after the first two pages with bytes that are not a
        // page of a database.
        let db_file = dir.path().join("test.db");
        let mut bytes = std::fs::read(&db_file).unwrap();
        assert!(bytes.len() > 4 * 4096, "{} bytes", bytes.len());
        bytes[2 * 4096..].fill(0xAB);
        std::fs::write(&db_file, bytes).unwrap();

        let response = server.handle(session, Request::SqliteIntegrityCheck).await;

        assert!(
            matches!(response, Response::CheckFailed(_) | Response::Failed(_)),
            "{response:?}"
        );
        if let Response::Failed(error) = &response {
            assert_eq!(error.kind, ErrorKind::Other, "{error:?}");
        }
        let sql_log = std::fs::read_to_string(dir.path().join("test.db.sql")).unwrap();
        assert!(
            sql_log.contains("-- SQLite: PRAGMA integrity_check of a copy"),
            "{sql_log}"
        );
    }

    #[tokio::test]
    async fn a_new_server_continues_with_the_database_of_an_earlier_server() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::Concurrent, None, true).await;
        let session = server.open_session("writer");
        run(&server, session, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();
        // A real server process stops without a close. The test must release
        // the database, because the two servers are in one process.
        let response = server.handle(session, Request::Reopen).await;
        assert!(matches!(response, Response::Done), "{response:?}");
        server.close_session(session).await;
        let db_file = server.db_file.clone();
        server.gate.write().await.close();
        drop(server);

        let server = Server::new(db_file, true).unwrap();
        let session = server.open_session("reader");
        let Response::Workload(workload) = server.handle(session, Request::Describe).await else {
            panic!("the new server has the workload of the earlier server");
        };
        assert_eq!(workload.tx_mode, TxMode::Concurrent);
        assert_eq!(
            values(&server, session).await,
            vec![vec![Value::Integer(1)]]
        );
        // The two processes number their sessions and their connections
        // from 0. The log shows where the lines of each process start.
        let sql_log = std::fs::read_to_string(dir.path().join("test.db.sql")).unwrap();
        let starts = sql_log.matches("-- the server process starts;").count();
        assert_eq!(starts, 2, "{sql_log}");
    }

    #[tokio::test]
    async fn a_new_server_makes_a_memory_database_again() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, Some("memory"), true).await;
        let session = server.open_session("writer");
        run(&server, session, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();
        server.close_session(session).await;
        let db_file = server.db_file.clone();
        server.gate.write().await.close();
        drop(server);

        // The rows were in the memory of the first server. The new server
        // has the table again, so the test commands continue to work.
        let server = Server::new(db_file, true).unwrap();
        let session = server.open_session("reader");
        assert_eq!(values(&server, session).await, Vec::<Vec<Value>>::new());
        run(&server, session, "INSERT INTO t (value) VALUES (2)")
            .await
            .unwrap();
        assert_eq!(
            values(&server, session).await,
            vec![vec![Value::Integer(2)]]
        );
    }

    #[tokio::test]
    async fn a_request_does_not_stop_a_server_that_started_a_short_time_ago() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, true).await;
        let session = server.open_session("crash");

        // This server started some milliseconds ago. A server that accepts
        // the request stops its process, which is the process of this test.
        let request = Request::Crash {
            min_uptime_secs: 3600,
        };
        let response = server.handle(session, request).await;
        assert!(matches!(response, Response::Done), "{response:?}");
        run(&server, session, "INSERT INTO t (value) VALUES (1)")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_setup_that_the_server_cannot_save_fails() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        block_the_save_of_the_setup(&db_file);
        let server = Server::new(db_file, true).unwrap();
        let session = server.open_session("setup");

        let request = Request::Setup(setup_of_table(TxMode::SQLite, None));
        let response = server.handle(session, request).await;
        let Response::Failed(error) = response else {
            panic!("the setup gave {response:?}");
        };
        assert_eq!(error.kind, ErrorKind::Storage);
        // A new server process finds no database, and this process agrees.
        let response = server.handle(session, Request::Describe).await;
        assert!(matches!(response, Response::NotSetUp), "{response:?}");
    }

    #[tokio::test]
    async fn a_mode_switch_that_the_server_cannot_save_fails() {
        let dir = tempfile::tempdir().unwrap();
        let server = server_with_table(dir.path(), TxMode::SQLite, None, true).await;
        let session = server.open_session("switch");
        block_the_save_of_the_setup(&server.db_file);

        let request = Request::SwitchMode {
            tx_mode: TxMode::Concurrent,
            vfs: None,
        };
        let response = server.handle(session, request).await;
        let Response::Failed(error) = response else {
            panic!("the mode switch gave {response:?}");
        };
        assert_eq!(error.kind, ErrorKind::Storage);
        // A new server process continues with the old mode, and this process
        // agrees.
        assert_eq!(
            run(&server, session, "PRAGMA journal_mode").await.unwrap(),
            vec![vec![Value::Text("wal".to_string())]]
        );
    }

    #[test]
    fn a_server_does_not_start_if_it_cannot_read_a_saved_setup() {
        let dir = tempfile::tempdir().unwrap();
        let db_file = dir.path().join("test.db").to_str().unwrap().to_string();
        let setup_file = super::setup_path(&db_file);

        // A server that starts without the database of the earlier process
        // hides that database from the checks.
        std::fs::write(&setup_file, "not a setup").unwrap();
        assert!(Server::new(db_file.clone(), true).is_err());
        std::fs::remove_file(&setup_file).unwrap();
        std::fs::create_dir(&setup_file).unwrap();
        assert!(Server::new(db_file.clone(), true).is_err());

        std::fs::remove_dir(&setup_file).unwrap();
        assert!(Server::new(db_file, true).is_ok());
    }

    #[tokio::test]
    async fn a_server_that_is_not_durable_starts_without_a_database() {
        let dir = tempfile::tempdir().unwrap();
        // The first server saves its setup, so the second server has a
        // setup that it must not read.
        let server = server_with_table(dir.path(), TxMode::SQLite, None, true).await;
        let db_file = server.db_file.clone();
        assert!(super::setup_path(&db_file).exists());
        server.gate.write().await.close();
        drop(server);

        let server = Server::new(db_file, false).unwrap();
        let session = server.open_session("reader");
        let response = server.handle(session, Request::Describe).await;
        assert!(matches!(response, Response::NotSetUp), "{response:?}");
    }

    /// Give the numbers of the connections that the server keeps.
    async fn kept_connections(server: &Server) -> Vec<u64> {
        let store = server.gate.read().await;
        let kept = store.kept.lock().unwrap();
        kept.iter().map(|conn| conn.number).collect()
    }

    async fn cache_size(server: &Server, session: SessionId) -> i64 {
        let rows = run(server, session, "PRAGMA cache_size").await.unwrap();
        match rows.as_slice() {
            [row] => row[0].as_integer().unwrap(),
            rows => panic!("the cache size has the rows {rows:?}"),
        }
    }

    async fn values(server: &Server, session: SessionId) -> Vec<Vec<Value>> {
        run(server, session, "SELECT value FROM t ORDER BY value")
            .await
            .unwrap()
    }

    /// Run a statement and give its rows, or the kind of its error.
    async fn run(
        server: &Server,
        session: SessionId,
        sql: &str,
    ) -> Result<Vec<Vec<Value>>, ErrorKind> {
        let request = Request::Statement {
            sql: sql.to_string(),
            fetch: true,
            check: None,
        };
        match server.handle(session, request).await {
            Response::Statement(outcome) => outcome.result.map_err(|error| error.kind),
            response => panic!("a statement gave {response:?}"),
        }
    }

    /// Give the contents of the database file, of its WAL and of its MVCC
    /// log. A file that is not there has no contents.
    fn database_files(dir: &Path) -> Vec<(&'static str, Option<Vec<u8>>)> {
        ["test.db", "test.db-wal", "test.db-log"]
            .into_iter()
            .map(|name| (name, std::fs::read(dir.join(name)).ok()))
            .collect()
    }

    /// Make a server that has a database with the table `t`.
    async fn server_with_table(
        dir: &Path,
        tx_mode: TxMode,
        vfs: Option<&str>,
        durable: bool,
    ) -> Arc<Server> {
        let db_file = dir.join("test.db").to_str().unwrap().to_string();
        let server = Server::new(db_file, durable).unwrap();
        let session = server.open_session("setup");
        let request = Request::Setup(setup_of_table(tx_mode, vfs));
        let response = server.handle(session, request).await;
        assert!(matches!(response, Response::Done), "{response:?}");
        server.close_session(session).await;
        server
    }

    fn setup_of_table(tx_mode: TxMode, vfs: Option<&str>) -> Setup {
        Setup {
            workload: Workload {
                tx_mode,
                vfs: vfs.map(str::to_string),
                schema: Arc::new(Schema::Tables(Vec::new())),
                busy_timeout_ms: 1000,
            },
            page_size: Some(4096),
            ddl: vec!["CREATE TABLE t (id INTEGER PRIMARY KEY, value INTEGER)".to_string()],
        }
    }

    /// Make each later save of the setup fail. The server writes the setup
    /// to a temporary file first, and a directory has the name of that file.
    fn block_the_save_of_the_setup(db_file: &str) {
        std::fs::create_dir(super::setup_path(db_file).with_extension("json.tmp")).unwrap();
    }
}
