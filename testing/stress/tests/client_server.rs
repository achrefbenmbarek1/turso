//! Runs the stress server and the test commands as processes, as the
//! containers of Antithesis do.
#![cfg(not(shuttle))]

use std::io::Read;
use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

const TURSO_STRESS: &str = env!("CARGO_BIN_EXE_turso_stress");

/// A server process. The test stops the process when it drops this value.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        // The process can be gone already.
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn the_test_commands_run_on_a_server_process_that_stops_and_starts_again() {
    let dir = tempfile::tempdir().unwrap();
    // The server makes the directory of the database.
    let db_file = dir.path().join("data").join("stress.db");
    let address = free_address();
    let mut server = start_server(&db_file, &address);

    // A command that runs before the setup has nothing to do.
    let early = run(&address, &["query"]);
    assert!(early.contains("the server has no database"), "{early}");
    // A timeline without a database tests nothing, so its check must not
    // look like a check that found no problem.
    let check = client(&address, &["eventually-check"]).output().unwrap();
    assert!(!check.status.success(), "{}", stdout(&check));
    let stderr = String::from_utf8_lossy(&check.stderr);
    assert!(stderr.contains("found no database"), "{stderr}");

    run(&address, &["setup", "--tx-mode", "concurrent"]);
    for command in [
        "query",
        "interactive-transaction",
        "read-transaction",
        "hot-rows",
        "large-values",
        "savepoints",
        "checkpoint",
        "integrity-check",
        "reopen",
        "sqlite-integrity-check",
    ] {
        let output = run(&address, &[command]);
        assert!(output.contains(": done"), "{command}: {output}");
    }

    // The command does not stop a server process that is too young. Each
    // new server process writes the catalog of its assertions to the output
    // of Antithesis, so the script of the command sets a minimum age.
    let output = run(&address, &["crash-server", "--min-uptime", "3600"]);
    assert!(output.contains(": done"), "{output}");
    assert!(
        server.0.try_wait().unwrap().is_none(),
        "the server continues"
    );

    // The command stops the server, then it waits for a new server and makes
    // sure that the database has no damage.
    let crash = client(&address, &["crash-server"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let status = server.0.wait().unwrap();
    assert_eq!(status.code(), Some(1), "the server stops on request");
    server = start_server(&db_file, &address);
    let crash = crash.wait_with_output().unwrap();
    assert!(crash.status.success(), "{}", stdout(&crash));
    assert!(stdout(&crash).contains(": done"), "{}", stdout(&crash));

    // The new server continues with the database and the mode of the first
    // server. A second setup changes only the mode.
    run(&address, &["interactive-transaction"]);
    run(&address, &["setup", "--tx-mode", "sqlite"]);
    run(&address, &["interactive-transaction"]);
    let check = run(&address, &["eventually-check"]);
    assert!(check.contains("stress_transaction_finished"), "{check}");

    let sql_log = std::fs::read_to_string(format!("{}.sql", db_file.display())).unwrap();
    // The server changes the journal mode of the database one time for each
    // setup, and not after a start. The check of SQLite changes the mode of
    // its copy, and not the mode of the database.
    let mode_changes = |mode: &str, session: &str| {
        let line = format!("PRAGMA journal_mode = {mode}; -- [session:{session}] OK");
        sql_log.matches(&line).count()
    };
    assert_eq!(mode_changes("mvcc", "server"), 1, "{sql_log}");
    assert_eq!(mode_changes("wal", "server"), 1, "{sql_log}");
    assert_eq!(mode_changes("wal", "copy"), 1, "{sql_log}");
    assert!(
        sql_log.contains("-- SQLite: PRAGMA integrity_check"),
        "{sql_log}"
    );
    drop(server);
}

#[test]
fn a_server_process_makes_a_memory_database_again_after_a_stop() {
    let dir = tempfile::tempdir().unwrap();
    let db_file = dir.path().join("stress.db");
    let address = free_address();
    let server = start_server(&db_file, &address);
    run(&address, &["setup", "--vfs", "memory_yield"]);
    let output = run(&address, &["interactive-transaction"]);
    assert!(output.contains(": done"), "{output}");

    // The database was in the memory of the process that stops here.
    drop(server);
    let server = start_server(&db_file, &address);

    // The new process has the tables again. Thus the commands continue to
    // work, and the check after the faults has a database.
    let output = run(&address, &["interactive-transaction"]);
    assert!(output.contains(": done"), "{output}");
    let check = run(&address, &["eventually-check"]);
    assert!(check.contains(": done"), "{check}");
    drop(server);
}

#[test]
fn only_the_commands_that_need_the_server_fail_without_it() {
    let address = free_address();
    let timeout = ["--connect-timeout", "1"];

    // A fault can stop the server while the parallel commands run, and that
    // is not a failure of the test.
    let query = client(&address, &timeout).arg("query").output().unwrap();
    assert!(query.status.success(), "{}", stdout(&query));
    assert!(stdout(&query).contains("stopped"), "{}", stdout(&query));

    // The container waits for the server with a ping. A timeline without a
    // setup tests nothing. After the faults stop, the server must answer.
    for command in ["ping", "setup", "eventually-check"] {
        let output = client(&address, &timeout).arg(command).output().unwrap();
        assert!(!output.status.success(), "{command}: {}", stdout(&output));
    }
}

/// The restart loop of the server container. Each start of a server that
/// opens the database writes about 0.5 MB to the output of Antithesis, so a
/// server that stops again and again must start less and less often.
#[cfg(unix)]
#[test]
fn the_restart_loop_waits_longer_after_each_short_run_of_the_server() {
    // This server is a function of the shell of the loop, so it can change
    // the clock of the shell. Each run stops immediately. Run 8 looks like a
    // run of 20 s, and the runs 9 to 16 look like runs of 30 s.
    let server = "runs=0
        server() {
            runs=$(( runs + 1 ))
            if (( runs == 8 )); then SECONDS=$(( SECONDS + 20 )); fi
            if (( runs >= 9 && runs <= 16 )); then SECONDS=$(( SECONDS + 30 )); fi
            return 1
        }";

    let pauses = run_restart_loop(Path::new("."), server, &["server"], 17);

    // The pause doubles to its upper limit after each short run, and a run
    // of 20 s is a short run. The pause halves to its lower limit after each
    // run of 30 s.
    let expected = [
        "0.400", "0.800", "1.600", "3.200", "6.400", "12.800", "25.600", "25.600", "12.800",
        "6.400", "3.200", "1.600", "0.800", "0.400", "0.200", "0.200", "0.400",
    ];
    assert_eq!(pauses, expected);
}

/// A server process that stops on a signal such as SIGSEGV reports nothing,
/// and a test command sees only that its connection ends. Thus the restart
/// loop gives the exit status to the next server process, which reports it.
#[cfg(unix)]
#[test]
fn the_restart_loop_gives_the_exit_status_to_the_next_server_process() {
    let dir = tempfile::tempdir().unwrap();
    let statuses = dir.path().join("statuses");
    // This command is a server that records the status that it gets. A
    // shell gives the status 139 to a process that SIGSEGV stopped.
    let server = format!(
        "echo \"${{TURSO_STRESS_EARLIER_STATUS:-none}}\" >> '{}'; exit 139",
        statuses.display()
    );
    let mut restart_loop = Command::new("bash")
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/docker-server.sh"))
        .args(["bash", "-c", &server])
        .env_remove("TURSO_STRESS_EARLIER_STATUS")
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    // The second start comes after a pause of 0.4 s.
    let deadline = Instant::now() + Duration::from_secs(10);
    let recorded = loop {
        let recorded = std::fs::read_to_string(&statuses).unwrap_or_default();
        if recorded.lines().count() >= 2 || Instant::now() >= deadline {
            break recorded;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    restart_loop.kill().unwrap();
    restart_loop.wait().unwrap();

    let recorded: Vec<&str> = recorded.lines().take(2).collect();
    assert_eq!(recorded, ["none", "139"]);
}

#[test]
fn a_server_process_reports_the_process_before_it_that_a_signal_stopped() {
    let dir = tempfile::tempdir().unwrap();
    // 139 is the status after SIGSEGV. 137 is the status after SIGKILL,
    // which a fault of Antithesis or the system sends.
    for (status, reports) in [("139", true), ("137", false)] {
        let address = free_address();
        let child = Command::new(TURSO_STRESS)
            .args(["server", "--listen", &address, "--db-file"])
            .arg(dir.path().join(format!("{status}.db")))
            .env("TURSO_STRESS_EARLIER_STATUS", status)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut server = Server(child);
        // The server reports before it listens.
        run(&address, &["ping"]);
        let mut pipe = server.0.stderr.take().unwrap();
        drop(server);
        let mut stderr = String::new();
        pipe.read_to_string(&mut stderr).unwrap();
        assert_eq!(
            stderr.contains("signal 11 stopped the server process before this one"),
            reports,
            "status {status}: {stderr}"
        );
    }
}

/// Run the restart loop of the server container in the directory `dir`, and
/// give the pauses that the loop asks for. `server` is the command of the
/// server, and `functions` are shell commands that run before the loop. The
/// `sleep` of the loop is a shell function that does not wait: it records
/// the pause, and it ends the loop after `pauses` pauses.
#[cfg(unix)]
fn run_restart_loop(dir: &Path, functions: &str, server: &[&str], pauses: usize) -> Vec<String> {
    let script = format!(
        "{functions}
        pauses=()
        sleep() {{
            pauses+=(\"$1\")
            if (( ${{#pauses[@]}} == {pauses} )); then
                printf '%s\\n' \"${{pauses[@]}}\" >&2
                exit 0
            fi
        }}
        . \"$0\" \"$@\""
    );
    let output = Command::new("bash")
        .current_dir(dir)
        .args(["-c", &script])
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/docker-server.sh"))
        .args(server)
        .env_remove("TURSO_STRESS_EARLIER_STATUS")
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{}{stderr}", stdout(&output));
    stderr.lines().map(str::to_string).collect()
}

fn start_server(db_file: &Path, address: &str) -> Server {
    let child = Command::new(TURSO_STRESS)
        .args(["server", "--listen", address, "--db-file"])
        .arg(db_file)
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    Server(child)
}

/// Run a test command to its end, and make sure that it does not fail.
fn run(address: &str, args: &[&str]) -> String {
    let output = client(address, args).output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(output.status.success(), "{args:?} failed: {stdout}");
    stdout
}

fn client(address: &str, args: &[&str]) -> Command {
    let mut command = Command::new(TURSO_STRESS);
    command.args(["client", "--server", address]).args(args);
    // The tests read `info` events in the output of the commands. The
    // environment of the test can have a filter that hides them.
    command.env("RUST_LOG", "info");
    command
}

/// Give an address on which no process listens.
fn free_address() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}
