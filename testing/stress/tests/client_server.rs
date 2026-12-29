//! Runs the stress server and the test commands as processes, as the
//! containers of Antithesis do.
#![cfg(not(shuttle))]

use std::io::{BufRead, BufReader, Read};
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

const TURSO_STRESS: &str = env!("CARGO_BIN_EXE_turso_stress");

/// A test waits at most this time for a process that must start or stop.
const PROCESS_LIMIT: Duration = Duration::from_secs(60);

/// With this address, the system gives a free port to the server. No other
/// process can take that port before the server has it.
const FREE_PORT: &str = "127.0.0.1:0";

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
    let (mut server, address) = start_server(&db_file, FREE_PORT);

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
    let status = wait_for_exit(&mut server.0);
    assert_eq!(status.code(), Some(1), "the server stops on request");
    // The command looks for the new server at the address of the first one.
    (server, _) = start_server(&db_file, &address);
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
    let (server, address) = start_server(&db_file, FREE_PORT);
    run(&address, &["setup", "--vfs", "memory_yield"]);
    let output = run(&address, &["interactive-transaction"]);
    assert!(output.contains(": done"), "{output}");

    // The database was in the memory of the process that stops here.
    drop(server);
    let (server, address) = start_server(&db_file, FREE_PORT);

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
    // This socket does not listen. No other process can listen on its port
    // while the test has the socket.
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind(FREE_PORT.parse().unwrap()).unwrap();
    let address = socket.local_addr().unwrap().to_string();
    let timeout = ["--connect-timeout", "1"];

    // A fault can stop the server while the parallel commands run, and that
    // is not a failure of the test.
    let query = client(&address, &timeout).arg("query").output().unwrap();
    assert!(query.status.success(), "{}", stdout(&query));
    assert!(stdout(&query).contains("stopped"), "{}", stdout(&query));

    // The container waits for the server with a ping. A timeline without a
    // setup tests nothing. After the faults stop, the server must answer:
    // the check reports a property, and that is a panic in a build without
    // the Antithesis SDK. 101 is the status of a panic.
    for (command, status) in [("ping", 1), ("setup", 1), ("eventually-check", 101)] {
        let output = client(&address, &timeout).arg(command).output().unwrap();
        let code = output.status.code();
        assert_eq!(code, Some(status), "{command}: {}", stdout(&output));
    }
}

/// A damaged database is an engine bug, and the server reports it with a
/// panic. The server process must then stop: the state of the database is
/// not known. The restart loop reads the status 101 as a panic that the
/// process reported.
#[test]
fn a_server_process_that_finds_a_damaged_database_stops_with_the_status_of_a_panic() {
    let dir = tempfile::tempdir().unwrap();
    let db_file = dir.path().join("stress.db");
    let (server, address) = start_server(&db_file, FREE_PORT);
    run(&address, &["setup", "--tx-mode", "sqlite"]);
    drop(server);
    // These bytes are not a database.
    let size = std::fs::metadata(&db_file).unwrap().len();
    std::fs::write(&db_file, vec![0xAB; size as usize]).unwrap();

    let mut command = server_command(&db_file, FREE_PORT);
    command.stderr(Stdio::piped());
    let (mut server, address) = start(command);
    // The command sees only that its connection ends, and that is not a
    // failure of the command.
    let output = run(&address, &["integrity-check"]);
    assert!(output.contains("stopped"), "{output}");

    let status = wait_for_exit(&mut server.0);
    let mut stderr = String::new();
    let mut pipe = server.0.stderr.take().unwrap();
    pipe.read_to_string(&mut stderr).unwrap();
    assert_eq!(status.code(), Some(101), "{stderr}");
    assert!(stderr.contains("engine bug"), "{stderr}");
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
    // This command is a server process that records the status that it
    // gets. A shell gives the status 139 to a process that SIGSEGV stopped.
    let server = "echo \"${TURSO_STRESS_EARLIER_STATUS:-none}\" >> statuses; exit 139";

    run_restart_loop(dir.path(), "", &["bash", "-c", server], 2);

    let statuses = std::fs::read_to_string(dir.path().join("statuses")).unwrap();
    let statuses: Vec<&str> = statuses.lines().collect();
    assert_eq!(statuses, ["none", "139"]);
}

#[test]
fn a_server_process_reports_the_process_before_it_that_a_signal_stopped() {
    let dir = tempfile::tempdir().unwrap();
    let report = "stopped the server process before this one";
    // 139 is the status after SIGSEGV. 137 is the status after SIGKILL,
    // which a fault of Antithesis or the system sends.
    for (status, reports) in [
        ("139", vec![format!("signal 11 {report}")]),
        ("137", vec![]),
    ] {
        let mut command = server_command(&dir.path().join(format!("{status}.db")), FREE_PORT);
        command
            .env("TURSO_STRESS_EARLIER_STATUS", status)
            .stderr(Stdio::piped());
        // The server reports before it listens.
        let (mut server, _) = start(command);
        let mut pipe = server.0.stderr.take().unwrap();
        drop(server);
        let mut stderr = String::new();
        pipe.read_to_string(&mut stderr).unwrap();
        let reported: Vec<&str> = stderr
            .lines()
            .filter(|line| line.contains(report))
            .collect();
        assert_eq!(reported, reports, "status {status}: {stderr}");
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

fn start_server(db_file: &Path, listen: &str) -> (Server, String) {
    start(server_command(db_file, listen))
}

fn server_command(db_file: &Path, listen: &str) -> Command {
    let mut command = Command::new(TURSO_STRESS);
    command
        .args(["server", "--listen", listen, "--db-file"])
        .arg(db_file);
    command
}

/// Start a server process, and give the address that it listens on.
fn start(mut command: Command) -> (Server, String) {
    let mut child = command.stdout(Stdio::piped()).spawn().unwrap();
    let stdout = child.stdout.take().unwrap();
    let server = Server(child);
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let mut lines = BufReader::new(stdout).lines();
        // The test is gone if it failed in the meantime.
        let _ = sender.send(lines.next());
        // The server must not wait for a reader of its output.
        lines.for_each(drop);
    });
    let line = receiver
        .recv_timeout(PROCESS_LIMIT)
        .expect("the server starts in the time limit")
        .expect("the server writes its address before it stops")
        .unwrap();
    let address = line
        .strip_prefix("the stress server listens on ")
        .unwrap_or_else(|| panic!("the first line of the server is `{line}`"));
    (server, address.to_string())
}

/// Wait until a process stops. A process that continues fails the test,
/// and the test run does not wait for it.
fn wait_for_exit(process: &mut Child) -> ExitStatus {
    let deadline = Instant::now() + PROCESS_LIMIT;
    loop {
        if let Some(status) = process.try_wait().unwrap() {
            return status;
        }
        assert!(Instant::now() < deadline, "the process does not stop");
        std::thread::sleep(Duration::from_millis(10));
    }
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

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}
