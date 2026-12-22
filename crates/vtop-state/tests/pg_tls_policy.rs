//! Which address the PostgreSQL TLS policy judges.
//!
//! A connection to a loopback address or a Unix socket may be plaintext;
//! every other one needs `sslmode=verify-full`. sqlx does not always dial the
//! host a URL names: `hostaddr` (or `PGHOSTADDR`) replaces it, and a socket
//! directory replaces both. So the policy has to judge the address sqlx will
//! dial, and these tests give it each parameter and variable that decides it.
//!
//! The remote addresses are from the documentation ranges (192.0.2.0/24,
//! 2001:db8::/32), where nothing answers: a connect that gets past the policy
//! fails on its deadline, with another message. The local cases listen, and
//! check that the connection arrived.
//!
//! No database is involved. Build with `--features postgres`.

use std::net::TcpListener;
use std::process::Command;
use std::time::Duration;

const DEADLINE: Duration = Duration::from_secs(1);
/// In every refusal for a connection that needs verified TLS.
const REFUSED: &str = "sslmode=verify-full";

/// Connect and return why it failed. No case here has a real server, so every
/// connect fails; the message says whether the policy refused it.
async fn failure(url: &str) -> String {
    match vtop_state::connect_state_store_with_deadline(url, DEADLINE).await {
        Ok(_) => panic!("{url}: there is no server to connect to"),
        Err(e) => e.to_string(),
    }
}

/// A loopback listener and its port. A connection waits in its backlog, so
/// [`arrived`] can look for it after the connect has given up.
fn listener() -> (TcpListener, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    (listener, port)
}

fn arrived(listener: &TcpListener) -> bool {
    listener.accept().is_ok()
}

/// Run one connect in a process of its own with `env` set, because the
/// environment is shared by every test in this one, and return its failure.
fn failure_with_env(url: &str, env: &[(&str, &str)]) -> String {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "child_process_connect", "--nocapture"])
        .env_remove("PGHOST")
        .env_remove("PGHOSTADDR")
        .env_remove("PGSSLMODE")
        .env("VTOP_TEST_CHILD_URL", url);
    for (name, value) in env {
        command.env(name, value);
    }
    let output = command.output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(output.status.success(), "{url} {env:?}: {stdout}");
    stdout
        .split_once("child failure: ")
        .unwrap_or_else(|| panic!("{url} {env:?}: the child reported nothing: {stdout}"))
        .1
        .lines()
        .next()
        .unwrap_or_default()
        .to_owned()
}

/// Not a test of its own: [`failure_with_env`] runs it in a new process.
#[tokio::test]
async fn child_process_connect() {
    if let Ok(url) = std::env::var("VTOP_TEST_CHILD_URL") {
        println!("child failure: {}", failure(&url).await);
    }
}

#[tokio::test]
async fn a_remote_hostaddr_is_refused_whatever_loopback_host_the_url_names() {
    for (url, address) in [
        (
            "postgres://vtop:secret@localhost/vtop?hostaddr=192.0.2.1&sslmode=disable",
            "192.0.2.1",
        ),
        (
            "postgres://vtop:secret@127.0.0.1/vtop?hostaddr=192.0.2.1&sslmode=require",
            "192.0.2.1",
        ),
        (
            "postgres://vtop:secret@[::1]/vtop?hostaddr=2001:db8::1&sslmode=verify-ca",
            "2001:db8::1",
        ),
        // No sslmode is `prefer`, which falls back to plaintext.
        (
            "postgres://vtop:secret@localhost/vtop?hostaddr=192.0.2.1",
            "192.0.2.1",
        ),
        // The last one counts.
        (
            "postgres://vtop:secret@localhost/vtop?hostaddr=127.0.0.1&hostaddr=192.0.2.1&sslmode=disable",
            "192.0.2.1",
        ),
    ] {
        let message = failure(url).await;
        for part in [REFUSED, "hostaddr", "PGHOSTADDR", address] {
            assert!(message.contains(part), "{url}: no {part:?} in: {message}");
        }
        assert!(!message.contains("secret"), "{message}");
    }
}

#[test]
fn a_remote_pghostaddr_is_refused_whatever_loopback_host_the_url_names() {
    let message = failure_with_env(
        "postgres://vtop:secret@localhost/vtop?sslmode=disable",
        &[("PGHOSTADDR", "192.0.2.1")],
    );
    for part in [REFUSED, "PGHOSTADDR", "192.0.2.1"] {
        assert!(message.contains(part), "no {part:?} in: {message}");
    }
}

#[test]
fn a_hostaddr_in_the_url_wins_over_pghostaddr() {
    let refused = failure_with_env(
        "postgres://vtop:secret@localhost/vtop?hostaddr=192.0.2.1&sslmode=disable",
        &[("PGHOSTADDR", "127.0.0.1")],
    );
    assert!(refused.contains(REFUSED), "{refused}");

    let (listener, port) = listener();
    let allowed = failure_with_env(
        &format!("postgres://vtop:secret@localhost:{port}/vtop?hostaddr=127.0.0.1&sslmode=disable"),
        &[("PGHOSTADDR", "192.0.2.1")],
    );
    assert!(!allowed.contains(REFUSED), "{allowed}");
    assert!(arrived(&listener), "nothing dialed 127.0.0.1: {allowed}");
}

/// The host itself, from the `host` parameter or `PGHOST`.
#[tokio::test]
async fn a_remote_host_from_the_query_or_pghost_is_refused() {
    let message =
        failure("postgres://vtop:secret@localhost/vtop?host=192.0.2.1&sslmode=disable").await;
    assert!(message.contains(REFUSED), "{message}");

    let message = failure_with_env(
        "postgres:///vtop?sslmode=disable",
        &[("PGHOST", "192.0.2.1")],
    );
    assert!(message.contains(REFUSED), "{message}");
}

/// A loopback `hostaddr` does not turn a URL that names another host into a
/// local one. The policy has always refused this; judging the address only
/// adds refusals.
#[tokio::test]
async fn a_loopback_hostaddr_does_not_excuse_a_remote_host() {
    let (listener, port) = listener();
    let message = failure(&format!(
        "postgres://vtop:secret@db.vtop.test:{port}/vtop?hostaddr=127.0.0.1&sslmode=disable"
    ))
    .await;
    assert!(message.contains(REFUSED), "{message}");
    assert!(!arrived(&listener), "the refused connection was opened");
}

#[tokio::test]
async fn loopback_stays_allowed_with_and_without_a_loopback_hostaddr() {
    for query in ["sslmode=disable", "hostaddr=127.0.0.1&sslmode=disable"] {
        let (listener, port) = listener();
        let message = failure(&format!(
            "postgres://vtop:secret@127.0.0.1:{port}/vtop?{query}"
        ))
        .await;
        assert!(!message.contains(REFUSED), "{query}: {message}");
        assert!(
            arrived(&listener),
            "{query}: nothing dialed 127.0.0.1: {message}"
        );
    }
}

/// sqlx ignores `hostaddr` when it has a socket directory, so the connection
/// is local whatever address is named beside it.
#[cfg(unix)]
#[tokio::test]
async fn a_unix_socket_stays_allowed_beside_a_remote_hostaddr() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let listener =
        std::os::unix::net::UnixListener::bind(dir.path().join(".s.PGSQL.5432")).unwrap();
    listener.set_nonblocking(true).unwrap();

    let in_authority = format!(
        "postgres://vtop:secret@{}:5432/vtop?hostaddr=192.0.2.1&sslmode=disable",
        path.replace('/', "%2F")
    );
    let in_query = format!(
        "postgres://vtop:secret@localhost:5432/vtop?host={path}&hostaddr=192.0.2.1&sslmode=disable"
    );
    for url in [in_authority, in_query] {
        let message = failure(&url).await;
        assert!(!message.contains(REFUSED), "{url}: {message}");
        assert!(listener.accept().is_ok(), "{url}: not dialed: {message}");
    }

    let message = failure_with_env(
        "postgres:///vtop?sslmode=disable",
        &[
            ("PGHOST", path),
            ("PGHOSTADDR", "192.0.2.1"),
            ("PGPORT", "5432"),
        ],
    );
    assert!(!message.contains(REFUSED), "PGHOST={path}: {message}");
    assert!(listener.accept().is_ok(), "PGHOST={path}: not dialed");
}
