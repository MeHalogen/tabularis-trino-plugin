use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

struct Plugin(Child);

impl Plugin {
    fn spawn(stdout: Stdio) -> (Self, ChildStdin) {
        let mut child = Command::new(env!("CARGO_BIN_EXE_trino-plugin"))
            .stdin(Stdio::piped())
            .stdout(stdout)
            .spawn()
            .expect("spawn plugin");
        let input = child.stdin.take().unwrap();
        (Self(child), input)
    }

    fn exit_within(&mut self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.0.try_wait().expect("poll plugin") {
                assert!(status.success(), "plugin exited with {status}");
                return;
            }
            assert!(
                Instant::now() < deadline,
                "plugin did not exit after stdin EOF"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Plugin {
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(None)) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn request(input: &mut ChildStdin, id: u32, method: &str, params: Value) {
    writeln!(
        input,
        "{}",
        json!({"jsonrpc":"2.0","id":id,"method":method,"params":params})
    )
    .unwrap();
}

fn accept(listener: &TcpListener, timeout: Duration) -> TcpStream {
    let deadline = Instant::now() + timeout;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                return stream;
            }
            Err(err)
                if err.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < deadline =>
            {
                thread::sleep(Duration::from_millis(5));
            }
            Err(err) => panic!("expected loopback request: {err}"),
        }
    }
}

fn read_request(mut stream: &TcpStream) -> String {
    let mut lines = BufReader::new(&mut stream);
    let mut first = String::new();
    lines.read_line(&mut first).unwrap();
    loop {
        let mut line = String::new();
        if lines.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
            break;
        }
    }
    first
}

fn reply(stream: &mut TcpStream, status: &str, body: &str) {
    write!(stream, "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
}

fn coordinator() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let host = format!("http://{}", listener.local_addr().unwrap());
    (listener, host)
}

#[test]
fn idle_eof_exits_immediately() {
    let (mut plugin, input) = Plugin::spawn(Stdio::null());
    drop(input);
    plugin.exit_within(Duration::from_secs(1));
}

#[test]
fn eof_releases_query_even_when_result_get_is_stalled() {
    assert_bounded_query_eof(false);
}

#[test]
fn eof_does_not_wait_indefinitely_for_delete() {
    assert_bounded_query_eof(true);
}

fn stall_query_result(input: &mut ChildStdin, listener: &TcpListener, host: &str) -> TcpStream {
    request(
        input,
        1,
        "execute_query",
        json!({"query":"SELECT 1","params":{"host":host}}),
    );
    let mut submit = accept(listener, Duration::from_secs(3));
    assert!(read_request(&submit).starts_with("POST /v1/statement "));
    let page =
        json!({"id":"q1","nextUri":format!("{host}/v1/statement/q/1"),"stats":{"state":"RUNNING"}});
    reply(&mut submit, "200 OK", &page.to_string());
    drop(submit);
    let stalled = accept(listener, Duration::from_secs(3));
    assert!(read_request(&stalled).starts_with("GET /v1/statement/q/1 "));
    stalled
}

fn assert_bounded_query_eof(stall_delete: bool) {
    let (listener, host) = coordinator();
    let (mut plugin, mut input) = Plugin::spawn(Stdio::null());
    let _stalled = stall_query_result(&mut input, &listener, &host);
    drop(input);
    let mut cancel = accept(&listener, Duration::from_secs(3));
    assert!(read_request(&cancel).starts_with("DELETE /v1/statement/q/1 "));
    if !stall_delete {
        reply(&mut cancel, "204 No Content", "");
    }
    plugin.exit_within(Duration::from_secs(3));
}

#[test]
fn eof_is_bounded_while_metadata_is_stalled_and_work_is_queued() {
    let (listener, host) = coordinator();
    let (mut plugin, mut input) = Plugin::spawn(Stdio::null());
    let params = json!({"params":{"host":host}});
    request(&mut input, 1, "get_databases", params.clone());
    let stalled = accept(&listener, Duration::from_secs(3));
    assert!(read_request(&stalled).starts_with("POST /v1/statement "));
    request(&mut input, 2, "get_databases", params);
    drop(input);
    plugin.exit_within(Duration::from_secs(3));
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    drop(stalled);
}

#[test]
fn eof_discards_queued_metadata_after_the_in_flight_request_finishes() {
    let (listener, host) = coordinator();
    let (queued_listener, queued_host) = coordinator();
    let (mut plugin, mut input) = Plugin::spawn(Stdio::piped());
    let _stalled_get = stall_query_result(&mut input, &listener, &host);
    request(
        &mut input,
        2,
        "get_databases",
        json!({"params":{"host":host}}),
    );
    let mut metadata = accept(&listener, Duration::from_secs(3));
    assert!(read_request(&metadata).starts_with("POST /v1/statement "));
    request(
        &mut input,
        3,
        "get_databases",
        json!({"params":{"host":queued_host}}),
    );
    drop(input);

    // The EOF-triggered DELETE proves shutdown has started. Leave it unanswered
    // so the metadata worker can finish its current request during the grace period.
    let cancel = accept(&listener, Duration::from_secs(3));
    assert!(read_request(&cancel).starts_with("DELETE /v1/statement/q/1 "));
    reply(
        &mut metadata,
        "200 OK",
        &json!({"columns":[{"name":"Catalog","type":"varchar"}],"data":[["memory"]]}).to_string(),
    );
    drop(metadata);

    plugin.exit_within(Duration::from_secs(3));
    let stdout = plugin.0.stdout.take().unwrap();
    let line = BufReader::new(stdout)
        .lines()
        .next()
        .expect("in-flight metadata response")
        .unwrap();
    let response: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(response["id"], json!(2));
    assert_eq!(response["result"], json!(["memory"]));
    match queued_listener.accept() {
        Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {}
        other => panic!("queued metadata reached the coordinator after EOF: {other:?}"),
    }
}
