use std::{
    env,
    io::{Read, Write},
    net::{SocketAddr, TcpListener},
    process::Command,
    thread::{self, JoinHandle},
};

fn txwatch_bin() -> Command {
    Command::new(env!("CARGO_BIN_EXE_txwatch"))
}

fn spawn_http_response(status: &'static str) -> (SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("failed to bind test listener");
    let addr = listener.local_addr().expect("failed to get test listener address");
    let server = thread::spawn(move || {
        let (mut socket, _) = listener.accept().expect("failed to accept healthcheck");
        let mut request = [0; 512];
        let _ = socket.read(&mut request);
        write!(
            socket,
            "HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
        .expect("failed to write test response");
    });
    (addr, server)
}

#[test]
fn healthcheck_succeeds_when_metrics_and_stream_respond() {
    let (metrics_addr, metrics_server) = spawn_http_response("200 OK");
    let (stream_addr, stream_server) = spawn_http_response("200 OK");

    let output = txwatch_bin()
        .args([
            "healthcheck",
            "--metrics-addr",
            &metrics_addr.to_string(),
            "--stream-addr",
            &stream_addr.to_string(),
        ])
        .output()
        .expect("failed to run healthcheck");

    metrics_server.join().expect("metrics test server panicked");
    stream_server.join().expect("stream test server panicked");
    assert!(
        output.status.success(),
        "healthy local endpoints should pass: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn healthcheck_fails_and_names_an_unhealthy_endpoint() {
    let (metrics_addr, metrics_server) = spawn_http_response("503 Service Unavailable");

    let output = txwatch_bin()
        .args(["healthcheck", "--metrics-addr", &metrics_addr.to_string()])
        .output()
        .expect("failed to run healthcheck");

    metrics_server.join().expect("metrics test server panicked");
    assert_eq!(output.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("/metrics"),
        "failure should identify /metrics: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn healthcheck_accepts_an_authenticated_stream_endpoint() {
    let (stream_addr, stream_server) = spawn_http_response("401 Unauthorized");

    let output = txwatch_bin()
        .args(["healthcheck", "--stream-addr", &stream_addr.to_string()])
        .output()
        .expect("failed to run healthcheck");

    stream_server.join().expect("stream test server panicked");
    assert!(
        output.status.success(),
        "an auth challenge confirms the stream endpoint is answering: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn healthcheck_rejects_non_loopback_addresses_before_connecting() {
    let output = txwatch_bin()
        .args(["healthcheck", "--stream-addr", "192.0.2.1:8080"])
        .output()
        .expect("failed to run healthcheck");

    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("/stream"), "{stderr}");
    assert!(stderr.contains("loopback"), "{stderr}");
}
