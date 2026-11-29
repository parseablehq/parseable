//! A minimal HTTP/1.1 server for tests that need a real socket on the other
//! side of an HTTP client: an identity provider, another cluster node.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

pub(crate) struct TestServer {
    /// `http://127.0.0.1:<port>/`
    pub base_url: String,
    connections: Arc<AtomicUsize>,
}

impl TestServer {
    /// Connections accepted so far: any request to the server opens one.
    pub fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }
}

/// Answers each request with the status and body `respond` gives for its
/// path, or closes the connection unanswered on `None`. It serves until the
/// test's runtime ends.
pub(crate) async fn serve<F>(respond: F) -> TestServer
where
    F: Fn(&str) -> Option<(u16, String)> + Send + Sync + 'static,
{
    serve_with_base(move |_, path| respond(path)).await
}

/// Like [`serve`], for answers that need the server's own base URL.
pub(crate) async fn serve_with_base<F>(respond: F) -> TestServer
where
    F: Fn(&str, &str) -> Option<(u16, String)> + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let server = TestServer {
        base_url: base_url.clone(),
        connections: connections.clone(),
    };
    let respond = Arc::new(respond);
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            connections.fetch_add(1, Ordering::SeqCst);
            let respond = respond.clone();
            let base_url = base_url.clone();
            tokio::spawn(async move {
                let mut request = Vec::new();
                let mut buffer = [0u8; 1024];
                while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                    match socket.read(&mut buffer).await {
                        Ok(0) | Err(_) => return,
                        Ok(read) => request.extend_from_slice(&buffer[..read]),
                    }
                }
                let head = String::from_utf8_lossy(&request);
                let path = head.split_whitespace().nth(1).unwrap_or("/");
                let Some((status, body)) = respond(&base_url, path) else {
                    return;
                };
                let response = format!(
                    "HTTP/1.1 {status} Test\r\ncontent-type: application/json\r\n\
                     content-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    server
}

/// Sends `response` as it is to whatever arrives, then closes: for answers no
/// well-behaved server gives, such as plain HTTP to a TLS hello or a body
/// shorter than announced.
pub(crate) async fn serve_raw(response: &'static str) -> TestServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}/", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let server = TestServer {
        base_url,
        connections: connections.clone(),
    };
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            connections.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                // Wait for the client to speak first, whatever it says.
                let mut buffer = [0u8; 4096];
                if matches!(socket.read(&mut buffer).await, Ok(0) | Err(_)) {
                    return;
                }
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    server
}
