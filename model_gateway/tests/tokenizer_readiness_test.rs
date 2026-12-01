//! Real loopback gateway processes: slow tokenizer preparation must not withdraw
//! a serving model, either at the local REST API or at a peer's mesh import.

use std::{
    collections::HashSet,
    convert::Infallible,
    future::Future,
    io::{Cursor, Write},
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

use bytes::Bytes;
use http::{HeaderMap, Request, Response};
use http_body::Frame;
use http_body_util::StreamBody;
use prost::Message;
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use smg_grpc_client::common_proto::GetTokenizerChunk;
use smg_test_harness::grpc_harness::serve_mock_worker_with;
use tokio::sync::{Mutex, Notify};
use tonic::{body::Body, transport::Channel};
use tower::{Service, ServiceExt};
use zip::{write::SimpleFileOptions, ZipWriter};

#[path = "common/gateway_launch.rs"]
mod gateway_launch;

#[path = "tokenizer_readiness/local.rs"]
mod local;
#[path = "tokenizer_readiness/mesh.rs"]
mod mesh;

const WAIT: Duration = Duration::from_secs(60);
// Each scenario launches separate gateway processes on picked loopback ports.
// Keep the default parallel cargo test run within the same fixture budget.
static GATEWAYS: Mutex<()> = Mutex::const_new(());

struct BundleGate {
    calls: AtomicUsize,
    held: HashSet<usize>,
    released: AtomicBool,
    failing: AtomicBool,
    changed: Notify,
    bundle: Vec<u8>,
}

impl BundleGate {
    #[expect(
        clippy::unwrap_used,
        reason = "fixture ZIP and tokenizer JSON must be valid or the test fails"
    )]
    fn new(held: &[usize]) -> Arc<Self> {
        let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
        let mut vocab = serde_json::Map::new();
        vocab.insert("[UNK]".into(), json!(0));
        for index in 1..4096 {
            vocab.insert(format!("t{index}"), json!(index));
        }
        let tokenizer = json!({"version":"1.0","truncation":null,"padding":null,
            "added_tokens":[],"normalizer":null,"pre_tokenizer":{"type":"Whitespace"},
            "post_processor":null,"decoder":null,
            "model":{"type":"WordLevel","vocab":vocab,"unk_token":"[UNK]"}});
        for (name, data) in [
            ("tokenizer.json", tokenizer),
            (
                "tokenizer_config.json",
                json!({"chat_template":"{% for message in messages %}{{ message['content'] }}{% endfor %}"}),
            ),
        ] {
            writer
                .start_file(name, SimpleFileOptions::default())
                .unwrap();
            writer.write_all(data.to_string().as_bytes()).unwrap();
        }
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            held: held.iter().copied().collect(),
            released: AtomicBool::new(false),
            failing: AtomicBool::new(false),
            changed: Notify::new(),
            bundle: writer.finish().unwrap().into_inner(),
        })
    }

    fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        self.changed.notify_waiters();
    }

    async fn wait_for_calls(&self, count: usize) {
        let started = Instant::now();
        while self.calls.load(Ordering::SeqCst) < count {
            assert!(started.elapsed() < WAIT, "GetTokenizer was never reached");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

#[derive(Clone)]
struct BundleProxy {
    channel: Channel,
    gate: Arc<BundleGate>,
}

#[expect(
    clippy::unwrap_used,
    reason = "mock response constants must form valid gRPC headers and frames"
)]
fn grpc_body(message: Option<Vec<u8>>, status: &'static str) -> Response<Body> {
    let mut frames = Vec::new();
    if let Some(message) = message {
        let mut framed = vec![0];
        framed.extend_from_slice(&(message.len() as u32).to_be_bytes());
        framed.extend(message);
        frames.push(Ok::<_, Infallible>(Frame::data(Bytes::from(framed))));
    }
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", status.parse().unwrap());
    frames.push(Ok(Frame::trailers(trailers)));
    Response::builder()
        .header("content-type", "application/grpc")
        .body(Body::new(StreamBody::new(futures::stream::iter(frames))))
        .unwrap()
}

impl Service<Request<Body>> for BundleProxy {
    type Response = Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let mut channel = self.channel.clone();
        let gate = Arc::clone(&self.gate);
        Box::pin(async move {
            if !request.uri().path().ends_with("/GetTokenizer") {
                return Ok(match channel.ready().await {
                    Ok(channel) => channel
                        .call(request)
                        .await
                        .unwrap_or_else(|_| grpc_body(None, "14")),
                    Err(_) => grpc_body(None, "14"),
                });
            }
            let call = gate.calls.fetch_add(1, Ordering::SeqCst) + 1;
            while gate.held.contains(&call) {
                let changed = gate.changed.notified();
                if gate.released.load(Ordering::SeqCst) {
                    break;
                }
                changed.await;
            }
            if gate.failing.load(Ordering::SeqCst) {
                return Ok(grpc_body(None, "14"));
            }
            let chunk = GetTokenizerChunk {
                data: gate.bundle.clone(),
                sha256: Sha256::digest(&gate.bundle)
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect(),
            };
            Ok(grpc_body(Some(chunk.encode_to_vec()), "0"))
        })
    }
}

#[expect(
    clippy::unwrap_used,
    reason = "loopback backend and proxy startup failures must fail the test"
)]
async fn worker(model: &'static str, held: &[usize]) -> (String, Arc<BundleGate>) {
    let port = serve_mock_worker_with(|port| mock_worker::config::Config {
        http_count: 0,
        grpc_base_port: port,
        grpc_count: 1,
        grpc_wire: mock_worker::config::SchedulerWire::Sglang,
        model_id: model.to_owned(),
        tokenizer_path: format!("s3://readiness-fixture/{model}"),
        gen_delay: Duration::ZERO,
        output_tokens: 3,
        realistic: false,
        ..Default::default()
    })
    .await;
    let channel = Channel::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let gate = BundleGate::new(held);
    let service = BundleProxy {
        channel,
        gate: Arc::clone(&gate),
    };
    let router = axum::Router::new().fallback_service(tower::service_fn(
        move |request: Request<axum::body::Body>| service.clone().oneshot(request.map(Body::new)),
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    #[expect(
        clippy::disallowed_methods,
        reason = "loopback fixture runs for the test runtime lifetime"
    )]
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (format!("grpc://{address}"), gate)
}

struct Gateway {
    process: gateway_launch::Gateway,
    client: Client,
    http: String,
    mesh_port: u16,
    hub_calls: Arc<AtomicUsize>,
    hub_task: tokio::task::JoinHandle<()>,
    _directory: tempfile::TempDir,
}

impl Drop for Gateway {
    fn drop(&mut self) {
        self.hub_task.abort();
    }
}

impl Gateway {
    #[expect(
        clippy::unwrap_used,
        reason = "loopback gateway fixture startup failures must fail the test"
    )]
    async fn start(mesh: Option<(&str, Option<u16>)>, wait_for_tokenizer: bool) -> Self {
        let client = smg::server::http_client_builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let hub_calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&hub_calls);
        let hub = axum::Router::new().fallback(move || {
            let counter = Arc::clone(&counter);
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                StatusCode::NOT_FOUND
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hub_url = format!("http://{}", listener.local_addr().unwrap());
        #[expect(
            clippy::disallowed_methods,
            reason = "loopback fixture handle is retained and aborted by Gateway::drop"
        )]
        let hub_task = tokio::spawn(async move {
            axum::serve(listener, hub).await.unwrap();
        });
        let directory = tempfile::tempdir().unwrap();
        let log = directory.path().join("gateway.log");
        let mesh = mesh.map(|(name, peer)| (name.to_owned(), peer));
        let (process, port, mesh_port) = tokio::task::spawn_blocking(move || {
            let _ports = gateway_launch::serial();
            let [port, metrics_port, mesh_port] = gateway_launch::free_ports();
            let mut args = gateway_launch::base_args(port, metrics_port);
            args.extend(
                [
                    "--job-queue-concurrency",
                    "1",
                    "--disable-health-check",
                    "--drain-settle-secs",
                    "0",
                ]
                .map(str::to_owned),
            );
            if wait_for_tokenizer {
                args.push("--wait-for-tokenizer".into());
            }
            if let Some((name, peer)) = mesh {
                args.extend(
                    [
                        "--enable-mesh",
                        "--mesh-server-name",
                        &name,
                        "--mesh-host",
                        "127.0.0.1",
                        "--mesh-port",
                        &mesh_port.to_string(),
                    ]
                    .map(str::to_owned),
                );
                if let Some(peer) = peer {
                    args.extend(["--mesh-peer-urls".into(), format!("127.0.0.1:{peer}")]);
                }
            }
            let process = gateway_launch::Gateway::start_with_env(
                &args,
                (gateway_launch::IP, port).into(),
                &log,
                &[("TOKIO_WORKER_THREADS", "2"), ("HF_ENDPOINT", &hub_url)],
            );
            (process, port, mesh_port)
        })
        .await
        .unwrap();
        Self {
            process,
            client,
            http: format!("http://127.0.0.1:{port}"),
            mesh_port,
            hub_calls,
            hub_task,
            _directory: directory,
        }
    }

    fn logs(&self) -> String {
        self.process.log()
    }

    #[expect(
        clippy::unwrap_used,
        reason = "fixture request or response failures must fail the test"
    )]
    async fn json(&self, path: &str) -> (StatusCode, Value) {
        let response = self
            .client
            .get(format!("{}{path}", self.http))
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .unwrap();
        let status = response.status();
        (status, response.json().await.unwrap())
    }

    #[expect(
        clippy::unwrap_used,
        reason = "fixture worker registration failures must fail the test"
    )]
    async fn create(&self, url: &str, model: &str) -> String {
        let response = self
            .client
            .post(format!("{}/workers", self.http))
            .json(&spec(url, model))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED, "{}", self.logs());
        response.json::<Value>().await.unwrap()["worker_id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    async fn ready_worker(&self, id: &str) -> Value {
        let started = Instant::now();
        loop {
            let (_, worker) = self.json(&format!("/workers/{id}")).await;
            if worker["is_healthy"] == true && worker["status"] == "ready" {
                return worker;
            }
            assert!(
                started.elapsed() < WAIT,
                "worker never ready: {worker}; {}",
                self.logs()
            );
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    }

    #[expect(
        clippy::unwrap_used,
        reason = "fixture inference transport failures must fail the test"
    )]
    async fn infer(&self, model: &str) -> StatusCode {
        self.client.post(format!("{}/v1/chat/completions", self.http))
            .json(&json!({"model":model,"messages":[{"role":"user","content":"hello"}],"max_tokens":3,"temperature":0}))
            .timeout(Duration::from_secs(5)).send().await.unwrap().status()
    }

    async fn wait_ready(&self) {
        let started = Instant::now();
        while self.json("/readiness").await.0 != StatusCode::OK {
            assert!(
                started.elapsed() < WAIT,
                "gateway never ready: {}",
                self.logs()
            );
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    }

    async fn stays_ready(&self) {
        for _ in 0..20 {
            let (status, body) = self.json("/readiness").await;
            assert_eq!(
                status,
                StatusCode::OK,
                "readiness regressed: {body}; {}",
                self.logs()
            );
            assert_eq!(
                self.infer("model-a").await,
                StatusCode::OK,
                "{}",
                self.logs()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

fn spec(url: &str, model: &str) -> Value {
    json!({"url":url,"connection_mode":"grpc","runtime_type":"sglang",
        "models":[{"id":model,"tokenizer_path":format!("s3://readiness-fixture/{model}")}],"health":{"drain_settle_secs":0}})
}

async fn seed_a(gateway: &Gateway) {
    let (url, _) = worker("model-a", &[]).await;
    let id = gateway.create(&url, "model-a").await;
    gateway.ready_worker(&id).await;
    gateway.wait_ready().await;
    assert_eq!(
        gateway.infer("model-a").await,
        StatusCode::OK,
        "{}",
        gateway.logs()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_local_registration_keeps_the_existing_asynchronous_readiness_behavior() {
    let _serial = GATEWAYS.lock().await;
    let gateway = Gateway::start(None, false).await;
    seed_a(&gateway).await;
    let (url, gate) = worker("model-b", &[1]).await;
    let id = gateway.create(&url, "model-b").await;
    gate.wait_for_calls(1).await;
    gateway.ready_worker(&id).await;
    let started = Instant::now();
    loop {
        if gateway.json("/readiness").await.0 == StatusCode::SERVICE_UNAVAILABLE {
            break;
        }
        assert!(
            started.elapsed() < WAIT,
            "default behavior unexpectedly changed"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(gateway.infer("model-a").await, StatusCode::OK);
    assert_eq!(gateway.hub_calls.load(Ordering::SeqCst), 0);
    gate.release();
    gateway.wait_ready().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_mesh_imports_publish_then_load_the_tokenizer_on_the_peer() {
    let _serial = GATEWAYS.lock().await;
    let owner = Gateway::start(Some(("owner", None)), false).await;
    let (url, gate) = worker("model-a", &[2]).await;
    let id = owner.create(&url, "model-a").await;
    owner.wait_ready().await;
    let peer = Gateway::start(Some(("peer", Some(owner.mesh_port))), false).await;
    gate.wait_for_calls(2).await;
    peer.ready_worker(&id).await;
    assert_eq!(
        peer.json("/readiness").await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(peer.infer("model-a").await, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(owner.infer("model-a").await, StatusCode::OK);
    gate.release();
    peer.wait_ready().await;
    peer.stays_ready().await;
    assert_eq!(gate.calls.load(Ordering::SeqCst), 2);
}
