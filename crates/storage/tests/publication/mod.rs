use super::resolver;
use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri, header},
    response::{IntoResponse, Response},
};
use dabblebox_core::{
    CHUNK_BYTES, SnapshotId, TenantId,
    manifest::{Artifact, MANIFEST_VERSION, Platform, SnapshotManifest},
};
use dabblebox_storage::{SnapshotRepository, backend::Backend, resolver::ArtifactReader};
use object_store::aws::AmazonS3Builder;
use std::{
    collections::{HashMap, hash_map::Entry},
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    mem,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Debug, Default)]
struct Calls {
    puts: usize,
    gets: usize,
    conflicts: usize,
}

#[derive(Default)]
pub(super) struct Store {
    objects: HashMap<String, Bytes>,
    calls: Calls,
}

impl Store {
    pub(super) async fn start() -> (Arc<Mutex<Self>>, Backend, tokio::task::JoinHandle<()>) {
        let store = Arc::new(Mutex::new(Self::default()));
        let app = Router::new()
            .fallback(serve_object)
            .with_state(store.clone());
        let (backend, server) = serve(app).await;
        (store, backend, server)
    }

    pub(super) fn requests(&self) -> usize {
        self.calls.puts + self.calls.gets
    }
}

async fn serve_object(
    State(store): State<Arc<Mutex<Store>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mut store = store.lock().unwrap();
    match method {
        Method::PUT => {
            store.calls.puts += 1;
            assert_eq!(headers[header::IF_NONE_MATCH], "*");
            match store.objects.entry(uri.path().to_owned()) {
                Entry::Vacant(entry) => {
                    entry.insert(body);
                    (StatusCode::OK, [(header::ETAG, "\"fixture\"")]).into_response()
                }
                Entry::Occupied(_) => {
                    store.calls.conflicts += 1;
                    StatusCode::PRECONDITION_FAILED.into_response()
                }
            }
        }
        Method::GET => {
            store.calls.gets += 1;
            match store.objects.get(uri.path()) {
                Some(bytes) => bytes.clone().into_response(),
                None => StatusCode::NOT_FOUND.into_response(),
            }
        }
        _ => panic!("unexpected object-store method {method}"),
    }
}

async fn serve(app: Router) -> (Backend, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let s3 = AmazonS3Builder::new()
        .with_bucket_name("fixture")
        .with_region("us-east-1")
        .with_skip_signature(true)
        .with_endpoint(format!("http://{address}"))
        .with_allow_http(true)
        .build()
        .unwrap();
    (Backend::new(Arc::new(s3), Duration::from_secs(10)), server)
}

#[tokio::test]
async fn object_errors_expose_the_operation_and_category() {
    let app = Router::new().fallback(|| async { (StatusCode::FORBIDDEN, "private response body") });
    let (backend, server) = serve(app).await;
    let path = "private/object/name";
    assert_eq!(
        backend.read(path, 32).await.unwrap_err().to_string(),
        "object store GET failed (permission denied)"
    );
    assert_eq!(
        backend
            .put_immutable(path, Bytes::from_static(b"test"))
            .await
            .unwrap_err()
            .to_string(),
        "object store conditional PUT failed (permission denied)"
    );
    server.abort();
}

// Each run starts with a fresh endpoint, source file, writer and reader caches.
async fn sparse_round_trip() -> Calls {
    let directory = tempfile::tempdir().unwrap();
    let (store, backend, server) = Store::start().await;
    let chunks = resolver(&directory.path().join("writer"), backend.clone(), 7).await;
    let repository = SnapshotRepository::new(chunks.clone(), 4).unwrap();
    let tenant: TenantId = "fixture".parse().unwrap();
    let source = directory.path().join("source");
    let block = CHUNK_BYTES as u64;
    let length = 32 * block + 257;
    let mut file = File::create(&source).unwrap();
    file.set_len(length).unwrap();
    for index in [2, 7, 22] {
        file.seek(SeekFrom::Start(index * block)).unwrap();
        file.write_all(&vec![0xa5; CHUNK_BYTES]).unwrap();
    }
    file.seek(SeekFrom::Start(4 * block)).unwrap();
    file.write_all(&vec![0; CHUNK_BYTES]).unwrap();
    file.seek(SeekFrom::Start(15 * block - 2)).unwrap();
    file.write_all(b"across").unwrap();
    file.seek(SeekFrom::Start(32 * block + 111)).unwrap();
    file.write_all(b"tail").unwrap();
    file.sync_all().unwrap();
    drop(file);

    let start = Instant::now();
    let disk = chunks.ingest_file(&tenant, &source).await.unwrap();
    let ingest_time = start.elapsed();
    let ingest = mem::take(&mut store.lock().unwrap().calls);
    assert_eq!(disk.chunks.len(), 33);
    assert_eq!(disk.chunks[32].bytes, 257);
    let id = SnapshotId::new();
    let manifest = SnapshotManifest {
        version: MANIFEST_VERSION,
        id,
        tenant: tenant.clone(),
        created_unix_ms: 1,
        platform: Platform {
            architecture: "aarch64".into(),
            firecracker_version: "1.18.0".into(),
            cpu_fingerprint: "02".repeat(32),
            cpu_template: None,
            kernel_sha256: "01".repeat(32),
            guest_protocol: 1,
        },
        memory: Artifact {
            bytes: block,
            chunks: vec![disk.chunks[0].clone()],
        },
        state: Artifact {
            bytes: 257,
            chunks: vec![disk.chunks[32].clone()],
        },
        disk,
        layers: vec![],
        hot_memory: vec![],
        parent: None,
        vcpus: 1,
        memory_mib: 4,
    };
    assert_eq!(manifest.unique_chunks().len(), 5);
    let start = Instant::now();
    repository.publish(manifest).await.unwrap();
    let publish_time = start.elapsed();
    let publish = mem::take(&mut store.lock().unwrap().calls);
    assert_eq!((publish.puts, publish.gets, publish.conflicts), (2, 5, 0));

    let cold = resolver(&directory.path().join("reader"), backend, 7).await;
    let reader = SnapshotRepository::new(cold.clone(), 4).unwrap();
    let restored = directory.path().join("restored");
    let start = Instant::now();
    let loaded = reader.load(&tenant, id).await.unwrap();
    ArtifactReader::new(tenant, loaded.disk.clone(), cold.clone())
        .unwrap()
        .materialize(&restored)
        .await
        .unwrap();
    let restore_time = start.elapsed();
    let restore = mem::take(&mut store.lock().unwrap().calls);
    assert_eq!((restore.puts, restore.gets), (0, 7));

    let mut original = File::open(source).unwrap();
    let mut restored = File::open(restored).unwrap();
    assert_eq!(restored.metadata().unwrap().len(), length);
    let mut expected = vec![0; CHUNK_BYTES];
    let mut actual = vec![0; CHUNK_BYTES];
    for (index, chunk) in loaded.disk.chunks.iter().enumerate() {
        let len = chunk.bytes as usize;
        original.read_exact(&mut expected[..len]).unwrap();
        restored.read_exact(&mut actual[..len]).unwrap();
        assert!(expected[..len] == actual[..len], "restored chunk {index}");
    }
    println!(
        "ingest {ingest_time:?} {ingest:?}, publish {publish_time:?} {publish:?}, restore {restore_time:?} {restore:?}"
    );
    cold.shutdown().await;
    chunks.shutdown().await;
    server.abort();
    ingest
}

#[tokio::test]
async fn sparse_file_writes_each_distinct_chunk_once() {
    let calls = sparse_round_trip().await;
    assert_eq!((calls.puts, calls.gets, calls.conflicts), (5, 5, 0));
}

#[tokio::test]
#[ignore = "run in release mode to measure publication"]
async fn benchmark_sparse_publication() {
    for _ in 0..3 {
        sparse_round_trip().await;
    }
}
