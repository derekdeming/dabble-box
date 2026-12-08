#![allow(clippy::unwrap_used)]
use bytes::Bytes;
use dabblebox_core::{
    CHUNK_BYTES, SnapshotId, TenantId,
    manifest::{Artifact, MANIFEST_VERSION, Platform, SnapshotManifest},
};
use dabblebox_storage::{
    SnapshotRepository,
    backend::{Backend, BackendConfig},
    cache::DiskCache,
    crypto::RootKey,
    resolver::{ArtifactReader, ChunkResolver, ResolverOptions},
};
use std::{sync::Arc, time::Duration};

async fn resolver(directory: &std::path::Path, durable: Backend, key: u8) -> Arc<ChunkResolver> {
    let disk = Arc::new(
        DiskCache::new(directory.join("cache"), 16 * 1024 * 1024, 64)
            .await
            .unwrap(),
    );
    Arc::new(
        ChunkResolver::new(
            durable,
            Arc::new(RootKey::new([key; 32])),
            disk,
            ResolverOptions {
                memory_bytes: 8 * 1024 * 1024,
                concurrent_fetches: 4,
                deadline: Duration::from_secs(10),
                peers: vec![],
                express: None,
            },
        )
        .await
        .unwrap(),
    )
}

#[tokio::test]
async fn a_bounded_burst_waits_for_storage_slots_without_turning_load_into_data_loss() {
    let directory = tempfile::tempdir().unwrap();
    let backend = Backend::from_config(
        &BackendConfig::Directory {
            path: directory.path().join("objects"),
        },
        Duration::from_secs(10),
    )
    .await
    .unwrap();
    let store = resolver(directory.path(), backend, 4).await;
    let mut work = tokio::task::JoinSet::new();
    // More producers than the resolver's four active fetch slots. Each operation
    // still has the resolver's end-to-end deadline while it waits for admission.
    for value in 0..16_u8 {
        let store = store.clone();
        work.spawn(async move {
            let tenant = "burst".parse().unwrap();
            let chunk = store
                .put_chunk(&tenant, Bytes::from(vec![value; 10000]))
                .await
                .unwrap();
            assert_eq!(
                store.get_chunk(&tenant, chunk.id).await.unwrap(),
                vec![value; 10000]
            );
        });
    }
    while let Some(result) = work.join_next().await {
        result.unwrap();
    }
    store.shutdown().await;
}

#[test]
fn encryption_is_deterministic_tenant_scoped_and_authenticated() {
    let root = RootKey::new([7; 32]);
    let a = root.tenant(&"alpha".parse().unwrap()).unwrap();
    let b = root.tenant(&"beta".parse().unwrap()).unwrap();
    let plaintext = vec![42; 10000];
    let (id, encrypted) = a.seal(1, &plaintext, CHUNK_BYTES).unwrap();
    assert_eq!(
        (id, encrypted.clone()),
        a.seal(1, &plaintext, CHUNK_BYTES).unwrap()
    );
    assert_eq!(a.open(1, id, &encrypted, CHUNK_BYTES).unwrap(), plaintext);
    assert_ne!(id, b.id(1, &plaintext).unwrap());
    assert!(b.open(1, id, &encrypted, CHUNK_BYTES).is_err());
    assert!(a.open(2, id, &encrypted, CHUNK_BYTES).is_err());
    for index in [0, 4, 8, encrypted.len() - 1] {
        let mut corrupt = encrypted.clone();
        corrupt[index] ^= 1;
        assert!(a.open(1, id, &corrupt, CHUNK_BYTES).is_err());
    }
}

#[tokio::test]
async fn cold_cross_chunk_reads_return_exact_bytes_and_reject_missing_or_corrupt_data() {
    let directory = tempfile::tempdir().unwrap();
    let backend = Backend::from_config(
        &BackendConfig::Directory {
            path: directory.path().join("objects"),
        },
        Duration::from_secs(10),
    )
    .await
    .unwrap();
    let writer = resolver(&directory.path().join("writer"), backend.clone(), 9).await;
    let tenant: TenantId = "alpha".parse().unwrap();
    let first = writer
        .put_chunk(&tenant, Bytes::from(vec![7; CHUNK_BYTES]))
        .await
        .unwrap();
    let last = writer
        .put_chunk(&tenant, Bytes::from_static(b"tail"))
        .await
        .unwrap();
    let artifact = Artifact {
        bytes: CHUNK_BYTES as u64 + 4,
        chunks: vec![first, last.clone()],
    };
    let reader = resolver(&directory.path().join("reader"), backend.clone(), 9).await;
    let file = ArtifactReader::new(tenant.clone(), artifact, reader.clone()).unwrap();
    assert_eq!(
        file.read(CHUNK_BYTES as u64 - 3, 7).await.unwrap(),
        b"\x07\x07\x07tail"
    );
    assert!(file.read(CHUNK_BYTES as u64, 5).await.is_err());
    let object = directory
        .path()
        .join("objects")
        .join(ChunkResolver::chunk_path(&tenant, last.id));
    tokio::fs::write(object, b"corrupt").await.unwrap();
    let cold = resolver(&directory.path().join("cold"), backend, 9).await;
    assert!(cold.get_chunk(&tenant, last.id).await.is_err());
    cold.shutdown().await;
    reader.shutdown().await;
    writer.shutdown().await;
}

#[tokio::test]
async fn publication_requires_all_durable_data_and_ready_authentication() {
    let directory = tempfile::tempdir().unwrap();
    let backend = Backend::from_config(
        &BackendConfig::Directory {
            path: directory.path().join("objects"),
        },
        Duration::from_secs(10),
    )
    .await
    .unwrap();
    let chunks = resolver(&directory.path().join("writer"), backend.clone(), 11).await;
    let repository = SnapshotRepository::new(chunks.clone(), 8).unwrap();
    let tenant: TenantId = "alpha".parse().unwrap();
    let id = SnapshotId::new();
    let memory = chunks
        .put_chunk(&tenant, Bytes::from(vec![0; 1024 * 1024]))
        .await
        .unwrap();
    let disk = chunks
        .put_chunk(&tenant, Bytes::from(vec![3; 4096]))
        .await
        .unwrap();
    let state = chunks
        .put_chunk(&tenant, Bytes::from_static(b"state"))
        .await
        .unwrap();
    let manifest = SnapshotManifest {
        version: MANIFEST_VERSION,
        id,
        tenant: tenant.clone(),
        created_unix_ms: 1,
        platform: Platform {
            architecture: "x86_64".into(),
            firecracker_version: "1.18.0".into(),
            cpu_fingerprint: "02".repeat(32),
            cpu_template: None,
            kernel_sha256: "01".repeat(32),
            guest_protocol: 1,
        },
        memory: Artifact {
            bytes: 1024 * 1024,
            chunks: vec![memory],
        },
        disk: Artifact {
            bytes: 4096,
            chunks: vec![disk],
        },
        state: Artifact {
            bytes: 5,
            chunks: vec![state],
        },
        layers: vec![],
        hot_memory: vec![],
        parent: None,
        vcpus: 1,
        memory_mib: 1,
    };
    assert!(repository.load(&tenant, id).await.is_err());
    let mut invalid = manifest.clone();
    invalid.state.chunks[0].id.0 = [0; 32];
    assert!(repository.publish(invalid).await.is_err());
    assert!(
        backend
            .read(
                &format!("{}/READY", SnapshotRepository::prefix(&tenant, id)),
                4096
            )
            .await
            .unwrap()
            .is_none()
    );
    repository.publish(manifest.clone()).await.unwrap();
    let cold = resolver(&directory.path().join("reader"), backend.clone(), 11).await;
    let read = SnapshotRepository::new(cold.clone(), 8).unwrap();
    assert_eq!(*read.load(&tenant, id).await.unwrap(), manifest);
    let wrong_key = resolver(&directory.path().join("wrong"), backend, 12).await;
    assert!(
        SnapshotRepository::new(wrong_key.clone(), 8)
            .unwrap()
            .load(&tenant, id)
            .await
            .is_err()
    );
    wrong_key.shutdown().await;
    cold.shutdown().await;
    chunks.shutdown().await;
}
