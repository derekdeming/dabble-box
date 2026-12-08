#![cfg(all(target_os = "linux", feature = "host"))]
#![allow(clippy::unwrap_used)]
use bytes::Bytes;
use dabblebox_core::manifest::Artifact;
use dabblebox_runtime::linux::overlay::{FrozenDisk, OverlayDisk};
use dabblebox_storage::{
    backend::{Backend, BackendConfig},
    cache::DiskCache,
    crypto::RootKey,
    resolver::{ArtifactReader, ChunkResolver, ResolverOptions},
};
use std::{fs::OpenOptions, os::unix::fs::FileExt, sync::Arc, time::Duration};

async fn base(root: &std::path::Path) -> ArtifactReader {
    let backend = Backend::from_config(
        &BackendConfig::Directory {
            path: root.join("objects"),
        },
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    let resolver = Arc::new(
        ChunkResolver::new(
            backend,
            Arc::new(RootKey::new([3; 32])),
            Arc::new(
                DiskCache::new(root.join("cache"), 16 * 1024 * 1024, 64)
                    .await
                    .unwrap(),
            ),
            ResolverOptions {
                memory_bytes: 8 * 1024 * 1024,
                concurrent_fetches: 4,
                deadline: Duration::from_secs(5),
                peers: vec![],
                express: None,
            },
        )
        .await
        .unwrap(),
    );
    let tenant = "disk-test".parse().unwrap();
    let chunk = resolver
        .put_chunk(&tenant, Bytes::from(vec![9; 16384]))
        .await
        .unwrap();
    ArtifactReader::new(
        tenant,
        Artifact {
            bytes: 16384,
            chunks: vec![chunk],
        },
        resolver,
    )
    .unwrap()
}
#[tokio::test]
async fn concurrent_partial_writes_preserve_both_updates_and_private_zeroes() {
    let directory = tempfile::tempdir().unwrap();
    let base = base(directory.path()).await;
    let disk =
        Arc::new(OverlayDisk::create(base.clone(), directory.path().join("overlay")).unwrap());
    let runtime = tokio::runtime::Handle::current();
    let worker = disk.clone();
    tokio::task::spawn_blocking(move || {
        runtime.block_on(async {
            let (left, right) =
                tokio::join!(worker.write(12, &[0; 23]), worker.write(100, &[7; 27]));
            left.unwrap();
            right.unwrap();
        })
    })
    .await
    .unwrap();
    let runtime = tokio::runtime::Handle::current();
    let bytes = tokio::task::spawn_blocking(move || runtime.block_on(disk.read(0, 16384)))
        .await
        .unwrap()
        .unwrap();
    let mut expected = vec![9; 16384];
    expected[12..35].fill(0);
    expected[100..127].fill(7);
    assert_eq!(bytes, expected);
    assert_eq!(base.read(0, 16384).await.unwrap(), vec![9; 16384]);
    base.resolver.shutdown().await;
}
#[tokio::test]
async fn sparse_memory_diff_distinguishes_absent_pages_from_written_zero_pages() {
    let directory = tempfile::tempdir().unwrap();
    let base = base(directory.path()).await;
    let path = directory.path().join("memory.diff");
    let file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)
        .unwrap();
    file.set_len(16384).unwrap();
    file.write_all_at(&[0; 4096], 4096).unwrap();
    file.sync_all().unwrap();
    let original = base.clone();
    let diff = tokio::task::spawn_blocking(move || FrozenDisk::from_sparse(original, &path))
        .await
        .unwrap()
        .unwrap();
    let other = "other-tenant".parse().unwrap();
    assert!(
        diff.publish(&mut base.resolver.writer(&other).unwrap())
            .await
            .is_err()
    );
    let mut writer = base.resolver.writer(&base.tenant).unwrap();
    let artifact = diff.publish(&mut writer).await.unwrap();
    let reader = ArtifactReader::new(base.tenant.clone(), artifact, base.resolver.clone()).unwrap();
    let mut expected = vec![9; 16384];
    expected[4096..8192].fill(0);
    assert_eq!(reader.read(0, 16384).await.unwrap(), expected);
    base.resolver.shutdown().await;
}
