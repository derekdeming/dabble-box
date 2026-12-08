#![allow(clippy::unwrap_used)]
use dabblebox_control::database::{Database, Error};
use dabblebox_core::{
    ChunkId, HostId, SandboxId, SnapshotId,
    manifest::{Artifact, Chunk, Platform, SnapshotManifest},
    placement::{CacheSketch, Capacity, HostReport},
    policy::{EgressPolicy, Resources},
    protocol::CreateSandbox,
    state::SandboxState,
};
use std::sync::Arc;
use uuid::Uuid;

fn snapshot() -> Arc<SnapshotManifest> {
    let artifact = |id, bytes| Artifact {
        bytes: u64::from(bytes),
        chunks: vec![Chunk {
            id: ChunkId([id; 32]),
            bytes,
        }],
    };
    Arc::new(SnapshotManifest {
        version: 1,
        id: SnapshotId::new(),
        tenant: "test".parse().unwrap(),
        created_unix_ms: 1,
        platform: Platform {
            architecture: "x86_64".into(),
            firecracker_version: "1.18.0".into(),
            cpu_fingerprint: "01".repeat(32),
            cpu_template: None,
            kernel_sha256: "02".repeat(32),
            guest_protocol: 1,
        },
        memory: artifact(1, 1024 * 1024),
        disk: artifact(2, 4096),
        state: artifact(3, 4096),
        layers: vec![],
        hot_memory: vec![],
        parent: None,
        vcpus: 1,
        memory_mib: 1,
    })
}
fn host(snapshot: &SnapshotManifest) -> HostReport {
    HostReport {
        id: HostId::new(),
        endpoint: "http://127.0.0.1:7401".into(),
        platform: snapshot.platform.clone(),
        available: Capacity {
            vcpus: 1,
            memory_mib: 1,
            scratch_bytes: 4096,
        },
        cache: CacheSketch::new(1024).unwrap(),
        fetch_bytes_per_second: 1024 * 1024,
        busy_penalty_ms: 0,
        draining: false,
        allocations: vec![],
        boot_id: Uuid::new_v4(),
        boot_generation: 1,
        sequence: 1,
    }
}
fn request(snapshot: &SnapshotManifest) -> CreateSandbox {
    CreateSandbox {
        id: SandboxId::new(),
        tenant: snapshot.tenant.clone(),
        snapshot: snapshot.id,
        resources: Resources {
            vcpus: 1,
            memory_mib: 1,
            scratch_bytes: 4096,
        },
        egress: EgressPolicy::default(),
        lifetime_seconds: 60,
    }
}

#[tokio::test]
async fn concurrent_reservations_are_idempotent_and_never_oversubscribe() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.sqlite");
    let db = Arc::new(Database::open(&path, 2, 100, 15).await.unwrap());
    let snapshot = snapshot();
    let host = host(&snapshot);
    db.register(host.clone(), 100_000).await.unwrap();
    let first = request(&snapshot);
    let mut jobs = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let db = db.clone();
        let request = first.clone();
        let snapshot = snapshot.clone();
        jobs.spawn(async move { db.reserve(request, snapshot, 100_001).await });
    }
    while let Some(result) = jobs.join_next().await {
        assert_eq!(result.unwrap().unwrap().view.host, host.id);
    }
    assert!(matches!(
        db.reserve(request(&snapshot), snapshot.clone(), 100_002)
            .await,
        Err(Error::Capacity)
    ));
    let mut observed = db.assignment(first.id).await.unwrap().view;
    observed.revision = 1;
    observed.state = SandboxState::Ready;
    db.update(&observed).await.unwrap();
    let stale = observed.clone();
    observed.revision = 2;
    observed.state = SandboxState::Stopped;
    observed.resources_released = true;
    db.update(&observed).await.unwrap();
    db.update(&observed).await.unwrap();
    db.update(&stale).await.unwrap();
    assert!(
        db.assignment(first.id)
            .await
            .unwrap()
            .view
            .resources_released
    );
    db.reserve(request(&snapshot), snapshot.clone(), 100_003)
        .await
        .unwrap();
    drop(db);
    let reopened = Database::open(&path, 2, 100, 15).await.unwrap();
    assert_eq!(
        reopened
            .reserve(first.clone(), snapshot.clone(), 100_004)
            .await
            .unwrap()
            .view
            .host,
        host.id
    );
    let mut conflicting = first;
    conflicting.lifetime_seconds += 1;
    assert!(
        reopened
            .reserve(conflicting, snapshot, 100_005)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn heartbeat_capacity_and_boot_fencing_preserve_reservations() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(&directory.path().join("state.sqlite"), 2, 100, 15)
        .await
        .unwrap();
    let snapshot = snapshot();
    let mut host = host(&snapshot);
    db.register(host.clone(), 100_000).await.unwrap();
    let creation = request(&snapshot);
    db.reserve(creation.clone(), snapshot.clone(), 100_001)
        .await
        .unwrap();
    let stale_boot = host.clone();
    host.available = Capacity {
        vcpus: 0,
        memory_mib: 0,
        scratch_bytes: 0,
    };
    host.allocations.push(creation.id);
    host.sequence += 1;
    db.register(host.clone(), 100_002).await.unwrap();
    assert!(
        db.reserve(request(&snapshot), snapshot.clone(), 100_003)
            .await
            .is_err()
    );
    host.boot_generation = 2;
    host.boot_id = Uuid::new_v4();
    host.sequence = 1;
    db.register(host.clone(), 100_004).await.unwrap();
    assert!(db.register(stale_boot, 100_005).await.is_err());
    host.boot_id = Uuid::new_v4();
    assert!(db.register(host, 100_006).await.is_err());
}

#[tokio::test]
async fn locality_is_balanced_against_busy_time_and_expired_hosts_are_excluded() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(&directory.path().join("state.sqlite"), 4, 100, 15)
        .await
        .unwrap();
    let snapshot = snapshot();
    let mut warm = host(&snapshot);
    let cold = host(&snapshot);
    for id in snapshot.unique_chunks() {
        warm.cache.insert(id);
    }
    warm.busy_penalty_ms = 20;
    db.register(warm.clone(), 100_000).await.unwrap();
    db.register(cold.clone(), 100_000).await.unwrap();
    assert_eq!(
        db.reserve(request(&snapshot), snapshot.clone(), 100_001)
            .await
            .unwrap()
            .view
            .host,
        warm.id
    );
    assert_eq!(
        db.reserve(request(&snapshot), snapshot.clone(), 100_002)
            .await
            .unwrap()
            .view
            .host,
        cold.id
    );
    let fresh = host(&snapshot);
    db.register(fresh, 100_003).await.unwrap();
    assert!(
        db.reserve(request(&snapshot), snapshot, 120_000)
            .await
            .is_err()
    );
}
