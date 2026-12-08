#![allow(clippy::unwrap_used)]
use dabblebox_core::{
    SandboxId,
    identity::ChunkId,
    placement::{CacheSketch, Capacity},
    policy::{Resources, public_address, relative_path},
    state::{RestoreGate, SandboxState},
};

#[test]
fn restore_generation_and_lifecycle_prevent_premature_work() {
    let id = SandboxId::new();
    let mut gate = RestoreGate::default();
    gate.begin(id, 4);
    assert!(!gate.is_ready());
    assert!(gate.release(id, 3).is_err());
    gate.release(id, 4).unwrap();
    assert!(gate.is_ready());
    gate.begin(id, 5);
    assert!(!gate.is_ready());
    assert!(
        SandboxState::Restoring
            .transition(SandboxState::Paused)
            .is_err()
    );
    assert_eq!(
        SandboxState::Ready
            .transition(SandboxState::Quiescing)
            .unwrap(),
        SandboxState::Quiescing
    );
}

#[test]
fn untrusted_paths_and_addresses_cannot_cross_boundaries() {
    for path in [
        "",
        "../secret",
        "/etc/shadow",
        "work/../../secret",
        "work/./file",
    ] {
        assert!(relative_path(path).is_err(), "{path}");
    }
    assert!(relative_path("work/result.txt").is_ok());
    for ip in [
        "127.0.0.1",
        "169.254.169.254",
        "10.1.2.3",
        "100.64.1.1",
        "192.0.0.9",
        "::1",
        "::ffff:127.0.0.1",
        "2001:db8::1",
        "2002:7f00:1::1",
    ] {
        assert!(!public_address(ip.parse().unwrap()), "{ip}");
    }
    assert!(public_address("1.1.1.1".parse().unwrap()));
}

#[test]
fn capacity_reservation_is_atomic_and_cache_sketch_has_no_false_negatives() {
    let mut capacity = Capacity {
        vcpus: 4,
        memory_mib: 4096,
        scratch_bytes: 1024,
    };
    let original = capacity;
    assert!(
        capacity
            .reserve(Resources {
                vcpus: 1,
                memory_mib: 1024,
                scratch_bytes: 2048
            })
            .is_err()
    );
    assert_eq!(capacity, original);
    let wanted = Resources {
        vcpus: 2,
        memory_mib: 2048,
        scratch_bytes: 512,
    };
    capacity.reserve(wanted).unwrap();
    capacity.release(wanted).unwrap();
    assert_eq!(capacity, original);
    let mut sketch = CacheSketch::new(1024).unwrap();
    for n in 0..100_u8 {
        sketch.insert(ChunkId([n; 32]));
    }
    for n in 0..100_u8 {
        assert!(sketch.contains(ChunkId([n; 32])));
    }
}
