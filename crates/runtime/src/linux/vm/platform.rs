use crate::{Result, RuntimeError, config::VmConfig};
use dabblebox_core::API_VERSION;
pub async fn verify_platform(config: &VmConfig) -> Result<()> {
    config.platform.validate()?;
    if config.platform.guest_protocol != API_VERSION
        || config.platform.architecture != std::env::consts::ARCH
    {
        return Err(RuntimeError::Configuration(
            "configured architecture does not match the host".into(),
        ));
    }
    let kernel = config.kernel.clone();
    let expected = config.platform.kernel_sha256.clone();
    tokio::task::spawn_blocking(move || -> Result<()> {
        use sha2::{Digest, Sha256};
        use std::io::Read;
        let mut file = std::fs::File::open(kernel)?;
        let mut hash = Sha256::new();
        let mut buffer = [0; 64 * 1024];
        loop {
            let count = file.read(&mut buffer)?;
            if count == 0 {
                break;
            }
            hash.update(&buffer[..count]);
        }
        if hex::encode(hash.finalize()) != expected {
            return Err(RuntimeError::Configuration(
                "kernel checksum mismatch".into(),
            ));
        }
        Ok(())
    })
    .await
    .map_err(|_| RuntimeError::Worker)??;
    let actual = cpu_fingerprint().await?;
    if actual != config.platform.cpu_fingerprint {
        return Err(RuntimeError::Configuration(
            "CPU fingerprint mismatch".into(),
        ));
    }
    Ok(())
}
pub async fn cpu_fingerprint() -> Result<String> {
    use sha2::{Digest, Sha256};
    let cpu = tokio::fs::read_to_string("/proc/cpuinfo").await?;
    let mut fields = std::collections::BTreeSet::new();
    for line in cpu.lines() {
        if let Some((key, value)) = line.split_once(':') {
            if [
                "vendor_id",
                "cpu family",
                "model",
                "stepping",
                "flags",
                "Features",
                "CPU implementer",
                "CPU architecture",
                "CPU variant",
                "CPU part",
                "CPU revision",
            ]
            .contains(&key.trim())
            {
                fields.insert(format!("{}:{}", key.trim(), value.trim()));
            }
        }
    }
    if fields.is_empty() {
        return Err(RuntimeError::Configuration(
            "CPU feature inventory unavailable".into(),
        ));
    }
    Ok(hex::encode(Sha256::digest(
        fields.into_iter().collect::<Vec<_>>().join("\n").as_bytes(),
    )))
}
