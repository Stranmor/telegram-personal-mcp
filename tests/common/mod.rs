use serde_json::json;
use std::path::Path;

/// Seed a fresh, empty `client-targets.json` registry alongside `state.sqlite`
/// so integration tests targeting non-client fixture peers satisfy the
/// fail-closed outbound client gate without disabling it.
pub fn write_empty_client_targets(state_dir: &Path) -> std::io::Result<()> {
    std::fs::write(
        state_dir.join("client-targets.json"),
        json!({
            "schema": "telegram-client-targets/v1",
            "generated_at": chrono::Utc::now().to_rfc3339(),
            "targets": [],
        })
        .to_string(),
    )
}
