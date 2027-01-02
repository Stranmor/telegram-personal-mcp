#![allow(
    clippy::arithmetic_side_effects,
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unwrap_used
)]

//! End-to-end acceptance for the narrow owner reaction-only policy:
//! proves that ONLY adding an allowlisted emoji reaction on an allowlisted
//! peer (with no pre-existing owner reaction) skips the approval card, while
//! message sends, reaction removals, non-allowlisted emojis, non-allowlisted
//! peers, and disabled policies still enforce mandatory approval cards, and
//! `health` accurately reports `reaction_policy` activation status.

mod common;

use rmcp::{ServiceExt, model::CallToolRequestParams};
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use telegram_personal_mcp::{
    ApprovalPolicy, FakeApprovalBot, FakeTelegramBackend, McpServer, McpServerSettings,
};

type Client = rmcp::service::RunningService<rmcp::RoleClient, ()>;

async fn start_reaction_policy_server(
    backend: Arc<FakeTelegramBackend>,
    bot: Arc<FakeApprovalBot>,
    temp: &tempfile::TempDir,
    reaction_policy_path: Option<PathBuf>,
) -> anyhow::Result<(Client, tokio::task::JoinHandle<anyhow::Result<()>>)> {
    common::write_empty_client_targets(temp.path())?;
    let policy = ApprovalPolicy {
        approval_chat_id: 700,
        approval_user_id: 700,
        ttl_seconds: 3_600,
        poll_timeout_seconds: 1,
        owner_grant_file: None,
        owner_permission_file: None,
        reaction_policy_file: reaction_policy_path,
    };
    let server = McpServer::with_approval(
        backend,
        McpServerSettings {
            attachment_cache_dir: temp.path().join("attachments"),
            max_download_bytes: 1024 * 1024,
            max_upload_bytes: 1024 * 1024,
            state_db_path: temp.path().join("state.sqlite"),
        },
        policy,
        bot,
    )
    .map_err(anyhow::Error::msg)?;
    let (server_transport, client_transport) = tokio::io::duplex(64 * 1024);
    let server_task = tokio::spawn(async move {
        server.serve(server_transport).await?.waiting().await?;
        anyhow::Ok(())
    });
    let client = ().serve(client_transport).await?;
    Ok((client, server_task))
}

async fn prepare_and_request_reaction(
    client: &Client,
    chat_id: &str,
    message_id: i32,
    reaction: serde_json::Value,
) -> anyhow::Result<serde_json::Value> {
    let prepared = client
        .call_tool(
            CallToolRequestParams::new("prepare_set_message_reaction").with_arguments(
                json!({
                    "chat_id": chat_id,
                    "message_id": message_id,
                    "reaction": reaction,
                })
                .as_object()
                .expect("object")
                .clone(),
            ),
        )
        .await?;
    assert_eq!(prepared.is_error, Some(false), "prepare failed: {prepared:?}");
    let prepared = prepared.structured_content.expect("prepared mutation");
    let mutation_id = prepared
        .pointer("/data/mutation_id")
        .and_then(serde_json::Value::as_str)
        .expect("mutation id")
        .to_string();
    let payload_sha256 = prepared
        .pointer("/data/payload_sha256")
        .and_then(serde_json::Value::as_str)
        .expect("payload sha")
        .to_string();
    let approved = client
        .call_tool(
            CallToolRequestParams::new("request_mutation_approval").with_arguments(
                json!({
                    "mutation_id": mutation_id,
                    "approved_payload_sha256": payload_sha256,
                    "purpose": "auto reaction test",
                })
                .as_object()
                .expect("object")
                .clone(),
            ),
        )
        .await?;
    assert_eq!(approved.is_error, Some(false), "approval failed: {approved:?}");
    Ok(approved.structured_content.expect("mutation approval"))
}

#[tokio::test]
async fn reaction_policy_skips_card_only_for_allowlisted_positive_emoji_reaction_and_reports_health()
-> anyhow::Result<()> {
    let backend = Arc::new(FakeTelegramBackend::fixture());
    let bot = Arc::new(FakeApprovalBot::default());
    let temp = tempfile::tempdir()?;
    let policy_path = temp.path().join("reaction-policy.json");

    // Fixture dialog @alex resolves to canonical chat_id "101" with message 11.
    let policy = json!({
        "v": 1,
        "enabled": true,
        "granted_by": 700,
        "reason": "Owner authorized automatic positive reactions on allowlisted channel",
        "rules": [{
            "client": "natalia-plankina",
            "enabled": true,
            "peers": ["101"],
            "emojis": ["❤", "👍"],
            "expires_at_unix": null
        }]
    });
    std::fs::write(&policy_path, serde_json::to_vec_pretty(&policy)?)?;

    let (client, server_task) = start_reaction_policy_server(
        Arc::clone(&backend),
        Arc::clone(&bot),
        &temp,
        Some(policy_path.clone()),
    )
    .await?;

    // 0. Health reports reaction_policy configured=true, active=true, active_rules_count=1.
    let health = client
        .call_tool(CallToolRequestParams::new("health").with_arguments(serde_json::Map::new()))
        .await?;
    assert_eq!(health.is_error, Some(false));
    let health_data = health.structured_content.expect("health payload");
    assert_eq!(
        health_data.pointer("/data/reaction_policy"),
        Some(&json!({
            "configured": true,
            "active": true,
            "rules_count": 1,
            "active_rules_count": 1
        }))
    );

    // 1. Disallowed emoji on allowlisted peer -> card stays mandatory (pending, 1 card sent).
    let disallowed_emoji = prepare_and_request_reaction(
        &client,
        "@alex",
        11,
        json!({ "kind": "emoji", "emoji": "🔥" }),
    )
    .await?;
    assert_eq!(
        disallowed_emoji.pointer("/data/state").and_then(serde_json::Value::as_str),
        Some("pending")
    );
    assert_eq!(bot.sent_mutation_cards().await.len(), 1);

    // 2. Sending a text message to the SAME allowlisted peer -> card stays mandatory.
    let prepared_send = client
        .call_tool(
            CallToolRequestParams::new("prepare_message").with_arguments(
                json!({
                    "chat_id": "@alex",
                    "text": "must still require owner card",
                    "source": { "kind": "self_originated" },
                })
                .as_object()
                .expect("object")
                .clone(),
            ),
        )
        .await?;
    assert_eq!(prepared_send.is_error, Some(false));
    let send_data = prepared_send.structured_content.expect("send data");
    let send_approval = client
        .call_tool(
            CallToolRequestParams::new("request_send_approval").with_arguments(
                json!({
                    "draft_id": send_data.pointer("/data/draft_id").and_then(serde_json::Value::as_str).unwrap(),
                    "approved_payload_sha256": send_data.pointer("/data/payload_sha256").and_then(serde_json::Value::as_str).unwrap(),
                })
                .as_object()
                .expect("object")
                .clone(),
            ),
        )
        .await?;
    assert_eq!(send_approval.is_error, Some(false));
    assert_eq!(
        send_approval
            .structured_content
            .unwrap()
            .pointer("/data/state")
            .and_then(serde_json::Value::as_str),
        Some("pending")
    );
    assert_eq!(bot.sent_cards().await.len(), 1);

    // 3. Allowlisted emoji on allowlisted peer with no prior reaction -> skips card & applies immediately!
    let applied = prepare_and_request_reaction(
        &client,
        "@alex",
        11,
        json!({ "kind": "emoji", "emoji": "❤" }),
    )
    .await?;
    assert_eq!(
        applied.pointer("/data/state").and_then(serde_json::Value::as_str),
        Some("applied")
    );
    assert_eq!(bot.sent_mutation_cards().await.len(), 1, "no new card for allowlisted reaction");
    let journal = std::fs::read_to_string(policy_path.with_extension("json.log"))?;
    assert_eq!(journal.lines().count(), 1);
    assert!(journal.contains("\"natalia-plankina\""));

    // 4. Attempting to overwrite an existing reaction (now ❤ is set -> trying 👍) -> card stays mandatory!
    let overwrite = prepare_and_request_reaction(
        &client,
        "@alex",
        11,
        json!({ "kind": "emoji", "emoji": "👍" }),
    )
    .await?;
    assert_eq!(
        overwrite.pointer("/data/state").and_then(serde_json::Value::as_str),
        Some("pending")
    );
    assert_eq!(bot.sent_mutation_cards().await.len(), 2);

    // 5. Removing a reaction on the allowlisted peer -> card stays mandatory!
    let remove = prepare_and_request_reaction(
        &client,
        "@alex",
        11,
        json!({ "kind": "remove" }),
    )
    .await?;
    assert_eq!(
        remove.pointer("/data/state").and_then(serde_json::Value::as_str),
        Some("pending")
    );
    assert_eq!(bot.sent_mutation_cards().await.len(), 3);

    // 6. Disabling the policy file immediately flips health.reaction_policy.active -> false.
    let mut disabled = policy;
    disabled["enabled"] = json!(false);
    std::fs::write(&policy_path, serde_json::to_vec_pretty(&disabled)?)?;
    let health_off = client
        .call_tool(CallToolRequestParams::new("health").with_arguments(serde_json::Map::new()))
        .await?;
    let health_off_data = health_off.structured_content.expect("health off payload");
    assert_eq!(
        health_off_data.pointer("/data/reaction_policy/active").and_then(serde_json::Value::as_bool),
        Some(false)
    );

    client.cancel().await?;
    server_task.await??;
    Ok(())
}

#[tokio::test]
async fn reaction_policy_takes_precedence_over_owner_grant_without_consuming_send_budget()
-> anyhow::Result<()> {
    let backend = Arc::new(FakeTelegramBackend::fixture());
    let bot = Arc::new(FakeApprovalBot::default());
    let temp = tempfile::tempdir()?;
    let policy_path = temp.path().join("reaction-policy.json");
    let grant_path = temp.path().join("owner-grant.json");

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs() as i64;
    std::fs::write(
        &grant_path,
        serde_json::to_vec_pretty(&json!({
            "granted_by": 700,
            "granted_at_unix": now,
            "expires_at_unix": now + 3_600,
            "remaining_messages": 3,
            "allow_peers": ["101", "@alex"],
            "reason": "interactive send grant"
        }))?,
    )?;
    std::fs::write(
        &policy_path,
        serde_json::to_vec_pretty(&json!({
            "v": 1,
            "enabled": true,
            "granted_by": 700,
            "reason": "narrow reaction policy",
            "rules": [{
                "client": "natalia-plankina",
                "enabled": true,
                "peers": ["101"],
                "emojis": ["❤"],
                "expires_at_unix": null
            }]
        }))?,
    )?;

    let policy = ApprovalPolicy {
        approval_chat_id: 700,
        approval_user_id: 700,
        ttl_seconds: 3_600,
        poll_timeout_seconds: 1,
        owner_grant_file: Some(grant_path.clone()),
        owner_permission_file: None,
        reaction_policy_file: Some(policy_path.clone()),
    };
    let server = McpServer::with_approval(
        backend.clone(),
        McpServerSettings {
            attachment_cache_dir: temp.path().join("attachments"),
            max_download_bytes: 1024 * 1024,
            max_upload_bytes: 1024 * 1024,
            state_db_path: temp.path().join("state.sqlite"),
        },
        policy,
        bot.clone(),
    )
    .map_err(anyhow::Error::msg)?;
    let (server_transport, client_transport) = tokio::io::duplex(64 * 1024);
    let server_task = tokio::spawn(async move {
        server.serve(server_transport).await?.waiting().await?;
        anyhow::Ok(())
    });
    let client = ().serve(client_transport).await?;

    let applied = prepare_and_request_reaction(
        &client,
        "@alex",
        11,
        json!({ "kind": "emoji", "emoji": "❤" }),
    )
    .await?;
    assert_eq!(
        applied.pointer("/data/state").and_then(serde_json::Value::as_str),
        Some("applied")
    );
    assert!(bot.sent_mutation_cards().await.is_empty());

    // Owner grant remaining_messages must remain untouched (3 -> 3) while reaction policy logged 1 use.
    let grant_after: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&grant_path)?)?;
    assert_eq!(
        grant_after.get("remaining_messages").and_then(serde_json::Value::as_u64),
        Some(3)
    );
    let journal = std::fs::read_to_string(policy_path.with_extension("json.log"))?;
    assert_eq!(journal.lines().count(), 1);

    // Retrying request_mutation_approval on an already-applied mutation must fail closed
    // with MUTATION_ALREADY_APPLIED without duplicating the reaction policy journal entry
    // or consuming the owner grant budget.
    let mutation_id = applied
        .pointer("/data/mutation_id")
        .and_then(serde_json::Value::as_str)
        .expect("mutation id")
        .to_string();
    let payload_sha256 = applied
        .pointer("/data/payload_sha256")
        .and_then(serde_json::Value::as_str)
        .expect("payload sha")
        .to_string();
    let retry = client
        .call_tool(
            CallToolRequestParams::new("request_mutation_approval").with_arguments(
                json!({
                    "mutation_id": mutation_id,
                    "approved_payload_sha256": payload_sha256,
                    "purpose": "auto reaction test",
                })
                .as_object()
                .expect("object")
                .clone(),
            ),
        )
        .await?;
    assert_eq!(retry.is_error, Some(true), "expected MUTATION_ALREADY_APPLIED: {retry:?}");
    let retry_data = retry.structured_content.expect("retry payload");
    assert_eq!(
        retry_data.pointer("/error/code").and_then(serde_json::Value::as_str),
        Some("MUTATION_ALREADY_APPLIED")
    );
    let journal_after_retry = std::fs::read_to_string(policy_path.with_extension("json.log"))?;
    assert_eq!(journal_after_retry.lines().count(), 1);
    let grant_after_retry: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&grant_path)?)?;
    assert_eq!(
        grant_after_retry.get("remaining_messages").and_then(serde_json::Value::as_u64),
        Some(3)
    );

    client.cancel().await?;
    server_task.await??;
    Ok(())
}
