#![allow(
    clippy::arithmetic_side_effects,
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unwrap_used
)]

use proptest::prelude::*;
use rmcp::{ServiceExt, model::CallToolRequestParams};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use telegram_personal_mcp::{
    ApprovalAction, ApprovalPolicy, FakeApprovalBot, FakeTelegramBackend, MESSAGE_BATCH_MAX_ITEMS,
    MESSAGE_BATCH_MAX_TEXT_UTF16, MESSAGE_BATCH_MIN_ITEMS, McpServer, McpServerSettings,
    MessageBatchItemSpec, MutationAction, MutationApprovalState, MutationBatchItem,
    MutationBatchItemKind, MutationBatchStepState, MutationLedger, TelegramBackend,
    validate_message_batch_spec,
};

const ONE_PIXEL_PNG: &[u8] = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x06\x00\x00\x00\x1f\x15\xc4\x89\x00\x00\x00\x0dIDAT\x08\xd7c\xf8\xcf\xc0\xf0\x1f\x00\x05\x00\x01\xff\x89\x99=\x1d\x00\x00\x00\x00IEND\xaeB\x60\x82";
const VALID_SHA256: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

async fn wait_for_applied(
    state_db_path: &std::path::Path,
    approval_id: &str,
) -> anyhow::Result<()> {
    let ledger = MutationLedger::new(state_db_path.to_path_buf());
    for _ in 0..900 {
        if ledger
            .get_approval(approval_id)?
            .as_ref()
            .is_some_and(|approval| approval.state == MutationApprovalState::Applied)
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let observed = ledger.get_approval(approval_id)?;
    anyhow::bail!("message batch mutation did not become applied: {observed:?}")
}

#[tokio::test]
async fn message_batch_single_card_sequential_delivery_and_partial_retry_idempotency()
-> anyhow::Result<()> {
    let backend = Arc::new(FakeTelegramBackend::fixture());
    let bot = Arc::new(FakeApprovalBot::default());
    let temp = tempfile::tempdir()?;
    std::fs::write(
        temp.path().join("client-targets.json"),
        json!({
            "schema": "telegram-client-targets/v1",
            "generated_at": chrono::Utc::now().to_rfc3339(),
            "targets": [],
        })
        .to_string(),
    )?;
    let state_db_path = temp.path().join("state.sqlite");
    let server = McpServer::with_approval(
        backend.clone(),
        McpServerSettings {
            attachment_cache_dir: temp.path().join("attachments"),
            max_download_bytes: 1024 * 1024,
            max_upload_bytes: 1024 * 1024,
            state_db_path: state_db_path.clone(),
        },
        ApprovalPolicy {
            approval_chat_id: 700,
            approval_user_id: 700,
            ttl_seconds: 3_600,
            poll_timeout_seconds: 1,
            owner_grant_file: None,
            owner_permission_file: None,
            reaction_policy_file: None,
        },
        bot.clone(),
    )
    .map_err(anyhow::Error::msg)?;
    let worker = server.start_approval_worker()?.expect("approval worker");
    let (server_transport, client_transport) = tokio::io::duplex(64 * 1024);
    let server_task = tokio::spawn(async move {
        server.serve(server_transport).await?.waiting().await?;
        anyhow::Ok(())
    });
    let client = ().serve(client_transport).await?;

    // Resolve managed attachment directory via existing download_attachment fixture.
    let downloaded = client
        .call_tool(CallToolRequestParams::new("download_attachment").with_arguments(
            json!({ "chat_id": "@alex", "message_id": 11 }).as_object().unwrap().clone(),
        ))
        .await?;
    let managed_dir = std::path::Path::new(
        downloaded
            .structured_content
            .as_ref()
            .and_then(|value| value.pointer("/data/local_path"))
            .and_then(Value::as_str)
            .expect("managed path"),
    )
    .parent()
    .unwrap()
    .to_path_buf();

    let screenshot_path = managed_dir.join("support-screen-1.png");
    let report_path = managed_dir.join("order-receipt.txt");
    let report_bytes = b"Order #481516 receipt details";
    std::fs::write(&screenshot_path, ONE_PIXEL_PNG)?;
    std::fs::write(&report_path, report_bytes)?;
    let screenshot_sha256 = format!("{:x}", Sha256::digest(ONE_PIXEL_PNG));
    let report_sha256 = format!("{:x}", Sha256::digest(report_bytes));

    // Boundary rejections: 1 item (< 2) and 11 items (> 10).
    let too_few = client
        .call_tool(
            CallToolRequestParams::new("send_message_batch").with_arguments(
                json!({
                    "chat_id": "-202",
                    "items": [{ "kind": "text", "text": "Only one message" }]
                })
                .as_object()
                .unwrap()
                .clone(),
            ),
        )
        .await?;
    assert_eq!(too_few.is_error, Some(true));

    let eleven_items = (0..11)
        .map(|idx| json!({ "kind": "text", "text": format!("msg {idx}") }))
        .collect::<Vec<_>>();
    let too_many = client
        .call_tool(
            CallToolRequestParams::new("send_message_batch").with_arguments(
                json!({
                    "chat_id": "-202",
                    "items": eleven_items
                })
                .as_object()
                .unwrap()
                .clone(),
            ),
        )
        .await?;
    assert_eq!(too_many.is_error, Some(true));

    // Prepare a 3-item mixed batch: text + photo + document.
    let prepared = client
        .call_tool(
            CallToolRequestParams::new("send_message_batch").with_arguments(
                json!({
                    "chat_id": "-202",
                    "items": [
                        {
                            "kind": "text",
                            "text": "Добрый день! Прикладываю скрин и квитанцию."
                        },
                        {
                            "kind": "photo",
                            "file_path": screenshot_path,
                            "approved_sha256": screenshot_sha256,
                            "caption": "Скрин 1/2: статус заказа <ok> & детали"
                        },
                        {
                            "kind": "document",
                            "file_path": report_path,
                            "approved_sha256": report_sha256,
                            "caption": "Квитанция заказа"
                        }
                    ],
                    "topic_id": 44,
                    "silent": true,
                    "noforwards": true
                })
                .as_object()
                .unwrap()
                .clone(),
            ),
        )
        .await?;
    assert_eq!(
        prepared.is_error,
        Some(false),
        "send_message_batch failed: {:?}",
        prepared.structured_content
    );
    let prepared = prepared.structured_content.expect("prepared message batch");
    assert_eq!(
        prepared.pointer("/data/action/kind").and_then(Value::as_str),
        Some("send_message_batch")
    );
    let mutation_id =
        prepared.pointer("/data/mutation_id").and_then(Value::as_str).unwrap().to_string();

    // Request approval and verify ONE card is rendered instead of 3.
    let requested = client
        .call_tool(CallToolRequestParams::new("request_mutation_approval").with_arguments(
            json!({
                "purpose": "Отправить серию доказательств в поддержку одним подтверждением",
                "mutation_id": mutation_id,
                "approved_payload_sha256": prepared.pointer("/data/payload_sha256").and_then(Value::as_str).unwrap()
            })
            .as_object()
            .unwrap()
            .clone(),
        ))
        .await?;
    assert_eq!(requested.is_error, Some(false));
    let requested = requested.structured_content.expect("approval request");
    let approval_id =
        requested.pointer("/data/approval_id").and_then(Value::as_str).unwrap().to_string();
    let approval_message_id =
        requested.pointer("/data/approval_message_id").and_then(Value::as_i64).unwrap();

    let sent_cards = bot.sent_mutation_cards().await;
    let sent_media_cards = bot.sent_media_cards().await;
    assert_eq!(
        sent_cards.len() + sent_media_cards.len(),
        1,
        "send_message_batch must render exactly 1 approval card instead of N"
    );
    assert_eq!(
        sent_media_cards.len(),
        1,
        "batch card with photo must be rendered as a single media preview card with inline buttons"
    );
    let rendered_card = &sent_media_cards[0];
    assert!(rendered_card.has_keyboard, "approval media card must include 1-tap approval keyboard");
    assert!(rendered_card.caption_html.contains("Серия из 3 сообщений"));
    assert!(rendered_card.caption_html.contains("support-screen-1.png"));
    assert!(rendered_card.caption_html.contains("order-receipt.txt"));
    assert!(rendered_card.caption_html.contains("Добрый день! Прикладываю скрин и квитанцию."));
    assert!(rendered_card.caption_html.contains(&screenshot_sha256[..12]));
    assert!(rendered_card.caption_html.contains(&report_sha256[..12]));

    // Inject DeliveryUncertain on step 1 (photo) so step 0 succeeds, step 1 triggers retry,
    // and retry skips step 0 via step ledger + deduplicates step 1 via random_id + sends step 2.
    backend.make_next_file_send_outcome_uncertain().await;

    bot.push_mutation_decision(
        &approval_id,
        ApprovalAction::Approve,
        700,
        700,
        approval_message_id,
    )
    .await;
    wait_for_applied(&state_db_path, &approval_id).await?;

    let ledger = MutationLedger::new(state_db_path.clone());
    let approval = ledger.get_approval(&approval_id)?.unwrap();
    let result = serde_json::to_value(approval.result.unwrap())?;
    assert_eq!(result.pointer("/kind").and_then(Value::as_str), Some("message_batch_sent"));
    let result_ids = result
        .pointer("/message_ids")
        .and_then(Value::as_array)
        .expect("message_ids")
        .iter()
        .map(|v| v.as_i64().unwrap() as i32)
        .collect::<Vec<_>>();
    assert_eq!(result_ids.len(), 3);
    assert_eq!(result.pointer("/steps").and_then(Value::as_array).map(Vec::len), Some(3));

    // Verify durable step ledger has all 3 steps marked Sent with exact message_ids.
    let ledger_steps = ledger.get_message_batch_steps(&mutation_id)?;
    assert_eq!(ledger_steps.len(), 3);
    for (idx, step) in ledger_steps.iter().enumerate() {
        assert_eq!(step.item_index, idx);
        assert_eq!(step.state, MutationBatchStepState::Sent);
        assert_eq!(step.message_id, Some(result_ids[idx]));
    }

    // Verify ZERO duplicates and that step 0 (text) was NEVER re-called on retry!
    assert_eq!(
        backend.text_send_call_count().await,
        1,
        "step 0 (text) must be skipped on retry via persistent step ledger"
    );
    assert_eq!(
        backend.file_send_call_count().await,
        3,
        "photo attempted twice (uncertain + deduped retry) + document once"
    );
    let sent = backend.sent_messages().await;
    assert_eq!(sent.len(), 3, "exactly 3 messages delivered in order with zero duplicates");
    assert_eq!(sent[0].text, "Добрый день! Прикладываю скрин и квитанцию.");
    assert_eq!(sent[1].text, "Скрин 1/2: статус заказа <ok> & детали");
    assert_eq!(sent[2].text, "Квитанция заказа");
    for msg in &sent {
        assert_eq!(backend.get_message_topic_id(None, "-202", msg.message_id).await?, Some(44));
    }

    // Verify media outbox artifacts were cleaned up after Applied.
    for idx in [1usize, 2usize] {
        let artifact_id = prepared
            .pointer(&format!("/data/action/items/{idx}/artifact/artifact_id"))
            .and_then(Value::as_str)
            .unwrap();
        let artifact_path = state_db_path.with_extension("outbox").join(artifact_id);
        let mut removed = !artifact_path.exists();
        for _ in 0..100 {
            if removed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            removed = !artifact_path.exists();
        }
        assert!(removed, "batch artifact {idx} must be cleaned up after apply");
    }

    // Re-tapping Approve after Applied must be a complete no-op.
    bot.push_mutation_decision(
        &approval_id,
        ApprovalAction::Approve,
        700,
        700,
        approval_message_id,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(backend.sent_messages().await.len(), 3);
    assert_eq!(backend.text_send_call_count().await, 1);
    assert_eq!(backend.file_send_call_count().await, 3);

    worker.abort();
    client.cancel().await?;
    server_task.await??;
    Ok(())
}

#[test]
fn step_ledger_never_downgrades_sent_step_on_error_or_retry() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let ledger = MutationLedger::new(temp.path().join("state.sqlite"));
    let action = MutationAction::SendMessageBatch {
        chat_id: "-202".to_string(),
        items: vec![
            MutationBatchItem {
                kind: MutationBatchItemKind::Text,
                text: "First".to_string(),
                artifact: None,
                random_id: 1001,
            },
            MutationBatchItem {
                kind: MutationBatchItemKind::Text,
                text: "Second".to_string(),
                artifact: None,
                random_id: 1002,
            },
        ],
        reply_to_message_id: None,
        topic_id: None,
        silent: false,
        noforwards: false,
    };
    let prepared = ledger.prepare(700, action, VALID_SHA256.to_string())?;
    let mutation_id = prepared.public.mutation_id;

    ledger.record_message_batch_step_sent(&mutation_id, 0, 1001, 501, 1_700_000_001)?;
    ledger.record_message_batch_step_error(
        &mutation_id,
        0,
        1001,
        MutationBatchStepState::Failed,
        "LATE_ERROR",
        1_700_000_002,
    )?;
    ledger.record_message_batch_step_sent(&mutation_id, 0, 1001, 999, 1_700_000_003)?;

    let steps = ledger.get_message_batch_steps(&mutation_id)?;
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].state, MutationBatchStepState::Sent);
    assert_eq!(
        steps[0].message_id,
        Some(501),
        "committed message_id must remain immutable once sent"
    );
    assert_eq!(steps[0].last_error_code, None);
    Ok(())
}

fn valid_text_spec(text: String) -> MessageBatchItemSpec {
    MessageBatchItemSpec {
        kind: MutationBatchItemKind::Text,
        text: Some(text),
        file_path: None,
        approved_sha256: None,
        caption: String::new(),
    }
}

fn valid_media_spec(kind: MutationBatchItemKind, caption: String) -> MessageBatchItemSpec {
    MessageBatchItemSpec {
        kind,
        text: None,
        file_path: Some(PathBuf::from("/tmp/managed/item.png")),
        approved_sha256: Some(VALID_SHA256.to_string()),
        caption,
    }
}

fn shared_prop_ledger() -> &'static MutationLedger {
    static SHARED: std::sync::OnceLock<(tempfile::TempDir, MutationLedger)> =
        std::sync::OnceLock::new();
    &SHARED
        .get_or_init(|| {
            let dir = tempfile::tempdir().expect("tempdir for proptest ledger");
            let ledger = MutationLedger::new(dir.path().join("state.sqlite"));
            (dir, ledger)
        })
        .1
}

proptest! {
    #![proptest_config(ProptestConfig {
        failure_persistence: None,
        cases: 64,
        ..ProptestConfig::default()
    })]

    #[test]
    fn prop_batch_count_boundaries(count in 0usize..=24usize) {
        let items = (0..count)
            .map(|i| valid_text_spec(format!("item {i}")))
            .collect::<Vec<_>>();
        let res = validate_message_batch_spec("-202", &items, None, None);
        if (MESSAGE_BATCH_MIN_ITEMS..=MESSAGE_BATCH_MAX_ITEMS).contains(&count) {
            prop_assert!(res.is_ok(), "expected ok for count={count}, got {res:?}");
        } else {
            prop_assert!(res.is_err(), "expected err for count={count}");
        }
    }

    #[test]
    fn prop_single_chat_id_rejects_blank_or_multi_peer(
        a in "[a-zA-Z0-9_@-]{1,12}",
        b in "[a-zA-Z0-9_@-]{1,12}",
    ) {
        let items = vec![valid_text_spec("one".into()), valid_text_spec("two".into())];
        prop_assert!(validate_message_batch_spec("", &items, None, None).is_err());
        prop_assert!(validate_message_batch_spec("   ", &items, None, None).is_err());
        let two_peers = format!("{a} {b}");
        prop_assert!(validate_message_batch_spec(&two_peers, &items, None, None).is_err());
        prop_assert!(validate_message_batch_spec(&a, &items, None, None).is_ok());
    }

    #[test]
    fn prop_text_utf16_limit_and_nul_rejected(len in 1usize..=4300usize) {
        let text = "a".repeat(len);
        let items = vec![valid_text_spec(text), valid_text_spec("ok".into())];
        let res = validate_message_batch_spec("-202", &items, None, None);
        if len <= MESSAGE_BATCH_MAX_TEXT_UTF16 {
            prop_assert!(res.is_ok());
        } else {
            prop_assert!(res.is_err());
        }
        let with_nul = vec![valid_text_spec("hello\0world".into()), valid_text_spec("ok".into())];
        prop_assert!(validate_message_batch_spec("-202", &with_nul, None, None).is_err());
    }

    #[test]
    fn prop_media_sha256_and_caption_invariants(
        bad_sha in "[0-9a-f]{0,63}|[g-z]{64}",
        caption in "[^\\x00]{0,200}",
        is_photo in any::<bool>(),
    ) {
        let kind = if is_photo {
            MutationBatchItemKind::Photo
        } else {
            MutationBatchItemKind::Document
        };
        let valid_items = vec![
            valid_media_spec(kind, caption.clone()),
            valid_text_spec("second".into()),
        ];
        prop_assert!(validate_message_batch_spec("-202", &valid_items, None, None).is_ok());

        let bad_sha_items = vec![
            MessageBatchItemSpec {
                kind,
                text: None,
                file_path: Some(PathBuf::from("/tmp/managed/item.png")),
                approved_sha256: Some(bad_sha),
                caption,
            },
            valid_text_spec("second".into()),
        ];
        prop_assert!(validate_message_batch_spec("-202", &bad_sha_items, None, None).is_err());
    }

    #[test]
    fn prop_step_ledger_idempotency_across_arbitrary_failure_points(
        item_count in 2usize..=10usize,
        fail_step_raw in 0usize..10usize,
        retries in 1usize..=4usize,
    ) {
        let fail_step = fail_step_raw % item_count;
        let ledger = shared_prop_ledger();
        let items = (0..item_count)
            .map(|idx| MutationBatchItem {
                kind: MutationBatchItemKind::Text,
                text: format!("step {idx}"),
                artifact: None,
                random_id: 10_000 + idx as i64,
            })
            .collect::<Vec<_>>();
        let action = MutationAction::SendMessageBatch {
            chat_id: "-202".to_string(),
            items: items.clone(),
            reply_to_message_id: None,
            topic_id: None,
            silent: false,
            noforwards: false,
        };
        let prepared = ledger.prepare(700, action, VALID_SHA256.to_string()).unwrap();
        let mutation_id = prepared.public.mutation_id;

        let mut backend_send_counts = vec![0usize; item_count];
        let mut next_msg_id = 100i32;

        // Simulate `retries` failed attempts at `fail_step`, followed by a clean final pass.
        for attempt in 0..=retries {
            let existing = ledger.get_message_batch_steps(&mutation_id).unwrap();
            let sent_map: std::collections::BTreeMap<usize, i32> = existing
                .into_iter()
                .filter_map(|row| {
                    (row.state == MutationBatchStepState::Sent)
                        .then_some(row.message_id.map(|id| (row.item_index, id)))
                        .flatten()
                })
                .collect();
            for (idx, item) in items.iter().enumerate() {
                if sent_map.contains_key(&idx) {
                    continue;
                }
                if attempt < retries && idx == fail_step {
                    ledger
                        .record_message_batch_step_error(
                            &mutation_id,
                            idx,
                            item.random_id,
                            MutationBatchStepState::OutcomeUnknown,
                            "DELIVERY_UNCERTAIN",
                            1_700_000_000 + attempt as i64,
                        )
                        .unwrap();
                    break;
                }
                backend_send_counts[idx] += 1;
                let msg_id = next_msg_id;
                next_msg_id += 1;
                ledger
                    .record_message_batch_step_sent(
                        &mutation_id,
                        idx,
                        item.random_id,
                        msg_id,
                        1_700_000_000 + attempt as i64,
                    )
                    .unwrap();
            }
        }

        let final_steps = ledger.get_message_batch_steps(&mutation_id).unwrap();
        prop_assert_eq!(final_steps.len(), item_count);
        for (idx, step) in final_steps.iter().enumerate() {
            prop_assert_eq!(step.item_index, idx);
            prop_assert_eq!(step.state, MutationBatchStepState::Sent);
            prop_assert!(step.message_id.is_some());
            prop_assert_eq!(backend_send_counts[idx], 1, "step {} must be sent exactly once", idx);
        }
    }
}
