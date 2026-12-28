mod common;

use rmcp::{ServiceExt, model::CallToolRequestParams};
use serde_json::json;
use std::collections::HashSet;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::sync::Arc;
use std::time::Duration;
use telegram_personal_mcp::{
    FakeTelegramBackend, McpServer, McpServerSettings, TelegramBackend,
    daemon::{
        AcquireOutcome, ConnectionLimiter, DaemonConnectionLimits, DaemonLease, DaemonPaths,
        bind_private_listeners, connect_existing, connect_existing_read_only,
        partition_connection_limits, run_accept_loop_with_listeners,
    },
};
use tokio::net::UnixStream;
use tokio::sync::watch;

fn demo_server(dir: &std::path::Path, compact: bool) -> McpServer {
    common::write_empty_client_targets(dir).expect("write client-targets.json");
    let backend: Arc<dyn TelegramBackend> = Arc::new(FakeTelegramBackend::fixture());
    let settings = McpServerSettings {
        attachment_cache_dir: dir.join("attachments"),
        state_db_path: dir.join("state.sqlite"),
        ..McpServerSettings::default()
    };
    McpServer::with_settings(backend, settings)
        .with_message_cache_path(dir.join("message-cache.sqlite"))
        .with_compact_tool_discovery(compact)
}

#[tokio::test]
async fn read_only_socket_isolates_mutations_while_preserving_pulselead_reads_and_attachments()
-> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let paths = DaemonPaths::new(temp.path().join("daemon"));
    let ro_path = paths
        .read_only_socket_path
        .clone()
        .expect("default DaemonPaths must configure daemon-ro.sock");

    let mut lease = match DaemonLease::try_acquire(paths.clone())? {
        AcquireOutcome::Acquired(lease) => lease,
        AcquireOutcome::AlreadyRunning => anyhow::bail!("unexpected existing daemon"),
    };
    let listeners = bind_private_listeners(&mut lease)?;
    assert_eq!(fs::symlink_metadata(&paths.base_dir)?.mode() & 0o777, 0o700);
    assert_eq!(fs::symlink_metadata(&paths.socket_path)?.mode() & 0o777, 0o600);
    assert_eq!(fs::symlink_metadata(&ro_path)?.mode() & 0o777, 0o600);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let limits = DaemonConnectionLimits::new(16, Duration::from_secs(5));
    let (primary_cap, ro_cap) = partition_connection_limits(limits.max_connections);
    let primary_limiter = ConnectionLimiter::new(primary_cap);
    let ro_limiter = ConnectionLimiter::new(ro_cap);
    let server = demo_server(temp.path(), true);

    let daemon_future = async {
        run_accept_loop_with_listeners(
            server,
            listeners.primary(),
            listeners.read_only(),
            shutdown_rx,
            limits,
            primary_limiter,
            Some(ro_limiter),
        )
        .await
    };

    let test_future = async {
        let res = async {
            // 1. Connect to the read-only socket and inspect its advertised surface.
            let ro_stream = connect_existing_read_only(&paths).await?;
            let ro_client = ().serve(ro_stream).await?;
            let ro_tools = ro_client.list_all_tools().await?;
            let ro_names: HashSet<String> =
                ro_tools.iter().map(|tool| tool.name.to_string()).collect();

            for required_ro in [
                "health",
                "list_dialogs",
                "read_chat",
                "read_context",
                "get_message",
                "search_tools",
                "describe_tool",
                "invoke_read_only_tool",
            ] {
                assert!(
                    ro_names.contains(required_ro),
                    "read-only socket must expose {required_ro}; got {ro_names:?}"
                );
            }

            for forbidden_mut in [
                "invoke_tool",
                "prepare_message",
                "prepare_rich_message",
                "request_send_approval",
                "cancel_send_approval",
                "send_operator_bot_rich_message",
                "send_saved_rich_message",
                "request_mutation_approval",
                "cancel_mutation_approval",
                "apply_external_owner_scheduled_mutation",
            ] {
                assert!(
                    !ro_names.contains(forbidden_mut),
                    "read-only socket must hide mutation tool {forbidden_mut}"
                );
            }

            // Every advertised tool on the RO socket must declare read_only_hint = true (or be download_attachment).
            for tool in &ro_tools {
                let is_ro =
                    tool.annotations.as_ref().and_then(|a| a.read_only_hint).unwrap_or(false);
                assert!(
                    is_ro || tool.name == "download_attachment",
                    "unexpected non-read-only tool exposed on RO socket: {}",
                    tool.name
                );
            }

            // 2. Read-only calls succeed over daemon-ro.sock.
            let health = ro_client.call_tool(CallToolRequestParams::new("health")).await?;
            assert_ne!(health.is_error, Some(true));

            let dialogs = ro_client
                .call_tool(
                    CallToolRequestParams::new("list_dialogs")
                        .with_arguments(json!({"limit": 5}).as_object().cloned().unwrap()),
                )
                .await?;
            assert_ne!(dialogs.is_error, Some(true));

            // 3. Discovery over daemon-ro.sock hides mutation tools.
            let search = ro_client
                .call_tool(CallToolRequestParams::new("search_tools").with_arguments(
                    json!({"query": "prepare_message"}).as_object().cloned().unwrap(),
                ))
                .await?;
            let search_data = search
                .structured_content
                .as_ref()
                .and_then(|v| v.get("data"))
                .expect("search_tools must return structured data");
            assert_eq!(
                search_data.get("total_matches").and_then(|v| v.as_u64()),
                Some(0),
                "search_tools on RO socket must return 0 matches for prepare_message: {search:?}"
            );
            assert!(
                search_data
                    .get("tools")
                    .and_then(|v| v.as_array())
                    .is_some_and(|arr| arr.is_empty()),
                "search_tools on RO socket leaked prepare_message in tools list: {search:?}"
            );

            let desc_mut = ro_client
                .call_tool(CallToolRequestParams::new("describe_tool").with_arguments(
                    json!({"name": "prepare_message"}).as_object().cloned().unwrap(),
                ))
                .await?;
            let desc_mut_text = serde_json::to_string(&desc_mut)?;
            assert!(
                desc_mut_text.contains("READ_ONLY_SOCKET_DENIED"),
                "describe_tool(prepare_message) on RO socket must deny: {desc_mut_text}"
            );

            let desc_dl = ro_client
                .call_tool(CallToolRequestParams::new("describe_tool").with_arguments(
                    json!({"name": "download_attachment"}).as_object().cloned().unwrap(),
                ))
                .await?;
            assert_ne!(desc_dl.is_error, Some(true));

            // 4. Direct, gateway, and nested-gateway mutation calls MUST fail closed with -32602.
            let direct_mut_err = ro_client
                .call_tool(CallToolRequestParams::new("prepare_message").with_arguments(
                    json!({"chat_id": "101", "text": "blocked"}).as_object().cloned().unwrap(),
                ))
                .await
                .expect_err("prepare_message must be rejected on RO socket");
            assert!(
                direct_mut_err.to_string().contains("read-only"),
                "unexpected error for direct prepare_message: {direct_mut_err}"
            );

            for target in
                ["prepare_message", "request_send_approval", "delete_messages", "invoke_tool"]
            {
                let gw_err = ro_client
                    .call_tool(CallToolRequestParams::new("invoke_tool").with_arguments(
                        json!({"name": target, "arguments": {}}).as_object().cloned().unwrap(),
                    ))
                    .await
                    .expect_err(&format!("invoke_tool({target}) must be rejected on RO socket"));
                assert!(
                    gw_err.to_string().contains("read-only")
                        || gw_err.to_string().contains("non-gateway")
                        || gw_err.to_string().contains("-32602"),
                    "unexpected error for invoke_tool({target}): {gw_err}"
                );
            }

            let ro_gw_mut_err = ro_client
            .call_tool(
                CallToolRequestParams::new("invoke_read_only_tool").with_arguments(
                    json!({"name": "prepare_message", "arguments": {"chat_id": "101", "text": "x"}})
                        .as_object()
                        .cloned()
                        .unwrap(),
                ),
            )
            .await
            .expect_err("invoke_read_only_tool(prepare_message) must fail closed on RO socket");
            assert!(
                ro_gw_mut_err.to_string().contains("read-only")
                    || ro_gw_mut_err.to_string().contains("-32602"),
                "unexpected error for invoke_read_only_tool(prepare_message): {ro_gw_mut_err}"
            );

            // 5. PulseLead compatibility: invoke_read_only_tool(get_user_info) and invoke_tool(download_attachment)
            // both succeed cleanly end-to-end against fixture data!
            let ro_gw = ro_client
                .call_tool(
                    CallToolRequestParams::new("invoke_read_only_tool").with_arguments(
                        json!({"name": "get_user_info", "arguments": {"user_ref": "@alex"}})
                            .as_object()
                            .cloned()
                            .unwrap(),
                    ),
                )
                .await?;
            assert_ne!(ro_gw.is_error, Some(true));

            let dl_gw = ro_client
                .call_tool(
                    CallToolRequestParams::new("invoke_tool").with_arguments(
                        json!({
                            "name": "download_attachment",
                            "arguments": {"chat_id": "@alex", "message_id": 11}
                        })
                        .as_object()
                        .cloned()
                        .unwrap(),
                    ),
                )
                .await?;
            assert_ne!(
                dl_gw.is_error,
                Some(true),
                "download_attachment via invoke_tool must succeed on RO socket: {dl_gw:?}"
            );

            // 6. Primary socket (`daemon.sock`) keeps full read-write surface concurrently.
            let rw_stream = connect_existing(&paths).await?;
            let rw_client = ().serve(rw_stream).await?;
            let rw_tools = rw_client.list_all_tools().await?;
            let rw_names: HashSet<String> =
                rw_tools.iter().map(|tool| tool.name.to_string()).collect();
            assert!(rw_names.contains("invoke_tool"));
            assert!(rw_names.contains("prepare_message"));
            assert!(rw_names.contains("request_send_approval"));

            ro_client.cancel().await?;
            rw_client.cancel().await?;
            Ok::<(), anyhow::Error>(())
        }
        .await;
        let _ = shutdown_tx.send(true);
        res
    };

    let (accept_err, test_res) = tokio::join!(daemon_future, test_future);
    test_res?;
    assert!(accept_err.is_none());

    drop(listeners);
    drop(lease);
    assert!(!paths.socket_path.exists(), "primary socket must be removed on drop");
    assert!(!ro_path.exists(), "read-only socket must be removed on drop");
    Ok(())
}

#[tokio::test]
async fn read_only_socket_non_compact_hides_mutations_and_cannot_starve_primary_socket()
-> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let paths = DaemonPaths::new(temp.path().join("daemon-iso"));
    let ro_path = paths.read_only_socket_path.clone().expect("ro path");

    let mut lease = match DaemonLease::try_acquire(paths.clone())? {
        AcquireOutcome::Acquired(lease) => lease,
        AcquireOutcome::AlreadyRunning => anyhow::bail!("unexpected existing daemon"),
    };
    let listeners = bind_private_listeners(&mut lease)?;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    // Partition 4 total slots -> 2 primary + 2 read-only.
    let limits = DaemonConnectionLimits::new(4, Duration::from_secs(5));
    let (primary_cap, ro_cap) = partition_connection_limits(limits.max_connections);
    assert_eq!((primary_cap, ro_cap), (2, 2));
    let primary_limiter = ConnectionLimiter::new(primary_cap);
    let ro_limiter = ConnectionLimiter::new(ro_cap);
    let observed_ro = ro_limiter.clone();
    let server = demo_server(temp.path(), false);

    let daemon_future = async {
        run_accept_loop_with_listeners(
            server,
            listeners.primary(),
            listeners.read_only(),
            shutdown_rx,
            limits,
            primary_limiter,
            Some(ro_limiter),
        )
        .await
    };

    let test_future = async {
        let res = async {
            // 1. Non-compact RO tools/list still contains ZERO mutation tools.
            let ro_client = ().serve(connect_existing_read_only(&paths).await?).await?;
            let ro_tools = ro_client.list_all_tools().await?;
            assert!(!ro_tools.is_empty());
            for tool in &ro_tools {
                let is_ro =
                    tool.annotations.as_ref().and_then(|a| a.read_only_hint).unwrap_or(false);
                assert!(
                    is_ro || tool.name == "download_attachment",
                    "non-compact RO socket leaked non-read-only tool: {}",
                    tool.name
                );
            }

            // 2. Saturate the read-only pool (slot 1 is ro_client; slot 2 is raw stalled connection).
            let _ro_stall = UnixStream::connect(&ro_path).await?;
            tokio::time::timeout(Duration::from_millis(500), async {
                while observed_ro.available_slots() > 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("RO socket pool must saturate to 0 available slots");

            // 3. Even while daemon-ro.sock is 100% saturated, primary daemon.sock MUST serve immediately!
            let rw_client = ().serve(connect_existing(&paths).await?).await?;
            let rw_health = rw_client.call_tool(CallToolRequestParams::new("health")).await?;
            assert_ne!(rw_health.is_error, Some(true));

            rw_client.cancel().await?;
            ro_client.cancel().await?;
            Ok::<(), anyhow::Error>(())
        }
        .await;
        let _ = shutdown_tx.send(true);
        res
    };

    let (accept_err, test_res) = tokio::join!(daemon_future, test_future);
    test_res?;
    assert!(accept_err.is_none());
    Ok(())
}
