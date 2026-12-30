use super::actor::{ClientOutbox, DaemonCommand};
use crate::core::{CompiledEventQuery, IdleAdmissionRequest, OverridePatch, SubscriberCooldown};
use crate::idle::IdleTelemetry;
use crate::protocol::{ClientRequest, ServerMessage};
use futures_util::{SinkExt, StreamExt};
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UnixStream;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_util::codec::{Framed, LinesCodec, LinesCodecError};
use tokio_util::sync::CancellationToken;

/// Maximum permitted wire request line length in bytes (`64 KiB`).
pub const MAX_FRAME_LEN: usize = 65_536;

const CLIENT_OUTBOX_CAPACITY: usize = 64;

async fn send_json_line_async(
    framed: &mut Framed<UnixStream, LinesCodec>,
    msg: &ServerMessage,
) -> io::Result<()> {
    let encoded =
        serde_json::to_string(msg).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    framed
        .send(encoded)
        .await
        .map_err(|e| io::Error::other(e.to_string()))
}

pub(crate) async fn handle_client_connection_async(
    client_id: u64,
    stream: UnixStream,
    tx: mpsc::Sender<DaemonCommand>,
    idle_telemetry: Arc<dyn IdleTelemetry>,
    shutdown: CancellationToken,
) {
    let mut framed = Framed::new(stream, LinesCodec::new_with_max_length(MAX_FRAME_LEN));

    let first_line = tokio::select! {
        () = shutdown.cancelled() => return,
        frame = framed.next() => match frame {
            Some(Ok(line)) => line,
            Some(Err(LinesCodecError::MaxLineLengthExceeded)) => {
                let _ = send_json_line_async(
                    &mut framed,
                    &ServerMessage::Error {
                        message: format!("request line exceeds {MAX_FRAME_LEN} byte limit"),
                    },
                )
                .await;
                return;
            }
            Some(Err(_)) | None => return,
        }
    };

    let request: ClientRequest = match serde_json::from_str(first_line.trim()) {
        Ok(req) => req,
        Err(err) => {
            let _ = send_json_line_async(
                &mut framed,
                &ServerMessage::Error {
                    message: format!("invalid request: {err}"),
                },
            )
            .await;
            return;
        }
    };

    match request {
        ClientRequest::Ping => {
            let _ = send_json_line_async(
                &mut framed,
                &ServerMessage::Pong {
                    pid: std::process::id(),
                },
            )
            .await;
        }
        ClientRequest::SetOverride {
            heavy_slots,
            jobserver_tokens,
            pause_classes,
            ttl_ms,
            actor,
            reason,
        } => {
            let (reply_tx, reply_rx) = oneshot::channel();
            let patch = OverridePatch {
                heavy_slots,
                jobserver_tokens,
                pause_classes,
                resume_classes: Vec::new(),
                reset_all: false,
                ttl_ms,
                actor,
                reason,
            };
            if tx
                .send(DaemonCommand::SetOverride {
                    patch,
                    reply: reply_tx,
                })
                .await
                .is_ok()
            {
                if let Ok(Ok(msg)) = tokio::time::timeout(Duration::from_secs(5), reply_rx).await {
                    let _ = send_json_line_async(&mut framed, &msg).await;
                }
            }
        }
        ClientRequest::ClearOverride {
            reset_all,
            resume_classes,
            actor,
            reason,
        } => {
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .send(DaemonCommand::ClearOverride {
                    reset_all,
                    resume_classes,
                    actor,
                    reason,
                    reply: reply_tx,
                })
                .await
                .is_ok()
            {
                if let Ok(Ok(msg)) = tokio::time::timeout(Duration::from_secs(5), reply_rx).await {
                    let _ = send_json_line_async(&mut framed, &msg).await;
                }
            }
        }
        ClientRequest::Reprioritize {
            request_id,
            priority_class,
            actor,
            reason,
        } => {
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .send(DaemonCommand::Reprioritize {
                    request_id,
                    priority_class,
                    actor,
                    reason,
                    reply: reply_tx,
                })
                .await
                .is_ok()
            {
                if let Ok(Ok(msg)) = tokio::time::timeout(Duration::from_secs(5), reply_rx).await {
                    let _ = send_json_line_async(&mut framed, &msg).await;
                }
            }
        }
        ClientRequest::CancelQueued {
            request_id,
            actor,
            reason,
        } => {
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .send(DaemonCommand::CancelQueued {
                    request_id,
                    actor,
                    reason,
                    reply: reply_tx,
                })
                .await
                .is_ok()
            {
                if let Ok(Ok(msg)) = tokio::time::timeout(Duration::from_secs(5), reply_rx).await {
                    let _ = send_json_line_async(&mut framed, &msg).await;
                }
            }
        }
        ClientRequest::TryAcquireIdle {
            pid,
            command,
            min_human_idle_ms,
            require_ac,
            headless_is_idle,
            provenance,
        } => {
            // Sample OS idle telemetry asynchronously off the single-threaded Tokio reactor.
            let idle_sample = tokio::select! {
                () = shutdown.cancelled() => return,
                res = tokio::task::spawn_blocking(move || idle_telemetry.sample_idle()) => {
                    res.unwrap_or_default()
                }
            };
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .send(DaemonCommand::TryAcquireIdle {
                    client_id,
                    pid,
                    command,
                    idle_req: IdleAdmissionRequest {
                        min_human_idle_ms,
                        require_ac,
                        headless_is_idle,
                    },
                    idle_sample,
                    provenance,
                    reply: reply_tx,
                })
                .await
                .is_err()
            {
                return;
            }

            let Ok(Ok(msg)) = tokio::time::timeout(Duration::from_secs(5), reply_rx).await else {
                return;
            };
            let granted = matches!(msg, ServerMessage::Granted { .. });
            if send_json_line_async(&mut framed, &msg).await.is_err() {
                if granted {
                    let _ = tx
                        .send(DaemonCommand::Release {
                            client_id,
                            exit_code: None,
                        })
                        .await;
                }
                return;
            }
            if !granted {
                return;
            }

            // Hold the single-flight idle lease until client EOF (clean exit or SIGKILL).
            let mut exit_code: Option<i32> = None;
            loop {
                tokio::select! {
                    () = shutdown.cancelled() => break,
                    frame = framed.next() => match frame {
                        Some(Ok(follow_up)) => {
                            if let Ok(ClientRequest::ReportExitStatus { exit_code: code }) =
                                serde_json::from_str::<ClientRequest>(follow_up.trim())
                            {
                                exit_code = Some(code);
                            }
                        }
                        Some(Err(_)) | None => break,
                    }
                }
            }

            let _ = tx
                .send(DaemonCommand::Release {
                    client_id,
                    exit_code,
                })
                .await;
        }
        ClientRequest::ReportChildPid { .. } | ClientRequest::ReportExitStatus { .. } => {
            let _ = send_json_line_async(
                &mut framed,
                &ServerMessage::Error {
                    message: "follow-up status reports must follow acquire on the same connection"
                        .to_string(),
                },
            )
            .await;
        }
        ClientRequest::Subscribe {
            where_expr,
            since_seq,
            cooldown_ms,
        } => {
            let query = match CompiledEventQuery::compile(where_expr.as_deref(), cooldown_ms) {
                Ok(q) => q,
                Err(err) => {
                    let _ = send_json_line_async(
                        &mut framed,
                        &ServerMessage::Error {
                            message: err.to_string(),
                        },
                    )
                    .await;
                    return;
                }
            };

            let (reply_tx, reply_rx) = oneshot::channel();
            if tx
                .send(DaemonCommand::Subscribe {
                    client_id,
                    where_expr: query.raw_expr().to_string(),
                    since_seq,
                    reply: reply_tx,
                })
                .await
                .is_err()
            {
                return;
            }

            let Ok(Ok(reg_res)) = tokio::time::timeout(Duration::from_secs(5), reply_rx).await
            else {
                return;
            };
            let mut reg = match reg_res {
                Ok(reg) => reg,
                Err(message) => {
                    let _ =
                        send_json_line_async(&mut framed, &ServerMessage::Error { message }).await;
                    return;
                }
            };

            if send_json_line_async(
                &mut framed,
                &ServerMessage::Subscribed {
                    subscriber_id: reg.subscriber_id,
                    where_expr: query.raw_expr().to_string(),
                    latest_seq: reg.latest_seq,
                },
            )
            .await
            .is_err()
            {
                let _ = tx.send(DaemonCommand::Unsubscribe { client_id }).await;
                return;
            }

            let mut last_seq_sent: u64 = 0;
            let mut cooldown = SubscriberCooldown::new(query.cooldown_ms());

            if let Some(replay) = reg.replay.take() {
                if replay.dropped > 0 {
                    if send_json_line_async(
                        &mut framed,
                        &ServerMessage::Lagged {
                            dropped: replay.dropped,
                        },
                    )
                    .await
                    .is_err()
                    {
                        let _ = tx.send(DaemonCommand::Unsubscribe { client_id }).await;
                        return;
                    }
                    let _ = tx.try_send(DaemonCommand::SubscriberStats {
                        client_id,
                        delivered_delta: 0,
                        last_event_seq: None,
                        lagged_delta: replay.dropped,
                    });
                }

                for event in replay.events {
                    let seq = event.seq;
                    let kind = event.kind();
                    let ts = event.timestamp_ms;
                    if seq > last_seq_sent && query.matches(&event) && cooldown.allow(kind, ts) {
                        if send_json_line_async(
                            &mut framed,
                            &ServerMessage::Event {
                                event: Box::new(event),
                            },
                        )
                        .await
                        .is_err()
                        {
                            let _ = tx.send(DaemonCommand::Unsubscribe { client_id }).await;
                            return;
                        }
                        last_seq_sent = seq;
                        let _ = tx.try_send(DaemonCommand::SubscriberStats {
                            client_id,
                            delivered_delta: 1,
                            last_event_seq: Some(seq),
                            lagged_delta: 0,
                        });
                    } else if seq > last_seq_sent {
                        last_seq_sent = seq;
                    }
                }
            }

            loop {
                tokio::select! {
                    () = shutdown.cancelled() => break,
                    recv = reg.rx.recv() => match recv {
                        Ok(event) => {
                            let seq = event.seq;
                            if seq <= last_seq_sent {
                                continue;
                            }
                            last_seq_sent = seq;
                            let kind = event.kind();
                            let ts = event.timestamp_ms;
                            if query.matches(&event) && cooldown.allow(kind, ts) {
                                if send_json_line_async(
                                    &mut framed,
                                    &ServerMessage::Event {
                                        event: Box::new(event),
                                    },
                                )
                                .await
                                .is_err()
                                {
                                    break;
                                }
                                let _ = tx.try_send(DaemonCommand::SubscriberStats {
                                    client_id,
                                    delivered_delta: 1,
                                    last_event_seq: Some(seq),
                                    lagged_delta: 0,
                                });
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(dropped)) => {
                            if send_json_line_async(
                                &mut framed,
                                &ServerMessage::Lagged { dropped },
                            )
                            .await
                            .is_err()
                            {
                                break;
                            }
                            let _ = tx.try_send(DaemonCommand::SubscriberStats {
                                client_id,
                                delivered_delta: 0,
                                last_event_seq: None,
                                lagged_delta: dropped,
                            });
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    },
                    frame = framed.next() => match frame {
                        Some(Ok(_)) => continue,
                        Some(Err(_)) | None => break,
                    }
                }
            }

            let _ = tx.send(DaemonCommand::Unsubscribe { client_id }).await;
        }
        ClientRequest::Acquire {
            pid,
            command,
            priority_class,
            task_epoch_ms,
            ancestor_pids,
            provenance,
            fast_lane_hint,
        } => {
            let (queued_tx, mut queued_rx) = mpsc::channel(CLIENT_OUTBOX_CAPACITY);
            let (decision_tx, decision_rx) = oneshot::channel();
            if tx
                .send(DaemonCommand::Acquire {
                    client_id,
                    pid,
                    command,
                    priority_class,
                    task_epoch_ms,
                    ancestor_pids,
                    provenance,
                    fast_lane_hint,
                    outbox: ClientOutbox {
                        queued_tx,
                        decision_tx: Some(decision_tx),
                    },
                })
                .await
                .is_err()
            {
                return;
            }

            // Multiplex the lossless admission decision (`Granted` / `Reentrant` / `Denied`),
            // bounded advisory `Queued` updates (stopped once admitted), and inbound follow-ups
            // (`ReportChildPid`, `ReportExitStatus`) until client EOF (clean exit or SIGKILL).
            let mut decision_rx = Some(decision_rx);
            let mut admitted = false;
            let mut exit_code: Option<i32> = None;
            loop {
                tokio::select! {
                    () = shutdown.cancelled() => break,
                    res = async {
                        match decision_rx.as_mut() {
                            Some(rx) => rx.await,
                            None => std::future::pending().await,
                        }
                    }, if decision_rx.is_some() => {
                        decision_rx = None;
                        match res {
                            Ok(msg) => {
                                let is_terminal_exit = matches!(
                                    msg,
                                    ServerMessage::Reentrant { .. } | ServerMessage::Denied { .. }
                                );
                                if send_json_line_async(&mut framed, &msg).await.is_err()
                                    || is_terminal_exit
                                {
                                    break;
                                }
                                admitted = true;
                            }
                            Err(_) => break,
                        }
                    }
                    maybe_msg = queued_rx.recv(), if !admitted => match maybe_msg {
                        Some(msg) => {
                            if send_json_line_async(&mut framed, &msg).await.is_err() {
                                break;
                            }
                        }
                        None => {
                            if decision_rx.is_none() {
                                break;
                            }
                        }
                    },
                    frame = framed.next() => match frame {
                        Some(Ok(follow_up)) => {
                            match serde_json::from_str::<ClientRequest>(follow_up.trim()) {
                                Ok(ClientRequest::ReportChildPid { pid: child_pid }) => {
                                    let _ = tx
                                        .send(DaemonCommand::ReportChildPid {
                                            client_id,
                                            child_pid,
                                        })
                                        .await;
                                }
                                Ok(ClientRequest::ReportExitStatus { exit_code: code }) => {
                                    exit_code = Some(code);
                                }
                                _ => {}
                            }
                        }
                        Some(Err(LinesCodecError::MaxLineLengthExceeded)) => {
                            let _ = send_json_line_async(
                                &mut framed,
                                &ServerMessage::Error {
                                    message: format!("request line exceeds {MAX_FRAME_LEN} byte limit"),
                                },
                            )
                            .await;
                            break;
                        }
                        Some(Err(_)) | None => break,
                    }
                }
            }

            let _ = tx
                .send(DaemonCommand::Release {
                    client_id,
                    exit_code,
                })
                .await;
        }
    }
}
