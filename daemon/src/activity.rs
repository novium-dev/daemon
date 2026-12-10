// SPDX-License-Identifier: AGPL-3.0-only
use crate::backend::sign_node_request;
use crate::{Daemon, DaemonExtra};
use core::time::Duration;
use daemon_common::activity::{ActivityEvent, activity_authorization};
use sqlx::{MySql, QueryBuilder, query};
use std::io;
use std::sync::Arc;
use tracing::{debug, warn};

const BATCH_SIZE: u32 = 100;
const FLUSH_INTERVAL: Duration = Duration::from_secs(5);

impl<T: DaemonExtra> Daemon<T> {
    /// Stores an activity event, which is reported to the backend in the background.
    /// Events without an actor are not tracked.
    pub(crate) fn record_activity(
        &self,
        actor: Option<i32>,
        event: impl FnOnce(i32) -> ActivityEvent,
    ) {
        let Some(actor) = actor else {
            return;
        };
        let event = event(actor);
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn(async move {
            let payload = match serde_json::to_string(&event) {
                Ok(payload) => payload,
                Err(err) => {
                    warn!("Failed to serialize activity event: {err:?}");
                    return;
                }
            };
            if let Err(err) = query!(
                "INSERT INTO `activity_outbox` (`event`) VALUES (?)",
                payload
            )
            .execute(&*conn)
            .await
            {
                warn!("Failed to store activity event: {err:?}");
            }
        });
    }
}

/// Reports stored activity events to the backend until the daemon shuts down.
pub(crate) async fn run(daemon: Daemon<impl DaemonExtra>) {
    loop {
        tokio::select! {
            () = daemon.shutdown_token.cancelled() => return,
            () = tokio::time::sleep(FLUSH_INTERVAL) => {}
        }
        loop {
            match flush(&daemon).await {
                Ok(true) => {}
                Ok(false) => break,
                Err(err) => {
                    debug!("Failed to report activity to the backend: {err:?}");
                    break;
                }
            }
        }
    }
}

/// Sends one batch of events and returns whether more are waiting.
async fn flush(daemon: &Daemon<impl DaemonExtra>) -> Result<bool, io::Error> {
    let rows = query!(
        "SELECT `id`, `event` FROM `activity_outbox` ORDER BY `id` LIMIT ?",
        BATCH_SIZE
    )
    .fetch_all(&*daemon.conn)
    .await
    .map_err(io::Error::other)?;
    if rows.is_empty() {
        return Ok(false);
    }
    let more = rows.len() >= BATCH_SIZE as usize;

    let mut ids = Vec::with_capacity(rows.len());
    let mut events = Vec::with_capacity(rows.len());
    for row in rows {
        ids.push(row.id);
        match serde_json::from_str::<ActivityEvent>(&row.event) {
            Ok(event) => events.push(event),
            Err(err) => warn!("Dropping unreadable activity event: {err:?}"),
        }
    }

    if !events.is_empty() {
        let mut url = daemon
            .config
            .backend_url
            .join("/api/internal/daemon/activity")
            .map_err(io::Error::other)?;
        url.query_pairs_mut()
            .append_pair("node", &daemon.key.id.to_string());
        let authorization = activity_authorization(&events).map_err(io::Error::other)?;

        sign_node_request(daemon, daemon.client.post(url), authorization)?
            .json(&events)
            .send()
            .await
            .map_err(io::Error::other)?
            .error_for_status()
            .map_err(io::Error::other)?;
    }

    let mut delete = QueryBuilder::<MySql>::new("DELETE FROM `activity_outbox` WHERE `id` IN (");
    let mut separated = delete.separated(", ");
    for id in ids {
        separated.push_bind(id);
    }
    separated.push_unseparated(")");
    delete
        .build()
        .execute(&*daemon.conn)
        .await
        .map_err(io::Error::other)?;

    Ok(more)
}
