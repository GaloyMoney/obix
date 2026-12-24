use crate::error::ObixFault;
use es_entity::errlanes::Laned;
use tokio::sync::mpsc;

use std::time::Duration;

use crate::handle::{OwnedTaskHandle, spawn_supervised};

/// A message from the pg LISTEN pump to a cache loop.
pub(crate) enum NotifyMessage {
    /// A notification arrived on the subscribed channel.
    Notification(sqlx::postgres::PgNotification),
    /// The LISTEN connection was lost and has been re-established.
    /// Notifications sent while it was down are gone — the cache must
    /// resync against the tables instead of trusting the notify stream.
    Resync,
}

const INITIAL_RECONNECT_BACKOFF: Duration = Duration::from_millis(50);
const MAX_RECONNECT_BACKOFF: Duration = Duration::from_secs(5);

pub async fn spawn_pg_listener(
    pool: &sqlx::PgPool,
    channel: &'static str,
    notification_tx: mpsc::Sender<NotifyMessage>,
) -> Result<OwnedTaskHandle, sqlx::Error> {
    let pool = pool.clone();

    // The initial connection stays fail-fast: a broken setup should surface
    // at init, not as an endlessly-retrying background task.
    let mut listener = connect_and_listen(&pool, channel).await?;

    // Deliberately not wrapped in a server-lifetime span (matching the other
    // supervised loops in obix): an outer span would either pin the caller's
    // init span open until shutdown or leave reconnect/error child spans with
    // an unclosed parent during live operation. Each event span below carries
    // `channel` directly.
    let pump = async move {
        loop {
            // `try_recv` (unlike `recv`) surfaces connection loss as
            // `Ok(None)` after sqlx has already reconnected and re-issued
            // LISTEN. `recv` would swallow that marker — and any notifications sent
            // while the connection was down would be silently lost with no
            // resync, stalling every consumer until the next notification.
            match listener.try_recv().await {
                Ok(Some(notification)) => {
                    // A LISTEN connection can still receive stray channels.
                    if notification.channel() != channel {
                        continue;
                    }

                    // If send fails, receiver is dropped, so break
                    if let Err(e) = notification_tx
                        .send(NotifyMessage::Notification(notification))
                        .await
                    {
                        record_forward_failed(channel, &e);
                        break;
                    }
                }
                Ok(None) => {
                    // Connection was lost; sqlx already reconnected and
                    // re-issued LISTEN. Tell the cache to resync for
                    // whatever was notified during the gap.
                    record_connection_lost(channel);
                    if let Err(e) = notification_tx.send(NotifyMessage::Resync).await {
                        record_forward_failed(channel, &e);
                        break;
                    }
                }
                Err(error) => {
                    // Reconnecting inside `try_recv` failed (e.g. the pool
                    // was saturated at that moment). This pump must outlive
                    // transient failures: exiting here drops the notification
                    // sender, which kills the cache loop and leaves the
                    // outbox permanently deaf while every consumer still
                    // looks healthy. Rebuild the listener with capped
                    // backoff, then resync.
                    record_recv_error(channel, &error);
                    let mut backoff = INITIAL_RECONNECT_BACKOFF;
                    listener = loop {
                        tokio::time::sleep(backoff).await;
                        match connect_and_listen(&pool, channel).await {
                            Ok(listener) => break listener,
                            Err(error) => {
                                record_reconnect_failed(channel, error);
                                backoff = (backoff * 2).min(MAX_RECONNECT_BACKOFF);
                            }
                        }
                    };
                    record_reconnected(channel);
                    // Resync only after LISTEN is active again: anything
                    // published before this point is covered by the resync
                    // (the head re-read happens after), anything after by
                    // regular notifications.
                    if let Err(e) = notification_tx.send(NotifyMessage::Resync).await {
                        record_forward_failed(channel, &e);
                        break;
                    }
                }
            }
        }
    };

    Ok(OwnedTaskHandle::new(spawn_supervised(
        "obix::pg_listener",
        pump,
    )))
}

async fn connect_and_listen(
    pool: &sqlx::PgPool,
    channel: &'static str,
) -> Result<sqlx::postgres::PgListener, sqlx::Error> {
    let mut listener = sqlx::postgres::PgListener::connect_with(pool).await?;
    listener.listen(channel).await?;
    Ok(listener)
}

#[tracing::instrument(
    name = "obix.pg_listener.recv_error",
    level = "error",
    skip_all,
    fields(otel.status_code = "ERROR", channel = channel, error = %error),
)]
fn record_recv_error(channel: &'static str, error: &sqlx::Error) {}

#[tracing::instrument(
    name = "obix.pg_listener.connection_lost",
    level = "error",
    skip_all,
    fields(otel.status_code = "ERROR", channel = channel),
)]
fn record_connection_lost(channel: &'static str) {}

#[tracing::instrument(
    name = "obix.pg_listener.reconnect_failed",
    level = "error",
    skip_all,
    fields(
        otel.status_code = "ERROR",
        channel = channel,
        error = tracing::field::Empty,
        error.lane = tracing::field::Empty,
        error.code = tracing::field::Empty,
        error.level = tracing::field::Empty,
        exception.message = tracing::field::Empty,
        exception.type = tracing::field::Empty,
    ),
)]
fn record_reconnect_failed(channel: &'static str, fault: impl Into<ObixFault>) {
    fault.into().record(&tracing::Span::current());
}

#[tracing::instrument(
    name = "obix.pg_listener.reconnected",
    level = "warn",
    skip_all,
    fields(channel = channel),
)]
fn record_reconnected(channel: &'static str) {}

#[tracing::instrument(
    name = "obix.pg_listener.forward_failed",
    level = "error",
    skip_all,
    fields(otel.status_code = "ERROR", channel = channel, error = %error),
)]
fn record_forward_failed<T>(channel: &'static str, error: &tokio::sync::mpsc::error::SendError<T>) {
}

#[cfg(test)]
mod tests {
    use super::{record_connection_lost, record_reconnected};
    use crate::handle::spawn_supervised;
    use opentelemetry::trace::{SpanId, TracerProvider as _};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tracing_subscriber::layer::SubscriberExt as _;

    #[test]
    fn pg_listener_does_not_pin_init_parent_and_records_root_event_spans() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("obix-pg-listener")));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build current-thread runtime");

        tracing::subscriber::with_default(subscriber, || {
            rt.block_on(async {
                let (recorded_tx, recorded_rx) = tokio::sync::oneshot::channel();
                let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();

                let init_span = tracing::info_span!("lana_app.init");
                let handle = init_span.in_scope(|| {
                    spawn_supervised("obix::pg_listener", async move {
                        record_connection_lost("outbox_events");
                        record_reconnected("outbox_events");
                        let _ = recorded_tx.send(());
                        let _ = stop_rx.await;
                    })
                });
                drop(init_span);

                recorded_rx.await.expect("listener recorded events");
                provider
                    .force_flush()
                    .expect("flush spans while listener alive");
                let finished = exporter.get_finished_spans().expect("finished spans");

                let init = finished
                    .iter()
                    .find(|span| span.name == "lana_app.init")
                    .expect("init span must close and export while pg_listener is still alive");
                assert_eq!(init.parent_span_id, SpanId::INVALID);
                let init_trace_id = init.span_context.trace_id();

                for span_name in [
                    "obix.pg_listener.connection_lost",
                    "obix.pg_listener.reconnected",
                ] {
                    let span = finished
                        .iter()
                        .find(|s| s.name == span_name)
                        .unwrap_or_else(|| panic!("missing {span_name} while listener alive"));
                    assert_eq!(span.parent_span_id, SpanId::INVALID);
                    assert_ne!(span.span_context.trace_id(), init_trace_id);
                    let channel_attr = span
                        .attributes
                        .iter()
                        .find(|kv| kv.key.as_str() == "channel")
                        .map(|kv| kv.value.as_str());
                    assert_eq!(channel_attr.as_deref(), Some("outbox_events"));
                }

                let _ = stop_tx.send(());
                handle.abort();
            });
        });

        provider.shutdown().expect("shutdown tracer provider");
    }
}
