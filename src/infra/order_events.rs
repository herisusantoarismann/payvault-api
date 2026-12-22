use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use futures_util::StreamExt;
use redis::{aio::ConnectionManager, AsyncCommands};
use tokio::sync::broadcast;
use uuid::Uuid;

pub const ORDER_EVENTS_PREFIX: &str = "order:events:";
pub const ORDER_EVENTS_PATTERN: &str = "order:events:*";
const REDIS_PUBLISH_TIMEOUT: Duration = Duration::from_millis(250);
const CHANNEL_CAPACITY: usize = 32;

#[derive(Clone, Default)]
pub struct OrderEventHub {
    channels: Arc<Mutex<HashMap<Uuid, broadcast::Sender<String>>>>,
}

pub struct OrderSubscription {
    order_id: Uuid,
    hub: OrderEventHub,
    rx: broadcast::Receiver<String>,
}

impl OrderSubscription {
    pub async fn recv(&mut self) -> Result<String, broadcast::error::RecvError> {
        self.rx.recv().await
    }
}

impl Drop for OrderSubscription {
    fn drop(&mut self) {
        let mut map = self
            .hub
            .channels
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(sender) = map.get(&self.order_id) {
            if sender.receiver_count() == 0 {
                map.remove(&self.order_id);
            }
        }
    }
}

impl OrderEventHub {
    pub fn subscribe(&self, order_id: Uuid) -> OrderSubscription {
        let rx = {
            let mut map = self
                .channels
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let sender = map
                .entry(order_id)
                .or_insert_with(|| broadcast::channel(CHANNEL_CAPACITY).0);
            sender.subscribe()
        };

        OrderSubscription {
            order_id,
            hub: self.clone(),
            rx,
        }
    }

    pub fn publish_local(&self, order_id: Uuid, payload: String) {
        let sender = {
            let map = self
                .channels
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            map.get(&order_id).cloned()
        };
        if let Some(tx) = sender {
            let _ = tx.send(payload);
        }
    }
}

pub fn order_event_channel(order_id: Uuid) -> String {
    format!("{ORDER_EVENTS_PREFIX}{order_id}")
}

pub async fn publish_order_event(
    redis: &ConnectionManager,
    hub: &OrderEventHub,
    order_id: Uuid,
    payload: &str,
) {
    hub.publish_local(order_id, payload.to_string());

    let mut conn = redis.clone();
    let channel = order_event_channel(order_id);
    match tokio::time::timeout(
        REDIS_PUBLISH_TIMEOUT,
        conn.publish::<_, _, ()>(&channel, payload),
    )
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            tracing::warn!(error = %err, order_id = %order_id, "Failed to publish order status event");
        }
        Err(_) => {
            tracing::warn!(order_id = %order_id, "Timed out publishing order status event");
        }
    }
}

pub fn spawn_order_event_listener(
    redis_url: String,
    hub: OrderEventHub,
    shutdown: Arc<AtomicBool>,
) {
    tokio::spawn(async move {
        let mut backoff_secs = 1u64;
        while !shutdown.load(Ordering::Relaxed) {
            let client = match redis::Client::open(redis_url.as_str()) {
                Ok(c) => c,
                Err(err) => {
                    tracing::warn!(error = %err, "Failed to create Redis client for order event hub");
                    tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                    backoff_secs = (backoff_secs * 2).min(30);
                    continue;
                }
            };

            let mut pubsub = match client.get_async_pubsub().await {
                Ok(ps) => ps,
                Err(err) => {
                    tracing::warn!(error = %err, "Failed to connect Redis Pub/Sub for order event hub");
                    tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                    backoff_secs = (backoff_secs * 2).min(30);
                    continue;
                }
            };

            if let Err(err) = pubsub.psubscribe(ORDER_EVENTS_PATTERN).await {
                tracing::warn!(error = %err, "Failed to psubscribe order events channel");
                tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                backoff_secs = (backoff_secs * 2).min(30);
                continue;
            }

            backoff_secs = 1;
            tracing::info!(pattern = ORDER_EVENTS_PATTERN, "Order event hub subscribed");

            let mut stream = pubsub.on_message();
            loop {
                tokio::select! {
                    maybe_msg = stream.next() => {
                        let Some(msg) = maybe_msg else {
                            tracing::warn!("Order event Pub/Sub stream ended, reconnecting");
                            break;
                        };
                        let channel = msg.get_channel_name();
                        let Some(id_str) = channel.strip_prefix(ORDER_EVENTS_PREFIX) else {
                            continue;
                        };
                        let Ok(order_id) = Uuid::parse_str(id_str) else {
                            continue;
                        };
                        if let Ok(payload) = msg.get_payload::<String>() {
                            hub.publish_local(order_id, payload);
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {
                        if shutdown.load(Ordering::Relaxed) {
                            return;
                        }
                    }
                }
            }
        }
    });
}
