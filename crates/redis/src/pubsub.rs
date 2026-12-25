//! Subscription intent survives a Sentinel promotion or a lost transport.
//! redis-rs handles the wire protocol, cluster routing and acknowledgements.

use crate::{Backend, CONNECT, Client, Error, RESPONSE};
use crossfire::{AsyncRx, MTx, mpsc::List};
use futures_util::StreamExt;
use redis::{ProtocolVersion, PushInfo, PushKind, cluster_async::ClusterConnection};
use std::{cell::Cell, collections::HashMap, sync::atomic::Ordering, time::Duration};
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};

const HIGH_WATER: usize = 65_536;
const PING_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub struct Message {
    pub channel: Vec<u8>,
    pub payload: Vec<u8>,
}

type Ack = oneshot::Sender<()>;
enum Action {
    Subscribe(Vec<u8>, Option<Ack>),
    Unsubscribe(Vec<u8>),
}

#[derive(Clone)]
pub struct PubSub {
    tx: mpsc::UnboundedSender<Action>,
}

impl PubSub {
    pub(crate) fn spawn(client: Client, sharded: bool) -> (Self, AsyncRx<List<Message>>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let (out, messages) = crossfire::mpsc::unbounded_async();
        client.control.clone().spawn(run(client, sharded, rx, out));
        (Self { tx }, messages)
    }

    /// Wait for confirmation, keeping the channel wanted even after timeout.
    pub async fn subscribe(&self, channel: &str, wait: Duration) -> Result<(), Error> {
        let (ack, rx) = oneshot::channel();
        let closed = |_| Error::Connection("pubsub closed".into());
        self.tx.send(Action::Subscribe(channel.as_bytes().to_vec(), Some(ack))).map_err(closed)?;
        timeout(wait, rx).await?.map_err(|_| Error::Connection("pubsub closed".into()))
    }

    pub fn subscribe_nowait(&self, channel: &str) {
        let _ = self.tx.send(Action::Subscribe(channel.as_bytes().to_vec(), None));
    }

    pub fn unsubscribe(&self, channel: &str) {
        let _ = self.tx.send(Action::Unsubscribe(channel.as_bytes().to_vec()));
    }
}

enum Transport {
    Classic(redis::aio::PubSub),
    Cluster { conn: ClusterConnection, pushes: mpsc::Receiver<PushInfo>, sharded: bool },
}

enum Event {
    Message(Message),
    Moved(Vec<u8>),
    Closed,
}

impl Transport {
    async fn connect(client: &mut Client, sharded: bool) -> Result<Self, Error> {
        let backend = client.backend.borrow_and_update().clone();
        match backend {
            Backend::Named(endpoint, _) => Ok(Self::Classic(endpoint.pubsub().await?)),
            Backend::Single { client, .. } => Ok(Self::Classic(client.get_async_pubsub().await?)),
            Backend::Cluster(_) => {
                let (tx, pushes) = mpsc::channel(HIGH_WATER);
                let builder = client.options.cluster()?.use_protocol(ProtocolVersion::RESP3).push_sender(
                    move |info: PushInfo| {
                        if matches!(
                            info.kind,
                            PushKind::Message | PushKind::SMessage | PushKind::SUnsubscribe | PushKind::Disconnection
                        ) && let Err(mpsc::error::TrySendError::Full(_)) = tx.try_send(info)
                        {
                            crate::PUBSUB_DROPPED.fetch_add(1, Ordering::Relaxed);
                        }
                        Ok::<_, ()>(())
                    },
                );
                let conn = builder.build()?.get_async_connection().await?;
                Ok(Self::Cluster { conn, pushes, sharded })
            }
        }
    }

    async fn change(&mut self, channel: &[u8], add: bool) -> Result<(), Error> {
        timeout(RESPONSE, async {
            match self {
                Self::Classic(c) if add => c.subscribe(channel).await,
                Self::Classic(c) => c.unsubscribe(channel).await,
                Self::Cluster { conn, sharded: true, .. } if add => conn.ssubscribe(channel).await,
                Self::Cluster { conn, sharded: true, .. } => conn.sunsubscribe(channel).await,
                Self::Cluster { conn, .. } if add => conn.subscribe(channel).await,
                Self::Cluster { conn, .. } => conn.unsubscribe(channel).await,
            }
        })
        .await??;
        Ok(())
    }

    async fn ping(&mut self) -> Result<(), Error> {
        match self {
            Self::Classic(c) => {
                timeout(RESPONSE, c.ping::<redis::Value>()).await??;
            }
            Self::Cluster { conn, .. } => {
                timeout(RESPONSE, redis::cmd("PING").query_async::<redis::Value>(conn)).await??;
            }
        }
        Ok(())
    }

    async fn next(&mut self) -> Event {
        match self {
            Self::Classic(c) => {
                let Some(msg) = c.on_message().next().await else { return Event::Closed };
                Event::Message(Message {
                    channel: msg.get_channel_name().as_bytes().to_vec(),
                    payload: msg.get_payload_bytes().to_vec(),
                })
            }
            Self::Cluster { pushes, .. } => {
                while let Some(info) = pushes.recv().await {
                    if info.kind == PushKind::Disconnection {
                        return Event::Closed;
                    }
                    let mut data = info.data.into_iter();
                    let Some(redis::Value::BulkString(channel)) = data.next() else { continue };
                    if info.kind == PushKind::SUnsubscribe {
                        return Event::Moved(channel);
                    }
                    if let Some(redis::Value::BulkString(payload)) = data.next() {
                        return Event::Message(Message { channel, payload });
                    }
                }
                Event::Closed
            }
        }
    }
}

type Wanted = HashMap<Vec<u8>, Vec<Ack>>;

async fn restore(client: &mut Client, sharded: bool, wanted: &mut Wanted) -> Result<Transport, Error> {
    let mut transport = timeout(CONNECT, Transport::connect(client, sharded)).await??;
    for (channel, ack) in wanted {
        transport.change(channel, true).await?;
        for waiter in ack.drain(..) {
            let _ = waiter.send(());
        }
    }
    Ok(transport)
}

async fn run(mut client: Client, sharded: bool, mut actions: mpsc::UnboundedReceiver<Action>, out: MTx<List<Message>>) {
    let mut wanted = Wanted::new();
    let dropped = Cell::new(0);
    let mut tick = tokio::time::interval(PING_INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let sentinel = !client.options.sentinel_master_name.is_empty() && client.options.cluster_addresses.is_empty();
    loop {
        while wanted.is_empty() {
            match actions.recv().await {
                Some(Action::Subscribe(ch, ack)) => {
                    wanted.entry(ch).or_default().extend(ack);
                }
                Some(Action::Unsubscribe(_)) => {}
                None => return,
            }
        }
        let mut transport = match restore(&mut client, sharded, &mut wanted).await {
            Ok(t) => t,
            Err(e) => {
                if actions.is_closed() {
                    return;
                }
                tracing::warn!("redis subscription reconnect: {e}");
                // Keep processing cancellations and new requests during outages.
                let retry = tokio::time::sleep(Duration::from_millis(250));
                tokio::pin!(retry);
                loop {
                    tokio::select! {
                        _ = &mut retry => break,
                        action = actions.recv() => match action {
                            None => return,
                            Some(Action::Subscribe(ch, ack)) => wanted.entry(ch).or_default().extend(ack),
                            Some(Action::Unsubscribe(ch)) => { wanted.remove(&ch); }
                        }
                    }
                }
                continue;
            }
        };
        while !wanted.is_empty() {
            tokio::select! {
                _ = client.backend.changed(), if sentinel => break,
                _ = tick.tick() => if transport.ping().await.is_err() { break },
                event = transport.next() => match event {
                    Event::Closed => break,
                    Event::Message(msg) => if wanted.contains_key(&msg.channel) { deliver(&out, msg, &dropped); },
                    Event::Moved(ch) => {
                        // Redis may revoke a sharded subscription during slot migration.
                        if wanted.contains_key(&ch) && transport.change(&ch, true).await.is_err() { break; }
                    }
                },
                action = actions.recv() => match action {
                    None => return,
                    Some(Action::Subscribe(ch, ack)) => {
                        if !wanted.contains_key(&ch) && transport.change(&ch, true).await.is_err() {
                            wanted.entry(ch).or_default().extend(ack);
                            break;
                        }
                        wanted.entry(ch).or_default();
                        if let Some(ack) = ack { let _ = ack.send(()); }
                    }
                    Some(Action::Unsubscribe(ch)) => {
                        if wanted.remove(&ch).is_some() && transport.change(&ch, false).await.is_err() { break; }
                    }
                }
            }
        }
    }
}

/// Hand a message to the receiver unless it is [`HIGH_WATER`] messages
/// behind; drops are counted globally and logged at powers of two (per
/// subscription set) so sustained overload does not flood the log.
pub(crate) fn deliver(out: &MTx<List<Message>>, msg: Message, dropped: &Cell<u64>) {
    if out.len() >= HIGH_WATER {
        crate::PUBSUB_DROPPED.fetch_add(1, Ordering::Relaxed);
        let n = dropped.get().saturating_add(1);
        dropped.set(n);
        if n.is_power_of_two() {
            tracing::warn!(dropped = n, high_water = HIGH_WATER, "redis pubsub receiver stalled, dropping messages");
        }
        return;
    }
    let _ = out.send(msg);
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn drops_past_high_water() {
        let (tx, rx) = crossfire::mpsc::unbounded_async::<Message>();
        let dropped = Cell::new(0);
        let before = crate::PUBSUB_DROPPED.load(Ordering::Relaxed);
        for _ in 0..HIGH_WATER + 10 {
            deliver(&tx, Message { channel: b"c".to_vec(), payload: Vec::new() }, &dropped);
        }
        assert_eq!(rx.len(), HIGH_WATER);
        assert_eq!(dropped.get(), 10);
        assert!(crate::PUBSUB_DROPPED.load(Ordering::Relaxed) >= before + 10);
        // once drained, delivery resumes
        while rx.try_recv().is_ok() {}
        deliver(&tx, Message { channel: b"c".to_vec(), payload: Vec::new() }, &dropped);
        assert_eq!(rx.len(), 1);
    }
}
