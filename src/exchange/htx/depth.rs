//! Spot MBP requires an explicit snapshot request on the subscribed socket.
//! Swaps provide a snapshot followed by consecutive versions on that socket.
use super::*;
use crate::engine::BookFault;

const SPOT_FEED: &str = "wss://api.huobi.pro/feed";

#[derive(Deserialize)]
struct Tick<'a> {
    #[serde(rename = "seqNum", alias = "version")]
    seq: u64,
    #[serde(rename = "prevSeqNum")]
    prev: Option<u64>,
    event: Option<&'a str>,
    ts: Option<u64>,
    #[serde(borrow, default)]
    bids: Vec<[&'a RawValue; 2]>,
    #[serde(borrow, default)]
    asks: Vec<[&'a RawValue; 2]>,
}

struct Update {
    seq: u64,
    prev: Option<u64>,
    source_ms: u64,
    event_ms: Option<u64>,
    bids: Vec<[String; 2]>,
    asks: Vec<[String; 2]>,
}

impl Update {
    fn decode(frame: Frame<'_>, market: Market) -> Result<(bool, Self)> {
        let publication = frame.ts.context("Missing HTX publication time")?;
        let event = epoch_ms(publication.get().trim_matches('"').parse()?)?;
        let raw = if frame.rep.is_some() {
            frame.data
        } else {
            frame.tick
        };
        let tick: Tick<'_> = serde_json::from_str(raw.context("Missing HTX depth")?.get())?;
        let (snapshot, prev, source_ms, event_ms) = match market {
            Market::Spot => (frame.rep.is_some(), tick.prev, event, None),
            Market::Futures => {
                let snapshot = match tick.event {
                    Some("snapshot") => true,
                    Some("update") => false,
                    _ => bail!("Unexpected HTX swap depth event"),
                };
                let ts = epoch_ms(tick.ts.context("Missing HTX swap depth time")?)?;
                (snapshot, tick.seq.checked_sub(1), ts, Some(event))
            }
        };
        if snapshot {
            ensure!(
                !tick.bids.is_empty() && !tick.asks.is_empty(),
                BookFault::Sequence
            );
        } else {
            ensure!(prev.is_some_and(|p| p < tick.seq), BookFault::Sequence);
        }
        let levels = |rows: Vec<[&RawValue; 2]>| -> Result<Vec<[String; 2]>> {
            rows.into_iter()
                .map(|[p, q]| Ok([decimal(p.get())?, decimal(q.get())?]))
                .collect()
        };
        Ok((
            snapshot,
            Self {
                seq: tick.seq,
                prev,
                source_ms,
                event_ms,
                bids: levels(tick.bids)?,
                asks: levels(tick.asks)?,
            },
        ))
    }

    fn observation(self, market: Market, received_ms: u64) -> Observation {
        Observation {
            id: TradeId::Text(self.seq.to_string()),
            source_ms: Some(self.source_ms),
            event_ms: self.event_ms,
            received_ms,
            data: MarketData::OrderBook {
                bids: self.bids,
                asks: self.asks,
                quantity_unit: if market == Market::Spot {
                    "base"
                } else {
                    "contracts"
                }
                .into(),
            },
        }
    }

    fn follows(&self, seq: Option<u64>) -> Result<()> {
        ensure!(seq.is_some() && self.prev == seq, BookFault::Sequence);
        Ok(())
    }
}

#[derive(Default)]
struct Bootstrap {
    pending: Vec<Update>,
    levels: usize,
    attempts: u8,
}

impl Bootstrap {
    fn buffer(&mut self, update: Update) -> Result<()> {
        self.levels += update.bids.len() + update.asks.len();
        ensure!(
            self.pending.len() < 256 && self.levels <= 16384,
            BookFault::Sequence
        );
        if let Some(last) = self.pending.last() {
            update.follows(Some(last.seq))?;
        }
        self.pending.push(update);
        Ok(())
    }

    fn bridge(&mut self, seed: &mut Update) -> Result<bool> {
        // The request can return an older cached snapshot. Keep listening and
        // retry on this socket until the seed reaches the buffered sequence.
        if self
            .pending
            .first()
            .is_some_and(|first| first.prev > Some(seed.seq))
        {
            return Ok(false);
        }
        for update in self.pending.drain(..) {
            if update.seq <= seed.seq {
                continue;
            }
            update.follows(Some(seed.seq))?;
            // The depth projector preserves the last change at each price.
            seed.bids.extend(update.bids);
            seed.asks.extend(update.asks);
            seed.seq = update.seq;
            seed.source_ms = update.source_ms;
        }
        Ok(true)
    }

    async fn request(&mut self, socket: &mut Socket, topic: &str) -> Result<()> {
        ensure!(self.attempts < 6, BookFault::Sequence);
        self.attempts += 1;
        socket
            .send(json!({"req":topic,"id":(self.attempts+1).to_string()}).to_string())
            .await
    }
}

struct Connection {
    socket: Socket,
    topic: String,
    market: Market,
    deadline: Deadline,
    bootstrap: Bootstrap,
    sequence: Option<u64>,
    waiting_for_link: bool,
}

impl Connection {
    async fn open(market: Market, wire: &str, depth: u16) -> Result<Self> {
        let (url, topic) = match market {
            // The 150-level channel works across the full spot catalog.
            Market::Spot => (SPOT_FEED, format!("market.{wire}.mbp.150")),
            Market::Futures => {
                let size = if depth == 150 { 150 } else { 20 };
                (
                    SWAP_WS,
                    format!("market.{wire}.depth.size_{size}.high_freq"),
                )
            }
        };
        let mut socket = Socket::connect(url).await?;
        let sub = match market {
            Market::Spot => json!({"sub":topic,"id":"1"}),
            Market::Futures => json!({"sub":topic,"id":"1","data_type":"incremental"}),
        };
        socket.send(sub.to_string()).await?;
        Ok(Self {
            socket,
            topic,
            market,
            deadline: Deadline::now() + Duration::from_secs(12),
            bootstrap: Bootstrap::default(),
            sequence: None,
            waiting_for_link: false,
        })
    }

    async fn next(&mut self) -> Result<(bool, Observation, Instant)> {
        let mut acknowledged = self.sequence.is_some();
        loop {
            let deadline = if self.sequence.is_none() {
                self.deadline
            } else {
                Deadline::now() + Duration::from_secs(25)
            };
            let (text, received, received_ms) = timeout_at(deadline, self.socket.receive_gzip())
                .await
                .context("HTX depth sync or heartbeat timed out")??;
            let frame: Frame<'_> = serde_json::from_str(text.as_str())?;
            if let Some(ping) = frame.ping {
                self.socket.send(json!({"pong":ping}).to_string()).await?;
                continue;
            }
            ensure!(
                frame.status != Some("error") && frame.error.is_none_or(|v| v.get() == "0"),
                "HTX rejected depth request"
            );
            let topic = self.topic.as_str();
            if !acknowledged {
                ensure!(
                    frame.status == Some("ok") && frame.subbed == Some(topic),
                    "Unexpected HTX depth acknowledgement"
                );
                acknowledged = true;
                if self.market == Market::Spot {
                    self.bootstrap.request(&mut self.socket, topic).await?;
                }
                continue;
            }
            if let Some(rep) = frame.rep {
                ensure!(
                    self.market == Market::Spot
                        && self.sequence.is_none()
                        && rep == topic
                        && frame.status == Some("ok"),
                    "Unexpected HTX depth snapshot"
                );
            } else {
                ensure!(frame.ch == Some(topic), "Unexpected HTX depth topic");
            }
            let (snapshot, mut update) = Update::decode(frame, self.market)?;
            if self.market == Market::Spot && self.sequence.is_none() {
                if !snapshot {
                    self.bootstrap.buffer(update)?;
                    continue;
                }
                if !self.bootstrap.bridge(&mut update)? {
                    self.bootstrap.request(&mut self.socket, topic).await?;
                    continue;
                }
                self.waiting_for_link = true;
            } else if !snapshot {
                // The spot snapshot can be ahead of already queued messages.
                if self.waiting_for_link && Some(update.seq) <= self.sequence {
                    continue;
                }
                update.follows(self.sequence)?;
                self.waiting_for_link = false;
            }
            self.sequence = Some(update.seq);
            return Ok((
                snapshot,
                update.observation(self.market, received_ms),
                received,
            ));
        }
    }
}

pub(super) async fn stream(cfg: &Subscription, wire: &str, sink: &mut Sink) -> Result<()> {
    let mut connection = Connection::open(cfg.market, wire, cfg.depth.unwrap_or(5)).await?;
    loop {
        let (snapshot, row, received) = connection.next().await?;
        sink.l2(snapshot, row, None, received).await?;
        if snapshot {
            sink.connected();
        }
    }
}

#[tokio::test]
#[ignore = "uses live HTX spot and swap depth"]
async fn live_htx_l2_continuity() -> Result<()> {
    for (market, wire, depth) in [
        (Market::Spot, "btcusdt", 20),
        (Market::Futures, "BTC-USDT", 20),
        (Market::Futures, "BTC-USDT", 150),
    ] {
        let mut connection = Connection::open(market, wire, depth).await?;
        let (snapshot, seed, _) = connection.next().await?;
        assert!(snapshot);
        assert!(seed.source_ms.is_some());
        for _ in 0..10 {
            let (snapshot, _, _) = connection.next().await?;
            assert!(!snapshot);
        }
        // Keep the previous cursor to deliberately skip one real frame.
        let before = connection.sequence;
        let (snapshot, _, _) = connection.next().await?;
        assert!(!snapshot);
        connection.sequence = before;
        let err = connection.next().await.unwrap_err();
        assert!(matches!(
            err.downcast_ref::<BookFault>(),
            Some(BookFault::Sequence)
        ));
    }
    Ok(())
}
