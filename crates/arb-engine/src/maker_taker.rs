use crate::executor::{ExecutionClient, ExecutionError};
use crate::telemetry::{ActiveOrderView, FeedStatusView, QuoteView, TelemetryHub};
use crate::ws_feeds::{BnOrderUpdate, EngineEvent, FeedKind};
use arb_core::{
    clocks::{unix_now_ms, unix_now_ns},
    compute_hl_ioc_limit_price, compute_mid_basis_bps, quantize_price, quantize_qty,
    ArbDirection, EngineSnapshot, FillEvent, L1Quote, OrderSide, RiskManager, StrategyState,
    TradeRoundTrip, VenueId, WalManager,
};
use arb_strategy::StrategyConfig;
use parking_lot::Mutex;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Instant;
use tracing::{debug, error, info, warn};

const CANCEL_WATCHDOG_MS: u64 = 2000;
const SEEN_TRADES_CAP: usize = 10_000;
const MAX_ORDER_MODIFIES: u32 = 9_000;

#[derive(Debug, Clone, Copy, Default)]
struct MomentumWindow {
    down_impulse_bps: Decimal,
    up_impulse_bps: Decimal,
}

fn is_non_retryable_hl_hedge_error(err: &ExecutionError) -> bool {
    match err {
        ExecutionError::Rejected(msg) | ExecutionError::ApiError { msg, .. } => {
            let l = msg.to_lowercase();
            l.contains("insufficient margin")
                || l.contains("insufficient balance")
                || l.contains("invalid price")
                || l.contains("invalid size")
        }
        _ => false,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderPhase {
    Resting,
    Canceling { sent_at_ms: u64 },
}

#[derive(Debug, Clone)]
pub struct ActiveBnOrder {
    pub client_order_id: String,
    pub side: OrderSide,
    pub price: Decimal,
    pub orig_qty: Decimal,
    pub cum_filled_qty: Decimal,
    pub is_entry: bool,
    pub reduce_only: bool,
    pub phase: OrderPhase,
    pub modify_count: u32,
}

#[derive(Debug, Clone)]
struct DesiredQuote {
    side: OrderSide,
    price: Decimal,
    qty: Decimal,
    is_entry: bool,
    reduce_only: bool,
}

#[derive(Debug, Default)]
struct FeedHealthState {
    bn_market_ok: bool,
    bn_user_ok: bool,
    hl_market_ok: bool,
    hl_trade_ok: bool,
    hl_last_quote_wall_ms: u64,
    bn_last_quote_wall_ms: u64,
}

impl FeedHealthState {
    fn all_ws_ok(&self) -> bool {
        self.bn_market_ok && self.bn_user_ok && self.hl_market_ok && self.hl_trade_ok
    }
}

#[derive(Debug, Default)]
struct RoundAccumulator {
    active: bool,
    direction: Option<ArbDirection>,
    entry_time_ns: u64,
    entry_basis_bps: Decimal,
    entry_hl_notional: Decimal,
    entry_hl_qty: Decimal,
    entry_bn_notional: Decimal,
    entry_bn_qty: Decimal,
    exit_hl_notional: Decimal,
    exit_hl_qty: Decimal,
    exit_bn_notional: Decimal,
    exit_bn_qty: Decimal,
    total_fees: Decimal,
}

impl RoundAccumulator {
    fn reset(&mut self) {
        *self = Self::default();
    }
}

/// Event-driven arbitrage engine implementing:
/// - Entry: Binance GTX Post-Only Maker Sell (0% fee) -> Hyperliquid IOC Taker Buy (0.86 bps via WS `post`)
/// - Exit:  Binance GTX Post-Only Maker Buy  (0% fee) -> Hyperliquid IOC Taker Sell (0.86 bps via WS `post`)
pub struct MakerTakerEngine<E: ExecutionClient + ?Sized> {
    config: StrategyConfig,
    risk: RiskManager,
    wal: Mutex<WalManager>,
    executor: Arc<E>,
    snapshot: EngineSnapshot,

    hl_quote: Option<L1Quote>,
    bn_quote: Option<L1Quote>,
    feeds: FeedHealthState,

    active_bn_order: Option<ActiveBnOrder>,
    last_order_action_ms: u64,
    seen_trade_ids: HashSet<(i64, i64)>,
    seen_trade_ring: VecDeque<(i64, i64)>,
    order_accounted_qty: HashMap<String, Decimal>,
    order_accounted_ring: VecDeque<String>,

    // Rolling EMA basis tracker (event-time driven)
    ema_basis_bps: Option<f64>,
    last_ema_event_ms: u64,
    latest_mid_basis_bps: Decimal,

    // Extreme 1s price jump guard (NO L1 OBI cancel)
    bn_mid_hist: VecDeque<(u64, Decimal)>,
    last_hist_event_ms: u64,
    hl_mid_hist: VecDeque<(u64, Decimal)>,
    last_hl_hist_event_ms: u64,

    // Round PnL accounting & hold timer
    round: RoundAccumulator,
    first_open_wall_ms: Option<u64>,
    in_blackout: bool,
    in_graceful_exit: bool,
    jump_pause_until_ms: u64,

    // Read-only live viewer telemetry hub
    telemetry: Option<Arc<TelemetryHub>>,
    last_telemetry_ms: u64,
}

impl<E: ExecutionClient + ?Sized> MakerTakerEngine<E> {
    pub fn new(
        config: StrategyConfig,
        risk: RiskManager,
        wal: WalManager,
        executor: Arc<E>,
    ) -> Self {
        let snapshot = EngineSnapshot::new(config.symbol_hl.clone(), config.symbol_bn.clone());
        Self {
            config,
            risk,
            wal: Mutex::new(wal),
            executor,
            snapshot,
            hl_quote: None,
            bn_quote: None,
            feeds: FeedHealthState::default(),
            active_bn_order: None,
            last_order_action_ms: 0,
            seen_trade_ids: HashSet::new(),
            seen_trade_ring: VecDeque::new(),
            order_accounted_qty: HashMap::new(),
            order_accounted_ring: VecDeque::new(),
            ema_basis_bps: None,
            last_ema_event_ms: 0,
            latest_mid_basis_bps: Decimal::ZERO,
            bn_mid_hist: VecDeque::new(),
            last_hist_event_ms: 0,
            hl_mid_hist: VecDeque::new(),
            last_hl_hist_event_ms: 0,
            round: RoundAccumulator::default(),
            first_open_wall_ms: None,
            in_blackout: false,
            in_graceful_exit: false,
            jump_pause_until_ms: 0,
            telemetry: None,
            last_telemetry_ms: 0,
        }
    }

    pub fn with_telemetry(mut self, hub: Arc<TelemetryHub>) -> Self {
        self.telemetry = Some(hub);
        self
    }

    fn publish_telemetry_snapshot(&mut self, wall_ms: u64, force: bool) {
        let Some(ref hub) = self.telemetry else {
            return;
        };
        if !force && wall_ms < self.last_telemetry_ms.saturating_add(150) {
            return;
        }
        self.last_telemetry_ms = wall_ms;

        let feeds = FeedStatusView {
            bn_market_ok: self.feeds.bn_market_ok,
            bn_user_ok: self.feeds.bn_user_ok,
            bn_ws_api_ok: self.executor.is_bn_trade_ws_healthy(),
            hl_market_ok: self.feeds.hl_market_ok,
            hl_trade_ok: self.feeds.hl_trade_ok,
            hl_quote_age_ms: if self.feeds.hl_last_quote_wall_ms > 0 {
                wall_ms.saturating_sub(self.feeds.hl_last_quote_wall_ms)
            } else {
                0
            },
            bn_quote_age_ms: if self.feeds.bn_last_quote_wall_ms > 0 {
                wall_ms.saturating_sub(self.feeds.bn_last_quote_wall_ms)
            } else {
                0
            },
        };

        let (m1_en, m1_ex) = self.effective_mode1_thresholds();
        let (m2_en, m2_ex) = self.effective_mode2_thresholds();
        let spread = self.latest_mid_basis_bps.to_f64().unwrap_or(0.0);
        let quotes = QuoteView {
            hl_bid: self
                .hl_quote
                .as_ref()
                .and_then(|q| q.bid_price.to_f64())
                .unwrap_or(0.0),
            hl_ask: self
                .hl_quote
                .as_ref()
                .and_then(|q| q.ask_price.to_f64())
                .unwrap_or(0.0),
            bn_bid: self
                .bn_quote
                .as_ref()
                .and_then(|q| q.bid_price.to_f64())
                .unwrap_or(0.0),
            bn_ask: self
                .bn_quote
                .as_ref()
                .and_then(|q| q.ask_price.to_f64())
                .unwrap_or(0.0),
            spread_bps: spread,
            mid_basis_bps: spread,
            ema_bps: self.ema_basis_bps,
            mode1_entry_bps: m1_en.to_f64().unwrap_or(0.0),
            mode1_exit_bps: m1_ex.to_f64().unwrap_or(0.0),
            mode2_entry_bps: m2_en.to_f64().unwrap_or(0.0),
            mode2_exit_bps: m2_ex.to_f64().unwrap_or(0.0),
        };

        let active_order = self.active_bn_order.as_ref().map(|o| ActiveOrderView {
            client_order_id: o.client_order_id.clone(),
            side: format!("{:?}", o.side),
            price: o.price.to_f64().unwrap_or(0.0),
            orig_qty: o.orig_qty.to_f64().unwrap_or(0.0),
            cum_filled_qty: o.cum_filled_qty.to_f64().unwrap_or(0.0),
            is_entry: o.is_entry,
            reduce_only: o.reduce_only,
            phase: match o.phase {
                OrderPhase::Resting => "Resting".to_string(),
                OrderPhase::Canceling { .. } => "Canceling".to_string(),
            },
            modify_count: o.modify_count,
        });

        hub.update_state(
            wall_ms,
            format!("{:?}", self.snapshot.state),
            self.in_blackout,
            self.jump_pause_until_ms.saturating_sub(wall_ms),
            feeds,
            quotes,
            self.snapshot.pos_hl.net_qty.to_f64().unwrap_or(0.0),
            self.snapshot.pos_bn.net_qty.to_f64().unwrap_or(0.0),
            active_order,
            self.executor.hl_ioc_cache_hits(),
        );
    }

    pub fn snapshot(&self) -> &EngineSnapshot {
        &self.snapshot
    }

    pub fn state(&self) -> StrategyState {
        self.snapshot.state
    }

    pub fn active_bn_order(&self) -> Option<&ActiveBnOrder> {
        self.active_bn_order.as_ref()
    }

    pub fn ema_basis_bps(&self) -> Option<f64> {
        self.ema_basis_bps
    }

    pub fn latest_quotes(&self) -> (Option<&L1Quote>, Option<&L1Quote>) {
        (self.hl_quote.as_ref(), self.bn_quote.as_ref())
    }

    pub fn restore_snapshot(&mut self, snapshot: EngineSnapshot) {
        self.snapshot = snapshot;
        if !self.snapshot.pos_hl.net_qty.is_zero() || !self.snapshot.pos_bn.net_qty.is_zero() {
            self.first_open_wall_ms = Some(unix_now_ms());
            self.round.active = true;
            self.round.direction = if self.snapshot.pos_bn.net_qty > Decimal::ZERO
                || self.snapshot.pos_hl.net_qty < Decimal::ZERO
            {
                Some(ArbDirection::LongSpread)
            } else {
                Some(ArbDirection::ShortSpread)
            };
            self.round.entry_time_ns = unix_now_ns();
            let hq = self.snapshot.pos_hl.net_qty.abs();
            let bq = self.snapshot.pos_bn.net_qty.abs();
            self.round.entry_hl_qty = hq;
            self.round.entry_hl_notional = hq * self.snapshot.pos_hl.entry_price;
            self.round.entry_bn_qty = bq;
            self.round.entry_bn_notional = bq * self.snapshot.pos_bn.entry_price;
        }
    }

    pub fn reset_circuit_breaker(&self) {
        self.risk.reset_circuit_breaker();
    }

    /// Convenience helper (primarily for dry-run & tests) to set all 4 feed health flags at once.
    pub fn set_all_feeds_healthy(&mut self, healthy: bool) {
        self.feeds.bn_market_ok = healthy;
        self.feeds.bn_user_ok = healthy;
        self.feeds.hl_market_ok = healthy;
        self.feeds.hl_trade_ok = healthy;
    }

    pub async fn process_event(&mut self, event: EngineEvent) -> Result<(), anyhow::Error> {
        match event {
            EngineEvent::FeedHealth { feed, healthy } => {
                self.on_feed_health(feed, healthy).await?;
            }
            EngineEvent::Quote(quote) => {
                self.on_quote(quote).await?;
            }
            EngineEvent::BnOrderUpdate(upd) => {
                self.on_bn_order_update(upd).await?;
            }
            EngineEvent::HlUserFill(_) | EngineEvent::HlOrderUpdate(_) => {}
        }
        Ok(())
    }

    /// Update feed connectivity status; immediately cancel any resting BN order if any feed drops.
    pub async fn on_feed_health(&mut self, feed: FeedKind, healthy: bool) -> Result<(), anyhow::Error> {
        match feed {
            FeedKind::BnMarket => self.feeds.bn_market_ok = healthy,
            FeedKind::BnUser => self.feeds.bn_user_ok = healthy,
            FeedKind::HlMarket => self.feeds.hl_market_ok = healthy,
            FeedKind::HlTrade => self.feeds.hl_trade_ok = healthy,
            FeedKind::HlUser => return Ok(()),
        }

        if let Some(ref hub) = self.telemetry {
            hub.push_event(
                if healthy { "INFO" } else { "WARN" },
                "FEED_HEALTH",
                format!("{:?}", feed),
                format!("{:?} {}", feed, if healthy { "UP" } else { "DOWN" }),
            );
        }

        if !healthy {
            warn!(feed = ?feed, "Feed unhealthy; pulling active Binance Maker quote and pausing quoting");
            self.cancel_active_bn_order("feed_unhealthy").await;
            if feed == FeedKind::BnUser {
                // Safety net: User Data Stream down means cancel ACKs may not arrive via WS
                let _ = self.executor.cancel_bn_all_open_orders(&self.config.symbol_bn).await;
                self.active_bn_order = None;
            }
        }
        self.refresh_state();
        self.publish_telemetry_snapshot(unix_now_ms(), true);
        Ok(())
    }

    fn check_blackout_transition(&mut self, wall_ms: u64) -> bool {
        let now_blackout = self.config.is_in_blackout_utc_ms(wall_ms);
        if now_blackout && !self.in_blackout {
            info!("Entered UTC blackout window; pulling BN entry quotes and pausing new entries");
            if let Some(ref hub) = self.telemetry {
                hub.push_event("INFO", "BLACKOUT", "ENGINE", "Entered UTC blackout window");
            }
        } else if !now_blackout && self.in_blackout {
            info!("Exited UTC blackout window; resuming normal BN entry quoting");
            if let Some(ref hub) = self.telemetry {
                hub.push_event("INFO", "BLACKOUT", "ENGINE", "Exited UTC blackout window");
            }
        }
        self.in_blackout = now_blackout;
        now_blackout
    }

    /// Periodic maintenance tick (e.g., watchdog for stuck canceling orders or max_hold_secs).
    pub async fn on_maintenance_tick(&mut self) -> Result<(), anyhow::Error> {
        self.check_cancel_watchdog().await;
        let now_ms = unix_now_ms();
        let in_blackout = self.check_blackout_transition(now_ms);
        if !self.feeds_are_fresh(now_ms) && self.active_bn_order.is_some() {
            warn!("Quotes became stale; canceling active Binance Maker order");
            self.cancel_active_bn_order("stale_quotes").await;
        } else if in_blackout
            && self
                .active_bn_order
                .as_ref()
                .map(|o| o.is_entry)
                .unwrap_or(false)
        {
            self.cancel_active_bn_order("blackout_window").await;
        }
        self.check_max_hold_emergency().await?;
        if self.active_bn_order.is_none() {
            let delta = self.snapshot.pos_hl.net_qty + self.snapshot.pos_bn.net_qty;
            if delta.abs() >= self.config.hl_step_size {
                warn!(delta = %delta, "Maintenance tick detected unhedged delta; hedging now");
                let _ = self.hedge_delta_if_needed().await;
            }
        }
        self.refresh_state();
        self.publish_telemetry_snapshot(now_ms, false);
        Ok(())
    }
    pub async fn shutdown(&mut self) -> Result<(), anyhow::Error> {
        info!("Shutting down MakerTakerEngine gracefully...");
        let _ = self
            .executor
            .cancel_bn_all_open_orders(&self.config.symbol_bn)
            .await;
        self.active_bn_order = None;
        self.cleanup_entry_dust_if_needed().await?;
        self.refresh_state();
        let wal = self.wal.lock();
        wal.save_state(&self.snapshot)?;
        Ok(())
    }

    async fn on_quote(&mut self, quote: L1Quote) -> Result<(), anyhow::Error> {
        let wall_ms = unix_now_ms();
        let event_ms = if quote.local_recv_ns > 0 {
            quote.local_recv_ns / 1_000_000
        } else {
            wall_ms
        };

        match quote.venue {
            VenueId::Hyperliquid if quote.symbol == self.config.symbol_hl => {
                self.hl_quote = Some(quote);
                self.feeds.hl_last_quote_wall_ms = wall_ms;
            }
            VenueId::BinanceFutures if quote.symbol == self.config.symbol_bn => {
                self.bn_quote = Some(quote);
                self.feeds.bn_last_quote_wall_ms = wall_ms;
            }
            _ => return Ok(()),
        }

        // First handle cancel watchdog & max hold checks
        self.check_cancel_watchdog().await;
        self.check_max_hold_emergency().await?;

        let (hl, bn) = match (&self.hl_quote, &self.bn_quote) {
            (Some(h), Some(b)) => (h.clone(), b.clone()),
            _ => return Ok(()),
        };

        // Update rolling EMA basis & 1.2s momentum windows (BN + HL)
        let (mom, hl_mom) = self.update_basis_and_momentum(event_ms, &hl, &bn);
        let in_blackout = self.check_blackout_transition(event_ms);

        // If halted or feeds unhealthy/stale, pull resting order and stop quoting
        if self.risk.is_halted() || self.snapshot.state == StrategyState::Unwind {
            self.cancel_active_bn_order("risk_halted_or_unwind").await;
            self.refresh_state();
            self.publish_telemetry_snapshot(wall_ms, true);
            return Ok(());
        }

        if !self.feeds.all_ws_ok() || !self.feeds_are_fresh(wall_ms) {
            if self.active_bn_order.is_some() {
                self.cancel_active_bn_order("feeds_unhealthy_or_stale").await;
            }
            self.refresh_state();
            self.publish_telemetry_snapshot(wall_ms, false);
            return Ok(());
        }

        // If cancel is currently in flight, wait strictly for terminal WS state before placing a new order
        if let Some(ref active) = self.active_bn_order {
            if matches!(active.phase, OrderPhase::Canceling { .. }) {
                return Ok(());
            }
        }

        if in_blackout
            && self
                .active_bn_order
                .as_ref()
                .map(|o| o.is_entry)
                .unwrap_or(false)
        {
            self.cancel_active_bn_order("blackout_window").await;
            self.refresh_state();
            self.publish_telemetry_snapshot(wall_ms, true);
            return Ok(());
        }

        // Extreme 1.2s rolling-window price jump guard (bypasses reprice cooldown)
        if let Some(ref active) = self.active_bn_order {
            let oppose_sell =
                active.side == OrderSide::Sell && mom.up_impulse_bps > self.config.extreme_jump_bps;
            let oppose_buy =
                active.side == OrderSide::Buy && mom.down_impulse_bps < -self.config.extreme_jump_bps;
            if oppose_sell || oppose_buy {
                let trig_bps = if oppose_sell {
                    mom.up_impulse_bps
                } else {
                    mom.down_impulse_bps
                };
                self.jump_pause_until_ms = wall_ms.saturating_add(self.config.jump_cooldown_ms);
                warn!(
                    side = ?active.side,
                    mom_1s_bps = %trig_bps,
                    limit_bps = %self.config.extreme_jump_bps,
                    jump_cooldown_ms = self.config.jump_cooldown_ms,
                    "Extreme 1.2s BN price impulse detected; pulling BN Maker order immediately"
                );
                if let Some(ref hub) = self.telemetry {
                    hub.inc_extreme_jump();
                    hub.push_event(
                        "WARN",
                        "EXTREME_JUMP",
                        "ENGINE",
                        format!("Pulling {:?} due to 1.2s impulse {} bps", active.side, trig_bps),
                    );
                }
                self.cancel_active_bn_order("extreme_price_jump").await;
                self.refresh_state();
                self.publish_telemetry_snapshot(wall_ms, true);
                return Ok(());
            }
        }

        // Hyperliquid 1.2s flash-wick & spread-anomaly guard for active entry quotes
        if self
            .active_bn_order
            .as_ref()
            .map(|o| o.is_entry)
            .unwrap_or(false)
        {
            if let Some(hl_trig) = self.hl_has_extreme_jump(hl_mom) {
                self.jump_pause_until_ms = wall_ms.saturating_add(self.config.jump_cooldown_ms);
                warn!(
                    hl_mom_1s_bps = %hl_trig,
                    limit_bps = %self.config.hl_extreme_jump_bps,
                    jump_cooldown_ms = self.config.jump_cooldown_ms,
                    "Extreme 1.2s HL flash-wick impulse detected; pulling BN Maker entry order"
                );
                if let Some(ref hub) = self.telemetry {
                    hub.inc_extreme_jump();
                    hub.push_event(
                        "WARN",
                        "HL_EXTREME_JUMP",
                        "ENGINE",
                        format!("Pulling BN entry due to HL 1.2s impulse {} bps", hl_trig),
                    );
                }
                self.cancel_active_bn_order("hl_extreme_price_jump").await;
                self.refresh_state();
                self.publish_telemetry_snapshot(wall_ms, true);
                return Ok(());
            } else if self.is_entry_spread_anomalous() {
                warn!(
                    spread_bps = %self.latest_mid_basis_bps,
                    max_dev_bps = %self.config.max_entry_spread_dev_bps,
                    "Anomalous basis spread spike detected; pulling BN Maker entry order"
                );
                if let Some(ref hub) = self.telemetry {
                    hub.push_event(
                        "WARN",
                        "SPREAD_ANOMALY",
                        "ENGINE",
                        format!(
                            "Pulling BN entry due to anomalous basis {} bps",
                            self.latest_mid_basis_bps
                        ),
                    );
                }
                self.cancel_active_bn_order("spread_anomaly").await;
                self.refresh_state();
                self.publish_telemetry_snapshot(wall_ms, true);
                return Ok(());
            }
        }

        let in_graceful_exit = self.is_in_graceful_exit(wall_ms);
        if in_graceful_exit && !self.in_graceful_exit {
            warn!(
                max_hold_secs = self.config.max_hold_secs,
                graceful_window_secs = self.config.graceful_exit_window_secs,
                "Entered graceful BBO maker-exit window before max_hold_secs; relaxing profit floor to quote BN GTX BBO"
            );
            if let Some(ref hub) = self.telemetry {
                hub.push_event(
                    "WARN",
                    "GRACEFUL_EXIT",
                    "ENGINE",
                    "Entered graceful BBO maker-exit window",
                );
            }
        }
        self.in_graceful_exit = in_graceful_exit;

        let prev_state = self.snapshot.state;
        let desired =
            self.compute_desired_quote(&hl, &bn, mom, hl_mom, in_blackout, in_graceful_exit, wall_ms);
        self.reconcile_bn_order(desired, wall_ms).await?;
        self.update_pre_signed_hl_ioc(&hl).await;
        self.refresh_state();
        self.publish_telemetry_snapshot(wall_ms, self.snapshot.state != prev_state);
        Ok(())
    }

    fn feeds_are_fresh(&self, now_wall_ms: u64) -> bool {
        let stale = self.config.stale_quote_ms;
        if stale == 0 {
            return true;
        }
        if self.feeds.hl_last_quote_wall_ms == 0 || self.feeds.bn_last_quote_wall_ms == 0 {
            return false;
        }
        now_wall_ms.saturating_sub(self.feeds.hl_last_quote_wall_ms) <= stale
            && now_wall_ms.saturating_sub(self.feeds.bn_last_quote_wall_ms) <= stale
    }

    fn update_mid_window(
        hist: &mut VecDeque<(u64, Decimal)>,
        last_ms: &mut u64,
        event_ms: u64,
        mid: Decimal,
    ) -> MomentumWindow {
        if event_ms >= *last_ms + 50 || hist.is_empty() {
            hist.push_back((event_ms, mid));
            *last_ms = event_ms;
            while hist.len() > 1 {
                if let Some(&(old_ts, _)) = hist.front() {
                    if event_ms.saturating_sub(old_ts) > 1200 {
                        hist.pop_front();
                        continue;
                    }
                }
                break;
            }
        }
        if mid > Decimal::ZERO && !hist.is_empty() {
            let mut min_mid = mid;
            let mut max_mid = mid;
            for &(_, m) in hist.iter() {
                if m < min_mid {
                    min_mid = m;
                }
                if m > max_mid {
                    max_mid = m;
                }
            }
            let down_impulse_bps = if max_mid > Decimal::ZERO {
                ((mid - max_mid) / max_mid) * dec!(10_000)
            } else {
                Decimal::ZERO
            };
            let up_impulse_bps = if min_mid > Decimal::ZERO {
                ((mid - min_mid) / min_mid) * dec!(10_000)
            } else {
                Decimal::ZERO
            };
            return MomentumWindow {
                down_impulse_bps,
                up_impulse_bps,
            };
        }
        MomentumWindow::default()
    }

    fn update_basis_and_momentum(
        &mut self,
        event_ms: u64,
        hl: &L1Quote,
        bn: &L1Quote,
    ) -> (MomentumWindow, MomentumWindow) {
        let mut bn_mom = MomentumWindow::default();
        let mut hl_mom = MomentumWindow::default();
        if let (Some(hl_mid), Some(bn_mid)) = (hl.mid_price(), bn.mid_price()) {
            if let Some(mid_basis) = compute_mid_basis_bps(bn_mid, hl_mid) {
                self.latest_mid_basis_bps = mid_basis;
                if let Some(mb_f) = mid_basis.to_f64() {
                    match self.ema_basis_bps {
                        None => {
                            self.ema_basis_bps = Some(mb_f);
                            self.last_ema_event_ms = event_ms;
                        }
                        Some(prev) => {
                            if event_ms >= self.last_ema_event_ms + 1000 {
                                let dt_s =
                                    ((event_ms - self.last_ema_event_ms) as f64 / 1000.0).min(60.0);
                                let tau = (self.config.ema_tau_secs.max(1)) as f64;
                                let alpha = 1.0 - (-dt_s / tau).exp();
                                self.ema_basis_bps = Some(prev + alpha * (mb_f - prev));
                                self.last_ema_event_ms = event_ms;
                            }
                        }
                    }
                }
            }
            bn_mom = Self::update_mid_window(
                &mut self.bn_mid_hist,
                &mut self.last_hist_event_ms,
                event_ms,
                bn_mid,
            );
            hl_mom = Self::update_mid_window(
                &mut self.hl_mid_hist,
                &mut self.last_hl_hist_event_ms,
                event_ms,
                hl_mid,
            );
        }
        (bn_mom, hl_mom)
    }

    fn hl_has_extreme_jump(&self, hl_mom: MomentumWindow) -> Option<Decimal> {
        if self.config.hl_extreme_jump_bps <= Decimal::ZERO {
            return None;
        }
        if hl_mom.down_impulse_bps < -self.config.hl_extreme_jump_bps {
            return Some(hl_mom.down_impulse_bps);
        }
        if hl_mom.up_impulse_bps > self.config.hl_extreme_jump_bps {
            return Some(hl_mom.up_impulse_bps);
        }
        None
    }

    fn is_entry_spread_anomalous(&self) -> bool {
        if self.config.max_entry_spread_dev_bps <= Decimal::ZERO {
            return false;
        }
        if self.config.adaptive_baseline {
            if let Some(ema_dec) = self.ema_basis_bps.and_then(|e| Decimal::try_from(e).ok()) {
                return (self.latest_mid_basis_bps - ema_dec).abs()
                    > self.config.max_entry_spread_dev_bps;
            }
        } else {
            let over_m1 = self.latest_mid_basis_bps - self.config.entry_spread_bps;
            let under_m2 = self.config.reverse_entry_spread_bps - self.latest_mid_basis_bps;
            return over_m1 > self.config.max_entry_spread_dev_bps
                || under_m2 > self.config.max_entry_spread_dev_bps;
        }
        false
    }

    fn is_in_graceful_exit(&self, wall_ms: u64) -> bool {
        if self.config.max_hold_secs == 0 || self.config.graceful_exit_window_secs == 0 {
            return false;
        }
        let Some(opened_at) = self.first_open_wall_ms else {
            return false;
        };
        if self.snapshot.pos_hl.net_qty.is_zero() && self.snapshot.pos_bn.net_qty.is_zero() {
            return false;
        }
        let window = self
            .config
            .graceful_exit_window_secs
            .min(self.config.max_hold_secs / 2);
        if window == 0 {
            return false;
        }
        let elapsed_secs = wall_ms.saturating_sub(opened_at) / 1000;
        elapsed_secs >= self.config.max_hold_secs.saturating_sub(window)
    }

    fn effective_mode1_thresholds(&self) -> (Decimal, Decimal) {
        self.config.effective_mode1_thresholds(self.ema_basis_bps)
    }

    fn effective_mode2_thresholds(&self) -> (Decimal, Decimal) {
        self.config.effective_mode2_thresholds(self.ema_basis_bps)
    }

    fn actual_entry_basis_bps(&self) -> Option<Decimal> {
        let entry_bn_px = if self.round.entry_bn_qty > Decimal::ZERO {
            self.round.entry_bn_notional / self.round.entry_bn_qty
        } else {
            self.snapshot.pos_bn.entry_price
        };
        let entry_hl_px = if self.round.entry_hl_qty > Decimal::ZERO {
            self.round.entry_hl_notional / self.round.entry_hl_qty
        } else {
            self.snapshot.pos_hl.entry_price
        };
        if entry_bn_px > Decimal::ZERO && entry_hl_px > Decimal::ZERO {
            Some(((entry_bn_px - entry_hl_px) / entry_hl_px) * dec!(10_000))
        } else {
            None
        }
    }

    fn compute_chunk_qty(&self, ref_price: Decimal) -> Decimal {
        let raw_qty = match self.config.order_chunk_notional_usd {
            Some(notional) if notional > Decimal::ZERO && ref_price > Decimal::ZERO => {
                notional / ref_price
            }
            _ => self.config.order_chunk_qty,
        };
        quantize_qty(raw_qty, self.config.hl_step_size)
    }

    #[allow(clippy::too_many_arguments)]
    fn compute_desired_quote(
        &self,
        hl: &L1Quote,
        bn: &L1Quote,
        mom: MomentumWindow,
        hl_mom: MomentumWindow,
        in_blackout: bool,
        in_graceful_exit: bool,
        wall_ms: u64,
    ) -> Option<DesiredQuote> {
        let tick = self.config.effective_bn_tick_size();
        let max_dist = Decimal::from(self.config.max_quote_dist_ticks) * tick;
        let bps_denom = dec!(10_000);

        let pos_bn = self.snapshot.pos_bn.net_qty;
        let pos_hl = self.snapshot.pos_hl.net_qty;

        // =========================================================================
        // PRIORITY 1: EXIT EXISTING POSITIONS
        // =========================================================================

        // 1A: Exit Mode 1 (Short BN, Long HL): Buy BN Maker (reduce_only = true)
        if pos_bn < Decimal::ZERO
            && (pos_bn.abs() >= self.config.hl_step_size || !pos_hl.is_zero())
            && mom.down_impulse_bps >= -self.config.extreme_jump_bps
        {
            if in_graceful_exit {
                let q_buy = bn.ask_price - tick;
                if q_buy > Decimal::ZERO {
                    let base_chunk =
                        self.compute_chunk_qty(hl.bid_price).max(self.config.hl_step_size);
                    let exit_qty =
                        quantize_qty(base_chunk.min(pos_bn.abs()), self.config.bn_step_size);
                    if exit_qty > Decimal::ZERO {
                        return Some(DesiredQuote {
                            side: OrderSide::Buy,
                            price: q_buy,
                            qty: exit_qty,
                            is_entry: false,
                            reduce_only: true,
                        });
                    }
                }
            } else {
                let (_, mut eff_exit_bps) = self.effective_mode1_thresholds();
                if self.config.min_exit_profit_bps > Decimal::ZERO {
                    if let Some(entry_bps) = self.actual_entry_basis_bps() {
                        let profit_cap_bps = entry_bps
                            - self.config.roundtrip_fees_bps
                            - self.config.min_exit_profit_bps;
                        eff_exit_bps = eff_exit_bps.min(profit_cap_bps);
                    }
                }
                let target_buy = quantize_price(
                    hl.bid_price * (Decimal::ONE + eff_exit_bps / bps_denom),
                    tick,
                    false,
                );
                let q_buy = target_buy.min(bn.ask_price - tick);
                if q_buy > Decimal::ZERO && q_buy >= bn.bid_price - max_dist {
                    let base_chunk =
                        self.compute_chunk_qty(hl.bid_price).max(self.config.hl_step_size);
                    let exit_qty =
                        quantize_qty(base_chunk.min(pos_bn.abs()), self.config.bn_step_size);
                    if exit_qty > Decimal::ZERO {
                        return Some(DesiredQuote {
                            side: OrderSide::Buy,
                            price: q_buy,
                            qty: exit_qty,
                            is_entry: false,
                            reduce_only: true,
                        });
                    }
                }
            }
        }

        // 1B: Exit Mode 2 (Long BN, Short HL): Sell BN Maker (reduce_only = true)
        if pos_bn > Decimal::ZERO
            && (pos_bn.abs() >= self.config.hl_step_size || !pos_hl.is_zero())
            && mom.up_impulse_bps <= self.config.extreme_jump_bps
        {
            if in_graceful_exit {
                let q_sell = bn.bid_price + tick;
                if q_sell > Decimal::ZERO {
                    let base_chunk =
                        self.compute_chunk_qty(hl.ask_price).max(self.config.hl_step_size);
                    let exit_qty =
                        quantize_qty(base_chunk.min(pos_bn.abs()), self.config.bn_step_size);
                    if exit_qty > Decimal::ZERO {
                        return Some(DesiredQuote {
                            side: OrderSide::Sell,
                            price: q_sell,
                            qty: exit_qty,
                            is_entry: false,
                            reduce_only: true,
                        });
                    }
                }
            } else {
                let (_, mut eff_rev_exit_bps) = self.effective_mode2_thresholds();
                if self.config.min_exit_profit_bps > Decimal::ZERO {
                    if let Some(entry_bps) = self.actual_entry_basis_bps() {
                        let profit_floor_bps = entry_bps
                            + self.config.roundtrip_fees_bps
                            + self.config.min_exit_profit_bps;
                        eff_rev_exit_bps = eff_rev_exit_bps.max(profit_floor_bps);
                    }
                }
                let target_sell = quantize_price(
                    hl.ask_price * (Decimal::ONE + eff_rev_exit_bps / bps_denom),
                    tick,
                    true,
                );
                let q_sell = target_sell.max(bn.bid_price + tick);
                if q_sell > Decimal::ZERO && q_sell <= bn.ask_price + max_dist {
                    let base_chunk =
                        self.compute_chunk_qty(hl.ask_price).max(self.config.hl_step_size);
                    let exit_qty =
                        quantize_qty(base_chunk.min(pos_bn.abs()), self.config.bn_step_size);
                    if exit_qty > Decimal::ZERO {
                        return Some(DesiredQuote {
                            side: OrderSide::Sell,
                            price: q_sell,
                            qty: exit_qty,
                            is_entry: false,
                            reduce_only: true,
                        });
                    }
                }
            }
        }

        // =========================================================================
        // PRIORITY 2: ENTER NEW POSITIONS (STRICT: Flat only, outside blackout & jump cooldown)
        // =========================================================================
        if in_blackout || wall_ms < self.jump_pause_until_ms {
            return None;
        }
        let is_flat = pos_bn.is_zero() && pos_hl.is_zero();
        if !is_flat {
            return None;
        }
        if self.hl_has_extreme_jump(hl_mom).is_some() || self.is_entry_spread_anomalous() {
            return None;
        }

        let (allow_mode1, allow_mode2) = if self.config.adaptive_baseline {
            match self.ema_basis_bps.and_then(|e| Decimal::try_from(e).ok()) {
                Some(ema_dec) => (
                    self.latest_mid_basis_bps >= ema_dec,
                    self.latest_mid_basis_bps < ema_dec,
                ),
                None => (true, true),
            }
        } else {
            (true, true)
        };

        // 2A: Mode 1 Entry: Short BN (Sell GTX, reduce_only = false)
        if allow_mode1 {
            let entry_qty = self.compute_chunk_qty(hl.ask_price);
            let hl_depth_ok = self.config.min_hl_depth_multiplier <= Decimal::ZERO
                || hl.ask_qty >= entry_qty * self.config.min_hl_depth_multiplier;
            if entry_qty > Decimal::ZERO
                && entry_qty <= self.config.max_position_qty
                && hl_depth_ok
                && mom.up_impulse_bps <= self.config.extreme_jump_bps
                && self.risk.can_open_entry(entry_qty, pos_hl, pos_bn).is_ok()
            {
                let (eff_entry_bps, _) = self.effective_mode1_thresholds();
                let target_sell = quantize_price(
                    hl.ask_price * (Decimal::ONE + eff_entry_bps / bps_denom),
                    tick,
                    true,
                );
                let q_sell = target_sell.max(bn.bid_price + tick);
                if q_sell > Decimal::ZERO && q_sell <= bn.ask_price + max_dist {
                    return Some(DesiredQuote {
                        side: OrderSide::Sell,
                        price: q_sell,
                        qty: entry_qty,
                        is_entry: true,
                        reduce_only: false,
                    });
                }
            }
        }

        // 2B: Mode 2 Entry: Long BN (Buy GTX, reduce_only = false)
        if allow_mode2 && self.config.enable_reverse_arb {
            let entry_qty = self.compute_chunk_qty(hl.bid_price);
            let hl_depth_ok = self.config.min_hl_depth_multiplier <= Decimal::ZERO
                || hl.bid_qty >= entry_qty * self.config.min_hl_depth_multiplier;
            if entry_qty > Decimal::ZERO
                && entry_qty <= self.config.max_position_qty
                && hl_depth_ok
                && mom.down_impulse_bps >= -self.config.extreme_jump_bps
                && self.risk.can_open_entry(entry_qty, pos_hl, pos_bn).is_ok()
            {
                let (eff_rev_entry_bps, _) = self.effective_mode2_thresholds();
                let target_buy = quantize_price(
                    hl.bid_price * (Decimal::ONE + eff_rev_entry_bps / bps_denom),
                    tick,
                    false,
                );
                let q_buy = target_buy.min(bn.ask_price - tick);
                if q_buy > Decimal::ZERO && q_buy >= bn.bid_price - max_dist {
                    return Some(DesiredQuote {
                        side: OrderSide::Buy,
                        price: q_buy,
                        qty: entry_qty,
                        is_entry: true,
                        reduce_only: false,
                    });
                }
            }
        }

        None
    }

    async fn update_pre_signed_hl_ioc(&self, hl: &L1Quote) {
        let Some(ref active) = self.active_bn_order else {
            return;
        };
        if !matches!(active.phase, OrderPhase::Resting) {
            return;
        }

        let is_buy_bn = active.side == OrderSide::Buy;
        let hl_side = if is_buy_bn { OrderSide::Sell } else { OrderSide::Buy };
        let is_hl_buy = hl_side == OrderSide::Buy;

        let pos_hl = self.snapshot.pos_hl.net_qty;
        let reduce_only = (is_hl_buy && pos_hl < Decimal::ZERO) || (!is_hl_buy && pos_hl > Decimal::ZERO);

        let best_px = if is_hl_buy { hl.ask_price } else { hl.bid_price };
        if best_px <= Decimal::ZERO {
            return;
        }

        let initial_slip = if let Some(&first) = self.config.hl_retry_slippages_bps.first() {
            first.max(self.config.hl_slippage_bps)
        } else {
            self.config.hl_slippage_bps.max(dec!(200.0))
        };
        let cache_slip = initial_slip + dec!(25.0);
        let limit_price = compute_hl_ioc_limit_price(
            best_px,
            cache_slip,
            self.config.hl_tick_size,
            is_hl_buy,
        );

        let step = self.config.hl_step_size;
        let remaining = active.orig_qty.saturating_sub(active.cum_filled_qty);
        let hedge_qty = quantize_qty(remaining, step);
        let hedge_qty = if reduce_only {
            quantize_qty(hedge_qty.min(pos_hl.abs()), step)
        } else {
            hedge_qty
        };

        if hedge_qty > Decimal::ZERO && limit_price > Decimal::ZERO {
            self.executor
                .prepare_hl_ioc_cache(
                    &self.config.symbol_hl,
                    hl_side,
                    hedge_qty,
                    limit_price,
                    reduce_only,
                )
                .await;
        }
    }

    async fn reconcile_bn_order(
        &mut self,
        desired: Option<DesiredQuote>,
        now_ms: u64,
    ) -> Result<(), anyhow::Error> {
        let tick = self.config.effective_bn_tick_size();

        match (&self.active_bn_order, &desired) {
            (Some(active), None) => {
                if now_ms.saturating_sub(self.last_order_action_ms) >= self.config.reprice_cooldown_ms {
                    debug!(
                        cl_id = %active.client_order_id,
                        "Desired quote cleared; canceling resting BN Maker order"
                    );
                    self.cancel_active_bn_order("out_of_range").await;
                }
            }
            (Some(active), Some(want)) => {
                let min_ticks = self.config.reprice_threshold_ticks.max(1);
                let deadband = Decimal::from(min_ticks) * tick;
                // Reprice immediately (>= 1 tick) if existing resting order is MORE aggressive/exposed than want.price;
                // only reprice when it is MORE conservative if drift >= deadband.
                let exposed = match active.side {
                    OrderSide::Sell => active.price + tick <= want.price,
                    OrderSide::Buy => active.price >= want.price + tick,
                };
                let drifted_safe = (active.price - want.price).abs() >= deadband;
                let price_changed = exposed || drifted_safe;
                let side_changed = active.side != want.side
                    || active.is_entry != want.is_entry
                    || active.reduce_only != want.reduce_only;
                if (side_changed || price_changed)
                    && now_ms.saturating_sub(self.last_order_action_ms) >= self.config.reprice_cooldown_ms
                {
                    if side_changed || active.modify_count >= MAX_ORDER_MODIFIES {
                        debug!(
                            cl_id = %active.client_order_id,
                            old_px = %active.price,
                            new_px = %want.price,
                            side_changed = side_changed,
                            modify_count = active.modify_count,
                            "Repricing BN Maker order (cancel-first)"
                        );
                        self.cancel_active_bn_order("reprice").await;
                    } else {
                        debug!(
                            cl_id = %active.client_order_id,
                            old_px = %active.price,
                            new_px = %want.price,
                            modify_count = active.modify_count,
                            "Repricing BN Maker order in-place (order.modify)"
                        );
                        self.modify_active_bn_order(want, now_ms).await?;
                    }
                }
            }
            (None, Some(want)) => {
                if now_ms.saturating_sub(self.last_order_action_ms) >= self.config.reprice_cooldown_ms {
                    self.place_bn_post_only(want, now_ms).await;
                }
            }
            (None, None) => {}
        }
        Ok(())
    }

    async fn place_bn_post_only(&mut self, want: &DesiredQuote, now_ms: u64) {
        let cl_id = format!("bn_mk_{}_{}", if want.is_entry { "en" } else { "ex" }, unix_now_ns());
        self.last_order_action_ms = now_ms;
        let t0 = Instant::now();

        match self
            .executor
            .submit_bn_post_only(
                &self.config.symbol_bn,
                want.side,
                want.qty,
                want.price,
                want.reduce_only,
                &cl_id,
            )
            .await
        {
            Ok(ack) => {
                let rtt_ms = t0.elapsed().as_secs_f64() * 1000.0;
                if let Some(ref hub) = self.telemetry {
                    hub.inc_bn_place(rtt_ms);
                    hub.open_order_span(
                        &cl_id,
                        want.side,
                        want.price.to_f64().unwrap_or(0.0),
                        want.is_entry,
                        now_ms,
                    );
                    hub.push_event(
                        "INFO",
                        "BN_PLACE",
                        "BINANCE",
                        format!("{:?} {} @ {} (entry={})", want.side, want.qty, want.price, want.is_entry),
                    );
                }
                debug!(
                    cl_id = %cl_id,
                    order_id = ack.order_id,
                    side = ?want.side,
                    price = %want.price,
                    qty = %want.qty,
                    reduce_only = want.reduce_only,
                    "Placed BN GTX Maker order"
                );
                self.active_bn_order = Some(ActiveBnOrder {
                    client_order_id: cl_id,
                    side: want.side,
                    price: want.price,
                    orig_qty: want.qty,
                    cum_filled_qty: ack.executed_qty,
                    is_entry: want.is_entry,
                    reduce_only: want.reduce_only,
                    phase: OrderPhase::Resting,
                    modify_count: 0,
                });
                if let Some(ref hl) = self.hl_quote {
                    self.update_pre_signed_hl_ioc(hl).await;
                }
            }
            Err(ExecutionError::PostOnlyRejected(msg)) => {
                let rtt_ms = t0.elapsed().as_secs_f64() * 1000.0;
                if let Some(ref hub) = self.telemetry {
                    hub.inc_bn_gtx_reject(rtt_ms);
                }
                debug!(msg = %msg, price = %want.price, "BN GTX rejected (would take); skipping without risk penalty");
            }
            Err(e) => {
                warn!(error = %e, "Failed to place BN GTX order");
                if let Some(ref hub) = self.telemetry {
                    hub.inc_error();
                    hub.push_event("WARN", "BN_PLACE_ERR", "BINANCE", format!("{}", e));
                }
                self.risk.record_failure(e.to_string());
            }
        }
    }

    async fn modify_active_bn_order(
        &mut self,
        want: &DesiredQuote,
        now_ms: u64,
    ) -> Result<(), anyhow::Error> {
        let Some(active) = self.active_bn_order.clone() else {
            return Ok(());
        };
        self.last_order_action_ms = now_ms;
        let total_orig_qty = active.cum_filled_qty + want.qty;
        let t0 = Instant::now();

        match self
            .executor
            .modify_bn_post_only(
                &self.config.symbol_bn,
                active.side,
                total_orig_qty,
                want.price,
                &active.client_order_id,
            )
            .await
        {
            Ok(ack) => {
                let rtt_ms = t0.elapsed().as_secs_f64() * 1000.0;
                let is_terminal = matches!(
                    ack.status.as_str(),
                    "CANCELED" | "EXPIRED" | "FILLED" | "REJECTED"
                );
                let eff_px = if ack.price > Decimal::ZERO {
                    ack.price
                } else {
                    want.price
                };
                if let Some(ref hub) = self.telemetry {
                    hub.inc_bn_modify(rtt_ms);
                    if is_terminal {
                        hub.close_order_span(&active.client_order_id, unix_now_ms(), &ack.status);
                    } else {
                        hub.update_order_span_price(
                            &active.client_order_id,
                            eff_px.to_f64().unwrap_or(0.0),
                        );
                    }
                }
                let key = Self::order_tracking_key(&active.client_order_id, ack.order_id);
                let prev_accounted = self.order_accounted_qty(&key).max(active.cum_filled_qty);
                if ack.executed_qty > prev_accounted {
                    let missing = ack.executed_qty - prev_accounted;
                    self.record_order_accounted_qty(&key, ack.executed_qty);
                    let synthetic = FillEvent {
                        fill_id: format!("bn_mod_{}_{}", ack.order_id, unix_now_ns()),
                        client_order_id: active.client_order_id.clone(),
                        venue: VenueId::BinanceFutures,
                        symbol: self.config.symbol_bn.clone(),
                        side: active.side,
                        price: if ack.price > Decimal::ZERO {
                            ack.price
                        } else {
                            want.price
                        },
                        qty: missing,
                        fee: Decimal::ZERO,
                        fee_asset: "USDT".to_string(),
                        is_maker: true,
                        timestamp_ns: unix_now_ns(),
                    };
                    self.record_bn_fill(synthetic)?;
                    if let Some(ref mut cur) = self.active_bn_order {
                        cur.cum_filled_qty = cur.cum_filled_qty.max(ack.executed_qty);
                    }
                }

                if is_terminal {
                    debug!(
                        cl_id = %active.client_order_id,
                        status = %ack.status,
                        "BN order.modify ended order on venue; clearing resting state"
                    );
                    self.active_bn_order = None;
                    self.hedge_delta_if_needed().await?;
                    self.cleanup_entry_dust_if_needed().await?;
                } else {
                    if let Some(ref mut cur) = self.active_bn_order {
                        cur.price = if ack.price > Decimal::ZERO {
                            ack.price
                        } else {
                            want.price
                        };
                        cur.orig_qty = if ack.orig_qty > Decimal::ZERO {
                            ack.orig_qty
                        } else {
                            total_orig_qty
                        };
                        cur.modify_count = cur.modify_count.saturating_add(1);
                    }
                    if let Some(ref hl) = self.hl_quote {
                        self.update_pre_signed_hl_ioc(hl).await;
                    }
                }
            }
            Err(ExecutionError::ApiError { code: -5027, .. }) => {
                debug!(
                    cl_id = %active.client_order_id,
                    price = %want.price,
                    "BN order.modify no-op (-5027); keeping resting order"
                );
                if let Some(ref mut cur) = self.active_bn_order {
                    cur.price = want.price;
                }
            }
            Err(ExecutionError::PostOnlyRejected(msg)) => {
                let rtt_ms = t0.elapsed().as_secs_f64() * 1000.0;
                if let Some(ref hub) = self.telemetry {
                    hub.inc_bn_gtx_reject(rtt_ms);
                    hub.close_order_span(&active.client_order_id, unix_now_ms(), "GTX_REJECT");
                }
                debug!(
                    cl_id = %active.client_order_id,
                    msg = %msg,
                    "BN order.modify GTX rejected (-5022); parent canceled without risk penalty"
                );
                self.active_bn_order = None;
            }
            Err(ExecutionError::OrderNotFound(msg)) => {
                debug!(
                    cl_id = %active.client_order_id,
                    msg = %msg,
                    "BN order.modify returned OrderNotFound (-2011/-2013); querying final status"
                );
                if let Some(ref mut cur) = self.active_bn_order {
                    cur.phase = OrderPhase::Canceling { sent_at_ms: now_ms };
                }
                self.reconcile_bn_order_via_rest().await;
            }
            Err(e) => {
                if let Some(ref hub) = self.telemetry {
                    hub.inc_error();
                    hub.push_event("WARN", "BN_MODIFY_ERR", "BINANCE", format!("{}", e));
                }
                warn!(
                    cl_id = %active.client_order_id,
                    error = %e,
                    "BN order.modify failed; falling back to cancel-first"
                );
                self.cancel_active_bn_order("modify_fallback").await;
            }
        }
        Ok(())
    }

    async fn cancel_active_bn_order(&mut self, reason: &str) {
        let Some(mut active) = self.active_bn_order.take() else {
            return;
        };
        if matches!(active.phase, OrderPhase::Canceling { .. }) {
            self.active_bn_order = Some(active);
            return;
        }

        let now_ms = unix_now_ms();
        self.last_order_action_ms = now_ms;
        let t0 = Instant::now();

        match self
            .executor
            .cancel_order(
                VenueId::BinanceFutures,
                &self.config.symbol_bn,
                &active.client_order_id,
            )
            .await
        {
            Ok(()) => {
                let rtt_ms = t0.elapsed().as_secs_f64() * 1000.0;
                if let Some(ref hub) = self.telemetry {
                    hub.inc_bn_cancel(rtt_ms);
                }
                debug!(cl_id = %active.client_order_id, reason = reason, "Sent cancel for BN Maker order; waiting terminal WS status");
                active.phase = OrderPhase::Canceling { sent_at_ms: now_ms };
                self.active_bn_order = Some(active);
            }
            Err(ExecutionError::OrderNotFound(msg)) => {
                // Likely filled or already closed in race; transition to Canceling and reconcile via REST query!
                debug!(cl_id = %active.client_order_id, msg = %msg, "BN cancel returned OrderNotFound (-2011); querying final status");
                active.phase = OrderPhase::Canceling { sent_at_ms: now_ms };
                self.active_bn_order = Some(active);
                self.reconcile_bn_order_via_rest().await;
            }
            Err(e) => {
                if let Some(ref hub) = self.telemetry {
                    hub.inc_error();
                }
                warn!(cl_id = %active.client_order_id, error = %e, "BN cancel failed; querying order state");
                active.phase = OrderPhase::Canceling { sent_at_ms: now_ms };
                self.active_bn_order = Some(active);
            }
        }
    }

    async fn check_cancel_watchdog(&mut self) {
        let timed_out = matches!(
            self.active_bn_order.as_ref().map(|o| o.phase),
            Some(OrderPhase::Canceling { sent_at_ms }) if unix_now_ms().saturating_sub(sent_at_ms) > CANCEL_WATCHDOG_MS
        );
        if timed_out {
            warn!("BN Canceling order exceeded 2s watchdog without WS terminal event; querying REST");
            self.reconcile_bn_order_via_rest().await;
        }
    }

    fn order_tracking_key(client_order_id: &str, order_id: i64) -> String {
        if !client_order_id.is_empty() {
            client_order_id.to_string()
        } else {
            format!("oid_{}", order_id)
        }
    }

    fn order_accounted_qty(&self, key: &str) -> Decimal {
        self.order_accounted_qty
            .get(key)
            .copied()
            .unwrap_or(Decimal::ZERO)
    }

    fn record_order_accounted_qty(&mut self, key: &str, new_cum: Decimal) {
        let prev = self.order_accounted_qty(key);
        if new_cum <= prev {
            return;
        }
        let is_new = !self.order_accounted_qty.contains_key(key);
        self.order_accounted_qty.insert(key.to_string(), new_cum);
        if is_new {
            self.order_accounted_ring.push_back(key.to_string());
            while self.order_accounted_ring.len() > SEEN_TRADES_CAP {
                if let Some(old) = self.order_accounted_ring.pop_front() {
                    self.order_accounted_qty.remove(&old);
                }
            }
        }
    }

    async fn reconcile_bn_order_via_rest(&mut self) {
        let Some(active) = self.active_bn_order.clone() else {
            return;
        };
        match self
            .executor
            .query_bn_order(&self.config.symbol_bn, &active.client_order_id)
            .await
        {
            Ok(ack) => {
                let terminal = matches!(
                    ack.status.as_str(),
                    "FILLED" | "CANCELED" | "EXPIRED" | "REJECTED"
                );
                let key = Self::order_tracking_key(&active.client_order_id, ack.order_id);
                let prev_accounted = self.order_accounted_qty(&key).max(active.cum_filled_qty);
                if ack.executed_qty > prev_accounted {
                    let missing = ack.executed_qty - prev_accounted;
                    self.record_order_accounted_qty(&key, ack.executed_qty);
                    let synthetic = FillEvent {
                        fill_id: format!("bn_reconcile_{}_{}", ack.order_id, unix_now_ns()),
                        client_order_id: active.client_order_id.clone(),
                        venue: VenueId::BinanceFutures,
                        symbol: self.config.symbol_bn.clone(),
                        side: active.side,
                        price: if ack.price > Decimal::ZERO { ack.price } else { active.price },
                        qty: missing,
                        fee: Decimal::ZERO,
                        fee_asset: "USDT".to_string(),
                        is_maker: true,
                        timestamp_ns: unix_now_ns(),
                    };
                    if let Err(e) = self.record_bn_fill(synthetic) {
                        error!(error = %e, "Failed recording reconciled BN fill");
                    }
                    if let Some(ref mut cur) = self.active_bn_order {
                        cur.cum_filled_qty = ack.executed_qty;
                    }
                } else if prev_accounted > Decimal::ZERO {
                    self.record_order_accounted_qty(&key, prev_accounted);
                }
                if terminal {
                    if let Some(ref hub) = self.telemetry {
                        hub.close_order_span(&active.client_order_id, unix_now_ms(), &ack.status);
                    }
                    self.active_bn_order = None;
                    let _ = self.hedge_delta_if_needed().await;
                    let _ = self.cleanup_entry_dust_if_needed().await;
                }
            }
            Err(ExecutionError::OrderNotFound(_)) => {
                // Unknown to Binance -> clear local resting handle
                if let Some(ref hub) = self.telemetry {
                    hub.close_order_span(&active.client_order_id, unix_now_ms(), "NOT_FOUND");
                }
                self.active_bn_order = None;
                let _ = self.hedge_delta_if_needed().await;
                let _ = self.cleanup_entry_dust_if_needed().await;
            }
            Err(e) => {
                warn!(error = %e, "REST query_bn_order failed during watchdog reconciliation");
            }
        }
    }

    async fn on_bn_order_update(&mut self, upd: BnOrderUpdate) -> Result<(), anyhow::Error> {
        if upd.exec_type == "CALCULATED"
            || upd.client_order_id.starts_with("autoclose-")
            || upd.client_order_id == "adl_autoclose"
        {
            error!(
                exec_type = %upd.exec_type,
                cl_id = %upd.client_order_id,
                status = %upd.order_status,
                "Binance USD-M liquidation or ADL detected; tripping circuit breaker!"
            );
            self.risk.trip_circuit_breaker(format!(
                "Binance liquidation/ADL event: exec_type={} cl_id={}",
                upd.exec_type, upd.client_order_id
            ));
            self.cancel_active_bn_order("bn_liquidation_adl").await;
            self.refresh_state();
            return Ok(());
        }

        if upd.exec_type == "AMENDMENT" {
            debug!(
                cl_id = %upd.client_order_id,
                status = %upd.order_status,
                "Received Binance WS AMENDMENT update"
            );
            if !matches!(
                upd.order_status.as_str(),
                "FILLED" | "CANCELED" | "EXPIRED" | "REJECTED"
            ) {
                return Ok(());
            }
        }

        let key = Self::order_tracking_key(&upd.client_order_id, upd.order_id);
        let matches_active = self
            .active_bn_order
            .as_ref()
            .map(|o| o.client_order_id == upd.client_order_id)
            .unwrap_or(false);

        if upd.exec_type == "TRADE" && upd.last_filled_qty > Decimal::ZERO {
            let dedup_key = (upd.order_id, upd.trade_id);
            let is_dup = upd.trade_id > 0 && self.seen_trade_ids.contains(&dedup_key);
            if !is_dup {
                if upd.trade_id > 0 {
                    self.seen_trade_ids.insert(dedup_key);
                    self.seen_trade_ring.push_back(dedup_key);
                    while self.seen_trade_ring.len() > SEEN_TRADES_CAP {
                        if let Some(old) = self.seen_trade_ring.pop_front() {
                            self.seen_trade_ids.remove(&old);
                        }
                    }
                }

                let prev_accounted = self.order_accounted_qty(&key);
                let effective_cum = if upd.cum_filled_qty > Decimal::ZERO {
                    upd.cum_filled_qty
                } else {
                    prev_accounted + upd.last_filled_qty
                };

                if effective_cum <= prev_accounted {
                    debug!(
                        key = %key,
                        cum = %effective_cum,
                        prev = %prev_accounted,
                        "Ignoring already-accounted BN WS TRADE update"
                    );
                } else {
                    let delta_qty = effective_cum - prev_accounted;
                    self.record_order_accounted_qty(&key, effective_cum);
                    let px = if upd.last_filled_px > Decimal::ZERO {
                        upd.last_filled_px
                    } else {
                        upd.avg_price
                    };
                    let fill = FillEvent {
                        fill_id: format!("bn_{}_{}", upd.order_id, upd.trade_id),
                        client_order_id: upd.client_order_id.clone(),
                        venue: VenueId::BinanceFutures,
                        symbol: self.config.symbol_bn.clone(),
                        side: upd.side,
                        price: px,
                        qty: delta_qty,
                        fee: upd.commission,
                        fee_asset: upd.commission_asset.clone(),
                        is_maker: upd.is_maker,
                        timestamp_ns: unix_now_ns(),
                    };
                    self.record_bn_fill(fill)?;

                    if matches_active {
                        if let Some(ref mut act) = self.active_bn_order {
                            act.cum_filled_qty = act.cum_filled_qty.max(effective_cum);
                        }
                    }
                }
            }
        }

        let is_terminal = matches!(
            upd.order_status.as_str(),
            "FILLED" | "CANCELED" | "EXPIRED" | "REJECTED"
        );

        if is_terminal && matches_active {
            if let Some(ref hub) = self.telemetry {
                hub.close_order_span(&upd.client_order_id, unix_now_ms(), &upd.order_status);
            }
            if let Some(active) = self.active_bn_order.take() {
                // Reconcile any fill missed prior to terminal event
                let prev_accounted = self.order_accounted_qty(&key).max(active.cum_filled_qty);
                if upd.cum_filled_qty > prev_accounted {
                    let missing = upd.cum_filled_qty - prev_accounted;
                    self.record_order_accounted_qty(&key, upd.cum_filled_qty);
                    let px = if upd.avg_price > Decimal::ZERO {
                        upd.avg_price
                    } else if upd.last_filled_px > Decimal::ZERO {
                        upd.last_filled_px
                    } else {
                        active.price
                    };
                    let missing_fill = FillEvent {
                        fill_id: format!("bn_miss_{}_{}", upd.order_id, unix_now_ns()),
                        client_order_id: active.client_order_id.clone(),
                        venue: VenueId::BinanceFutures,
                        symbol: self.config.symbol_bn.clone(),
                        side: active.side,
                        price: px,
                        qty: missing,
                        fee: Decimal::ZERO,
                        fee_asset: "USDT".to_string(),
                        is_maker: true,
                        timestamp_ns: unix_now_ns(),
                    };
                    self.record_bn_fill(missing_fill)?;
                }
            }
        }

        // Trigger immediate HL Taker hedge on any BN fill delta >= hl_step_size
        self.hedge_delta_if_needed().await?;

        if is_terminal {
            self.cleanup_entry_dust_if_needed().await?;
        }

        self.refresh_state();
        self.publish_telemetry_snapshot(unix_now_ms(), true);
        Ok(())
    }

    fn record_bn_fill(&mut self, fill: FillEvent) -> Result<(), anyhow::Error> {
        info!(
            venue = "BINANCE",
            side = ?fill.side,
            qty = %fill.qty,
            price = %fill.price,
            fee = %fill.fee,
            is_maker = fill.is_maker,
            "BN Maker fill recorded"
        );
        {
            let mut wal = self.wal.lock();
            wal.log_fill(&fill)?;
        }

        if !self.round.active {
            self.round.active = true;
            self.round.entry_time_ns = fill.timestamp_ns;
            self.round.entry_basis_bps = self.latest_mid_basis_bps;
            self.round.direction = if fill.side == OrderSide::Sell {
                Some(ArbDirection::ShortSpread)
            } else {
                Some(ArbDirection::LongSpread)
            };
            self.first_open_wall_ms = Some(unix_now_ms());
            // Allow placing reduce_only exit quote immediately without waiting reprice_cooldown_ms
            self.last_order_action_ms = 0;
        }

        let is_entry = match self.round.direction {
            Some(ArbDirection::ShortSpread) => fill.side == OrderSide::Sell,
            Some(ArbDirection::LongSpread) => fill.side == OrderSide::Buy,
            None => fill.side == OrderSide::Sell,
        };

        if is_entry {
            self.round.entry_bn_notional += fill.qty * fill.price;
            self.round.entry_bn_qty += fill.qty;
        } else {
            self.round.exit_bn_notional += fill.qty * fill.price;
            self.round.exit_bn_qty += fill.qty;
        }
        self.round.total_fees += fill.fee;
        self.snapshot.pos_bn.apply_fill(&fill);
        if let Some(ref hub) = self.telemetry {
            hub.inc_bn_fill();
            let hl_ref_px = self
                .hl_quote
                .as_ref()
                .map(|q| {
                    if fill.side == OrderSide::Sell {
                        q.ask_price
                    } else {
                        q.bid_price
                    }
                })
                .and_then(|d| d.to_f64())
                .unwrap_or(0.0);
            hub.record_bn_fill_for_markout(
                unix_now_ms(),
                fill.side,
                fill.price.to_f64().unwrap_or(0.0),
                hl_ref_px,
                is_entry,
            );
            hub.push_event(
                "INFO",
                "BN_FILL",
                "BINANCE",
                format!("{:?} {} @ {}", fill.side, fill.qty, fill.price),
            );
        }
        self.maybe_finalize_round()?;
        Ok(())
    }

    async fn hedge_delta_if_needed(&mut self) -> Result<(), anyhow::Error> {
        let step = self.config.hl_step_size;
        let base_slippages = if self.config.hl_retry_slippages_bps.is_empty() {
            vec![
                self.config.hl_slippage_bps.max(dec!(200.0)),
                dec!(300.0),
                dec!(500.0),
            ]
        } else {
            self.config.hl_retry_slippages_bps.clone()
        };

        loop {
            // Target: pos_hl + pos_bn == 0 => delta = pos_hl + pos_bn
            // Example: pos_hl = 0, pos_bn = -0.10 => delta = -0.10 => Buy 0.1 HL
            // Example: pos_hl = 0.1, pos_bn = 0.00 => delta = +0.10 => Sell 0.1 HL
            let delta = self.snapshot.pos_hl.net_qty + self.snapshot.pos_bn.net_qty;
            if delta.abs() < step {
                break;
            }

            let is_buy = delta < Decimal::ZERO;
            let side = if is_buy { OrderSide::Buy } else { OrderSide::Sell };
            let reduce_only = if is_buy {
                self.snapshot.pos_hl.net_qty < Decimal::ZERO
            } else {
                self.snapshot.pos_hl.net_qty > Decimal::ZERO
            };
            let hedge_qty = quantize_qty(delta.abs(), step);
            if hedge_qty <= Decimal::ZERO {
                break;
            }

            // Cap reduce_only qty to current HL position size so reduceOnly never rejects
            let hedge_qty = if reduce_only {
                quantize_qty(hedge_qty.min(self.snapshot.pos_hl.net_qty.abs()), step)
            } else {
                hedge_qty
            };
            if hedge_qty <= Decimal::ZERO {
                break;
            }

            let mut best_px = match (&self.hl_quote, is_buy) {
                (Some(q), true) => q.ask_price,
                (Some(q), false) => q.bid_price,
                (None, _) => Decimal::ZERO,
            };

            // Hyperliquid rejects any non-reduce-only order with notional value < $10 USDC.
            // If a partial Binance fill is below $10, do NOT spam HL or block the event loop;
            // wait for remaining BN fills (or let dust cleanup flatten it once the BN order terminates).
            if !reduce_only && best_px > Decimal::ZERO && (hedge_qty * best_px) < dec!(10.0) {
                warn!(
                    hedge_qty = %hedge_qty,
                    best_px = %best_px,
                    notional = %(hedge_qty * best_px),
                    active_bn = self.active_bn_order.is_some(),
                    "HL hedge notional below $10 minimum; deferring until more BN fill or dust cleanup"
                );
                break;
            }

            let pre_hl_pos = self.snapshot.pos_hl.net_qty;
            let max_attempts = base_slippages.len().max(5);
            let mut attempt = 0;
            let mut hedged = false;
            let mut non_retryable_reason: Option<String> = None;

            while attempt < max_attempts {
                attempt += 1;

                // Pick slippage according to attempt: widen gradually, max 200 bps
                let slip_bps = if attempt <= base_slippages.len() {
                    base_slippages[attempt - 1]
                } else {
                    dec!(200.0)
                };

                let limit_price = if best_px > Decimal::ZERO {
                    compute_hl_ioc_limit_price(best_px, slip_bps, self.config.hl_tick_size, is_buy)
                } else {
                    Decimal::ZERO
                };
                let cl_id = format!("hl_h_{}_{}", attempt, unix_now_ns());

                info!(
                    attempt = attempt,
                    side = ?side,
                    qty = %hedge_qty,
                    limit_price = %limit_price,
                    slip_bps = %slip_bps,
                    reduce_only = reduce_only,
                    "Dispatching HL IOC Leg 2 hedge"
                );

                let hl_t0 = Instant::now();
                match self
                    .executor
                    .submit_hl_ioc_with_opts(
                        &self.config.symbol_hl,
                        side,
                        hedge_qty,
                        limit_price,
                        reduce_only,
                        &cl_id,
                    )
                    .await
                {
                    Ok(hl_fill) => {
                        let rtt_ms = hl_t0.elapsed().as_secs_f64() * 1000.0;
                        let slip_bps = if best_px > Decimal::ZERO && hl_fill.price > Decimal::ZERO {
                            let raw = if is_buy {
                                (hl_fill.price - best_px) / best_px * dec!(10_000)
                            } else {
                                (best_px - hl_fill.price) / best_px * dec!(10_000)
                            };
                            raw.to_f64()
                        } else {
                            None
                        };
                        let fill_px = hl_fill.price;
                        let fill_qty = hl_fill.qty;
                        let cache_hits = self.executor.hl_ioc_cache_hits();
                        self.apply_hl_fill(hl_fill, is_buy)?;
                        if let Some(ref hub) = self.telemetry {
                            hub.record_hl_hedge(rtt_ms, slip_bps, cache_hits);
                            hub.push_event(
                                "INFO",
                                "HL_HEDGE",
                                "HYPERLIQUID",
                                format!("{:?} {} @ {} ({:.1}ms)", side, fill_qty, fill_px, rtt_ms),
                            );
                        }
                        hedged = true;
                        break;
                    }
                    Err(ExecutionError::ZeroFill) => {
                        if let Some(ref hub) = self.telemetry {
                            hub.push_event(
                                "WARN",
                                "HL_ZERO_FILL",
                                "HYPERLIQUID",
                                format!("Attempt {} ZeroFill slip={} bps", attempt, slip_bps),
                            );
                        }
                        warn!(
                            attempt = attempt,
                            slip_bps = %slip_bps,
                            "HL IOC ZeroFill; refreshing quote and widening slippage on next retry"
                        );
                        if let Ok((hl_q, _)) = self
                            .executor
                            .fetch_quotes(&self.config.symbol_hl, &self.config.symbol_bn)
                            .await
                        {
                            self.hl_quote = Some(hl_q.clone());
                            best_px = if is_buy { hl_q.ask_price } else { hl_q.bid_price };
                        }
                        tokio::time::sleep(tokio::time::Duration::from_millis(150)).await;
                        continue;
                    }
                    Err(ExecutionError::Timeout(msg)) | Err(ExecutionError::Network(msg)) => {
                        warn!(
                            attempt = attempt,
                            error = %msg,
                            "HL IOC transport uncertain; querying live HL position before retry"
                        );
                        if let Ok(live_hl) = self
                            .executor
                            .query_position(VenueId::Hyperliquid, &self.config.symbol_hl)
                            .await
                        {
                            let filled_delta = live_hl - pre_hl_pos;
                            let expected_sign = if is_buy { filled_delta } else { -filled_delta };
                            if expected_sign >= step {
                                let est_px = if best_px > Decimal::ZERO {
                                    best_px
                                } else {
                                    self.snapshot.pos_hl.entry_price
                                };
                                let synth = FillEvent {
                                    fill_id: format!("hl_verified_{}", unix_now_ns()),
                                    client_order_id: cl_id,
                                    venue: VenueId::Hyperliquid,
                                    symbol: self.config.symbol_hl.clone(),
                                    side,
                                    price: est_px,
                                    qty: expected_sign,
                                    fee: est_px * expected_sign * Decimal::new(86, 6),
                                    fee_asset: "USDC".to_string(),
                                    is_maker: false,
                                    timestamp_ns: unix_now_ns(),
                                };
                                info!(qty = %expected_sign, "Verified HL fill landed on-chain after timeout");
                                self.apply_hl_fill(synth, is_buy)?;
                                hedged = true;
                                break;
                            }
                        }
                        if let Ok((hl_q, _)) = self
                            .executor
                            .fetch_quotes(&self.config.symbol_hl, &self.config.symbol_bn)
                            .await
                        {
                            self.hl_quote = Some(hl_q.clone());
                            best_px = if is_buy { hl_q.ask_price } else { hl_q.bid_price };
                        }
                        tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
                        continue;
                    }
                    Err(e) => {
                        let err_str = e.to_string();
                        if err_str.contains("minimum value") || err_str.contains("Minimum value") {
                            warn!(
                                attempt = attempt,
                                hedge_qty = %hedge_qty,
                                error = %e,
                                "HL rejected order due to $10 minimum value; exiting hedge loop to await further BN fill or dust cleanup"
                            );
                            return Ok(());
                        }
                        let non_retryable = is_non_retryable_hl_hedge_error(&e);
                        error!(
                            attempt = attempt,
                            non_retryable = non_retryable,
                            error = %e,
                            "HL IOC hedge error; checking position and retrying"
                        );
                        if non_retryable {
                            non_retryable_reason = Some(err_str);
                            break;
                        }
                        if let Ok(live_hl) = self
                            .executor
                            .query_position(VenueId::Hyperliquid, &self.config.symbol_hl)
                            .await
                        {
                            let filled_delta = live_hl - pre_hl_pos;
                            let expected_sign = if is_buy { filled_delta } else { -filled_delta };
                            if expected_sign >= step {
                                let est_px = if best_px > Decimal::ZERO {
                                    best_px
                                } else {
                                    self.snapshot.pos_hl.entry_price
                                };
                                let synth = FillEvent {
                                    fill_id: format!("hl_verified_{}", unix_now_ns()),
                                    client_order_id: cl_id,
                                    venue: VenueId::Hyperliquid,
                                    symbol: self.config.symbol_hl.clone(),
                                    side,
                                    price: est_px,
                                    qty: expected_sign,
                                    fee: est_px * expected_sign * Decimal::new(86, 6),
                                    fee_asset: "USDC".to_string(),
                                    is_maker: false,
                                    timestamp_ns: unix_now_ns(),
                                };
                                info!(qty = %expected_sign, "Verified HL fill landed on-chain after error");
                                self.apply_hl_fill(synth, is_buy)?;
                                hedged = true;
                                break;
                            }
                        }
                        if let Ok((hl_q, _)) = self
                            .executor
                            .fetch_quotes(&self.config.symbol_hl, &self.config.symbol_bn)
                            .await
                        {
                            self.hl_quote = Some(hl_q.clone());
                            best_px = if is_buy { hl_q.ask_price } else { hl_q.bid_price };
                        }
                        tokio::time::sleep(tokio::time::Duration::from_millis(300)).await;
                        continue;
                    }
                }
            }

            if !hedged {
                if let Some(reason) = non_retryable_reason {
                    self.risk.trip_circuit_breaker(format!(
                        "Non-retryable HL hedge failure: {}",
                        reason
                    ));
                } else {
                    error!(
                        side = ?side,
                        qty = %hedge_qty,
                        max_attempts = max_attempts,
                        "HL IOC hedge failed after bounded attempts; tripping/recording risk and unwinding BN"
                    );
                    self.risk.record_failure(format!(
                        "HL IOC hedge failed after {} attempts",
                        max_attempts
                    ));
                }
                self.emergency_flatten_unhedged_bn("hl_hedge_failed").await?;
                break;
            }
        }
        Ok(())
    }

    async fn emergency_flatten_unhedged_bn(&mut self, reason: &str) -> Result<(), anyhow::Error> {
        if let Some(active) = self.active_bn_order.take() {
            let _ = self
                .executor
                .cancel_order(
                    VenueId::BinanceFutures,
                    &self.config.symbol_bn,
                    &active.client_order_id,
                )
                .await;
        }
        let _ = self
            .executor
            .cancel_bn_all_open_orders(&self.config.symbol_bn)
            .await;

        let pos_bn = self.snapshot.pos_bn.net_qty;
        let delta = self.snapshot.pos_hl.net_qty + pos_bn;
        let same_sign = (delta > Decimal::ZERO && pos_bn > Decimal::ZERO)
            || (delta < Decimal::ZERO && pos_bn < Decimal::ZERO);
        if !same_sign {
            self.refresh_state();
            return Ok(());
        }

        let unwind_qty = quantize_qty(delta.abs().min(pos_bn.abs()), self.config.bn_step_size);
        if unwind_qty <= Decimal::ZERO {
            self.refresh_state();
            return Ok(());
        }

        let close_side = if delta > Decimal::ZERO {
            OrderSide::Sell
        } else {
            OrderSide::Buy
        };

        for attempt in 1..=3u32 {
            let cl_id = format!("bn_emg_{}", unix_now_ns());
            match self
                .executor
                .submit_bn_market_with_opts(
                    &self.config.symbol_bn,
                    close_side,
                    unwind_qty,
                    true,
                    &cl_id,
                )
                .await
            {
                Ok(fill) => {
                    warn!(
                        reason = reason,
                        side = ?close_side,
                        qty = %fill.qty,
                        price = %fill.price,
                        "Emergency BN market unwind filled after HL hedge failure"
                    );
                    self.record_order_accounted_qty(&cl_id, fill.qty);
                    {
                        let mut wal = self.wal.lock();
                        wal.log_fill(&fill)?;
                    }
                    self.round.exit_bn_notional += fill.qty * fill.price;
                    self.round.exit_bn_qty += fill.qty;
                    self.round.total_fees += fill.fee;
                    self.snapshot.pos_bn.apply_fill(&fill);
                    self.maybe_finalize_round()?;
                    self.refresh_state();
                    {
                        let wal = self.wal.lock();
                        wal.save_state(&self.snapshot)?;
                    }
                    return Ok(());
                }
                Err(e) => {
                    error!(
                        attempt = attempt,
                        error = %e,
                        side = ?close_side,
                        qty = %unwind_qty,
                        "Emergency BN market unwind attempt failed"
                    );
                }
            }
        }

        self.refresh_state();
        Ok(())
    }

    fn apply_hl_fill(&mut self, fill: FillEvent, is_buy: bool) -> Result<(), anyhow::Error> {
        {
            let mut wal = self.wal.lock();
            wal.log_fill(&fill)?;
        }
        let is_entry = match self.round.direction {
            Some(ArbDirection::ShortSpread) => is_buy,
            Some(ArbDirection::LongSpread) => !is_buy,
            None => is_buy,
        };

        if is_entry {
            self.round.entry_hl_notional += fill.qty * fill.price;
            self.round.entry_hl_qty += fill.qty;
            self.risk.commit_fill(fill.qty);
        } else {
            self.round.exit_hl_notional += fill.qty * fill.price;
            self.round.exit_hl_qty += fill.qty;
        }
        self.round.total_fees += fill.fee;
        self.snapshot.pos_hl.apply_fill(&fill);
        self.maybe_finalize_round()?;

        let wal = self.wal.lock();
        wal.save_state(&self.snapshot)?;
        Ok(())
    }

    /// Clean up sub-`hl_step_size` Binance entry dust when HL is flat and no BN order is resting.
    async fn cleanup_entry_dust_if_needed(&mut self) -> Result<(), anyhow::Error> {
        if self.active_bn_order.is_some() {
            return Ok(());
        }
        let hl_qty = self.snapshot.pos_hl.net_qty;
        let bn_qty = self.snapshot.pos_bn.net_qty;
        let ref_px = self
            .hl_quote
            .as_ref()
            .map(|q| if bn_qty > Decimal::ZERO { q.bid_price } else { q.ask_price })
            .unwrap_or(Decimal::ZERO);
        let below_hl_min_notional = ref_px > Decimal::ZERO && (bn_qty.abs() * ref_px) < dec!(10.0);
        if hl_qty.is_zero()
            && !bn_qty.is_zero()
            && (bn_qty.abs() < self.config.hl_step_size || below_hl_min_notional)
        {
            let dust_qty = bn_qty.abs();
            let close_side = if bn_qty < Decimal::ZERO {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            };
            let cl_id = format!("bn_dust_{}", unix_now_ns());
            warn!(
                dust_qty = %dust_qty,
                side = ?close_side,
                "Flattening sub-HL-step entry dust on Binance with reduceOnly=true"
            );
            match self
                .executor
                .submit_bn_market_with_opts(
                    &self.config.symbol_bn,
                    close_side,
                    dust_qty,
                    true,
                    &cl_id,
                )
                .await
            {
                Ok(fill) => {
                    self.record_order_accounted_qty(&cl_id, fill.qty);
                    {
                        let mut wal = self.wal.lock();
                        wal.log_fill(&fill)?;
                    }
                    if fill.side == OrderSide::Buy {
                        self.round.exit_bn_notional += fill.qty * fill.price;
                        self.round.exit_bn_qty += fill.qty;
                    }
                    self.round.total_fees += fill.fee;
                    self.snapshot.pos_bn.apply_fill(&fill);
                    self.maybe_finalize_round()?;
                    let wal = self.wal.lock();
                    wal.save_state(&self.snapshot)?;
                }
                Err(e) => {
                    error!(error = %e, dust_qty = %dust_qty, "Failed to flatten entry dust on Binance");
                }
            }
        }
        Ok(())
    }

    async fn check_max_hold_emergency(&mut self) -> Result<(), anyhow::Error> {
        if self.config.max_hold_secs == 0 {
            return Ok(());
        }
        let Some(opened_at) = self.first_open_wall_ms else {
            return Ok(());
        };
        if self.snapshot.pos_hl.net_qty.is_zero() && self.snapshot.pos_bn.net_qty.is_zero() {
            self.first_open_wall_ms = None;
            return Ok(());
        }
        let elapsed_secs = unix_now_ms().saturating_sub(opened_at) / 1000;
        if elapsed_secs < self.config.max_hold_secs {
            return Ok(());
        }

        warn!(
            elapsed_secs = elapsed_secs,
            max_hold_secs = self.config.max_hold_secs,
            "Max hold duration exceeded; executing Taker emergency close"
        );
        if let Some(ref hub) = self.telemetry {
            hub.push_event(
                "WARN",
                "MAX_HOLD_CLOSE",
                "ENGINE",
                format!(
                    "Max hold {}s exceeded; executing Taker emergency close",
                    elapsed_secs
                ),
            );
        }
        self.cancel_active_bn_order("max_hold_close").await;
        let _ = self
            .executor
            .cancel_bn_all_open_orders(&self.config.symbol_bn)
            .await;
        self.active_bn_order = None;

        let hl_qty = self.snapshot.pos_hl.net_qty;
        let bn_qty = self.snapshot.pos_bn.net_qty;
        if !hl_qty.is_zero() {
            let is_long = hl_qty > Decimal::ZERO;
            let hl_side = if is_long { OrderSide::Sell } else { OrderSide::Buy };
            let lim = self
                .hl_quote
                .as_ref()
                .map(|q| {
                    if is_long {
                        compute_hl_ioc_limit_price(q.bid_price, dec!(50.0), self.config.hl_tick_size, false)
                    } else {
                        compute_hl_ioc_limit_price(q.ask_price, dec!(50.0), self.config.hl_tick_size, true)
                    }
                })
                .unwrap_or(Decimal::ZERO);
            let cl_hl = format!("maxhold_hl_{}", unix_now_ns());
            if let Ok(f) = self
                .executor
                .submit_hl_ioc_with_opts(&self.config.symbol_hl, hl_side, hl_qty.abs(), lim, true, &cl_hl)
                .await
            {
                let _ = self.wal.lock().log_fill(&f);
                self.round.exit_hl_notional += f.qty * f.price;
                self.round.exit_hl_qty += f.qty;
                self.round.total_fees += f.fee;
                self.snapshot.pos_hl.apply_fill(&f);
            }
        }
        if !bn_qty.is_zero() {
            let side = if bn_qty < Decimal::ZERO { OrderSide::Buy } else { OrderSide::Sell };
            let cl_bn = format!("maxhold_bn_{}", unix_now_ns());
            if let Ok(f) = self
                .executor
                .submit_bn_market_with_opts(&self.config.symbol_bn, side, bn_qty.abs(), true, &cl_bn)
                .await
            {
                self.record_order_accounted_qty(&cl_bn, f.qty);
                let _ = self.wal.lock().log_fill(&f);
                self.round.exit_bn_notional += f.qty * f.price;
                self.round.exit_bn_qty += f.qty;
                self.round.total_fees += f.fee;
                self.snapshot.pos_bn.apply_fill(&f);
            }
        }
        self.maybe_finalize_round()?;
        let wal = self.wal.lock();
        wal.save_state(&self.snapshot)?;
        Ok(())
    }

    fn maybe_finalize_round(&mut self) -> Result<(), anyhow::Error> {
        if !self.snapshot.pos_hl.net_qty.is_zero() || !self.snapshot.pos_bn.net_qty.is_zero() {
            return Ok(());
        }
        self.first_open_wall_ms = None;
        self.in_graceful_exit = false;
        if !self.round.active {
            return Ok(());
        }

        let entry_hl_px = if self.round.entry_hl_qty > Decimal::ZERO {
            self.round.entry_hl_notional / self.round.entry_hl_qty
        } else {
            Decimal::ZERO
        };
        let exit_hl_px = if self.round.exit_hl_qty > Decimal::ZERO {
            self.round.exit_hl_notional / self.round.exit_hl_qty
        } else {
            Decimal::ZERO
        };
        let entry_bn_px = if self.round.entry_bn_qty > Decimal::ZERO {
            self.round.entry_bn_notional / self.round.entry_bn_qty
        } else {
            Decimal::ZERO
        };
        let exit_bn_px = if self.round.exit_bn_qty > Decimal::ZERO {
            self.round.exit_bn_notional / self.round.exit_bn_qty
        } else {
            Decimal::ZERO
        };

        // Exact cashflow PnL across both legs
        let direction = self.round.direction.unwrap_or(ArbDirection::ShortSpread);
        let (hl_pnl, bn_pnl) = match direction {
            ArbDirection::ShortSpread => {
                // Short BN (entry sell, exit buy), Long HL (entry buy, exit sell)
                let hl_pnl = self.round.exit_hl_notional - self.round.entry_hl_notional;
                let bn_pnl = self.round.entry_bn_notional - self.round.exit_bn_notional;
                (hl_pnl, bn_pnl)
            }
            ArbDirection::LongSpread => {
                // Long BN (entry buy, exit sell), Short HL (entry sell, exit buy)
                let hl_pnl = self.round.entry_hl_notional - self.round.exit_hl_notional;
                let bn_pnl = self.round.exit_bn_notional - self.round.entry_bn_notional;
                (hl_pnl, bn_pnl)
            }
        };
        let gross_pnl = hl_pnl + bn_pnl;
        let fees = self.round.total_fees;
        let net_pnl = gross_pnl - fees;
        let traded_qty = self.round.entry_bn_qty.max(self.round.entry_hl_qty);
        let outcome = if net_pnl > Decimal::ZERO { "WIN" } else { "LOSS" };

        let trade = TradeRoundTrip {
            trade_id: format!("trade_mt_{}", unix_now_ns()),
            symbol_hl: self.config.symbol_hl.clone(),
            symbol_bn: self.config.symbol_bn.clone(),
            direction: Some(direction),
            entry_hl_price: entry_hl_px,
            entry_bn_price: entry_bn_px,
            entry_qty: traded_qty,
            exit_hl_price: Some(exit_hl_px),
            exit_bn_price: Some(exit_bn_px),
            exit_qty: Some(self.round.exit_bn_qty.max(self.round.exit_hl_qty)),
            entry_basis_bps: self.round.entry_basis_bps,
            exit_basis_bps: Some(self.latest_mid_basis_bps),
            gross_pnl_usdt: gross_pnl,
            total_fees_usdt: fees,
            net_pnl_usdt: net_pnl,
            entry_time_ns: self.round.entry_time_ns,
            exit_time_ns: Some(unix_now_ns()),
        };

        info!("==================================================");
        info!(
            outcome = outcome,
            trade_id = %trade.trade_id,
            gross_pnl = %trade.gross_pnl_usdt,
            total_fees = %trade.total_fees_usdt,
            net_pnl = %trade.net_pnl_usdt,
            "[TRADE {}] Net PnL: {} USDT | Gross PnL: {} USDT | Total Fees: {} USDT",
            outcome, net_pnl, gross_pnl, fees
        );

        {
            if let Some(ref hub) = self.telemetry {
                hub.record_completed_trade(trade.clone());
                hub.push_event(
                    if net_pnl >= Decimal::ZERO {
                        "INFO"
                    } else {
                        "WARN"
                    },
                    "TRADE",
                    "ENGINE",
                    format!(
                        "Round {}: net={} gross={} fees={}",
                        outcome, net_pnl, gross_pnl, fees
                    ),
                );
            }
            let mut wal = self.wal.lock();
            wal.log_trade(&trade)?;
            self.snapshot.completed_trades.push(trade);
            self.snapshot.total_fees_usdt += fees;
            self.snapshot.total_realized_pnl_usdt += net_pnl;
            wal.save_state(&self.snapshot)?;
        }
        self.round.reset();
        Ok(())
    }

    fn refresh_state(&mut self) {
        if self.risk.is_halted() {
            self.snapshot.state = StrategyState::Halted;
            return;
        }
        if self.snapshot.state == StrategyState::Unwind {
            if self.snapshot.pos_hl.net_qty.is_zero() && self.snapshot.pos_bn.net_qty.is_zero() {
                self.snapshot.state = StrategyState::Idle;
            }
            return;
        }
        let flat = self.snapshot.pos_hl.net_qty.is_zero() && self.snapshot.pos_bn.net_qty.is_zero();
        self.snapshot.state = match (flat, &self.active_bn_order) {
            (true, Some(o)) if o.is_entry => StrategyState::QuotingEntry,
            (true, _) => StrategyState::Idle,
            (false, Some(o)) if !o.is_entry => StrategyState::QuotingExit,
            (false, _) => StrategyState::Open,
        };
    }
}
