use arb_core::{clocks::unix_now_ms, OrderSide, TradeRoundTrip};
use parking_lot::RwLock;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::path::Path;
use std::sync::Arc;

const HISTORY_CAPACITY: usize = 3_600;
const INITIAL_SAMPLE_INTERVAL_MS: u64 = 1_000;
const EVENT_LOG_CAPACITY: usize = 2_000;
const ORDER_SPAN_CAPACITY: usize = 300;
const TRADE_HISTORY_CAPACITY: usize = 500;
const MARKOUT_PENDING_CAPACITY: usize = 200;
const MARKOUT_HISTORY_CAPACITY: usize = 500;
const LATENCY_SAMPLE_CAP: usize = 500;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FeedStatusView {
    pub bn_market_ok: bool,
    pub bn_user_ok: bool,
    pub bn_ws_api_ok: bool,
    pub hl_market_ok: bool,
    pub hl_trade_ok: bool,
    pub hl_quote_age_ms: u64,
    pub bn_quote_age_ms: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QuoteView {
    pub hl_bid: f64,
    pub hl_ask: f64,
    pub bn_bid: f64,
    pub bn_ask: f64,
    pub spread_bps: f64,
    pub mid_basis_bps: f64,
    pub ema_bps: Option<f64>,
    pub mode1_entry_bps: f64,
    pub mode1_exit_bps: f64,
    pub mode2_entry_bps: f64,
    pub mode2_exit_bps: f64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PositionView {
    pub pos_hl: f64,
    pub pos_bn: f64,
    pub unhedged_delta: f64,
    pub total_realized_pnl: f64,
    pub total_fees: f64,
    pub trade_count: u64,
    pub win_count: u64,
    pub gross_win_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActiveOrderView {
    pub client_order_id: String,
    pub side: String,
    pub price: f64,
    pub orig_qty: f64,
    pub cum_filled_qty: f64,
    pub is_entry: bool,
    pub reduce_only: bool,
    pub phase: String,
    pub modify_count: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CounterView {
    pub bn_places: u64,
    pub bn_modifies: u64,
    pub bn_cancels: u64,
    pub bn_gtx_rejects: u64,
    pub bn_fills: u64,
    pub hl_hedges: u64,
    pub hl_cache_hits: u64,
    pub extreme_jumps: u64,
    pub error_count: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LatencyView {
    pub hl_rtt_p50_ms: Option<f64>,
    pub hl_rtt_p90_ms: Option<f64>,
    pub hl_rtt_last_ms: Option<f64>,
    pub hl_rtt_count: u64,
    pub hl_slip_avg_bps: Option<f64>,
    pub hl_slip_med_bps: Option<f64>,
    pub hl_slip_last_bps: Option<f64>,
    pub bn_action_p50_ms: Option<f64>,
    pub bn_action_last_ms: Option<f64>,
    pub bn_action_count: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MarkoutSummaryView {
    pub count_total: u64,
    pub bn_250ms_bps: Option<f64>,
    pub bn_1s_bps: Option<f64>,
    pub bn_5s_bps: Option<f64>,
    pub bn_30s_bps: Option<f64>,
    pub hl_250ms_bps: Option<f64>,
    pub hl_1s_bps: Option<f64>,
    pub hl_5s_bps: Option<f64>,
    pub hl_30s_bps: Option<f64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TelemetrySnapshot {
    pub version: u64,
    pub ts_ms: u64,
    pub started_at_ms: u64,
    pub uptime_secs: u64,
    pub app_version: String,
    pub execution_mode: String,
    pub symbol_hl: String,
    pub symbol_bn: String,
    pub dry_run: bool,
    pub state: String,
    pub in_blackout: bool,
    pub jump_pause_remaining_ms: u64,
    pub feeds: FeedStatusView,
    pub quotes: QuoteView,
    pub positions: PositionView,
    pub active_order: Option<ActiveOrderView>,
    pub counters: CounterView,
    pub latency: LatencyView,
    pub markouts: MarkoutSummaryView,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoryPoint {
    pub ts_ms: u64,
    pub hl_mid: f64,
    pub bn_mid: f64,
    pub spread_bps: f64,
    pub ema_bps: Option<f64>,
    pub m1_en: f64,
    pub m2_en: f64,
    pub pos_hl: f64,
    pub net_pnl: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderSpan {
    pub cl_id: String,
    pub side: String,
    pub price: f64,
    pub is_entry: bool,
    pub start_ms: u64,
    pub end_ms: Option<u64>,
    pub outcome: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelemetryEvent {
    pub seq: u64,
    pub ts_ms: u64,
    pub level: String,
    pub kind: String,
    pub venue: String,
    pub summary: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarkoutRecord {
    pub ts_ms: u64,
    pub side: String,
    pub fill_px: f64,
    pub hl_ref_px: f64,
    pub is_entry: bool,
    pub bn_250ms: Option<f64>,
    pub bn_1s: Option<f64>,
    pub bn_5s: Option<f64>,
    pub bn_30s: Option<f64>,
    pub hl_250ms: Option<f64>,
    pub hl_1s: Option<f64>,
    pub hl_5s: Option<f64>,
    pub hl_30s: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoryPayload {
    pub points: Vec<HistoryPoint>,
    pub sample_interval_ms: u64,
    pub order_spans: Vec<OrderSpan>,
    pub trades: Vec<TradeRoundTrip>,
    pub markouts: Vec<MarkoutRecord>,
}

struct PendingMarkout {
    record: MarkoutRecord,
    bn_sign: f64,
    hl_sign: f64,
}

struct TelemetryInner {
    snapshot: TelemetrySnapshot,
    cached_json: Option<(u64, Arc<str>)>,
    history: Vec<HistoryPoint>,
    sample_interval_ms: u64,
    last_sample_ms: u64,
    order_spans: VecDeque<OrderSpan>,
    events: VecDeque<TelemetryEvent>,
    next_event_seq: u64,
    trades: VecDeque<TradeRoundTrip>,
    pending_markouts: VecDeque<PendingMarkout>,
    completed_markouts: VecDeque<MarkoutRecord>,
    hl_rtts_ms: VecDeque<f64>,
    hl_slips_bps: VecDeque<f64>,
    bn_action_rtts_ms: VecDeque<f64>,
}

pub struct TelemetryHub {
    inner: RwLock<TelemetryInner>,
}

fn push_capped<T>(q: &mut VecDeque<T>, item: T, cap: usize) {
    if q.len() >= cap {
        q.pop_front();
    }
    q.push_back(item);
}

fn percentile_sorted(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    Some(sorted[idx.min(sorted.len() - 1)])
}

fn avg_opt(vals: impl Iterator<Item = Option<f64>>) -> Option<f64> {
    let mut sum = 0.0;
    let mut count = 0usize;
    for v in vals.flatten() {
        sum += v;
        count += 1;
    }
    if count == 0 {
        None
    } else {
        Some(sum / count as f64)
    }
}

fn signed_markout_bps(sign: f64, mark_px: f64, ref_px: f64) -> Option<f64> {
    if mark_px > 0.0 && ref_px > 0.0 {
        Some(sign * ((mark_px - ref_px) / ref_px) * 10_000.0)
    } else {
        None
    }
}

impl TelemetryHub {
    pub fn new(
        execution_mode: impl Into<String>,
        symbol_hl: impl Into<String>,
        symbol_bn: impl Into<String>,
        dry_run: bool,
    ) -> Self {
        let now_ms = unix_now_ms();
        let snapshot = TelemetrySnapshot {
            version: 1,
            ts_ms: now_ms,
            started_at_ms: now_ms,
            uptime_secs: 0,
            app_version: env!("CARGO_PKG_VERSION").to_string(),
            execution_mode: execution_mode.into(),
            symbol_hl: symbol_hl.into(),
            symbol_bn: symbol_bn.into(),
            dry_run,
            state: "Idle".to_string(),
            ..Default::default()
        };
        Self {
            inner: RwLock::new(TelemetryInner {
                snapshot,
                cached_json: None,
                history: Vec::with_capacity(256),
                sample_interval_ms: INITIAL_SAMPLE_INTERVAL_MS,
                last_sample_ms: 0,
                order_spans: VecDeque::with_capacity(ORDER_SPAN_CAPACITY),
                events: VecDeque::with_capacity(EVENT_LOG_CAPACITY),
                next_event_seq: 1,
                trades: VecDeque::with_capacity(TRADE_HISTORY_CAPACITY),
                pending_markouts: VecDeque::with_capacity(MARKOUT_PENDING_CAPACITY),
                completed_markouts: VecDeque::with_capacity(MARKOUT_HISTORY_CAPACITY),
                hl_rtts_ms: VecDeque::with_capacity(LATENCY_SAMPLE_CAP),
                hl_slips_bps: VecDeque::with_capacity(LATENCY_SAMPLE_CAP),
                bn_action_rtts_ms: VecDeque::with_capacity(LATENCY_SAMPLE_CAP),
            }),
        }
    }

    pub fn hydrate_trades_from_wal_dir(&self, wal_dir: &Path) {
        let trades_path = wal_dir.join("trades.jsonl");
        let Ok(content) = std::fs::read_to_string(&trades_path) else {
            return;
        };

        let mut loaded = Vec::new();
        let mut total_pnl = Decimal::ZERO;
        let mut total_fees = Decimal::ZERO;
        let mut win_count: u64 = 0;
        let mut gross_win_count: u64 = 0;

        for line in content.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Ok(tr) = serde_json::from_str::<TradeRoundTrip>(trimmed) {
                total_pnl += tr.net_pnl_usdt;
                total_fees += tr.total_fees_usdt;
                if tr.net_pnl_usdt > Decimal::ZERO {
                    win_count += 1;
                }
                if tr.gross_pnl_usdt > Decimal::ZERO {
                    gross_win_count += 1;
                }
                loaded.push(tr);
            }
        }

        let total_count = loaded.len() as u64;
        let start = loaded.len().saturating_sub(TRADE_HISTORY_CAPACITY);

        let mut g = self.inner.write();
        g.trades.clear();
        for tr in loaded.into_iter().skip(start) {
            g.trades.push_back(tr);
        }
        g.snapshot.positions.trade_count = total_count;
        g.snapshot.positions.win_count = win_count;
        g.snapshot.positions.gross_win_count = gross_win_count;
        g.snapshot.positions.total_realized_pnl = total_pnl.to_f64().unwrap_or(0.0);
        g.snapshot.positions.total_fees = total_fees.to_f64().unwrap_or(0.0);
        Self::bump_version(&mut g);
    }

    fn bump_version(inner: &mut TelemetryInner) {
        inner.snapshot.version = inner.snapshot.version.wrapping_add(1).max(1);
        inner.cached_json = None;
    }

    pub fn push_event(
        &self,
        level: impl Into<String>,
        kind: impl Into<String>,
        venue: impl Into<String>,
        summary: impl Into<String>,
    ) {
        let ts_ms = unix_now_ms();
        let mut g = self.inner.write();
        let seq = g.next_event_seq;
        g.next_event_seq += 1;
        let ev = TelemetryEvent {
            seq,
            ts_ms,
            level: level.into(),
            kind: kind.into(),
            venue: venue.into(),
            summary: summary.into(),
        };
        push_capped(&mut g.events, ev, EVENT_LOG_CAPACITY);
    }

    pub fn inc_bn_place(&self, rtt_ms: f64) {
        let mut g = self.inner.write();
        g.snapshot.counters.bn_places += 1;
        push_capped(&mut g.bn_action_rtts_ms, rtt_ms, LATENCY_SAMPLE_CAP);
        Self::recompute_bn_latency(&mut g);
        Self::bump_version(&mut g);
    }

    pub fn inc_bn_modify(&self, rtt_ms: f64) {
        let mut g = self.inner.write();
        g.snapshot.counters.bn_modifies += 1;
        push_capped(&mut g.bn_action_rtts_ms, rtt_ms, LATENCY_SAMPLE_CAP);
        Self::recompute_bn_latency(&mut g);
        Self::bump_version(&mut g);
    }

    pub fn inc_bn_cancel(&self, rtt_ms: f64) {
        let mut g = self.inner.write();
        g.snapshot.counters.bn_cancels += 1;
        push_capped(&mut g.bn_action_rtts_ms, rtt_ms, LATENCY_SAMPLE_CAP);
        Self::recompute_bn_latency(&mut g);
        Self::bump_version(&mut g);
    }

    pub fn inc_bn_gtx_reject(&self, rtt_ms: f64) {
        let mut g = self.inner.write();
        g.snapshot.counters.bn_gtx_rejects += 1;
        push_capped(&mut g.bn_action_rtts_ms, rtt_ms, LATENCY_SAMPLE_CAP);
        Self::recompute_bn_latency(&mut g);
        Self::bump_version(&mut g);
    }

    pub fn inc_bn_fill(&self) {
        let mut g = self.inner.write();
        g.snapshot.counters.bn_fills += 1;
        Self::bump_version(&mut g);
    }

    pub fn inc_extreme_jump(&self) {
        let mut g = self.inner.write();
        g.snapshot.counters.extreme_jumps += 1;
        Self::bump_version(&mut g);
    }

    pub fn inc_error(&self) {
        let mut g = self.inner.write();
        g.snapshot.counters.error_count += 1;
        Self::bump_version(&mut g);
    }

    pub fn record_hl_hedge(&self, rtt_ms: f64, slip_bps: Option<f64>, total_cache_hits: u64) {
        let mut g = self.inner.write();
        g.snapshot.counters.hl_hedges += 1;
        g.snapshot.counters.hl_cache_hits = total_cache_hits;
        push_capped(&mut g.hl_rtts_ms, rtt_ms, LATENCY_SAMPLE_CAP);
        if let Some(s) = slip_bps {
            push_capped(&mut g.hl_slips_bps, s, LATENCY_SAMPLE_CAP);
        }
        Self::recompute_hl_latency(&mut g);
        Self::bump_version(&mut g);
    }

    pub fn open_order_span(&self, cl_id: &str, side: OrderSide, price: f64, is_entry: bool, ts_ms: u64) {
        let mut g = self.inner.write();
        push_capped(
            &mut g.order_spans,
            OrderSpan {
                cl_id: cl_id.to_string(),
                side: format!("{:?}", side),
                price,
                is_entry,
                start_ms: ts_ms,
                end_ms: None,
                outcome: "Resting".to_string(),
            },
            ORDER_SPAN_CAPACITY,
        );
    }

    pub fn update_order_span_price(&self, cl_id: &str, new_price: f64) {
        let mut g = self.inner.write();
        if let Some(span) = g.order_spans.iter_mut().rev().find(|s| s.cl_id == cl_id) {
            span.price = new_price;
        }
    }

    pub fn close_order_span(&self, cl_id: &str, end_ms: u64, outcome: &str) {
        let mut g = self.inner.write();
        if let Some(span) = g
            .order_spans
            .iter_mut()
            .rev()
            .find(|s| s.cl_id == cl_id && s.end_ms.is_none())
        {
            span.end_ms = Some(end_ms);
            span.outcome = outcome.to_string();
        }
    }

    pub fn record_completed_trade(&self, trade: TradeRoundTrip) {
        let mut g = self.inner.write();
        g.snapshot.positions.trade_count += 1;
        if trade.net_pnl_usdt > Decimal::ZERO {
            g.snapshot.positions.win_count += 1;
        }
        if trade.gross_pnl_usdt > Decimal::ZERO {
            g.snapshot.positions.gross_win_count += 1;
        }
        g.snapshot.positions.total_realized_pnl += trade.net_pnl_usdt.to_f64().unwrap_or(0.0);
        g.snapshot.positions.total_fees += trade.total_fees_usdt.to_f64().unwrap_or(0.0);
        push_capped(&mut g.trades, trade, TRADE_HISTORY_CAPACITY);
        Self::bump_version(&mut g);
    }

    pub fn record_bn_fill_for_markout(
        &self,
        ts_ms: u64,
        side: OrderSide,
        fill_px: f64,
        hl_ref_px: f64,
        is_entry: bool,
    ) {
        if fill_px <= 0.0 {
            return;
        }
        let (bn_sign, hl_sign) = match side {
            OrderSide::Buy => (1.0, -1.0),
            OrderSide::Sell => (-1.0, 1.0),
        };
        let mut g = self.inner.write();
        push_capped(
            &mut g.pending_markouts,
            PendingMarkout {
                record: MarkoutRecord {
                    ts_ms,
                    side: format!("{:?}", side),
                    fill_px,
                    hl_ref_px,
                    is_entry,
                    bn_250ms: None,
                    bn_1s: None,
                    bn_5s: None,
                    bn_30s: None,
                    hl_250ms: None,
                    hl_1s: None,
                    hl_5s: None,
                    hl_30s: None,
                },
                bn_sign,
                hl_sign,
            },
            MARKOUT_PENDING_CAPACITY,
        );
        Self::recompute_markout_summary(&mut g);
    }

    #[allow(clippy::too_many_arguments)]
    pub fn update_state(
        &self,
        ts_ms: u64,
        state: String,
        in_blackout: bool,
        jump_pause_remaining_ms: u64,
        feeds: FeedStatusView,
        quotes: QuoteView,
        pos_hl: f64,
        pos_bn: f64,
        active_order: Option<ActiveOrderView>,
        total_cache_hits: u64,
    ) {
        let mut g = self.inner.write();
        g.snapshot.ts_ms = ts_ms;
        g.snapshot.uptime_secs = ts_ms.saturating_sub(g.snapshot.started_at_ms) / 1000;
        g.snapshot.state = state;
        g.snapshot.in_blackout = in_blackout;
        g.snapshot.jump_pause_remaining_ms = jump_pause_remaining_ms;
        g.snapshot.feeds = feeds;
        g.snapshot.positions.pos_hl = pos_hl;
        g.snapshot.positions.pos_bn = pos_bn;
        g.snapshot.positions.unhedged_delta = pos_hl + pos_bn;
        g.snapshot.active_order = active_order;
        g.snapshot.counters.hl_cache_hits = total_cache_hits;

        let bn_mid = (quotes.bn_bid + quotes.bn_ask) * 0.5;
        let hl_mid = (quotes.hl_bid + quotes.hl_ask) * 0.5;

        // Evaluate pending markout horizons using current mids
        let mut resolved_any = false;
        if bn_mid > 0.0 || hl_mid > 0.0 {
            for pm in g.pending_markouts.iter_mut() {
                let elapsed = ts_ms.saturating_sub(pm.record.ts_ms);
                if elapsed >= 250 && pm.record.bn_250ms.is_none() {
                    pm.record.bn_250ms = signed_markout_bps(pm.bn_sign, bn_mid, pm.record.fill_px);
                    pm.record.hl_250ms = signed_markout_bps(pm.hl_sign, hl_mid, pm.record.hl_ref_px);
                    resolved_any = true;
                }
                if elapsed >= 1_000 && pm.record.bn_1s.is_none() {
                    pm.record.bn_1s = signed_markout_bps(pm.bn_sign, bn_mid, pm.record.fill_px);
                    pm.record.hl_1s = signed_markout_bps(pm.hl_sign, hl_mid, pm.record.hl_ref_px);
                    resolved_any = true;
                }
                if elapsed >= 5_000 && pm.record.bn_5s.is_none() {
                    pm.record.bn_5s = signed_markout_bps(pm.bn_sign, bn_mid, pm.record.fill_px);
                    pm.record.hl_5s = signed_markout_bps(pm.hl_sign, hl_mid, pm.record.hl_ref_px);
                    resolved_any = true;
                }
                if elapsed >= 30_000 && pm.record.bn_30s.is_none() {
                    pm.record.bn_30s = signed_markout_bps(pm.bn_sign, bn_mid, pm.record.fill_px);
                    pm.record.hl_30s = signed_markout_bps(pm.hl_sign, hl_mid, pm.record.hl_ref_px);
                    resolved_any = true;
                }
            }
            while g
                .pending_markouts
                .front()
                .map(|pm| pm.record.bn_30s.is_some() || ts_ms.saturating_sub(pm.record.ts_ms) > 45_000)
                .unwrap_or(false)
            {
                if let Some(done) = g.pending_markouts.pop_front() {
                    push_capped(&mut g.completed_markouts, done.record, MARKOUT_HISTORY_CAPACITY);
                    resolved_any = true;
                }
            }
        }
        if resolved_any {
            Self::recompute_markout_summary(&mut g);
        }

        // Sample adaptive history ring
        if bn_mid > 0.0
            && hl_mid > 0.0
            && (g.last_sample_ms == 0 || ts_ms >= g.last_sample_ms.saturating_add(g.sample_interval_ms))
        {
            if g.history.len() >= HISTORY_CAPACITY {
                let mut downsampled = Vec::with_capacity(HISTORY_CAPACITY / 2);
                for (idx, pt) in g.history.drain(..).enumerate() {
                    if idx % 2 == 1 {
                        downsampled.push(pt);
                    }
                }
                g.history = downsampled;
                g.sample_interval_ms = g.sample_interval_ms.saturating_mul(2);
            }
            let net_pnl = g.snapshot.positions.total_realized_pnl;
            g.history.push(HistoryPoint {
                ts_ms,
                hl_mid,
                bn_mid,
                spread_bps: quotes.spread_bps,
                ema_bps: quotes.ema_bps,
                m1_en: quotes.mode1_entry_bps,
                m2_en: quotes.mode2_entry_bps,
                pos_hl,
                net_pnl,
            });
            g.last_sample_ms = ts_ms;
        }

        g.snapshot.quotes = quotes;
        Self::bump_version(&mut g);
    }

    fn recompute_hl_latency(inner: &mut TelemetryInner) {
        let mut rtts: Vec<f64> = inner.hl_rtts_ms.iter().copied().collect();
        rtts.sort_by(|a, b| a.total_cmp(b));
        inner.snapshot.latency.hl_rtt_count = inner.snapshot.counters.hl_hedges;
        inner.snapshot.latency.hl_rtt_last_ms = inner.hl_rtts_ms.back().copied();
        inner.snapshot.latency.hl_rtt_p50_ms = percentile_sorted(&rtts, 0.50);
        inner.snapshot.latency.hl_rtt_p90_ms = percentile_sorted(&rtts, 0.90);

        let mut slips: Vec<f64> = inner.hl_slips_bps.iter().copied().collect();
        slips.sort_by(|a, b| a.total_cmp(b));
        inner.snapshot.latency.hl_slip_last_bps = inner.hl_slips_bps.back().copied();
        inner.snapshot.latency.hl_slip_med_bps = percentile_sorted(&slips, 0.50);
        inner.snapshot.latency.hl_slip_avg_bps = if slips.is_empty() {
            None
        } else {
            Some(slips.iter().sum::<f64>() / slips.len() as f64)
        };
    }

    fn recompute_bn_latency(inner: &mut TelemetryInner) {
        let mut rtts: Vec<f64> = inner.bn_action_rtts_ms.iter().copied().collect();
        rtts.sort_by(|a, b| a.total_cmp(b));
        inner.snapshot.latency.bn_action_last_ms = inner.bn_action_rtts_ms.back().copied();
        inner.snapshot.latency.bn_action_p50_ms = percentile_sorted(&rtts, 0.50);
        inner.snapshot.latency.bn_action_count = inner.snapshot.counters.bn_places
            + inner.snapshot.counters.bn_modifies
            + inner.snapshot.counters.bn_cancels
            + inner.snapshot.counters.bn_gtx_rejects;
    }

    fn recompute_markout_summary(inner: &mut TelemetryInner) {
        let all: Vec<&MarkoutRecord> = inner
            .completed_markouts
            .iter()
            .chain(inner.pending_markouts.iter().map(|p| &p.record))
            .collect();
        inner.snapshot.markouts = MarkoutSummaryView {
            count_total: all.len() as u64,
            bn_250ms_bps: avg_opt(all.iter().map(|r| r.bn_250ms)),
            bn_1s_bps: avg_opt(all.iter().map(|r| r.bn_1s)),
            bn_5s_bps: avg_opt(all.iter().map(|r| r.bn_5s)),
            bn_30s_bps: avg_opt(all.iter().map(|r| r.bn_30s)),
            hl_250ms_bps: avg_opt(all.iter().map(|r| r.hl_250ms)),
            hl_1s_bps: avg_opt(all.iter().map(|r| r.hl_1s)),
            hl_5s_bps: avg_opt(all.iter().map(|r| r.hl_5s)),
            hl_30s_bps: avg_opt(all.iter().map(|r| r.hl_30s)),
        };
    }

    pub fn snapshot_json(&self) -> Arc<str> {
        let current_ver = { self.inner.read().snapshot.version };
        if let Some((ver, ref s)) = self.inner.read().cached_json {
            if ver == current_ver {
                return s.clone();
            }
        }
        let mut g = self.inner.write();
        if let Some((ver, ref s)) = g.cached_json {
            if ver == g.snapshot.version {
                return s.clone();
            }
        }
        let json = serde_json::to_string(&g.snapshot).unwrap_or_else(|_| "{}".to_string());
        let arc: Arc<str> = Arc::from(json);
        let ver = g.snapshot.version;
        g.cached_json = Some((ver, arc.clone()));
        arc
    }

    pub fn snapshot_json_since(&self, seen_version: u64) -> Option<(u64, Arc<str>)> {
        let cur_ver = self.inner.read().snapshot.version;
        if cur_ver == seen_version {
            return None;
        }
        let json = self.snapshot_json();
        let actual_ver = self.inner.read().snapshot.version;
        Some((actual_ver, json))
    }

    pub fn events_since(&self, seen_seq: u64) -> (u64, Vec<TelemetryEvent>) {
        let g = self.inner.read();
        let latest = g.next_event_seq.saturating_sub(1);
        if latest <= seen_seq {
            return (seen_seq, Vec::new());
        }
        let batch: Vec<TelemetryEvent> = g
            .events
            .iter()
            .filter(|e| e.seq > seen_seq)
            .cloned()
            .collect();
        (latest, batch)
    }

    pub fn all_events(&self) -> Vec<TelemetryEvent> {
        self.inner.read().events.iter().cloned().collect()
    }

    pub fn history_payload(&self) -> HistoryPayload {
        let g = self.inner.read();
        let mut markouts: Vec<MarkoutRecord> = g.completed_markouts.iter().cloned().collect();
        for pm in &g.pending_markouts {
            markouts.push(pm.record.clone());
        }
        HistoryPayload {
            points: g.history.clone(),
            sample_interval_ms: g.sample_interval_ms,
            order_spans: g.order_spans.iter().cloned().collect(),
            trades: g.trades.iter().cloned().collect(),
            markouts,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn test_adaptive_history_downsampling_doubles_interval() {
        let hub = TelemetryHub::new("bn_maker_hl_taker", "xyz:NVDA", "NVDAUSDT", true);
        let base_ts = 1_700_000_000_000u64;
        for i in 0..3_650u64 {
            let ts = base_ts + i * 1_000;
            hub.update_state(
                ts,
                "Idle".into(),
                false,
                0,
                FeedStatusView::default(),
                QuoteView {
                    hl_bid: 120.0,
                    hl_ask: 120.02,
                    bn_bid: 120.10,
                    bn_ask: 120.12,
                    spread_bps: 6.6,
                    mid_basis_bps: 8.3,
                    ema_bps: Some(8.0),
                    mode1_entry_bps: 18.5,
                    mode1_exit_bps: 8.0,
                    mode2_entry_bps: -2.0,
                    mode2_exit_bps: 8.0,
                },
                0.0,
                0.0,
                None,
                0,
            );
        }
        let hist = hub.history_payload();
        assert_eq!(hist.sample_interval_ms, 2_000);
        assert!(hist.points.len() < HISTORY_CAPACITY);
        assert!(hist.points.len() >= 1_800);
    }

    #[test]
    fn test_multi_horizon_markout_evaluation() {
        let hub = TelemetryHub::new("bn_maker_hl_taker", "xyz:NVDA", "NVDAUSDT", false);
        let t0 = 1_700_000_000_000u64;

        // Sell BN @ 100.00, HL ref ask @ 99.90
        hub.record_bn_fill_for_markout(t0, OrderSide::Sell, 100.00, 99.90, true);

        let push_mid = |ts: u64, bn_mid: f64, hl_mid: f64| {
            hub.update_state(
                ts,
                "Open".into(),
                false,
                0,
                FeedStatusView::default(),
                QuoteView {
                    hl_bid: hl_mid - 0.01,
                    hl_ask: hl_mid + 0.01,
                    bn_bid: bn_mid - 0.01,
                    bn_ask: bn_mid + 0.01,
                    spread_bps: 0.0,
                    mid_basis_bps: 0.0,
                    ema_bps: None,
                    mode1_entry_bps: 0.0,
                    mode1_exit_bps: 0.0,
                    mode2_entry_bps: 0.0,
                    mode2_exit_bps: 0.0,
                },
                0.15,
                -0.15,
                None,
                1,
            );
        };

        // At +300ms: BN drops to 99.95 (good for BN Sell: +5 bps), HL drops to 99.85 (bad for HL Buy: -5.005 bps)
        push_mid(t0 + 300, 99.95, 99.85);
        // At +1100ms, +5100ms, +30100ms: BN stays 99.90 (+10 bps), HL rises to 100.00 (+10.01 bps)
        push_mid(t0 + 1_100, 99.90, 100.00);
        push_mid(t0 + 5_100, 99.90, 100.00);
        push_mid(t0 + 30_100, 99.90, 100.00);

        let hist = hub.history_payload();
        assert_eq!(hist.markouts.len(), 1);
        let m = &hist.markouts[0];
        assert!((m.bn_250ms.unwrap() - 5.0).abs() < 0.05);
        assert!((m.bn_1s.unwrap() - 10.0).abs() < 0.05);
        assert!((m.bn_5s.unwrap() - 10.0).abs() < 0.05);
        assert!((m.bn_30s.unwrap() - 10.0).abs() < 0.05);
        assert!(m.hl_250ms.unwrap() < -4.5);
        assert!(m.hl_30s.unwrap() > 9.5);
    }

    #[test]
    fn test_snapshot_version_cache_and_event_drain() {
        let hub = TelemetryHub::new("bn_maker_hl_taker", "xyz:NVDA", "NVDAUSDT", true);
        let (v1, j1) = hub.snapshot_json_since(0).unwrap();
        assert!(hub.snapshot_json_since(v1).is_none());
        let j1_again = hub.snapshot_json();
        assert!(Arc::ptr_eq(&j1, &j1_again));

        hub.push_event("info", "order", "BINANCE", "Placed Sell @ 125.00");
        hub.push_event("fill", "fill", "HYPERLIQUID", "Filled Buy 0.15 @ 124.90");
        let (seq, batch) = hub.events_since(0);
        assert_eq!(seq, 2);
        assert_eq!(batch.len(), 2);
        let (seq2, batch2) = hub.events_since(seq);
        assert_eq!(seq2, 2);
        assert!(batch2.is_empty());

        // Test hydration from temp trades.jsonl
        let dir = std::env::temp_dir().join(format!("tele_hyd_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let tr = TradeRoundTrip {
            trade_id: "t1".into(),
            symbol_hl: "xyz:NVDA".into(),
            symbol_bn: "NVDAUSDT".into(),
            direction: None,
            entry_hl_price: dec!(125.0),
            entry_bn_price: dec!(125.1),
            entry_qty: dec!(0.15),
            exit_hl_price: Some(dec!(125.0)),
            exit_bn_price: Some(dec!(125.02)),
            exit_qty: Some(dec!(0.15)),
            entry_basis_bps: dec!(8.0),
            exit_basis_bps: Some(dec!(1.6)),
            gross_pnl_usdt: dec!(0.012),
            total_fees_usdt: dec!(0.003),
            net_pnl_usdt: dec!(0.009),
            entry_time_ns: 1_000_000,
            exit_time_ns: Some(2_000_000),
        };
        std::fs::write(dir.join("trades.jsonl"), format!("{}\n", serde_json::to_string(&tr).unwrap())).unwrap();
        hub.hydrate_trades_from_wal_dir(&dir);
        let (_, j2) = hub.snapshot_json_since(v1).unwrap();
        let snap: TelemetrySnapshot = serde_json::from_str(&j2).unwrap();
        assert_eq!(snap.positions.trade_count, 1);
        assert_eq!(snap.positions.win_count, 1);
        assert!((snap.positions.total_realized_pnl - 0.009).abs() < 1e-9);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
