use arb_core::{
    clocks::unix_now_ns, ArbDirection, L1Quote, OrderSide, RiskConfig, RiskManager, StrategyState,
    VenueId, WalManager,
};
use arb_engine::{
    DryRunExecutor, EngineEvent, ExecutionClient, FeedKind, HlMakerBnTakerEngine, HlOrderUpdate,
    HlUserFill, OrderPhase,
};
use arb_strategy::StrategyConfig;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::sync::Arc;

fn make_quote(
    venue: VenueId,
    symbol: &str,
    bid: Decimal,
    bid_sz: Decimal,
    ask: Decimal,
    ask_sz: Decimal,
    ts_ns: u64,
) -> L1Quote {
    L1Quote {
        venue,
        symbol: symbol.to_string(),
        bid_price: bid,
        bid_qty: bid_sz,
        ask_price: ask,
        ask_qty: ask_sz,
        timestamp_ns: ts_ns,
        local_recv_ns: ts_ns,
    }
}

fn base_config() -> StrategyConfig {
    StrategyConfig {
        symbol_hl: "xyz:SOXL".into(),
        symbol_bn: "SOXLUSDT".into(),
        entry_spread_bps: dec!(25.0),
        exit_spread_bps: dec!(10.0),
        order_chunk_qty: dec!(0.3),
        order_chunk_notional_usd: None,
        max_position_qty: dec!(1.2),
        hl_slippage_bps: dec!(200.0),
        hl_tick_size: dec!(0.001),
        hl_step_size: dec!(0.01),
        bn_step_size: dec!(0.01),
        roundtrip_fees_bps: dec!(8.6),
        execution_mode: "hl_maker_bn_taker".into(),
        adaptive_baseline: false,
        ema_tau_secs: 1800,
        adaptive_entry_delta_bps: dec!(18.0),
        adaptive_exit_delta_bps: dec!(0.0),
        reprice_cooldown_ms: 0,
        max_quote_dist_ticks: 50,
        extreme_jump_bps: dec!(12.0),
        hl_retry_slippages_bps: vec![dec!(200.0), dec!(300.0), dec!(500.0)],
        stale_quote_ms: 60_000,
        max_hold_secs: 0,
        enable_reverse_arb: true,
        reverse_entry_spread_bps: dec!(-18.0),
        reverse_exit_spread_bps: dec!(7.0),
        adaptive_reverse_entry_delta_bps: dec!(18.0),
        adaptive_reverse_exit_delta_bps: dec!(0.0),
        blackout_windows_utc: vec![],
        bn_tick_size: None,
        jump_cooldown_ms: 0,
        reprice_threshold_ticks: 1,
        min_exit_profit_bps: Decimal::ZERO,
        hl_extreme_jump_bps: dec!(5.0),
        min_hl_depth_multiplier: dec!(1.0),
        max_entry_spread_dev_bps: dec!(35.0),
        graceful_exit_window_secs: 600,
        block_weekends_utc: false,
    }
}

fn base_risk() -> RiskManager {
    RiskManager::new(RiskConfig {
        max_position_qty: dec!(5.0),
        max_order_chunk_qty: dec!(1.0),
        max_unhedged_qty: dec!(2.0),
        max_drawdown_usdt: dec!(500),
        max_consecutive_failures: 3,
        cooldown_ms: 0,
    })
}

async fn push_quotes(
    engine: &mut HlMakerBnTakerEngine<DryRunExecutor>,
    exec: &DryRunExecutor,
    hl_bid: Decimal,
    hl_ask: Decimal,
    bn_bid: Decimal,
    bn_ask: Decimal,
    ts_ns: u64,
) -> anyhow::Result<()> {
    let q_hl = make_quote(VenueId::Hyperliquid, "xyz:SOXL", hl_bid, dec!(10), hl_ask, dec!(10), ts_ns);
    let q_bn = make_quote(VenueId::BinanceFutures, "SOXLUSDT", bn_bid, dec!(10), bn_ask, dec!(10), ts_ns);
    exec.update_quote(q_hl.clone());
    exec.update_quote(q_bn.clone());
    engine.process_event(EngineEvent::Quote(q_bn)).await?;
    engine.process_event(EngineEvent::Quote(q_hl)).await?;
    Ok(())
}

#[tokio::test]
async fn test_hl_maker_bn_taker_mode1_full_roundtrip() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_hlmk_m1_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut engine = HlMakerBnTakerEngine::new(base_config(), base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    // Mode 1 Entry: target_buy = floor(33.800 / 1.0025, 0.001) = 33.715 <= 33.719 (hl_ask - tick)
    push_quotes(&mut engine, &exec, dec!(33.700), dec!(33.720), dec!(33.800), dec!(33.820), now).await?;

    let ord = engine.active_hl_order().expect("Entry ALO Buy should be placed").clone();
    assert_eq!(ord.side, OrderSide::Buy);
    assert_eq!(ord.price, dec!(33.715));
    assert_eq!(ord.orig_qty, dec!(0.3));
    assert!(!ord.reduce_only);
    assert_eq!(engine.state(), StrategyState::QuotingEntry);

    // Simulate HL Maker fill -> immediate BN Market Sell @ 33.800
    exec.apply_hl_order_fill_state("xyz:SOXL", ord.oid, OrderSide::Buy, dec!(0.3), true);
    engine
        .process_event(EngineEvent::HlUserFill(HlUserFill {
            coin: "xyz:SOXL".into(),
            oid: ord.oid,
            tid: 1001,
            side: OrderSide::Buy,
            price: dec!(33.715),
            qty: dec!(0.3),
            fee: dec!(0.00029130),
            fee_token: "USDC".into(),
            is_maker: true,
            time_ms: 1000,
        }))
        .await?;
    engine
        .process_event(EngineEvent::HlOrderUpdate(HlOrderUpdate {
            coin: "xyz:SOXL".into(),
            oid: ord.oid,
            side: OrderSide::Buy,
            limit_px: dec!(33.715),
            orig_qty: dec!(0.3),
            remaining_qty: Decimal::ZERO,
            status: "filled".into(),
            status_time_ms: 1001,
        }))
        .await?;

    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(0.3));
    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(-0.3));
    assert_eq!(engine.state(), StrategyState::Open);
    assert!(engine.active_hl_order().is_none());

    // Mode 1 Exit: target_sell = ceil(33.780 / 1.001, 0.001) = 33.747 >= 33.741 (hl_bid + tick)
    push_quotes(
        &mut engine,
        &exec,
        dec!(33.740),
        dec!(33.760),
        dec!(33.760),
        dec!(33.780),
        now + 500_000_000,
    )
    .await?;

    let exit_ord = engine.active_hl_order().expect("Exit ALO Sell should be placed").clone();
    assert_eq!(exit_ord.side, OrderSide::Sell);
    assert_eq!(exit_ord.price, dec!(33.747));
    assert!(exit_ord.reduce_only);
    assert_eq!(engine.state(), StrategyState::QuotingExit);

    // Simulate HL Maker exit fill -> immediate BN Market Buy @ 33.780
    exec.apply_hl_order_fill_state("xyz:SOXL", exit_ord.oid, OrderSide::Sell, dec!(0.3), true);
    engine
        .process_event(EngineEvent::HlUserFill(HlUserFill {
            coin: "xyz:SOXL".into(),
            oid: exit_ord.oid,
            tid: 1002,
            side: OrderSide::Sell,
            price: dec!(33.747),
            qty: dec!(0.3),
            fee: dec!(0.00029160),
            fee_token: "USDC".into(),
            is_maker: true,
            time_ms: 2000,
        }))
        .await?;

    assert_eq!(engine.state(), StrategyState::Idle);
    assert_eq!(engine.snapshot().pos_hl.net_qty, Decimal::ZERO);
    assert_eq!(engine.snapshot().pos_bn.net_qty, Decimal::ZERO);
    assert_eq!(engine.snapshot().completed_trades.len(), 1);
    let tr = &engine.snapshot().completed_trades[0];
    assert_eq!(tr.direction, Some(ArbDirection::ShortSpread));
    assert!(tr.net_pnl_usdt > Decimal::ZERO, "Expected positive net PnL, got {}", tr.net_pnl_usdt);

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_hl_maker_bn_taker_mode2_reverse_roundtrip() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_hlmk_m2_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut cfg = base_config();
    cfg.entry_spread_bps = dec!(32.0);
    let mut engine = HlMakerBnTakerEngine::new(cfg, base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    // Negative basis: HL 33.820/33.840, BN 33.740/33.760
    // Mode 2 Entry Sell: ceil(33.760 / 0.9982, 0.001) = 33.821 >= 33.821
    push_quotes(&mut engine, &exec, dec!(33.820), dec!(33.840), dec!(33.740), dec!(33.760), now).await?;

    let ord = engine.active_hl_order().expect("Mode 2 ALO Sell should be placed").clone();
    assert_eq!(ord.side, OrderSide::Sell);
    assert_eq!(ord.price, dec!(33.821));
    assert!(!ord.reduce_only);

    exec.apply_hl_order_fill_state("xyz:SOXL", ord.oid, OrderSide::Sell, dec!(0.3), true);
    engine
        .process_event(EngineEvent::HlUserFill(HlUserFill {
            coin: "xyz:SOXL".into(),
            oid: ord.oid,
            tid: 2001,
            side: OrderSide::Sell,
            price: dec!(33.821),
            qty: dec!(0.3),
            fee: dec!(0.000292),
            fee_token: "USDC".into(),
            is_maker: true,
            time_ms: 1000,
        }))
        .await?;

    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(-0.3));
    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(0.3));

    // Basis reverts positive: HL 33.780/33.800, BN 33.820/33.840
    // Mode 2 Exit Buy: floor(33.820 / 1.0007, 0.001) = 33.796 <= 33.799
    push_quotes(
        &mut engine,
        &exec,
        dec!(33.780),
        dec!(33.800),
        dec!(33.820),
        dec!(33.840),
        now + 500_000_000,
    )
    .await?;

    let exit_ord = engine.active_hl_order().expect("Mode 2 Exit ALO Buy should be placed").clone();
    assert_eq!(exit_ord.side, OrderSide::Buy);
    assert_eq!(exit_ord.price, dec!(33.796));
    assert!(exit_ord.reduce_only);

    exec.apply_hl_order_fill_state("xyz:SOXL", exit_ord.oid, OrderSide::Buy, dec!(0.3), true);
    engine
        .process_event(EngineEvent::HlUserFill(HlUserFill {
            coin: "xyz:SOXL".into(),
            oid: exit_ord.oid,
            tid: 2002,
            side: OrderSide::Buy,
            price: dec!(33.796),
            qty: dec!(0.3),
            fee: dec!(0.000292),
            fee_token: "USDC".into(),
            is_maker: true,
            time_ms: 2000,
        }))
        .await?;

    assert_eq!(engine.state(), StrategyState::Idle);
    assert_eq!(engine.snapshot().completed_trades.len(), 1);
    let tr = &engine.snapshot().completed_trades[0];
    assert_eq!(tr.direction, Some(ArbDirection::LongSpread));
    assert!(tr.net_pnl_usdt > Decimal::ZERO, "Expected positive net PnL, got {}", tr.net_pnl_usdt);

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_hl_maker_bn_taker_dedup_race() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_hlmk_dedup_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut engine = HlMakerBnTakerEngine::new(base_config(), base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    push_quotes(&mut engine, &exec, dec!(33.700), dec!(33.720), dec!(33.800), dec!(33.820), now).await?;
    let ord = engine.active_hl_order().unwrap().clone();

    // Case 1: orderUpdates arrives BEFORE userFills
    exec.apply_hl_order_fill_state("xyz:SOXL", ord.oid, OrderSide::Buy, dec!(0.3), true);
    engine
        .process_event(EngineEvent::HlOrderUpdate(HlOrderUpdate {
            coin: "xyz:SOXL".into(),
            oid: ord.oid,
            side: OrderSide::Buy,
            limit_px: ord.price,
            orig_qty: dec!(0.3),
            remaining_qty: Decimal::ZERO,
            status: "filled".into(),
            status_time_ms: 1000,
        }))
        .await?;

    // Delayed userFills arrives with same oid -> MUST NOT double hedge!
    engine
        .process_event(EngineEvent::HlUserFill(HlUserFill {
            coin: "xyz:SOXL".into(),
            oid: ord.oid,
            tid: 3001,
            side: OrderSide::Buy,
            price: ord.price,
            qty: dec!(0.3),
            fee: dec!(0.00029),
            fee_token: "USDC".into(),
            is_maker: true,
            time_ms: 1001,
        }))
        .await?;
    // Duplicate tid as well
    engine
        .process_event(EngineEvent::HlUserFill(HlUserFill {
            coin: "xyz:SOXL".into(),
            oid: ord.oid,
            tid: 3001,
            side: OrderSide::Buy,
            price: ord.price,
            qty: dec!(0.3),
            fee: dec!(0.00029),
            fee_token: "USDC".into(),
            is_maker: true,
            time_ms: 1001,
        }))
        .await?;

    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(0.3));
    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(-0.3));

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_hl_maker_bn_taker_extreme_jump_and_feed_unhealthy() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_hlmk_guard_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut engine = HlMakerBnTakerEngine::new(base_config(), base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    push_quotes(&mut engine, &exec, dec!(33.700), dec!(33.720), dec!(33.800), dec!(33.820), now).await?;
    let ord = engine.active_hl_order().expect("Entry Buy should rest").clone();

    // BN drops > 12 bps in 300ms -> should immediately pull resting HL Buy order
    let q_bn_drop = make_quote(
        VenueId::BinanceFutures,
        "SOXLUSDT",
        dec!(33.730),
        dec!(10),
        dec!(33.750),
        dec!(10),
        now + 300_000_000,
    );
    exec.update_quote(q_bn_drop.clone());
    engine.process_event(EngineEvent::Quote(q_bn_drop)).await?;
    assert!(matches!(
        engine.active_hl_order().map(|o| o.phase),
        Some(OrderPhase::Canceling { .. })
    ));
    assert!(exec.open_hl_orders().is_empty());

    // Simulate cancel confirmation
    engine
        .process_event(EngineEvent::HlOrderUpdate(HlOrderUpdate {
            coin: "xyz:SOXL".into(),
            oid: ord.oid,
            side: OrderSide::Buy,
            limit_px: ord.price,
            orig_qty: dec!(0.3),
            remaining_qty: dec!(0.3),
            status: "canceled".into(),
            status_time_ms: 1002,
        }))
        .await?;
    assert!(engine.active_hl_order().is_none());

    // Place a new order after window settles, then test HlUser feed unhealthy
    let t2 = now + 2_000_000_000;
    push_quotes(&mut engine, &exec, dec!(33.700), dec!(33.720), dec!(33.800), dec!(33.820), t2).await?;
    assert!(engine.active_hl_order().is_some());

    engine
        .process_event(EngineEvent::FeedHealth {
            feed: FeedKind::HlUser,
            healthy: false,
        })
        .await?;
    assert!(engine.active_hl_order().is_none());
    assert!(exec.open_hl_orders().is_empty());

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_hl_maker_bn_taker_cancel_watchdog_reconciles_rest() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_hlmk_wd_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut engine = HlMakerBnTakerEngine::new(base_config(), base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    push_quotes(&mut engine, &exec, dec!(33.700), dec!(33.720), dec!(33.800), dec!(33.820), now).await?;
    let ord = engine.active_hl_order().expect("Entry Buy should rest").clone();

    // Simulate fill occurring in a race before cancel arrives, and cancel returns OrderNotFound
    exec.apply_hl_order_fill_state("xyz:SOXL", ord.oid, OrderSide::Buy, dec!(0.3), true);
    engine
        .process_event(EngineEvent::FeedHealth {
            feed: FeedKind::HlMarket,
            healthy: false,
        })
        .await?;

    // OrderNotFound during blocking FeedHealth cancel triggers immediate REST query_hl_order reconciliation -> hedged!
    assert!(engine.active_hl_order().is_none());
    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(0.3));
    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(-0.3));
    assert_eq!(exec.query_position(VenueId::BinanceFutures, "SOXLUSDT").await?, dec!(-0.3));

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_hl_maker_bn_taker_nonblocking_cancel_ws_fill_priority_and_rest_fallback() -> anyhow::Result<()> {
    // Part A: Quote-triggered cancel returns OrderNotFound -> stays in 250ms WS grace window
    // without blocking REST query, then incoming HlUserFill hedges cleanly with zero double-fill.
    let temp_dir_a = std::env::temp_dir().join(format!("arb_hlmk_wsgrace_a_{}", uuid::Uuid::new_v4()));
    let wal_a = WalManager::new(&temp_dir_a)?;
    let exec_a = Arc::new(DryRunExecutor::new());
    let mut engine_a = HlMakerBnTakerEngine::new(base_config(), base_risk(), wal_a, exec_a.clone());
    engine_a.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    push_quotes(&mut engine_a, &exec_a, dec!(33.700), dec!(33.720), dec!(33.800), dec!(33.820), now).await?;
    let ord_a = engine_a.active_hl_order().expect("Entry Buy should rest").clone();

    // Fill happens on exchange in race right before jump-triggered non-blocking cancel
    exec_a.apply_hl_order_fill_state("xyz:SOXL", ord_a.oid, OrderSide::Buy, dec!(0.3), true);
    let q_bn_drop = make_quote(
        VenueId::BinanceFutures,
        "SOXLUSDT",
        dec!(33.730),
        dec!(10),
        dec!(33.750),
        dec!(10),
        now + 300_000_000,
    );
    exec_a.update_quote(q_bn_drop.clone());
    engine_a.process_event(EngineEvent::Quote(q_bn_drop)).await?;

    // OrderNotFound must NOT synchronously reconcile via REST; engine holds 250ms WS grace window
    assert!(matches!(
        engine_a.active_hl_order().map(|o| o.phase),
        Some(OrderPhase::Canceling { .. })
    ));
    assert!(engine_a.next_watchdog_deadline_ms().is_some());
    assert_eq!(engine_a.snapshot().pos_hl.net_qty, Decimal::ZERO);
    assert_eq!(engine_a.snapshot().pos_bn.net_qty, Decimal::ZERO);

    // WS userFills arrives during grace window -> immediate BN hedge, clears active_hl_order
    engine_a
        .process_event(EngineEvent::HlUserFill(HlUserFill {
            coin: "xyz:SOXL".into(),
            oid: ord_a.oid,
            tid: 5001,
            side: OrderSide::Buy,
            price: ord_a.price,
            qty: dec!(0.3),
            fee: dec!(0.00029),
            fee_token: "USDC".into(),
            is_maker: true,
            time_ms: 1001,
        }))
        .await?;

    assert!(engine_a.active_hl_order().is_none());
    assert!(engine_a.next_watchdog_deadline_ms().is_none());
    assert_eq!(engine_a.snapshot().pos_hl.net_qty, dec!(0.3));
    assert_eq!(engine_a.snapshot().pos_bn.net_qty, dec!(-0.3));

    // Watchdog check afterwards is a safe no-op (no double hedge)
    engine_a.check_cancel_watchdog_pub().await;
    assert_eq!(engine_a.snapshot().pos_bn.net_qty, dec!(-0.3));
    let _ = std::fs::remove_dir_all(&temp_dir_a);

    // Part B: If WS userFills is absent beyond the 250ms grace window, watchdog REST fallback hedges!
    let temp_dir_b = std::env::temp_dir().join(format!("arb_hlmk_wsgrace_b_{}", uuid::Uuid::new_v4()));
    let wal_b = WalManager::new(&temp_dir_b)?;
    let exec_b = Arc::new(DryRunExecutor::new());
    let mut engine_b = HlMakerBnTakerEngine::new(base_config(), base_risk(), wal_b, exec_b.clone());
    engine_b.set_all_feeds_healthy(true);

    let now_b = unix_now_ns();
    push_quotes(&mut engine_b, &exec_b, dec!(33.700), dec!(33.720), dec!(33.800), dec!(33.820), now_b).await?;
    let ord_b = engine_b.active_hl_order().expect("Entry Buy should rest").clone();

    exec_b.apply_hl_order_fill_state("xyz:SOXL", ord_b.oid, OrderSide::Buy, dec!(0.3), true);
    let q_bn_drop_b = make_quote(
        VenueId::BinanceFutures,
        "SOXLUSDT",
        dec!(33.730),
        dec!(10),
        dec!(33.750),
        dec!(10),
        now_b + 300_000_000,
    );
    exec_b.update_quote(q_bn_drop_b.clone());
    engine_b.process_event(EngineEvent::Quote(q_bn_drop_b)).await?;
    assert_eq!(engine_b.snapshot().pos_bn.net_qty, Decimal::ZERO);

    tokio::time::sleep(std::time::Duration::from_millis(265)).await;
    engine_b.check_cancel_watchdog_pub().await;

    assert!(engine_b.active_hl_order().is_none());
    assert_eq!(engine_b.snapshot().pos_hl.net_qty, dec!(0.3));
    assert_eq!(engine_b.snapshot().pos_bn.net_qty, dec!(-0.3));
    assert_eq!(exec_b.query_position(VenueId::BinanceFutures, "SOXLUSDT").await?, dec!(-0.3));

    let _ = std::fs::remove_dir_all(&temp_dir_b);
    Ok(())
}

#[tokio::test]
async fn test_hl_maker_bn_taker_subsecond_impulse_jump_guard() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_hlmk_impulse_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut cfg = base_config();
    cfg.reprice_cooldown_ms = 5000;
    let mut engine = HlMakerBnTakerEngine::new(cfg, base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    // t=0: HL 34.700/34.720, BN 34.800/34.820 (mid = 34.81) -> rests Entry Buy @ 34.713
    push_quotes(&mut engine, &exec, dec!(34.700), dec!(34.720), dec!(34.800), dec!(34.820), now).await?;
    let ord = engine.active_hl_order().expect("Entry Buy should rest").clone();
    assert_eq!(ord.side, OrderSide::Buy);

    // t+100ms: BN ticks up to 34.840/34.860 (mid = 34.85, +11.5 bps)
    let q_peak = make_quote(
        VenueId::BinanceFutures,
        "SOXLUSDT",
        dec!(34.840),
        dec!(10),
        dec!(34.860),
        dec!(10),
        now + 100_000_000,
    );
    exec.update_quote(q_peak.clone());
    engine.process_event(EngineEvent::Quote(q_peak)).await?;
    assert!(matches!(
        engine.active_hl_order().map(|o| o.phase),
        Some(OrderPhase::Resting)
    ));

    // t+250ms: BN drops to 34.760/34.780 (mid = 34.77) -> only -11.5 bps vs t=0,
    // but -23.0 bps from the 100ms rolling peak (34.85) -> must pull resting Buy immediately!
    let q_drop = make_quote(
        VenueId::BinanceFutures,
        "SOXLUSDT",
        dec!(34.760),
        dec!(10),
        dec!(34.780),
        dec!(10),
        now + 250_000_000,
    );
    exec.update_quote(q_drop.clone());
    engine.process_event(EngineEvent::Quote(q_drop)).await?;
    assert!(matches!(
        engine.active_hl_order().map(|o| o.phase),
        Some(OrderPhase::Canceling { .. })
    ));

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_hl_maker_bn_taker_instant_exit_quote_despite_reprice_cooldown() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_hlmk_exitcd_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut cfg = base_config();
    cfg.reprice_cooldown_ms = 2000;
    let mut engine = HlMakerBnTakerEngine::new(cfg, base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    push_quotes(&mut engine, &exec, dec!(33.700), dec!(33.720), dec!(33.800), dec!(33.820), now).await?;
    let ord = engine.active_hl_order().expect("Entry Buy should rest").clone();

    // Entry fills shortly after placement
    exec.apply_hl_order_fill_state("xyz:SOXL", ord.oid, OrderSide::Buy, dec!(0.3), true);
    engine
        .process_event(EngineEvent::HlUserFill(HlUserFill {
            coin: "xyz:SOXL".into(),
            oid: ord.oid,
            tid: 6001,
            side: OrderSide::Buy,
            price: ord.price,
            qty: dec!(0.3),
            fee: dec!(0.00029),
            fee_token: "USDC".into(),
            is_maker: true,
            time_ms: 1001,
        }))
        .await?;
    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(0.3));
    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(-0.3));

    // Only 100ms later (well inside reprice_cooldown_ms=2000), exit quote must be placed immediately!
    push_quotes(
        &mut engine,
        &exec,
        dec!(33.740),
        dec!(33.760),
        dec!(33.760),
        dec!(33.780),
        now + 100_000_000,
    )
    .await?;

    let exit_ord = engine
        .active_hl_order()
        .expect("Exit Sell should be placed immediately without waiting reprice_cooldown_ms");
    assert_eq!(exit_ord.side, OrderSide::Sell);
    assert!(exit_ord.reduce_only);
    assert_eq!(engine.state(), StrategyState::QuotingExit);

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_hl_maker_bn_taker_emergency_hl_unwind_on_bn_margin_error() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_hlmk_emgunwind_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut cfg = base_config();
    cfg.entry_spread_bps = dec!(32.0);
    let mut engine = HlMakerBnTakerEngine::new(cfg, base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    // Mode 2 Entry Sell rests @ 33.821
    push_quotes(&mut engine, &exec, dec!(33.820), dec!(33.840), dec!(33.740), dec!(33.760), now).await?;
    let ord = engine.active_hl_order().expect("Mode 2 ALO Sell should rest").clone();

    // Inject non-retryable Binance -2019 insufficient margin error before HL fill arrives
    exec.force_bn_market_api_error(-2019, "Margin is insufficient.");
    exec.apply_hl_order_fill_state("xyz:SOXL", ord.oid, OrderSide::Sell, dec!(0.3), true);
    engine
        .process_event(EngineEvent::HlUserFill(HlUserFill {
            coin: "xyz:SOXL".into(),
            oid: ord.oid,
            tid: 7001,
            side: OrderSide::Sell,
            price: ord.price,
            qty: dec!(0.3),
            fee: dec!(0.000292),
            fee_token: "USDC".into(),
            is_maker: true,
            time_ms: 1001,
        }))
        .await?;

    // Should abort BN retries immediately, trip breaker to Halted, and flatten HL via IOC Buy
    assert_eq!(engine.state(), StrategyState::Halted);
    assert_eq!(engine.snapshot().pos_hl.net_qty, Decimal::ZERO);
    assert_eq!(engine.snapshot().pos_bn.net_qty, Decimal::ZERO);
    assert_eq!(exec.query_position(VenueId::Hyperliquid, "xyz:SOXL").await?, Decimal::ZERO);
    assert_eq!(exec.query_position(VenueId::BinanceFutures, "SOXLUSDT").await?, Decimal::ZERO);
    assert_eq!(engine.snapshot().completed_trades.len(), 1);

    // Subsequent maintenance tick remains Halted with zero unhedged exposure
    engine.on_maintenance_tick().await?;
    assert_eq!(engine.state(), StrategyState::Halted);
    assert_eq!(engine.snapshot().pos_hl.net_qty, Decimal::ZERO);

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_hl_maker_bn_taker_blackout_window_blocks_entry_but_allows_exit() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_hlmk_blackout_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut cfg = base_config();
    cfg.blackout_windows_utc = vec!["08:59-09:05".into()];
    let mut engine = HlMakerBnTakerEngine::new(cfg, base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let day0_ns = (1_700_000_000u64 / 86_400 * 86_400) * 1_000_000_000;
    let ts_utc = |day_off: u64, h: u64, m: u64, s: u64| -> u64 {
        day0_ns + (day_off * 86_400 + h * 3600 + m * 60 + s) * 1_000_000_000
    };

    // 1. Inside blackout (09:00 UTC) -> entry-eligible quotes must NOT place an entry order
    push_quotes(&mut engine, &exec, dec!(33.700), dec!(33.720), dec!(33.800), dec!(33.820), ts_utc(0, 9, 0, 0)).await?;
    assert!(engine.active_hl_order().is_none());
    assert_eq!(engine.state(), StrategyState::Idle);

    // 2. Outside blackout (Day 1 08:58 UTC) -> Entry Buy rests normally
    push_quotes(&mut engine, &exec, dec!(33.700), dec!(33.720), dec!(33.800), dec!(33.820), ts_utc(1, 8, 58, 0)).await?;
    let ord = engine.active_hl_order().expect("Entry Buy should rest before blackout").clone();
    assert!(ord.is_entry);
    assert_eq!(ord.side, OrderSide::Buy);

    // 3. Crosses into blackout (Day 1 08:59:10 UTC) -> resting entry is canceled immediately
    push_quotes(&mut engine, &exec, dec!(33.700), dec!(33.720), dec!(33.800), dec!(33.820), ts_utc(1, 8, 59, 10)).await?;
    assert!(matches!(
        engine.active_hl_order().map(|o| o.phase),
        Some(OrderPhase::Canceling { .. })
    ));
    engine
        .process_event(EngineEvent::HlOrderUpdate(HlOrderUpdate {
            coin: "xyz:SOXL".into(),
            oid: ord.oid,
            side: OrderSide::Buy,
            limit_px: ord.price,
            orig_qty: dec!(0.3),
            remaining_qty: dec!(0.3),
            status: "canceled".into(),
            status_time_ms: 1002,
        }))
        .await?;
    assert!(engine.active_hl_order().is_none());

    // 4. After blackout (Day 1 09:06 UTC) -> open an entry position, then verify exit IS allowed during blackout (Day 2 09:00 UTC)
    push_quotes(&mut engine, &exec, dec!(33.700), dec!(33.720), dec!(33.800), dec!(33.820), ts_utc(1, 9, 6, 0)).await?;
    let ord2 = engine.active_hl_order().expect("Entry Buy should rest after blackout").clone();
    exec.apply_hl_order_fill_state("xyz:SOXL", ord2.oid, OrderSide::Buy, dec!(0.3), true);
    engine
        .process_event(EngineEvent::HlUserFill(HlUserFill {
            coin: "xyz:SOXL".into(),
            oid: ord2.oid,
            tid: 7002,
            side: OrderSide::Buy,
            price: ord2.price,
            qty: dec!(0.3),
            fee: dec!(0.00029),
            fee_token: "USDC".into(),
            is_maker: true,
            time_ms: 1003,
        }))
        .await?;
    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(0.3));
    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(-0.3));

    push_quotes(&mut engine, &exec, dec!(33.740), dec!(33.760), dec!(33.760), dec!(33.780), ts_utc(2, 9, 0, 0)).await?;
    let exit_ord = engine
        .active_hl_order()
        .expect("Reduce-only Exit Sell MUST still be allowed inside blackout window");
    assert_eq!(exit_ord.side, OrderSide::Sell);
    assert!(exit_ord.reduce_only);
    assert_eq!(engine.state(), StrategyState::QuotingExit);

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_hl_maker_profit_floor_blocks_loss_making_ema_exit() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_hlmk_floor_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut cfg = base_config();
    cfg.adaptive_baseline = true;
    cfg.ema_tau_secs = 5;
    cfg.adaptive_entry_delta_bps = dec!(14.0);
    cfg.adaptive_exit_delta_bps = Decimal::ZERO;
    cfg.adaptive_reverse_entry_delta_bps = dec!(14.0);
    cfg.adaptive_reverse_exit_delta_bps = Decimal::ZERO;
    cfg.roundtrip_fees_bps = dec!(8.6);
    cfg.min_exit_profit_bps = dec!(2.0);
    cfg.max_quote_dist_ticks = 200;
    cfg.max_entry_spread_dev_bps = Decimal::ZERO;
    cfg.extreme_jump_bps = dec!(100.0);
    let mut engine = HlMakerBnTakerEngine::new(cfg, base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    // Seed EMA at ~0.0 bps; passive Mode 1 Buy rests @ floor(33.700/1.0014, 0.001) = 33.652
    push_quotes(&mut engine, &exec, dec!(33.700), dec!(33.720), dec!(33.700), dec!(33.720), now).await?;
    let ord = engine.active_hl_order().expect("Mode 1 Entry Buy should rest").clone();
    assert_eq!(ord.side, OrderSide::Buy);
    assert_eq!(ord.price, dec!(33.652));

    exec.apply_hl_order_fill_state("xyz:SOXL", ord.oid, OrderSide::Buy, dec!(0.3), true);
    engine
        .process_event(EngineEvent::HlUserFill(HlUserFill {
            coin: "xyz:SOXL".into(),
            oid: ord.oid,
            tid: 8001,
            side: OrderSide::Buy,
            price: ord.price,
            qty: dec!(0.3),
            fee: dec!(0.00029),
            fee_token: "USDC".into(),
            is_maker: true,
            time_ms: 1001,
        }))
        .await?;
    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(0.3));
    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(-0.3));

    // Drift EMA up toward ~11.9 bps over several 2s steps (tau=5s)
    // Without profit floor, exit at EMA (~10 bps) would quote ~33.726 (net loss!).
    // With entry_bps = (33.750 - 33.702)/33.702 * 10000 = 14.242 bps,
    // profit_cap_bps = 14.242 - 8.6 - 2.0 = 3.642 bps => sell >= ceil(33.760/1.0003642, 0.001) = 33.748
    for step in 1..=6u64 {
        push_quotes(
            &mut engine,
            &exec,
            dec!(33.700),
            dec!(33.720),
            dec!(33.740),
            dec!(33.760),
            now + step * 2_000_000_000,
        )
        .await?;
    }

    assert!(engine.ema_basis_bps().unwrap_or(0.0) > 8.0, "EMA should have drifted upward");
    let exit_ord = engine.active_hl_order().expect("Exit Sell should rest").clone();
    assert_eq!(exit_ord.side, OrderSide::Sell);
    assert!(exit_ord.reduce_only);
    assert!(
        exit_ord.price >= dec!(33.747),
        "Expected clamped profitable exit >= 33.747, got {}",
        exit_ord.price
    );

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_hl_maker_jump_cooldown_and_asymmetric_reprice_deadband() -> anyhow::Result<()> {
    // Part A: asymmetric reprice deadband
    let temp_dir_a = std::env::temp_dir().join(format!("arb_hlmk_deadband_{}", uuid::Uuid::new_v4()));
    let wal_a = WalManager::new(&temp_dir_a)?;
    let exec_a = Arc::new(DryRunExecutor::new());
    let mut cfg_a = base_config();
    cfg_a.reprice_threshold_ticks = 4;
    cfg_a.reprice_cooldown_ms = 0;
    cfg_a.extreme_jump_bps = dec!(100.0);
    cfg_a.jump_cooldown_ms = 0;
    let mut engine_a = HlMakerBnTakerEngine::new(cfg_a, base_risk(), wal_a, exec_a.clone());
    engine_a.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    // Buy rests @ floor(33.800/1.0025, 0.001) = 33.715
    push_quotes(&mut engine_a, &exec_a, dec!(33.700), dec!(33.730), dec!(33.800), dec!(33.820), now).await?;
    let ord = engine_a.active_hl_order().expect("Entry Buy should rest").clone();
    assert_eq!(ord.price, dec!(33.715));

    // Aggressive move UP by +2 ticks (33.717 < 4 ticks) -> must keep resting order
    push_quotes(
        &mut engine_a,
        &exec_a,
        dec!(33.700),
        dec!(33.730),
        dec!(33.802),
        dec!(33.822),
        now + 200_000_000,
    )
    .await?;
    assert!(matches!(
        engine_a.active_hl_order().map(|o| (o.price, o.phase)),
        Some((p, OrderPhase::Resting)) if p == dec!(33.715)
    ));

    // Aggressive move UP by +4 ticks (33.719 >= 4 ticks) -> cancels to reprice
    push_quotes(
        &mut engine_a,
        &exec_a,
        dec!(33.700),
        dec!(33.730),
        dec!(33.804),
        dec!(33.824),
        now + 400_000_000,
    )
    .await?;
    assert!(matches!(
        engine_a.active_hl_order().map(|o| o.phase),
        Some(OrderPhase::Canceling { .. })
    ));

    // Confirm cancel, re-place @ 33.719
    engine_a
        .process_event(EngineEvent::HlOrderUpdate(HlOrderUpdate {
            coin: "xyz:SOXL".into(),
            oid: ord.oid,
            side: OrderSide::Buy,
            limit_px: ord.price,
            orig_qty: dec!(0.3),
            remaining_qty: dec!(0.3),
            status: "canceled".into(),
            status_time_ms: 1002,
        }))
        .await?;
    push_quotes(
        &mut engine_a,
        &exec_a,
        dec!(33.700),
        dec!(33.730),
        dec!(33.804),
        dec!(33.824),
        now + 500_000_000,
    )
    .await?;
    assert_eq!(engine_a.active_hl_order().map(|o| o.price), Some(dec!(33.719)));

    // Defensive move DOWN by just -1 tick (33.718) -> must cancel immediately
    push_quotes(
        &mut engine_a,
        &exec_a,
        dec!(33.700),
        dec!(33.730),
        dec!(33.803),
        dec!(33.823),
        now + 600_000_000,
    )
    .await?;
    assert!(matches!(
        engine_a.active_hl_order().map(|o| o.phase),
        Some(OrderPhase::Canceling { .. })
    ));
    let _ = std::fs::remove_dir_all(&temp_dir_a);

    // Part B: jump cooldown blocks re-entry even after 1.2s rolling window clears
    let temp_dir_b = std::env::temp_dir().join(format!("arb_hlmk_jcd_{}", uuid::Uuid::new_v4()));
    let wal_b = WalManager::new(&temp_dir_b)?;
    let exec_b = Arc::new(DryRunExecutor::new());
    let mut cfg_b = base_config();
    cfg_b.extreme_jump_bps = dec!(5.0);
    cfg_b.jump_cooldown_ms = 2000;
    cfg_b.reprice_cooldown_ms = 0;
    let mut engine_b = HlMakerBnTakerEngine::new(cfg_b, base_risk(), wal_b, exec_b.clone());
    engine_b.set_all_feeds_healthy(true);

    let now_b = unix_now_ns();
    push_quotes(&mut engine_b, &exec_b, dec!(33.700), dec!(33.720), dec!(33.800), dec!(33.820), now_b).await?;
    let ord_b = engine_b.active_hl_order().expect("Entry Buy should rest").clone();

    // BN drops ~11.8 bps (> 5.0 bps) -> cancels resting Buy & activates 2000ms jump_pause_until_ms
    let q_drop = make_quote(
        VenueId::BinanceFutures,
        "SOXLUSDT",
        dec!(33.760),
        dec!(10),
        dec!(33.780),
        dec!(10),
        now_b + 200_000_000,
    );
    exec_b.update_quote(q_drop.clone());
    engine_b.process_event(EngineEvent::Quote(q_drop)).await?;
    assert!(matches!(
        engine_b.active_hl_order().map(|o| o.phase),
        Some(OrderPhase::Canceling { .. })
    ));

    engine_b
        .process_event(EngineEvent::HlOrderUpdate(HlOrderUpdate {
            coin: "xyz:SOXL".into(),
            oid: ord_b.oid,
            side: OrderSide::Buy,
            limit_px: ord_b.price,
            orig_qty: dec!(0.3),
            remaining_qty: dec!(0.3),
            status: "canceled".into(),
            status_time_ms: 1003,
        }))
        .await?;

    // Rolling 1.2s window clears at +1.5s, but wall-clock jump cooldown (2s) still blocks entry
    push_quotes(
        &mut engine_b,
        &exec_b,
        dec!(33.700),
        dec!(33.720),
        dec!(33.800),
        dec!(33.820),
        now_b + 1_600_000_000,
    )
    .await?;
    assert!(engine_b.active_hl_order().is_none(), "Entry must remain paused during jump_cooldown_ms");

    // Once real wall-clock cooldown expires, entry resumes
    tokio::time::sleep(std::time::Duration::from_millis(2050)).await;
    push_quotes(
        &mut engine_b,
        &exec_b,
        dec!(33.700),
        dec!(33.720),
        dec!(33.800),
        dec!(33.820),
        unix_now_ns(),
    )
    .await?;
    assert!(engine_b.active_hl_order().is_some(), "Entry should resume after jump_cooldown_ms expires");

    let _ = std::fs::remove_dir_all(&temp_dir_b);
    Ok(())
}

#[tokio::test]
async fn test_hl_maker_graceful_bbo_exit_before_max_hold() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_hlmk_grace_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut cfg = base_config();
    cfg.max_hold_secs = 2;
    cfg.graceful_exit_window_secs = 1;
    cfg.min_exit_profit_bps = dec!(50.0);
    cfg.max_quote_dist_ticks = 20;
    cfg.reprice_cooldown_ms = 0;
    let mut engine = HlMakerBnTakerEngine::new(cfg, base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    push_quotes(&mut engine, &exec, dec!(33.700), dec!(33.720), dec!(33.800), dec!(33.820), now).await?;
    let ord = engine.active_hl_order().expect("Entry Buy should rest").clone();

    exec.apply_hl_order_fill_state("xyz:SOXL", ord.oid, OrderSide::Buy, dec!(0.3), true);
    engine
        .process_event(EngineEvent::HlUserFill(HlUserFill {
            coin: "xyz:SOXL".into(),
            oid: ord.oid,
            tid: 8101,
            side: OrderSide::Buy,
            price: ord.price,
            qty: dec!(0.3),
            fee: dec!(0.00029),
            fee_token: "USDC".into(),
            is_maker: true,
            time_ms: 1001,
        }))
        .await?;

    // Before graceful window, impossible profit floor pushes exit beyond max_quote_dist_ticks
    push_quotes(
        &mut engine,
        &exec,
        dec!(33.700),
        dec!(33.720),
        dec!(33.800),
        dec!(33.820),
        unix_now_ns(),
    )
    .await?;
    assert!(engine.active_hl_order().is_none());

    // Enter graceful exit window [1s, 2s)
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    push_quotes(
        &mut engine,
        &exec,
        dec!(33.700),
        dec!(33.720),
        dec!(33.800),
        dec!(33.820),
        unix_now_ns(),
    )
    .await?;

    let exit_ord = engine.active_hl_order().expect("Graceful BBO Exit Sell should rest");
    assert_eq!(exit_ord.side, OrderSide::Sell);
    assert!(exit_ord.reduce_only);
    assert_eq!(exit_ord.price, dec!(33.701)); // hl.bid_price + tick

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_hl_maker_spread_anomaly_and_bn_depth_guard() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_hlmk_anom_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut cfg = base_config();
    cfg.min_hl_depth_multiplier = dec!(2.0); // requires BN L1 >= 0.3 * 2.0 = 0.6
    cfg.entry_spread_bps = dec!(25.0);
    cfg.max_entry_spread_dev_bps = dec!(35.0);
    cfg.extreme_jump_bps = dec!(100.0);
    let mut engine = HlMakerBnTakerEngine::new(cfg, base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    // 1. Thin BN bid_qty (0.5 < 0.6) blocks Mode 1 entry
    let q_hl = make_quote(VenueId::Hyperliquid, "xyz:SOXL", dec!(33.700), dec!(10), dec!(33.720), dec!(10), now);
    let q_bn_thin = make_quote(VenueId::BinanceFutures, "SOXLUSDT", dec!(33.800), dec!(0.5), dec!(33.820), dec!(10), now);
    exec.update_quote(q_hl.clone());
    exec.update_quote(q_bn_thin.clone());
    engine.process_event(EngineEvent::Quote(q_hl)).await?;
    engine.process_event(EngineEvent::Quote(q_bn_thin)).await?;
    assert!(engine.active_hl_order().is_none(), "Thin BN bid depth must block Mode 1 entry");

    // 2. Sufficient BN bid_qty (0.6 >= 0.6) allows Mode 1 entry
    let q_bn_ok = make_quote(VenueId::BinanceFutures, "SOXLUSDT", dec!(33.800), dec!(0.6), dec!(33.820), dec!(10), now + 100_000_000);
    exec.update_quote(q_bn_ok.clone());
    engine.process_event(EngineEvent::Quote(q_bn_ok)).await?;
    let ord = engine.active_hl_order().expect("Entry Buy should rest when BN depth sufficient").clone();
    assert_eq!(ord.side, OrderSide::Buy);

    // 3. Basis spikes to ~+70 bps (70 - 25 = 45 > 35) -> cancels resting entry order immediately
    let q_bn_spike = make_quote(VenueId::BinanceFutures, "SOXLUSDT", dec!(33.940), dec!(10), dec!(33.960), dec!(10), now + 200_000_000);
    exec.update_quote(q_bn_spike.clone());
    engine.process_event(EngineEvent::Quote(q_bn_spike)).await?;
    assert!(matches!(
        engine.active_hl_order().map(|o| o.phase),
        Some(OrderPhase::Canceling { .. })
    ));

    engine
        .process_event(EngineEvent::HlOrderUpdate(HlOrderUpdate {
            coin: "xyz:SOXL".into(),
            oid: ord.oid,
            side: OrderSide::Buy,
            limit_px: ord.price,
            orig_qty: dec!(0.3),
            remaining_qty: dec!(0.3),
            status: "canceled".into(),
            status_time_ms: 1002,
        }))
        .await?;

    // While anomaly persists, no new entry order is placed
    push_quotes(&mut engine, &exec, dec!(33.700), dec!(33.720), dec!(33.940), dec!(33.960), now + 300_000_000).await?;
    assert!(engine.active_hl_order().is_none(), "Spread anomaly must block new entry orders");

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}
