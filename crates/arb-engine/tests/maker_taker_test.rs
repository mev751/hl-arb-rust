use arb_core::{
    clocks::unix_now_ns, ArbDirection, L1Quote, OrderSide, RiskConfig, RiskManager, StrategyState,
    VenueId, WalManager,
};
use arb_engine::{
    BnOrderUpdate, DryRunExecutor, EngineEvent, ExecutionClient, FeedKind, MakerTakerEngine,
    OrderPhase,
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
        symbol_hl: "xyz:SKHY".into(),
        symbol_bn: "SKHYUSDT".into(),
        entry_spread_bps: dec!(25.0),
        exit_spread_bps: dec!(15.0),
        order_chunk_qty: dec!(0.1),
        order_chunk_notional_usd: None,
        max_position_qty: dec!(3.0),
        hl_slippage_bps: dec!(10.0),
        hl_tick_size: dec!(0.01),
        hl_step_size: dec!(0.1),
        bn_step_size: dec!(0.01),
        roundtrip_fees_bps: dec!(1.72),
        execution_mode: "bn_maker_hl_taker".into(),
        adaptive_baseline: false,
        ema_tau_secs: 7200,
        adaptive_entry_delta_bps: dec!(5.0),
        adaptive_exit_delta_bps: dec!(4.0),
        reprice_cooldown_ms: 0,
        max_quote_dist_ticks: 3,
        extreme_jump_bps: dec!(12.0),
        hl_retry_slippages_bps: vec![dec!(10.0), dec!(25.0), dec!(50.0)],
        stale_quote_ms: 60_000,
        max_hold_secs: 0,
        enable_reverse_arb: true,
        reverse_entry_spread_bps: dec!(5.0),
        reverse_exit_spread_bps: dec!(18.0),
        adaptive_reverse_entry_delta_bps: dec!(14.0),
        adaptive_reverse_exit_delta_bps: dec!(1.0),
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
        max_position_qty: dec!(3.0),
        max_order_chunk_qty: dec!(1.0),
        max_unhedged_qty: dec!(1.0),
        max_drawdown_usdt: dec!(500),
        max_consecutive_failures: 3,
        cooldown_ms: 0,
    })
}

async fn push_quotes(
    engine: &mut MakerTakerEngine<DryRunExecutor>,
    exec: &DryRunExecutor,
    hl_bid: Decimal,
    hl_ask: Decimal,
    bn_bid: Decimal,
    bn_ask: Decimal,
    ts_ns: u64,
) -> anyhow::Result<()> {
    let q_hl = make_quote(VenueId::Hyperliquid, "xyz:SKHY", hl_bid, dec!(10), hl_ask, dec!(10), ts_ns);
    let q_bn = make_quote(VenueId::BinanceFutures, "SKHYUSDT", bn_bid, dec!(10), bn_ask, dec!(10), ts_ns);
    exec.update_quote(q_hl.clone());
    exec.update_quote(q_bn.clone());
    engine.process_event(EngineEvent::Quote(q_bn)).await?;
    engine.process_event(EngineEvent::Quote(q_hl)).await?;
    Ok(())
}

#[tokio::test]
async fn test_maker_taker_full_roundtrip_and_exact_fees() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_mt_rt_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut engine = MakerTakerEngine::new(base_config(), base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    // HL bid = 100.00, ask = 100.01, entry = 25 bps -> target_sell = ceil(100.260025) = 100.27
    // BN bid = 100.28, ask = 100.30 -> q_sell = max(100.27, 100.29) = 100.29 (<= 100.30 + 0.03)
    push_quotes(&mut engine, &exec, dec!(100.00), dec!(100.01), dec!(100.28), dec!(100.30), now).await?;

    let ord = engine.active_bn_order().expect("Entry GTX Sell should be placed").clone();
    assert_eq!(ord.side, OrderSide::Sell);
    assert_eq!(ord.price, dec!(100.29));
    assert_eq!(ord.orig_qty, dec!(0.1));
    assert!(!ord.reduce_only);
    assert_eq!(engine.state(), StrategyState::QuotingEntry);

    // Simulate BN Maker fill (0 commission) -> should immediately trigger HL IOC Buy @ 100.00
    exec.apply_bn_order_fill_state("SKHYUSDT", &ord.client_order_id, OrderSide::Sell, dec!(0.1), true);
    engine
        .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
            symbol: "SKHYUSDT".into(),
            client_order_id: ord.client_order_id.clone(),
            order_id: 1,
            side: OrderSide::Sell,
            exec_type: "TRADE".into(),
            order_status: "FILLED".into(),
            last_filled_qty: dec!(0.1),
            cum_filled_qty: dec!(0.1),
            last_filled_px: dec!(100.29),
            avg_price: dec!(100.29),
            commission: Decimal::ZERO,
            commission_asset: "USDT".into(),
            is_maker: true,
            reduce_only: false,
            trade_id: 1001,
            event_time_ms: 1,
        }))
        .await?;

    assert!(engine.active_bn_order().is_none());
    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(0.1));
    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(-0.1));
    assert_eq!(engine.state(), StrategyState::Open);

    // Move spread down near 15 bps exit target (BN drops first as spread compresses):
    // HL bid = 100.00, exit = 15 bps -> target_buy = floor(100.15) = 100.15
    // BN bid = 100.15, ask = 100.17 -> q_buy = min(100.15, 100.16) = 100.15 (>= 100.15 - 0.03)
    let q_bn_exit = make_quote(VenueId::BinanceFutures, "SKHYUSDT", dec!(100.15), dec!(10), dec!(100.17), dec!(10), now + 2_000_000_000);
    let q_hl_exit = make_quote(VenueId::Hyperliquid, "xyz:SKHY", dec!(100.00), dec!(10), dec!(100.01), dec!(10), now + 2_000_000_000);
    exec.update_quote(q_bn_exit.clone());
    exec.update_quote(q_hl_exit.clone());
    engine.process_event(EngineEvent::Quote(q_bn_exit)).await?;
    engine.process_event(EngineEvent::Quote(q_hl_exit)).await?;

    let exit_ord = engine.active_bn_order().expect("Exit GTX Buy should be placed").clone();
    assert_eq!(exit_ord.side, OrderSide::Buy);
    assert_eq!(exit_ord.price, dec!(100.15));
    assert_eq!(exit_ord.orig_qty, dec!(0.1));
    assert!(exit_ord.reduce_only);
    assert_eq!(engine.state(), StrategyState::QuotingExit);

    // Simulate BN Maker Buy fill (0 commission) -> should immediately trigger HL IOC Sell @ 100.00
    exec.apply_bn_order_fill_state("SKHYUSDT", &exit_ord.client_order_id, OrderSide::Buy, dec!(0.1), true);
    engine
        .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
            symbol: "SKHYUSDT".into(),
            client_order_id: exit_ord.client_order_id.clone(),
            order_id: 2,
            side: OrderSide::Buy,
            exec_type: "TRADE".into(),
            order_status: "FILLED".into(),
            last_filled_qty: dec!(0.1),
            cum_filled_qty: dec!(0.1),
            last_filled_px: dec!(100.15),
            avg_price: dec!(100.15),
            commission: Decimal::ZERO,
            commission_asset: "USDT".into(),
            is_maker: true,
            reduce_only: true,
            trade_id: 1002,
            event_time_ms: 2,
        }))
        .await?;

    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(0));
    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(0));
    assert_eq!(engine.state(), StrategyState::Idle);
    assert_eq!(engine.snapshot().completed_trades.len(), 1);

    let tr = &engine.snapshot().completed_trades[0];
    // Gross PnL = (100.29 - 100.15)*0.1 + (100.00 - 100.01)*0.1 = 0.014 - 0.001 = 0.013 USDT
    // Fees = (100.01 + 100.00) * 0.1 * 0.000086 = 0.001720086 USDT (exact 1.72 bps roundtrip!)
    assert_eq!(tr.gross_pnl_usdt, dec!(0.013));
    assert_eq!(tr.total_fees_usdt, dec!(0.001720086));
    assert_eq!(tr.net_pnl_usdt, dec!(0.011279914));

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_partial_fill_dust_cleanup_and_cancel_race() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_mt_dust_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut engine = MakerTakerEngine::new(base_config(), base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.24), dec!(100.26), now).await?;
    let ord1 = engine.active_bn_order().unwrap().clone();

    // Case A: Partial fill 0.04 (< HL step_size 0.1), then CANCELED
    exec.apply_bn_order_fill_state("SKHYUSDT", &ord1.client_order_id, OrderSide::Sell, dec!(0.04), false);
    engine
        .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
            symbol: "SKHYUSDT".into(),
            client_order_id: ord1.client_order_id.clone(),
            order_id: 10,
            side: OrderSide::Sell,
            exec_type: "TRADE".into(),
            order_status: "PARTIALLY_FILLED".into(),
            last_filled_qty: dec!(0.04),
            cum_filled_qty: dec!(0.04),
            last_filled_px: dec!(100.25),
            avg_price: dec!(100.25),
            commission: Decimal::ZERO,
            commission_asset: "USDT".into(),
            is_maker: true,
            reduce_only: false,
            trade_id: 2001,
            event_time_ms: 10,
        }))
        .await?;

    // HL must NOT hedge 0.04 (since 0.04 < 0.1 step_size)
    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(0));
    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(-0.04));

    // Order gets CANCELED -> automatic cleanup_entry_dust_if_needed flattens BN -0.04 -> 0
    exec.cancel_order(VenueId::BinanceFutures, "SKHYUSDT", &ord1.client_order_id).await.ok();
    engine
        .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
            symbol: "SKHYUSDT".into(),
            client_order_id: ord1.client_order_id.clone(),
            order_id: 10,
            side: OrderSide::Sell,
            exec_type: "CANCELED".into(),
            order_status: "CANCELED".into(),
            last_filled_qty: dec!(0),
            cum_filled_qty: dec!(0.04),
            last_filled_px: dec!(0),
            avg_price: dec!(100.25),
            commission: Decimal::ZERO,
            commission_asset: "USDT".into(),
            is_maker: false,
            reduce_only: false,
            trade_id: 0,
            event_time_ms: 11,
        }))
        .await?;

    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(0));
    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(0));
    assert_eq!(engine.state(), StrategyState::Idle);

    // Case B: Cancel race! Place order, move quotes to trigger Canceling, then receive terminal FILLED event
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.24), dec!(100.26), now + 2_000_000_000).await?;
    let ord2 = engine.active_bn_order().unwrap().clone();

    // Move BN further down (bn_ask = 100.20, max_dist = 0.03 -> 100.23 < 100.25) so engine sends cancel (OrderPhase::Canceling)
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.18), dec!(100.20), now + 2_200_000_000).await?;
    assert!(matches!(
        engine.active_bn_order().unwrap().phase,
        OrderPhase::Canceling { .. }
    ));

    // Despite cancel in flight, order actually filled on Binance! Terminal CANCELED/FILLED delivers cum_filled_qty = 0.1
    exec.apply_bn_order_fill_state("SKHYUSDT", &ord2.client_order_id, OrderSide::Sell, dec!(0.1), true);
    engine
        .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
            symbol: "SKHYUSDT".into(),
            client_order_id: ord2.client_order_id.clone(),
            order_id: 11,
            side: OrderSide::Sell,
            exec_type: "CANCELED".into(),
            order_status: "CANCELED".into(),
            last_filled_qty: dec!(0),
            cum_filled_qty: dec!(0.1), // missed TRADE caught via cum_filled_qty reconciliation!
            last_filled_px: dec!(100.25),
            avg_price: dec!(100.25),
            commission: Decimal::ZERO,
            commission_asset: "USDT".into(),
            is_maker: true,
            reduce_only: false,
            trade_id: 0,
            event_time_ms: 12,
        }))
        .await?;

    // HL hedge MUST trigger for the caught cancel-race fill!
    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(-0.1));
    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(0.1));
    assert_eq!(engine.state(), StrategyState::Open);

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_hl_trade_ws_unhealthy_pulls_bn_order_and_blocks_quoting() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_mt_health_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut engine = MakerTakerEngine::new(base_config(), base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.24), dec!(100.26), now).await?;
    let ord = engine.active_bn_order().expect("Order should rest when healthy").clone();
    assert_eq!(exec.open_bn_orders().len(), 1);

    // HL trade WS disconnects! Engine MUST immediately cancel BN resting order
    engine
        .process_event(EngineEvent::FeedHealth {
            feed: FeedKind::HlTrade,
            healthy: false,
        })
        .await?;

    assert_eq!(exec.open_bn_orders().len(), 0);
    assert!(matches!(
        engine.active_bn_order().unwrap().phase,
        OrderPhase::Canceling { .. }
    ));

    // Terminal cancel arrives
    engine
        .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
            symbol: "SKHYUSDT".into(),
            client_order_id: ord.client_order_id,
            order_id: 20,
            side: OrderSide::Sell,
            exec_type: "CANCELED".into(),
            order_status: "CANCELED".into(),
            last_filled_qty: dec!(0),
            cum_filled_qty: dec!(0),
            last_filled_px: dec!(0),
            avg_price: dec!(0),
            commission: Decimal::ZERO,
            commission_asset: "USDT".into(),
            is_maker: false,
            reduce_only: false,
            trade_id: 0,
            event_time_ms: 20,
        }))
        .await?;
    assert!(engine.active_bn_order().is_none());

    // While unhealthy, new quotes MUST NOT place any BN order
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.24), dec!(100.26), now + 1_000_000_000).await?;
    assert!(engine.active_bn_order().is_none());
    assert_eq!(exec.open_bn_orders().len(), 0);

    // Recovery -> quoting resumes!
    engine
        .process_event(EngineEvent::FeedHealth {
            feed: FeedKind::HlTrade,
            healthy: true,
        })
        .await?;
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.24), dec!(100.26), now + 2_000_000_000).await?;
    assert!(engine.active_bn_order().is_some());
    assert_eq!(exec.open_bn_orders().len(), 1);

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_adaptive_ema_extreme_jump_and_no_obi_false_cancel() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_mt_ema_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut cfg = base_config();
    cfg.adaptive_baseline = true;
    cfg.ema_tau_secs = 30; // fast tau in unit test to observe regime tracking cleanly
    cfg.adaptive_entry_delta_bps = dec!(6.0);
    cfg.adaptive_exit_delta_bps = dec!(4.0);
    cfg.max_quote_dist_ticks = 2;
    cfg.extreme_jump_bps = dec!(12.0);

    let mut engine = MakerTakerEngine::new(cfg, base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    // 1. Seed EMA around 15 bps (HL mid = 100.00, BN mid = 100.15), then shift regime up smoothly to 20 bps
    let mut ts = unix_now_ns();
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.01), dec!(100.14), dec!(100.16), ts).await?;
    assert!((engine.ema_basis_bps().unwrap() - 14.99).abs() < 0.2);

    // Step through 17 bps (first 30s) then 20 bps (next 30s) so EMA tracks up cleanly without crossing +6 bps hurdle
    for i in 0..30 {
        ts += 2_000_000_000;
        let bn_b = if i < 15 { dec!(100.16) } else { dec!(100.19) };
        let bn_a = if i < 15 { dec!(100.18) } else { dec!(100.21) };
        push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.01), bn_b, bn_a, ts).await?;
    }
    let adapted_ema = engine.ema_basis_bps().unwrap();
    assert!(adapted_ema > 18.0 && adapted_ema < 20.5, "EMA should adapt upward to ~18.6 bps, got {}", adapted_ema);
    assert!(engine.active_bn_order().is_none(), "No stray order should rest before entry hurdle");

    // 2. Now basis spikes to +25 bps (EMA + 6 = ~25 bps) WITH massive L1 OBI imbalance (bid_sz=999, ask_sz=1)
    // MUST quote immediately and MUST NOT cancel or skip due to L1 OBI imbalance!
    ts += 1_000_000_000;
    let q_hl_spike = make_quote(VenueId::Hyperliquid, "xyz:SKHY", dec!(99.99), dec!(10), dec!(100.01), dec!(10), ts);
    let q_bn_obi = make_quote(VenueId::BinanceFutures, "SKHYUSDT", dec!(100.24), dec!(999), dec!(100.26), dec!(1), ts);
    exec.update_quote(q_hl_spike.clone());
    exec.update_quote(q_bn_obi.clone());
    engine.process_event(EngineEvent::Quote(q_hl_spike)).await?;
    engine.process_event(EngineEvent::Quote(q_bn_obi)).await?;

    assert!(engine.active_bn_order().is_some(), "Should quote immediately ignoring OBI imbalance");
    // Feed another tick with extreme OBI=0.999 -> resting order MUST stay Resting!
    ts += 500_000_000;
    let q_bn_obi2 = make_quote(VenueId::BinanceFutures, "SKHYUSDT", dec!(100.24), dec!(999), dec!(100.26), dec!(1), ts);
    exec.update_quote(q_bn_obi2.clone());
    engine.process_event(EngineEvent::Quote(q_bn_obi2)).await?;
    assert!(matches!(engine.active_bn_order().unwrap().phase, OrderPhase::Resting));

    // Now simulate an extreme > 12 bps upward jump in 200ms (BN jumps 100.25 -> 100.45 = +20 bps)
    ts += 200_000_000;
    let q_jump = make_quote(VenueId::BinanceFutures, "SKHYUSDT", dec!(100.44), dec!(10), dec!(100.46), dec!(10), ts);
    exec.update_quote(q_jump.clone());
    engine.process_event(EngineEvent::Quote(q_jump)).await?;

    assert!(
        matches!(engine.active_bn_order().unwrap().phase, OrderPhase::Canceling { .. }),
        "Extreme +20 bps jump must trigger immediate cancel on resting Sell Maker"
    );

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_hl_tiered_slippage_retry_recovers_on_third_attempt() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_mt_retry_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut engine = MakerTakerEngine::new(base_config(), base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.28), dec!(100.30), now).await?;
    let ord = engine.active_bn_order().unwrap().clone();

    // First 2 HL IOC tiers (10 bps, 25 bps) return ZeroFill; 3rd tier (50 bps) succeeds!
    exec.force_hl_zero_fills(2);
    exec.apply_bn_order_fill_state("SKHYUSDT", &ord.client_order_id, OrderSide::Sell, dec!(0.1), true);
    engine
        .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
            symbol: "SKHYUSDT".into(),
            client_order_id: ord.client_order_id,
            order_id: 99,
            side: OrderSide::Sell,
            exec_type: "TRADE".into(),
            order_status: "FILLED".into(),
            last_filled_qty: dec!(0.1),
            cum_filled_qty: dec!(0.1),
            last_filled_px: dec!(100.29),
            avg_price: dec!(100.29),
            commission: Decimal::ZERO,
            commission_asset: "USDT".into(),
            is_maker: true,
            reduce_only: false,
            trade_id: 9901,
            event_time_ms: 99,
        }))
        .await?;

    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(0.1));
    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(-0.1));
    assert_eq!(engine.state(), StrategyState::Open);

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_rest_reconcile_and_delayed_ws_trade_no_double_hedge() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_mt_race_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut engine = MakerTakerEngine::new(base_config(), base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.28), dec!(100.30), now).await?;
    let ord = engine.active_bn_order().expect("Entry GTX Sell should be placed").clone();

    // Exchange fills order before cancel arrives, while WS ORDER_TRADE_UPDATE is delayed in transit.
    exec.apply_bn_order_fill_state("SKHYUSDT", &ord.client_order_id, OrderSide::Sell, dec!(0.1), true);

    // Out-of-range quotes trigger cancel -> OrderNotFound -> REST reconcile records fill and hedges HL 0.1
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.18), dec!(100.20), now + 2_000_000_000).await?;

    assert!(engine.active_bn_order().is_none());
    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(-0.1));
    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(0.1));
    assert_eq!(exec.query_position(VenueId::Hyperliquid, "xyz:SKHY").await?, dec!(0.1));

    // Delayed WS TRADE arrives AFTER REST reconcile already cleared active_bn_order and hedged HL
    engine
        .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
            symbol: "SKHYUSDT".into(),
            client_order_id: ord.client_order_id,
            order_id: 77,
            side: OrderSide::Sell,
            exec_type: "TRADE".into(),
            order_status: "FILLED".into(),
            last_filled_qty: dec!(0.1),
            cum_filled_qty: dec!(0.1),
            last_filled_px: dec!(100.29),
            avg_price: dec!(100.29),
            commission: Decimal::ZERO,
            commission_asset: "USDT".into(),
            is_maker: true,
            reduce_only: false,
            trade_id: 9001,
            event_time_ms: 77,
        }))
        .await?;

    // Must NOT double-record BN fill or fire a second HL IOC hedge!
    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(0.1));
    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(-0.1));
    assert_eq!(exec.query_position(VenueId::Hyperliquid, "xyz:SKHY").await?, dec!(0.1));
    assert_eq!(engine.state(), StrategyState::Open);

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_partial_fill_rest_reconcile_and_delayed_ws_no_double_count() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_mt_prace_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut engine = MakerTakerEngine::new(base_config(), base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.28), dec!(100.30), now).await?;
    let ord = engine.active_bn_order().expect("Entry GTX Sell should be placed").clone();

    // Step 1: Partial fill 0.04 arrives normally via WS
    exec.apply_bn_order_fill_state("SKHYUSDT", &ord.client_order_id, OrderSide::Sell, dec!(0.04), false);
    engine
        .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
            symbol: "SKHYUSDT".into(),
            client_order_id: ord.client_order_id.clone(),
            order_id: 88,
            side: OrderSide::Sell,
            exec_type: "TRADE".into(),
            order_status: "PARTIALLY_FILLED".into(),
            last_filled_qty: dec!(0.04),
            cum_filled_qty: dec!(0.04),
            last_filled_px: dec!(100.29),
            avg_price: dec!(100.29),
            commission: Decimal::ZERO,
            commission_asset: "USDT".into(),
            is_maker: true,
            reduce_only: false,
            trade_id: 9101,
            event_time_ms: 88,
        }))
        .await?;

    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(-0.04));
    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(0));

    // Step 2: Remaining 0.06 fills on exchange; cancel races -> OrderNotFound -> REST reconcile records 0.06 & hedges 0.1
    exec.apply_bn_order_fill_state("SKHYUSDT", &ord.client_order_id, OrderSide::Sell, dec!(0.06), true);
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.18), dec!(100.20), now + 2_000_000_000).await?;

    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(-0.1));
    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(0.1));
    assert_eq!(exec.query_position(VenueId::Hyperliquid, "xyz:SKHY").await?, dec!(0.1));

    // Step 3: Delayed WS TRADE for the 0.06 leg arrives after REST reconcile
    engine
        .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
            symbol: "SKHYUSDT".into(),
            client_order_id: ord.client_order_id,
            order_id: 88,
            side: OrderSide::Sell,
            exec_type: "TRADE".into(),
            order_status: "FILLED".into(),
            last_filled_qty: dec!(0.06),
            cum_filled_qty: dec!(0.10),
            last_filled_px: dec!(100.29),
            avg_price: dec!(100.29),
            commission: Decimal::ZERO,
            commission_asset: "USDT".into(),
            is_maker: true,
            reduce_only: false,
            trade_id: 9102,
            event_time_ms: 89,
        }))
        .await?;

    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(0.1));
    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(-0.1));
    assert_eq!(exec.query_position(VenueId::Hyperliquid, "xyz:SKHY").await?, dec!(0.1));

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_maker_taker_reverse_arb_roundtrip() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_mt_rev_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut config = base_config();
    config.reverse_entry_spread_bps = dec!(5.0);
    config.reverse_exit_spread_bps = dec!(18.0);
    let mut engine = MakerTakerEngine::new(config, base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let mut now = unix_now_ns();

    // 1. Spread collapses to <= 5 bps (HL 100.00/100.01, BN 100.04/100.06 -> spread ~5 bps)
    push_quotes(&mut engine, &exec, dec!(100.00), dec!(100.01), dec!(100.04), dec!(100.06), now).await?;
    assert_eq!(engine.state(), StrategyState::QuotingEntry);
    let ord = engine.active_bn_order().expect("BN Maker Buy order placed").clone();
    assert_eq!(ord.side, OrderSide::Buy);
    assert_eq!(ord.price, dec!(100.05));
    assert_eq!(ord.orig_qty, dec!(0.1));
    assert!(!ord.reduce_only);
    assert!(ord.is_entry);

    // 2. BN Buy fills -> Engine automatically hedges with HL Taker Sell (reduce_only = false)
    exec.apply_bn_order_fill_state("SKHYUSDT", &ord.client_order_id, OrderSide::Buy, dec!(0.1), true);
    engine
        .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
            symbol: "SKHYUSDT".into(),
            client_order_id: ord.client_order_id.clone(),
            order_id: 101,
            side: OrderSide::Buy,
            exec_type: "TRADE".into(),
            order_status: "FILLED".into(),
            last_filled_qty: dec!(0.1),
            cum_filled_qty: dec!(0.1),
            last_filled_px: dec!(100.05),
            avg_price: dec!(100.05),
            commission: Decimal::ZERO,
            commission_asset: "USDT".into(),
            is_maker: true,
            reduce_only: false,
            trade_id: 201,
            event_time_ms: 100,
        }))
        .await?;

    // Verify positions: Long BN (+0.1), Short HL (-0.1)
    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(0.1));
    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(-0.1));
    assert_eq!(engine.state(), StrategyState::Open);

    // 3. Advance time and spread widens back to >= 18 bps (HL 100.00/100.01, BN 100.19/100.21 -> spread ~19 bps)
    now += 2_000_000_000;
    push_quotes(&mut engine, &exec, dec!(100.00), dec!(100.01), dec!(100.19), dec!(100.21), now).await?;
    assert_eq!(engine.state(), StrategyState::QuotingExit);
    let exit_ord = engine.active_bn_order().expect("BN Maker Sell order placed").clone();
    assert_eq!(exit_ord.side, OrderSide::Sell);
    assert_eq!(exit_ord.price, dec!(100.20));
    assert_eq!(exit_ord.orig_qty, dec!(0.1));
    assert!(exit_ord.reduce_only);
    assert!(!exit_ord.is_entry);

    // 4. BN Sell fills -> Engine automatically hedges with HL Taker Buy (reduce_only = true)
    exec.apply_bn_order_fill_state("SKHYUSDT", &exit_ord.client_order_id, OrderSide::Sell, dec!(0.1), true);
    engine
        .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
            symbol: "SKHYUSDT".into(),
            client_order_id: exit_ord.client_order_id.clone(),
            order_id: 102,
            side: OrderSide::Sell,
            exec_type: "TRADE".into(),
            order_status: "FILLED".into(),
            last_filled_qty: dec!(0.1),
            cum_filled_qty: dec!(0.1),
            last_filled_px: dec!(100.20),
            avg_price: dec!(100.20),
            commission: Decimal::ZERO,
            commission_asset: "USDT".into(),
            is_maker: true,
            reduce_only: true,
            trade_id: 202,
            event_time_ms: 200,
        }))
        .await?;

    // Verify flat and Idle
    assert_eq!(engine.snapshot().pos_bn.net_qty, Decimal::ZERO);
    assert_eq!(engine.snapshot().pos_hl.net_qty, Decimal::ZERO);
    assert_eq!(engine.state(), StrategyState::Idle);

    // Verify completed trade
    assert_eq!(engine.snapshot().completed_trades.len(), 1);
    let trade = &engine.snapshot().completed_trades[0];
    assert_eq!(trade.direction, Some(ArbDirection::LongSpread));
    assert_eq!(trade.entry_bn_price, dec!(100.05));
    assert_eq!(trade.exit_bn_price, Some(dec!(100.20)));
    assert_eq!(trade.entry_hl_price, dec!(100.00));
    assert_eq!(trade.exit_hl_price, Some(dec!(100.01)));
    assert!(trade.gross_pnl_usdt > Decimal::ZERO);
    assert!(trade.net_pnl_usdt > Decimal::ZERO);

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_bidirectional_mode1_then_mode2() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_bidi_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut config = base_config();
    config.entry_spread_bps = dec!(25.0);
    config.exit_spread_bps = dec!(15.0);
    config.reverse_entry_spread_bps = dec!(5.0);
    config.reverse_exit_spread_bps = dec!(18.0);
    let mut engine = MakerTakerEngine::new(config, base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let mut ts = unix_now_ns();

    // --- Round 1: Mode 1 (Short BN, Long HL) ---
    // Spread expands to 30 bps -> Entry Sell BN
    push_quotes(&mut engine, &exec, dec!(100.00), dec!(100.01), dec!(100.30), dec!(100.32), ts).await?;
    let ord1 = engine.active_bn_order().expect("Mode 1 entry order").clone();
    assert_eq!(ord1.side, OrderSide::Sell);

    exec.apply_bn_order_fill_state("SKHYUSDT", &ord1.client_order_id, OrderSide::Sell, dec!(0.1), true);
    engine.process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
        symbol: "SKHYUSDT".into(),
        client_order_id: ord1.client_order_id,
        order_id: 1,
        side: OrderSide::Sell,
        exec_type: "TRADE".into(),
        order_status: "FILLED".into(),
        last_filled_qty: dec!(0.1),
        cum_filled_qty: dec!(0.1),
        last_filled_px: dec!(100.31),
        avg_price: dec!(100.31),
        commission: Decimal::ZERO,
        commission_asset: "USDT".into(),
        is_maker: true,
        reduce_only: false,
        trade_id: 1,
        event_time_ms: 1,
    })).await?;

    // Advance 2s, spread drops to 15 bps -> Exit Buy BN
    ts += 2_000_000_000;
    push_quotes(&mut engine, &exec, dec!(100.00), dec!(100.01), dec!(100.14), dec!(100.16), ts).await?;
    let exit1 = engine.active_bn_order().expect("Mode 1 exit order").clone();
    assert_eq!(exit1.side, OrderSide::Buy);

    exec.apply_bn_order_fill_state("SKHYUSDT", &exit1.client_order_id, OrderSide::Buy, dec!(0.1), true);
    engine.process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
        symbol: "SKHYUSDT".into(),
        client_order_id: exit1.client_order_id,
        order_id: 2,
        side: OrderSide::Buy,
        exec_type: "TRADE".into(),
        order_status: "FILLED".into(),
        last_filled_qty: dec!(0.1),
        cum_filled_qty: dec!(0.1),
        last_filled_px: dec!(100.15),
        avg_price: dec!(100.15),
        commission: Decimal::ZERO,
        commission_asset: "USDT".into(),
        is_maker: true,
        reduce_only: true,
        trade_id: 2,
        event_time_ms: 2,
    })).await?;

    assert_eq!(engine.snapshot().completed_trades.len(), 1);
    assert_eq!(engine.snapshot().completed_trades[0].direction, Some(ArbDirection::ShortSpread));
    assert_eq!(engine.state(), StrategyState::Idle);

    // --- Round 2: Mode 2 (Long BN, Short HL) ---
    // Advance 2s, spread drops to 4 bps -> Entry Buy BN
    ts += 2_000_000_000;
    push_quotes(&mut engine, &exec, dec!(100.00), dec!(100.01), dec!(100.03), dec!(100.05), ts).await?;
    let ord2 = engine.active_bn_order().expect("Mode 2 entry order").clone();
    assert_eq!(ord2.side, OrderSide::Buy);

    exec.apply_bn_order_fill_state("SKHYUSDT", &ord2.client_order_id, OrderSide::Buy, dec!(0.1), true);
    engine.process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
        symbol: "SKHYUSDT".into(),
        client_order_id: ord2.client_order_id,
        order_id: 3,
        side: OrderSide::Buy,
        exec_type: "TRADE".into(),
        order_status: "FILLED".into(),
        last_filled_qty: dec!(0.1),
        cum_filled_qty: dec!(0.1),
        last_filled_px: dec!(100.04),
        avg_price: dec!(100.04),
        commission: Decimal::ZERO,
        commission_asset: "USDT".into(),
        is_maker: true,
        reduce_only: false,
        trade_id: 3,
        event_time_ms: 3,
    })).await?;

    // Advance 2s, spread widens to 19 bps -> Exit Sell BN
    ts += 2_000_000_000;
    push_quotes(&mut engine, &exec, dec!(100.00), dec!(100.01), dec!(100.19), dec!(100.21), ts).await?;
    let exit2 = engine.active_bn_order().expect("Mode 2 exit order").clone();
    assert_eq!(exit2.side, OrderSide::Sell);

    exec.apply_bn_order_fill_state("SKHYUSDT", &exit2.client_order_id, OrderSide::Sell, dec!(0.1), true);
    engine.process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
        symbol: "SKHYUSDT".into(),
        client_order_id: exit2.client_order_id,
        order_id: 4,
        side: OrderSide::Sell,
        exec_type: "TRADE".into(),
        order_status: "FILLED".into(),
        last_filled_qty: dec!(0.1),
        cum_filled_qty: dec!(0.1),
        last_filled_px: dec!(100.19),
        avg_price: dec!(100.19),
        commission: Decimal::ZERO,
        commission_asset: "USDT".into(),
        is_maker: true,
        reduce_only: true,
        trade_id: 4,
        event_time_ms: 4,
    })).await?;

    assert_eq!(engine.snapshot().completed_trades.len(), 2);
    assert_eq!(engine.snapshot().completed_trades[1].direction, Some(ArbDirection::LongSpread));
    assert_eq!(engine.state(), StrategyState::Idle);

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_reverse_arb_max_hold_emergency() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_rev_hold_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut config = base_config();
    config.max_hold_secs = 2;
    let mut engine = MakerTakerEngine::new(config, base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    push_quotes(&mut engine, &exec, dec!(100.00), dec!(100.01), dec!(100.04), dec!(100.06), now).await?;
    let ord = engine.active_bn_order().expect("Entry order").clone();

    engine.process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
        symbol: "SKHYUSDT".into(),
        client_order_id: ord.client_order_id,
        order_id: 200,
        side: OrderSide::Buy,
        exec_type: "TRADE".into(),
        order_status: "FILLED".into(),
        last_filled_qty: dec!(0.1),
        cum_filled_qty: dec!(0.1),
        last_filled_px: dec!(100.05),
        avg_price: dec!(100.05),
        commission: Decimal::ZERO,
        commission_asset: "USDT".into(),
        is_maker: true,
        reduce_only: false,
        trade_id: 300,
        event_time_ms: 10,
    })).await?;

    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(0.1));
    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(-0.1));

    // Wait until max_hold_secs elapses
    tokio::time::sleep(tokio::time::Duration::from_millis(2100)).await;

    // Trigger maintenance tick
    engine.on_maintenance_tick().await?;

    assert_eq!(engine.snapshot().pos_bn.net_qty, Decimal::ZERO);
    assert_eq!(engine.snapshot().pos_hl.net_qty, Decimal::ZERO);
    assert_eq!(engine.state(), StrategyState::Idle);
    assert_eq!(engine.snapshot().completed_trades.len(), 1);

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_maker_taker_blackout_and_jump_cooldown_block_entry_allow_exit() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_mt_blackout_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut cfg = base_config();
    cfg.blackout_windows_utc = vec!["08:59-09:05".into()];
    cfg.jump_cooldown_ms = 20_000;
    cfg.extreme_jump_bps = dec!(12.0);
    let mut engine = MakerTakerEngine::new(cfg, base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let day0_ns = (1_700_000_000u64 / 86_400 * 86_400) * 1_000_000_000;
    let ts_utc = |day_off: u64, h: u64, m: u64, s: u64| -> u64 {
        day0_ns + (day_off * 86_400 + h * 3600 + m * 60 + s) * 1_000_000_000
    };

    // 1. Inside blackout (09:00 UTC) -> entry-eligible quotes must NOT place a BN entry order
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.28), dec!(100.30), ts_utc(0, 9, 0, 0)).await?;
    assert!(engine.active_bn_order().is_none());
    assert_eq!(engine.state(), StrategyState::Idle);

    // 2. Outside blackout (08:58 UTC) -> Entry Sell rests
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.28), dec!(100.30), ts_utc(1, 8, 58, 0)).await?;
    let ord = engine.active_bn_order().expect("Entry Sell should rest before blackout").clone();
    assert!(ord.is_entry);

    // 3. Extreme upward jump (+20 bps in 200ms) -> pulls order and sets jump_pause_until_ms (+20s)
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.48), dec!(100.50), ts_utc(1, 8, 58, 0) + 200_000_000).await?;
    assert!(matches!(
        engine.active_bn_order().map(|o| o.phase),
        Some(OrderPhase::Canceling { .. })
    ));
    engine
        .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
            symbol: "SKHYUSDT".into(),
            client_order_id: ord.client_order_id,
            order_id: 401,
            side: OrderSide::Sell,
            exec_type: "CANCELED".into(),
            order_status: "CANCELED".into(),
            last_filled_qty: Decimal::ZERO,
            cum_filled_qty: Decimal::ZERO,
            last_filled_px: Decimal::ZERO,
            avg_price: Decimal::ZERO,
            commission: Decimal::ZERO,
            commission_asset: "USDT".into(),
            is_maker: false,
            reduce_only: false,
            trade_id: 0,
            event_time_ms: 1001,
        }))
        .await?;
    assert!(engine.active_bn_order().is_none());

    // After 2s impulse decays, jump_cooldown_ms (20s wall clock) STILL blocks re-entry!
    push_quotes(&mut engine, &exec, dec!(100.19), dec!(100.20), dec!(100.48), dec!(100.50), ts_utc(1, 8, 58, 2)).await?;
    assert!(engine.active_bn_order().is_none(), "jump_cooldown_ms must block new entry immediately after jump cancel");

    // 4. Separate engine to verify blackout blocks entry while ALLOWING reduce-only exit
    let temp_dir2 = std::env::temp_dir().join(format!("arb_mt_blackout_exit_{}", uuid::Uuid::new_v4()));
    let wal2 = WalManager::new(&temp_dir2)?;
    let exec2 = Arc::new(DryRunExecutor::new());
    let mut cfg2 = base_config();
    cfg2.blackout_windows_utc = vec!["08:59-09:05".into()];
    let mut eng2 = MakerTakerEngine::new(cfg2, base_risk(), wal2, exec2.clone());
    eng2.set_all_feeds_healthy(true);

    push_quotes(&mut eng2, &exec2, dec!(99.99), dec!(100.00), dec!(100.28), dec!(100.30), ts_utc(1, 9, 6, 0)).await?;
    let ord2 = eng2.active_bn_order().expect("Entry Sell should rest after blackout").clone();
    exec2.apply_bn_order_fill_state("SKHYUSDT", &ord2.client_order_id, OrderSide::Sell, dec!(0.1), true);
    eng2.process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
        symbol: "SKHYUSDT".into(),
        client_order_id: ord2.client_order_id,
        order_id: 402,
        side: OrderSide::Sell,
        exec_type: "TRADE".into(),
        order_status: "FILLED".into(),
        last_filled_qty: dec!(0.1),
        cum_filled_qty: dec!(0.1),
        last_filled_px: ord2.price,
        avg_price: ord2.price,
        commission: Decimal::ZERO,
        commission_asset: "USDT".into(),
        is_maker: true,
        reduce_only: false,
        trade_id: 4020,
        event_time_ms: 1002,
    }))
    .await?;
    assert_eq!(eng2.snapshot().pos_bn.net_qty, dec!(-0.1));
    assert_eq!(eng2.snapshot().pos_hl.net_qty, dec!(0.1));

    // Inside blackout window (09:00 UTC), reduce-only Exit Buy MUST still rest
    push_quotes(&mut eng2, &exec2, dec!(100.00), dec!(100.01), dec!(100.14), dec!(100.16), ts_utc(2, 9, 0, 0)).await?;
    let exit_ord = eng2
        .active_bn_order()
        .expect("Reduce-only Exit Buy MUST be allowed during blackout");
    assert_eq!(exit_ord.side, OrderSide::Buy);
    assert!(exit_ord.reduce_only);
    assert_eq!(eng2.state(), StrategyState::QuotingExit);

    let _ = std::fs::remove_dir_all(&temp_dir);
    let _ = std::fs::remove_dir_all(&temp_dir2);
    Ok(())
}

#[tokio::test]
async fn test_maker_taker_bounded_hl_retries_and_emergency_bn_unwind() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_mt_emgunwind_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut engine = MakerTakerEngine::new(base_config(), base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.28), dec!(100.30), now).await?;
    let ord = engine.active_bn_order().expect("Entry Sell should rest").clone();

    // Force all 5 bounded HL IOC retries to ZeroFill
    exec.force_hl_zero_fills(10);
    exec.apply_bn_order_fill_state("SKHYUSDT", &ord.client_order_id, OrderSide::Sell, dec!(0.1), true);
    engine
        .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
            symbol: "SKHYUSDT".into(),
            client_order_id: ord.client_order_id,
            order_id: 501,
            side: OrderSide::Sell,
            exec_type: "TRADE".into(),
            order_status: "FILLED".into(),
            last_filled_qty: dec!(0.1),
            cum_filled_qty: dec!(0.1),
            last_filled_px: ord.price,
            avg_price: ord.price,
            commission: Decimal::ZERO,
            commission_asset: "USDT".into(),
            is_maker: true,
            reduce_only: false,
            trade_id: 5010,
            event_time_ms: 2001,
        }))
        .await?;

    // Must terminate retries, flatten BN via reduce-only market buy, and finalize round cleanly
    assert_eq!(engine.snapshot().pos_bn.net_qty, Decimal::ZERO);
    assert_eq!(engine.snapshot().pos_hl.net_qty, Decimal::ZERO);
    assert_eq!(exec.query_position(VenueId::BinanceFutures, "SKHYUSDT").await?, Decimal::ZERO);
    assert_eq!(exec.query_position(VenueId::Hyperliquid, "xyz:SKHY").await?, Decimal::ZERO);
    assert_eq!(engine.snapshot().completed_trades.len(), 1);
    assert_eq!(engine.state(), StrategyState::Idle);

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_profit_floor_exit_blocks_loss_making_ema_exit() -> anyhow::Result<()> {
    // Test Mode 1 (Short BN, Long HL)
    {
        let temp_dir = std::env::temp_dir().join(format!("arb_mt_pfloor1_{}", uuid::Uuid::new_v4()));
        let wal = WalManager::new(&temp_dir)?;
        let exec = Arc::new(DryRunExecutor::new());
        let mut cfg = base_config();
        cfg.adaptive_baseline = true;
        cfg.ema_tau_secs = 1800;
        cfg.adaptive_entry_delta_bps = dec!(8.0);
        cfg.adaptive_exit_delta_bps = dec!(0.0);
        cfg.roundtrip_fees_bps = dec!(1.73);
        cfg.min_exit_profit_bps = dec!(3.0);
        cfg.max_quote_dist_ticks = 20;

        let mut engine = MakerTakerEngine::new(cfg, base_risk(), wal, exec.clone());
        engine.set_all_feeds_healthy(true);

        let now = unix_now_ns();
        // Seed EMA at ~10.0 bps: HL mid=100.00, BN mid=100.10
        push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.01), dec!(100.09), dec!(100.11), now).await?;
        // Spike BN to 100.19/100.21 (~18 bps) to place Entry Sell
        push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.01), dec!(100.19), dec!(100.21), now + 500_000_000).await?;
        let ord = engine.active_bn_order().expect("Entry Sell should rest").clone();

        // Simulate adverse entry fill on BN at 100.10 (only ~9 bps above HL ask 100.01 -> actual_entry_basis ~8.999 bps)
        exec.apply_bn_order_fill_state("SKHYUSDT", &ord.client_order_id, OrderSide::Sell, dec!(0.1), true);
        engine
            .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
                symbol: "SKHYUSDT".into(),
                client_order_id: ord.client_order_id,
                order_id: 901,
                side: OrderSide::Sell,
                exec_type: "TRADE".into(),
                order_status: "FILLED".into(),
                last_filled_qty: dec!(0.1),
                cum_filled_qty: dec!(0.1),
                last_filled_px: dec!(100.10),
                avg_price: dec!(100.10),
                commission: Decimal::ZERO,
                commission_asset: "USDT".into(),
                is_maker: true,
                reduce_only: false,
                trade_id: 9010,
                event_time_ms: 1,
            }))
            .await?;

        // DryRun HL IOC Buy fills at HL ask 100.01 -> actual_entry_basis = (100.10 - 100.01)/100.01 * 10000 = 8.9991 bps
        // profit_cap_bps = 8.9991 - 1.73 - 3.0 = 4.2691 bps
        // EMA is ~10 bps, so EMA exit would allow buying at ~100.09 (loss after fees).
        // With profit floor, eff_exit_bps = min(10.0, 4.2691) -> target_buy = floor(99.99 * 1.00042691) = 100.03.
        push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.01), dec!(100.09), dec!(100.11), now + 2_000_000_000).await?;
        let exit_ord = engine.active_bn_order().expect("Exit Buy should respect profit cap");
        assert!(
            exit_ord.price <= dec!(100.04),
            "Exit Buy price {} must be capped <= 100.04 to protect profit, not EMA ~100.09",
            exit_ord.price
        );

        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    // Test Mode 2 (Long BN, Short HL) with tight max_quote_dist_ticks=3:
    // Verify it refuses to quote exit at EMA when EMA drifts below profit floor,
    // and quotes exit once BN rises to the profit floor.
    {
        let temp_dir = std::env::temp_dir().join(format!("arb_mt_pfloor2_{}", uuid::Uuid::new_v4()));
        let wal = WalManager::new(&temp_dir)?;
        let exec = Arc::new(DryRunExecutor::new());
        let mut cfg = base_config();
        cfg.adaptive_baseline = true;
        cfg.ema_tau_secs = 10;
        cfg.adaptive_reverse_entry_delta_bps = dec!(8.0);
        cfg.adaptive_reverse_exit_delta_bps = dec!(0.0);
        cfg.roundtrip_fees_bps = dec!(1.73);
        cfg.min_exit_profit_bps = dec!(3.0);
        cfg.max_quote_dist_ticks = 3;

        let mut engine = MakerTakerEngine::new(cfg, base_risk(), wal, exec.clone());
        engine.set_all_feeds_healthy(true);

        let mut ts = unix_now_ns();
        // Seed EMA at ~10.0 bps: HL mid=100.01 (100.00/100.02), BN mid=100.11 (100.10/100.12)
        push_quotes(&mut engine, &exec, dec!(100.00), dec!(100.02), dec!(100.10), dec!(100.12), ts).await?;
        // Dip BN to 100.02/100.04 (~2 bps) within <1s so EMA stays ~10.0 bps -> Reverse Entry Buy rests
        ts += 500_000_000;
        push_quotes(&mut engine, &exec, dec!(100.00), dec!(100.02), dec!(100.02), dec!(100.04), ts).await?;
        let ord = engine.active_bn_order().expect("Reverse Entry Buy should rest").clone();

        // Fill BN Buy at 100.05, HL IOC Sell fills at HL bid 100.00 ($10 notional >= $10 min)
        // actual_entry_basis = (100.05 - 100.00)/100.00 * 10000 = 5.0 bps
        // profit_floor_bps = 5.0 + 1.73 + 3.0 = 9.73 bps -> target_sell = ceil(100.02 * 1.000973) = 100.12
        exec.apply_bn_order_fill_state("SKHYUSDT", &ord.client_order_id, OrderSide::Buy, dec!(0.1), true);
        engine
            .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
                symbol: "SKHYUSDT".into(),
                client_order_id: ord.client_order_id,
                order_id: 902,
                side: OrderSide::Buy,
                exec_type: "TRADE".into(),
                order_status: "FILLED".into(),
                last_filled_qty: dec!(0.1),
                cum_filled_qty: dec!(0.1),
                last_filled_px: dec!(100.05),
                avg_price: dec!(100.05),
                commission: Decimal::ZERO,
                commission_asset: "USDT".into(),
                is_maker: true,
                reduce_only: false,
                trade_id: 9020,
                event_time_ms: 2,
            }))
            .await?;

        assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(0.1));
        assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(-0.1));

        // Drift EMA down toward ~6 bps over 30s with BN @ 100.06/100.08:
        // Without profit floor, EMA ~6 bps would quote sell ~100.09 (<= 100.08 + 0.03 = 100.11);
        // WITH profit floor (~100.12), 100.12 > 100.08 + 0.03 -> must NOT quote!
        for _ in 0..15 {
            ts += 2_000_000_000;
            push_quotes(&mut engine, &exec, dec!(100.00), dec!(100.02), dec!(100.06), dec!(100.08), ts).await?;
        }
        assert!(
            engine.active_bn_order().is_none(),
            "Must NOT quote loss-making EMA exit when profit floor requires higher sell price"
        );

        // Once BN rises to 100.09/100.11, target_sell=100.12 <= 100.11 + 0.03 -> Exit Sell quotes!
        ts += 2_000_000_000;
        push_quotes(&mut engine, &exec, dec!(100.00), dec!(100.02), dec!(100.09), dec!(100.11), ts).await?;
        let exit_ord = engine.active_bn_order().expect("Exit Sell should quote at profit floor");
        assert_eq!(exit_ord.side, OrderSide::Sell);
        assert!(exit_ord.price >= dec!(100.12), "Exit Sell {} must be >= 100.12", exit_ord.price);

        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    Ok(())
}

#[tokio::test]
async fn test_asymmetric_reprice_deadband() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_mt_deadband_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut cfg = base_config();
    cfg.adaptive_baseline = false;
    cfg.entry_spread_bps = dec!(25.0);
    cfg.max_quote_dist_ticks = 10;
    cfg.reprice_threshold_ticks = 2;

    let mut engine = MakerTakerEngine::new(cfg, base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    // HL ask = 100.00 -> target_sell = 100.25. BN bid = 100.20, ask = 100.22 -> Sell rests @ 100.25
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.20), dec!(100.22), now).await?;
    let ord = engine.active_bn_order().expect("Sell should rest").clone();
    assert_eq!(ord.price, dec!(100.25));
    assert!(matches!(ord.phase, OrderPhase::Resting));

    // 1. Conservative 1-tick move: HL ask drops to 99.99 -> want.price = 100.24 (resting 100.25 is safer/higher than 100.24)
    // With reprice_threshold_ticks = 2, a 1-tick conservative move must NOT cancel/reprice!
    push_quotes(&mut engine, &exec, dec!(99.98), dec!(99.99), dec!(100.20), dec!(100.22), now + 100_000_000).await?;
    let ord_after_1tick = engine.active_bn_order().expect("Order should still rest");
    assert_eq!(ord_after_1tick.price, dec!(100.25));
    assert!(
        matches!(ord_after_1tick.phase, OrderPhase::Resting),
        "1-tick conservative drift must NOT trigger cancel when deadband=2"
    );

    // 2. Conservative 2-tick move: HL ask drops to 99.98 -> want.price = 100.23 (diff = 2 ticks >= deadband) -> MUST modify in-place!
    let orig_cl_id = ord.client_order_id.clone();
    push_quotes(&mut engine, &exec, dec!(99.97), dec!(99.98), dec!(100.20), dec!(100.22), now + 200_000_000).await?;
    let ord2 = engine.active_bn_order().expect("Order should stay Resting after in-place modify");
    assert_eq!(ord2.client_order_id, orig_cl_id);
    assert_eq!(ord2.price, dec!(100.23));
    assert_eq!(ord2.modify_count, 1);
    assert!(matches!(ord2.phase, OrderPhase::Resting));

    // 3. Exposed (adverse) 1-tick move: HL ask rises to 99.99 -> want.price = 100.24 (resting 100.23 is MORE exposed!)
    // Must trigger immediate in-place modify even though |100.23 - 100.24| = 1 tick < deadband!
    push_quotes(&mut engine, &exec, dec!(99.98), dec!(99.99), dec!(100.20), dec!(100.22), now + 400_000_000).await?;
    let ord3 = engine.active_bn_order().expect("Order should stay Resting after adverse in-place modify");
    assert_eq!(ord3.client_order_id, orig_cl_id);
    assert_eq!(ord3.price, dec!(100.24));
    assert_eq!(ord3.modify_count, 2);
    assert!(matches!(ord3.phase, OrderPhase::Resting));

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_adaptive_directional_selection_no_pingpong() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_mt_dir_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut cfg = base_config();
    cfg.adaptive_baseline = true;
    cfg.ema_tau_secs = 1800;
    cfg.adaptive_entry_delta_bps = dec!(8.0);
    cfg.adaptive_reverse_entry_delta_bps = dec!(8.0);
    // Wide max_quote_dist_ticks so both Mode 1 and Mode 2 would theoretically be in range if not gated
    cfg.max_quote_dist_ticks = 20;

    let mut engine = MakerTakerEngine::new(cfg, base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    // Seed EMA at ~10.0 bps: HL mid=100.00, BN mid=100.10 -> mid_basis == ema -> only Mode 1 (Sell) allowed
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.01), dec!(100.09), dec!(100.11), now).await?;
    let ord1 = engine.active_bn_order().expect("Mode 1 Sell should be chosen when mid_basis >= ema");
    assert_eq!(ord1.side, OrderSide::Sell);

    // Move BN slightly below EMA (~9 bps < ~10 bps): only Mode 2 (Buy) allowed -> should cancel Sell for reprice to Buy
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.01), dec!(100.08), dec!(100.10), now + 500_000_000).await?;
    assert!(
        matches!(engine.active_bn_order().unwrap().phase, OrderPhase::Canceling { .. }),
        "Crossing below EMA should cancel Mode 1 Sell to switch to Mode 2 Buy"
    );
    let cid = engine.active_bn_order().unwrap().client_order_id.clone();
    engine
        .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
            symbol: "SKHYUSDT".into(),
            client_order_id: cid,
            order_id: 801,
            side: OrderSide::Sell,
            exec_type: "CANCELED".into(),
            order_status: "CANCELED".into(),
            last_filled_qty: Decimal::ZERO,
            cum_filled_qty: Decimal::ZERO,
            last_filled_px: Decimal::ZERO,
            avg_price: Decimal::ZERO,
            commission: Decimal::ZERO,
            commission_asset: "USDT".into(),
            is_maker: true,
            reduce_only: false,
            trade_id: 0,
            event_time_ms: 1,
        }))
        .await?;

    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.01), dec!(100.08), dec!(100.10), now + 600_000_000).await?;
    let ord2 = engine.active_bn_order().expect("Mode 2 Buy should be chosen when mid_basis < ema");
    assert_eq!(ord2.side, OrderSide::Buy);

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_bn_in_place_modify_gtx_expired_and_noop_and_liquidation_halt() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_mt_modedge_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut cfg = base_config();
    cfg.adaptive_baseline = false;
    cfg.entry_spread_bps = dec!(25.0);
    cfg.max_quote_dist_ticks = 10;
    cfg.reprice_threshold_ticks = 1;

    let mut engine = MakerTakerEngine::new(cfg, base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    // 1. Place initial Sell @ 100.25
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.20), dec!(100.22), now).await?;
    let ord1 = engine.active_bn_order().expect("Sell should rest @ 100.25").clone();

    // 2. Simulate -5027 ("No need to modify"): order remains resting, no risk trip
    exec.force_bn_modify_error_once(-5027);
    push_quotes(&mut engine, &exec, dec!(99.98), dec!(99.99), dec!(100.20), dec!(100.22), now + 100_000_000).await?;
    assert!(engine.active_bn_order().is_some());
    assert_ne!(engine.state(), StrategyState::Halted);

    // 3. Simulate AMENDMENT WS event -> must keep order resting cleanly
    engine
        .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
            symbol: "SKHYUSDT".into(),
            client_order_id: ord1.client_order_id.clone(),
            order_id: 950,
            side: OrderSide::Sell,
            exec_type: "AMENDMENT".into(),
            order_status: "NEW".into(),
            last_filled_qty: Decimal::ZERO,
            cum_filled_qty: Decimal::ZERO,
            last_filled_px: Decimal::ZERO,
            avg_price: Decimal::ZERO,
            commission: Decimal::ZERO,
            commission_asset: "USDT".into(),
            is_maker: true,
            reduce_only: false,
            trade_id: 0,
            event_time_ms: 10,
        }))
        .await?;
    assert!(engine.active_bn_order().is_some());

    // 4. Simulate GTX modify that crosses BN bid in-flight (returns status="EXPIRED" from DryRunExecutor):
    // Exchange BN book moves up to 100.25/100.27 before engine processes the HL tick (100.20/100.22 stale on engine),
    // so engine modifies to 100.23 and DryRun returns status="EXPIRED".
    exec.update_quote(make_quote(
        VenueId::BinanceFutures,
        "SKHYUSDT",
        dec!(100.25),
        dec!(10),
        dec!(100.27),
        dec!(10),
        now + 190_000_000,
    ));
    let q_hl_drop = make_quote(
        VenueId::Hyperliquid,
        "xyz:SKHY",
        dec!(99.97),
        dec!(10),
        dec!(99.98),
        dec!(10),
        now + 200_000_000,
    );
    exec.update_quote(q_hl_drop.clone());
    engine.process_event(EngineEvent::Quote(q_hl_drop)).await?;
    assert!(engine.active_bn_order().is_none(), "EXPIRED modify must clear resting order without risk trip");
    assert_ne!(engine.state(), StrategyState::Halted);

    // 5. Place a new order, then simulate Binance CALCULATED liquidation/ADL event -> must trip circuit breaker!
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.20), dec!(100.22), now + 300_000_000).await?;
    assert!(engine.active_bn_order().is_some());
    engine
        .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
            symbol: "SKHYUSDT".into(),
            client_order_id: "autoclose-1700000000".into(),
            order_id: 999,
            side: OrderSide::Buy,
            exec_type: "CALCULATED".into(),
            order_status: "FILLED".into(),
            last_filled_qty: dec!(0.1),
            cum_filled_qty: dec!(0.1),
            last_filled_px: dec!(100.20),
            avg_price: dec!(100.20),
            commission: Decimal::ZERO,
            commission_asset: "USDT".into(),
            is_maker: false,
            reduce_only: true,
            trade_id: 9999,
            event_time_ms: 20,
        }))
        .await?;
    assert_eq!(engine.state(), StrategyState::Halted);

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}

#[tokio::test]
async fn test_hl_flash_wick_depth_and_anomaly_guards_block_phantom_entry() -> anyhow::Result<()> {
    let make_cfg = || {
        let mut cfg = base_config();
        cfg.adaptive_baseline = true;
        cfg.adaptive_entry_delta_bps = dec!(9.5);
        cfg.adaptive_exit_delta_bps = dec!(0.0);
        cfg.order_chunk_qty = dec!(1.0);
        cfg.max_position_qty = dec!(1.0);
        cfg.hl_extreme_jump_bps = dec!(5.0);
        cfg.min_hl_depth_multiplier = dec!(1.0);
        cfg.max_entry_spread_dev_bps = dec!(35.0);
        cfg
    };

    // Subcase 1: HL flash wick (-87 bps in 200ms) must block phantom entry
    {
        let dir = std::env::temp_dir().join(format!("arb_mt_wick_{}", uuid::Uuid::new_v4()));
        let wal = WalManager::new(&dir)?;
        let exec = Arc::new(DryRunExecutor::new());
        let mut engine = MakerTakerEngine::new(make_cfg(), base_risk(), wal, exec.clone());
        engine.set_all_feeds_healthy(true);
        let t0 = unix_now_ns();
        push_quotes(&mut engine, &exec, dec!(141.22), dec!(141.23), dec!(141.36), dec!(141.37), t0).await?;
        assert!(engine.active_bn_order().is_none());
        push_quotes(
            &mut engine,
            &exec,
            dec!(139.99),
            dec!(140.00),
            dec!(141.07),
            dec!(141.08),
            t0 + 200_000_000,
        )
        .await?;
        assert!(engine.active_bn_order().is_none(), "HL flash wick must block entry");
        let _ = std::fs::remove_dir_all(&dir);
    }

    // Subcase 2: Thin HL L1 depth blocks entry until ask_qty >= order_chunk_qty * multiplier
    {
        let dir = std::env::temp_dir().join(format!("arb_mt_depth_{}", uuid::Uuid::new_v4()));
        let wal = WalManager::new(&dir)?;
        let exec = Arc::new(DryRunExecutor::new());
        let mut engine = MakerTakerEngine::new(make_cfg(), base_risk(), wal, exec.clone());
        engine.set_all_feeds_healthy(true);
        let t0 = unix_now_ns();
        push_quotes(&mut engine, &exec, dec!(141.22), dec!(141.23), dec!(141.36), dec!(141.37), t0).await?;
        let t1 = t0 + 2_000_000_000;
        let q_hl_thin = make_quote(
            VenueId::Hyperliquid,
            "xyz:SKHY",
            dec!(141.22),
            dec!(10.0),
            dec!(141.23),
            dec!(0.5),
            t1,
        );
        let q_bn = make_quote(
            VenueId::BinanceFutures,
            "SKHYUSDT",
            dec!(141.52),
            dec!(10.0),
            dec!(141.53),
            dec!(10.0),
            t1,
        );
        exec.update_quote(q_hl_thin.clone());
        exec.update_quote(q_bn.clone());
        engine.process_event(EngineEvent::Quote(q_hl_thin)).await?;
        engine.process_event(EngineEvent::Quote(q_bn.clone())).await?;
        assert!(engine.active_bn_order().is_none(), "thin HL L1 depth must block entry");

        let q_hl_ok = make_quote(
            VenueId::Hyperliquid,
            "xyz:SKHY",
            dec!(141.22),
            dec!(10.0),
            dec!(141.23),
            dec!(1.5),
            t1 + 200_000_000,
        );
        exec.update_quote(q_hl_ok.clone());
        engine.process_event(EngineEvent::Quote(q_hl_ok)).await?;
        assert!(engine.active_bn_order().is_some(), "sufficient HL L1 depth should allow entry");
        let _ = std::fs::remove_dir_all(&dir);
    }

    // Subcase 3: Basis anomaly (> 35 bps away from EMA) blocks entry even without 1.2s jump
    {
        let dir = std::env::temp_dir().join(format!("arb_mt_anom_{}", uuid::Uuid::new_v4()));
        let wal = WalManager::new(&dir)?;
        let exec = Arc::new(DryRunExecutor::new());
        let mut engine = MakerTakerEngine::new(make_cfg(), base_risk(), wal, exec.clone());
        engine.set_all_feeds_healthy(true);
        let t0 = unix_now_ns();
        push_quotes(&mut engine, &exec, dec!(141.22), dec!(141.23), dec!(141.36), dec!(141.37), t0).await?;
        push_quotes(
            &mut engine,
            &exec,
            dec!(141.22),
            dec!(141.23),
            dec!(141.95),
            dec!(141.96),
            t0 + 2_000_000_000,
        )
        .await?;
        assert!(engine.active_bn_order().is_none(), "anomalous basis spike must block entry");
        let _ = std::fs::remove_dir_all(&dir);
    }

    Ok(())
}

#[tokio::test]
async fn test_graceful_maker_exit_quotes_bbo_before_max_hold_taker_close() -> anyhow::Result<()> {
    let temp_dir = std::env::temp_dir().join(format!("arb_mt_graceful_{}", uuid::Uuid::new_v4()));
    let wal = WalManager::new(&temp_dir)?;
    let exec = Arc::new(DryRunExecutor::new());
    let mut cfg = base_config();
    cfg.max_hold_secs = 4;
    cfg.graceful_exit_window_secs = 2;
    cfg.min_exit_profit_bps = dec!(5.0);
    let mut engine = MakerTakerEngine::new(cfg, base_risk(), wal, exec.clone());
    engine.set_all_feeds_healthy(true);

    let now = unix_now_ns();
    push_quotes(&mut engine, &exec, dec!(99.99), dec!(100.00), dec!(100.28), dec!(100.30), now).await?;
    let ord = engine.active_bn_order().expect("Entry order").clone();

    engine
        .process_event(EngineEvent::BnOrderUpdate(BnOrderUpdate {
            symbol: "SKHYUSDT".into(),
            client_order_id: ord.client_order_id,
            order_id: 500,
            side: OrderSide::Sell,
            exec_type: "TRADE".into(),
            order_status: "FILLED".into(),
            last_filled_qty: dec!(0.1),
            cum_filled_qty: dec!(0.1),
            last_filled_px: dec!(100.29),
            avg_price: dec!(100.29),
            commission: Decimal::ZERO,
            commission_asset: "USDT".into(),
            is_maker: true,
            reduce_only: false,
            trade_id: 600,
            event_time_ms: 10,
        }))
        .await?;

    assert_eq!(engine.snapshot().pos_bn.net_qty, dec!(-0.1));
    assert_eq!(engine.snapshot().pos_hl.net_qty, dec!(0.1));

    // Before graceful exit window, non-reverted spread should NOT place exit quote
    push_quotes(
        &mut engine,
        &exec,
        dec!(99.99),
        dec!(100.00),
        dec!(100.28),
        dec!(100.30),
        now + 200_000_000,
    )
    .await?;
    assert!(engine.active_bn_order().is_none());

    // Enter final 2s graceful maker-exit window (still before 4s hard Taker close)
    tokio::time::sleep(tokio::time::Duration::from_millis(2100)).await;
    push_quotes(
        &mut engine,
        &exec,
        dec!(99.99),
        dec!(100.00),
        dec!(100.28),
        dec!(100.30),
        unix_now_ns(),
    )
    .await?;
    let exit_ord = engine
        .active_bn_order()
        .expect("Graceful BBO maker exit quote must be placed");
    assert_eq!(exit_ord.side, OrderSide::Buy);
    assert!(exit_ord.reduce_only);
    assert_eq!(exit_ord.price, dec!(100.29));

    let _ = std::fs::remove_dir_all(&temp_dir);
    Ok(())
}
