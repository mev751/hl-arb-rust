use arb_core::RiskConfig;
use arb_strategy::StrategyConfig;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub engine: EngineSettings,
    pub strategy: StrategySettings,
    pub risk: RiskSettings,
    pub venues: VenueSettings,
    #[serde(default)]
    pub web: WebSettings,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebSettings {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_web_bind")]
    pub bind: String,
}

fn default_web_bind() -> String {
    "127.0.0.1:8787".to_string()
}

impl Default for WebSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            bind: default_web_bind(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineSettings {
    pub dry_run: bool,
    pub wal_dir: String,
    pub log_level: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategySettings {
    pub symbol_hl: String,
    pub symbol_bn: String,
    pub entry_spread_bps: Decimal,
    pub exit_spread_bps: Decimal,
    pub order_chunk_qty: Decimal,
    #[serde(default)]
    pub order_chunk_notional_usd: Option<Decimal>,
    pub max_position_qty: Decimal,
    pub hl_slippage_bps: Decimal,
    pub hl_tick_size: Decimal,
    pub hl_step_size: Decimal,
    pub bn_step_size: Decimal,
    pub roundtrip_fees_bps: Decimal,
    #[serde(default = "default_execution_mode")]
    pub execution_mode: String,
    #[serde(default = "default_true")]
    pub adaptive_baseline: bool,
    #[serde(default = "default_ema_tau_secs")]
    pub ema_tau_secs: u64,
    #[serde(default = "default_adaptive_entry_delta_bps")]
    pub adaptive_entry_delta_bps: Decimal,
    #[serde(default = "default_adaptive_exit_delta_bps")]
    pub adaptive_exit_delta_bps: Decimal,
    #[serde(default = "default_reprice_cooldown_ms")]
    pub reprice_cooldown_ms: u64,
    #[serde(default = "default_max_quote_dist_ticks")]
    pub max_quote_dist_ticks: u32,
    #[serde(default = "default_extreme_jump_bps")]
    pub extreme_jump_bps: Decimal,
    #[serde(default = "default_hl_retry_slippages_bps")]
    pub hl_retry_slippages_bps: Vec<Decimal>,
    #[serde(default = "default_stale_quote_ms")]
    pub stale_quote_ms: u64,
    #[serde(default)]
    pub max_hold_secs: u64,
    #[serde(default = "default_true")]
    pub enable_reverse_arb: bool,
    #[serde(default = "default_reverse_entry_spread_bps")]
    pub reverse_entry_spread_bps: Decimal,
    #[serde(default = "default_reverse_exit_spread_bps")]
    pub reverse_exit_spread_bps: Decimal,
    #[serde(default = "default_adaptive_reverse_entry_delta_bps")]
    pub adaptive_reverse_entry_delta_bps: Decimal,
    #[serde(default = "default_adaptive_reverse_exit_delta_bps")]
    pub adaptive_reverse_exit_delta_bps: Decimal,
    #[serde(default)]
    pub blackout_windows_utc: Vec<String>,
    #[serde(default)]
    pub bn_tick_size: Option<Decimal>,
    #[serde(default)]
    pub jump_cooldown_ms: u64,
    #[serde(default = "default_reprice_threshold_ticks")]
    pub reprice_threshold_ticks: u32,
    #[serde(default)]
    pub min_exit_profit_bps: Decimal,
    #[serde(default = "default_hl_extreme_jump_bps")]
    pub hl_extreme_jump_bps: Decimal,
    #[serde(default = "default_min_hl_depth_multiplier")]
    pub min_hl_depth_multiplier: Decimal,
    #[serde(default = "default_max_entry_spread_dev_bps")]
    pub max_entry_spread_dev_bps: Decimal,
    #[serde(default = "default_graceful_exit_window_secs")]
    pub graceful_exit_window_secs: u64,
    #[serde(default)]
    pub block_weekends_utc: bool,
}

fn default_execution_mode() -> String {
    "bn_maker_hl_taker".to_string()
}

fn default_true() -> bool {
    true
}

fn default_reverse_entry_spread_bps() -> Decimal {
    Decimal::new(50, 1)
}

fn default_reverse_exit_spread_bps() -> Decimal {
    Decimal::new(180, 1)
}

fn default_adaptive_reverse_entry_delta_bps() -> Decimal {
    Decimal::new(140, 1)
}

fn default_adaptive_reverse_exit_delta_bps() -> Decimal {
    Decimal::new(10, 1)
}

fn default_ema_tau_secs() -> u64 {
    7200
}

fn default_adaptive_entry_delta_bps() -> Decimal {
    Decimal::new(50, 1)
}

fn default_adaptive_exit_delta_bps() -> Decimal {
    Decimal::new(40, 1)
}

fn default_reprice_cooldown_ms() -> u64 {
    150
}

fn default_max_quote_dist_ticks() -> u32 {
    3
}

fn default_extreme_jump_bps() -> Decimal {
    Decimal::new(120, 1)
}

fn default_hl_retry_slippages_bps() -> Vec<Decimal> {
    vec![
        Decimal::new(100, 1),
        Decimal::new(250, 1),
        Decimal::new(500, 1),
    ]
}

fn default_stale_quote_ms() -> u64 {
    2000
}

fn default_reprice_threshold_ticks() -> u32 {
    1
}

fn default_hl_extreme_jump_bps() -> Decimal {
    Decimal::new(50, 1)
}

fn default_min_hl_depth_multiplier() -> Decimal {
    Decimal::ONE
}

fn default_max_entry_spread_dev_bps() -> Decimal {
    Decimal::new(350, 1)
}

fn default_graceful_exit_window_secs() -> u64 {
    600
}

impl StrategySettings {
    pub fn to_strategy_config(&self) -> StrategyConfig {
        StrategyConfig {
            symbol_hl: self.symbol_hl.clone(),
            symbol_bn: self.symbol_bn.clone(),
            entry_spread_bps: self.entry_spread_bps,
            exit_spread_bps: self.exit_spread_bps,
            order_chunk_qty: self.order_chunk_qty,
            order_chunk_notional_usd: self.order_chunk_notional_usd,
            max_position_qty: self.max_position_qty,
            hl_slippage_bps: self.hl_slippage_bps,
            hl_tick_size: self.hl_tick_size,
            hl_step_size: self.hl_step_size,
            bn_step_size: self.bn_step_size,
            roundtrip_fees_bps: self.roundtrip_fees_bps,
            execution_mode: self.execution_mode.clone(),
            adaptive_baseline: self.adaptive_baseline,
            ema_tau_secs: self.ema_tau_secs,
            adaptive_entry_delta_bps: self.adaptive_entry_delta_bps,
            adaptive_exit_delta_bps: self.adaptive_exit_delta_bps,
            reprice_cooldown_ms: self.reprice_cooldown_ms,
            max_quote_dist_ticks: self.max_quote_dist_ticks,
            extreme_jump_bps: self.extreme_jump_bps,
            hl_retry_slippages_bps: self.hl_retry_slippages_bps.clone(),
            stale_quote_ms: self.stale_quote_ms,
            max_hold_secs: self.max_hold_secs,
            enable_reverse_arb: self.enable_reverse_arb,
            reverse_entry_spread_bps: self.reverse_entry_spread_bps,
            reverse_exit_spread_bps: self.reverse_exit_spread_bps,
            adaptive_reverse_entry_delta_bps: self.adaptive_reverse_entry_delta_bps,
            adaptive_reverse_exit_delta_bps: self.adaptive_reverse_exit_delta_bps,
            blackout_windows_utc: self.blackout_windows_utc.clone(),
            bn_tick_size: self.bn_tick_size,
            jump_cooldown_ms: self.jump_cooldown_ms,
            reprice_threshold_ticks: self.reprice_threshold_ticks,
            min_exit_profit_bps: self.min_exit_profit_bps,
            hl_extreme_jump_bps: self.hl_extreme_jump_bps,
            min_hl_depth_multiplier: self.min_hl_depth_multiplier,
            max_entry_spread_dev_bps: self.max_entry_spread_dev_bps,
            graceful_exit_window_secs: self.graceful_exit_window_secs,
            block_weekends_utc: self.block_weekends_utc,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskSettings {
    pub max_position_qty: Decimal,
    pub max_order_chunk_qty: Decimal,
    pub max_unhedged_qty: Decimal,
    pub max_drawdown_usdt: Decimal,
    pub max_consecutive_failures: u32,
    pub cooldown_ms: u64,
}

impl RiskSettings {
    pub fn to_risk_config(&self) -> RiskConfig {
        RiskConfig {
            max_position_qty: self.max_position_qty,
            max_order_chunk_qty: self.max_order_chunk_qty,
            max_unhedged_qty: self.max_unhedged_qty,
            max_drawdown_usdt: self.max_drawdown_usdt,
            max_consecutive_failures: self.max_consecutive_failures,
            cooldown_ms: self.cooldown_ms,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VenueSettings {
    pub binance: BinanceVenueConfig,
    pub hyperliquid: HyperliquidVenueConfig,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct BinanceVenueConfig {
    pub api_key: String,
    pub api_secret: String,
    pub rest_url: String,
    pub ws_url: String,
    #[serde(default = "default_bn_ws_api_url")]
    pub ws_api_url: String,
}

fn default_bn_ws_api_url() -> String {
    "wss://ws-fapi.binance.com/ws-fapi/v1".to_string()
}

fn mask_key(k: &str) -> String {
    let trimmed = k.trim();
    if trimmed.len() <= 8 {
        "[REDACTED]".to_string()
    } else {
        format!("{}...{}", &trimmed[..4], &trimmed[trimmed.len() - 4..])
    }
}

impl std::fmt::Debug for BinanceVenueConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BinanceVenueConfig")
            .field("api_key", &mask_key(&self.api_key))
            .field("api_secret", &"[REDACTED]")
            .field("rest_url", &self.rest_url)
            .field("ws_url", &self.ws_url)
            .field("ws_api_url", &self.ws_api_url)
            .finish()
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct HyperliquidVenueConfig {
    pub private_key: String,
    pub wallet_address: String,
    pub rest_url: String,
    pub ws_url: String,
    pub is_mainnet: bool,
}

impl std::fmt::Debug for HyperliquidVenueConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HyperliquidVenueConfig")
            .field("private_key", &"[REDACTED]")
            .field("wallet_address", &self.wallet_address)
            .field("rest_url", &self.rest_url)
            .field("ws_url", &self.ws_url)
            .field("is_mainnet", &self.is_mainnet)
            .finish()
    }
}

impl AppConfig {
    pub fn from_file<P: AsRef<Path>>(path: P) -> anyhow::Result<Self> {
        load_dotenv();
        let content = std::fs::read_to_string(path)?;
        let mut config: AppConfig = toml::from_str(&content)?;
        config.resolve_env_overrides();
        Ok(config)
    }

    pub fn resolve_env_overrides(&mut self) {
        resolve_field(&mut self.venues.hyperliquid.private_key, &["HL_PRIVATE_KEY", "ENV_HL_PRIVATE_KEY", "HYPERLIQUID_PRIVATE_KEY"]);
        resolve_field(&mut self.venues.hyperliquid.wallet_address, &["HL_WALLET_ADDRESS", "ENV_HL_WALLET_ADDRESS", "HYPERLIQUID_WALLET_ADDRESS"]);
        resolve_field(&mut self.venues.binance.api_key, &["BINANCE_API_KEY", "ENV_BINANCE_API_KEY"]);
        resolve_field(&mut self.venues.binance.api_secret, &["BINANCE_API_SECRET", "ENV_BINANCE_API_SECRET"]);
    }
}

fn resolve_field(field: &mut String, fallback_env_names: &[&str]) {
    let trimmed = field.trim();
    // 1. Check if format is ${VAR} or $VAR
    if let Some(var_name) = trimmed.strip_prefix("${").and_then(|s| s.strip_suffix('}')) {
        if let Ok(val) = std::env::var(var_name) {
            *field = val;
            return;
        }
    } else if let Some(var_name) = trimmed.strip_prefix('$') {
        if let Ok(val) = std::env::var(var_name) {
            *field = val;
            return;
        }
    } else if trimmed.starts_with("ENV_") {
        if let Ok(val) = std::env::var(trimmed) {
            *field = val;
            return;
        }
        if let Some(stripped) = trimmed.strip_prefix("ENV_") {
            if let Ok(val) = std::env::var(stripped) {
                *field = val;
                return;
            }
        }
    }

    // 2. Check fallback standard env names
    for &name in fallback_env_names {
        if let Ok(val) = std::env::var(name) {
            if !val.trim().is_empty() {
                *field = val;
                return;
            }
        }
    }
}

/// Automatically loads KEY=VALUE pairs from a local .env file if present
pub fn load_dotenv() {
    let dotenv_paths = [".env", "config/.env", "../.env"];
    for p in &dotenv_paths {
        if let Ok(content) = std::fs::read_to_string(p) {
            for line in content.lines() {
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }
                if let Some((k, v)) = line.split_once('=') {
                    let key = k.trim();
                    let val = v.trim().trim_matches('"').trim_matches('\'');
                    if !key.is_empty() && std::env::var(key).is_err() {
                        std::env::set_var(key, val);
                    }
                }
            }
            break;
        }
    }
}
