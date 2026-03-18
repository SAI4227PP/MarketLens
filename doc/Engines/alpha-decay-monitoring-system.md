# Alpha Decay Monitoring System

## Purpose
Detect when previously strong strategies degrade in live-like performance and automatically provide controls for allocation reduction or disablement.

This system is designed to sit after strategy discovery/selection and before final portfolio deployment.

## Placement In Architecture
```text
Alpha Lab
  -> Strategy Registry (alpha_strategies, strategy_metrics, strategy_returns)
  -> Meta Strategy Optimizer
  -> Alpha Decay Monitor
  -> Portfolio Optimizer
  -> Signal Engine
```

## Data Sources
- `alpha_strategies` (research snapshot: sharpe/drawdown/research_score)
- `strategy_metrics` (research diagnostics: capacity/alpha_decay/turnover)
- `strategy_returns` (daily returns used for rolling live diagnostics)

## API
Endpoint:
```http
GET /v1/research/strategy-health
```

Common query parameters:
- `run_id` optional strategy run filter
- `candidate_pool` default `200`
- `lookback_days` default `252`
- `persist` default `true`

Example:
```http
GET /v1/research/strategy-health?run_id=alphalab_genetic_20260309_120000&candidate_pool=200&lookback_days=252&persist=true
```

Sample response:
```json
{
  "source": "strategy_health",
  "database": "marketlens",
  "run_id": "alphalab_genetic_20260309_120000",
  "lookback_days": 252,
  "evaluated": 3,
  "persisted": true,
  "healthy": 1,
  "degrading": 1,
  "disabled": 1,
  "disable_policy": "score<0.4 OR sharpe_90<-0.5 OR drawdown_ratio>2.0",
  "rows": [
    {
      "strategy_id": "alphalab_genetic_20260309_120000_007",
      "run_id": "alphalab_genetic_20260309_120000",
      "rolling_sharpe_30": -0.48,
      "rolling_sharpe_60": -0.31,
      "rolling_sharpe_90": -0.62,
      "rolling_sharpe_180": -0.22,
      "research_score": 1.14,
      "research_sharpe": 2.03,
      "research_max_drawdown": 0.09,
      "research_capacity": 0.64,
      "research_alpha_decay": 0.11,
      "research_turnover": 0.03,
      "live_drawdown": -0.27,
      "drawdown_ratio": 3.0,
      "sharpe_ratio": -0.31,
      "decay_slope": -0.012,
      "decay_score": 0.19,
      "health_status": "disabled",
      "status_reason": "disabled: rolling_sharpe_90 below -0.5",
      "allocation_multiplier": 0.0
    },
    {
      "strategy_id": "alphalab_genetic_20260309_120000_004",
      "run_id": "alphalab_genetic_20260309_120000",
      "rolling_sharpe_30": 0.22,
      "rolling_sharpe_60": 0.05,
      "rolling_sharpe_90": 0.17,
      "rolling_sharpe_180": 0.41,
      "research_score": 1.02,
      "research_sharpe": 1.61,
      "research_max_drawdown": 0.12,
      "research_capacity": 0.58,
      "research_alpha_decay": 0.16,
      "research_turnover": 0.04,
      "live_drawdown": -0.14,
      "drawdown_ratio": 1.17,
      "sharpe_ratio": 0.11,
      "decay_slope": -0.003,
      "decay_score": 0.52,
      "health_status": "degrading",
      "status_reason": "degrading: live/research sharpe ratio below 0.3",
      "allocation_multiplier": 0.52
    },
    {
      "strategy_id": "alphalab_genetic_20260309_120000_001",
      "run_id": "alphalab_genetic_20260309_120000",
      "rolling_sharpe_30": 1.02,
      "rolling_sharpe_60": 0.94,
      "rolling_sharpe_90": 0.88,
      "rolling_sharpe_180": 0.76,
      "research_score": 1.31,
      "research_sharpe": 1.74,
      "research_max_drawdown": 0.11,
      "research_capacity": 0.71,
      "research_alpha_decay": 0.08,
      "research_turnover": 0.02,
      "live_drawdown": -0.09,
      "drawdown_ratio": 0.82,
      "sharpe_ratio": 0.51,
      "decay_slope": 0.002,
      "decay_score": 0.79,
      "health_status": "healthy",
      "status_reason": "healthy: within risk thresholds",
      "allocation_multiplier": 1.0
    }
  ]
}
```

## Health Metrics
Per strategy, the monitor computes:
- `rolling_sharpe_30`, `rolling_sharpe_60`, `rolling_sharpe_90`, `rolling_sharpe_180`
- `live_drawdown`
- `drawdown_ratio` = `abs(live_drawdown) / abs(research_max_drawdown)`
- `sharpe_ratio` = `rolling_sharpe_90 / research_sharpe`
- `decay_slope` (trend of rolling sharpe)
- `decay_score` (normalized composite score)

Also surfaced from Alpha Lab research context:
- `research_score`
- `research_sharpe`
- `research_max_drawdown`
- `research_capacity`
- `research_alpha_decay`
- `research_turnover`

## Classification Policy
Base score bands:
- `decay_score > 0.7` -> `healthy`
- `0.4 <= decay_score <= 0.7` -> `degrading`
- `decay_score < 0.4` -> `disabled`

Hard risk overrides:
- `rolling_sharpe_90 < -0.5` -> `disabled`
- `drawdown_ratio > 2.0` -> `disabled`
- if currently healthy and (`rolling_sharpe_60 < 0` or `sharpe_ratio < 0.3`) -> `degrading`

Action field:
- `allocation_multiplier`
  - `1.0` for healthy
  - scaled (`0.3..0.8`) for degrading
  - `0.0` for disabled

Debug field:
- `status_reason` explains the rule that triggered current status.

## Persistence
When `persist=true`, snapshots are written to:
- `strategy_health`

Schema highlights:
- identity: `strategy_id`, `run_id`
- rolling metrics: `rolling_sharpe_30/60/90/180`
- diagnostics: `research_sharpe`, `live_drawdown`, `drawdown_ratio`, `sharpe_ratio`, `decay_slope`, `decay_score`
- decision: `health_status`, `allocation_multiplier`
- timestamp: `updated_at`

## Operational Usage
Typical control loop:
1. Run `/v1/research/strategy-health?persist=true` to refresh latest decay state.
2. Run `/v1/research/meta-strategy/optimize?apply_health=true` (default is true).
3. Consume optimizer `weights` (already health-adjusted) and `disabled_strategies`.
4. Send adjusted weights to portfolio optimizer and execution layer.
5. Run `/v1/portfolio/risk` with Risk Guard limits before final signal deployment.

## Engine Integration
- `meta_strategy`: reads latest `strategy_health` and auto-applies `allocation_multiplier`.
- `alpha_engine`: receives only effective strategy exposures from meta-strategy output.
- `risk_guard`: enforces portfolio risk limits after decay-adjusted allocation.

## Notes
- Alpha Lab scoring is research-time quality control.
- Alpha Decay Monitor is post-research live-risk control.
- They are complementary and should run together in production.
