"""Append-only paper forward validation ledger for frozen Guanchao quant rules.

Enforces the frozen protocol recorded in `data/research.sqlite` without modifying
`tools/quant_engine.py` or `tools/splits.py`:
- Primary validation: `Q003_NAIVE_MA40_CAP` v3 (`Naive-MA40-Cap`)
- Shadow observations: `Q001_TREND_CAP_SHIELD` v4 (`Trend-Cap-Shield`) and
  `Q002_TREND_CAP_HUNTER_SHADOW` v4 (`Trend-Cap-Hunter`)

Protocol rules:
1. Verify live `source_sha256` & `protocol_sha256` against `data/research.sqlite` before every action.
2. Zero extra real capital; standardized `10,000.0` paper equity per `(strategy_id, code)` slot.
3. Strict after-close ordering: pre-placed orders for `target_day` are computed exclusively from
   completed bars `<= signal_day` (`bars[-1] == signal_day`) and appended with timestamp + SHA-256.
4. Immutable ledger via `tools.journal.protect()` triggers (no UPDATE / DELETE / key overwrite).
5. Completion gate: `active_days >= 120`, `ma40_cross_down_count >= 1`, `ma40_cross_up_count >= 1`.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import sqlite3
from contextlib import closing
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Mapping, Sequence

from etf_monitor.calendar import CalendarUnavailable, official_days
from etf_monitor.core import local_now
from etf_monitor.quotes import SecurityMeta, classify_security
from tools.journal import protect
from tools.paper_daily import complete_daily, read_channel
from tools import paper_forward_benchmark as benchmark
from tools.paper_forward_integrity import (
    CLOSE_CUTOFF_HHMM,
    EXIT_BLOCKED,
    EXIT_COMPLETE,
    EXIT_WAITING,
    RULE_REQUIRES_LAGGED_SHARES,
    WATCHDOG_EVENING_DEADLINE_HHMM,
    AlertNotifier,
    ExpectedKey,
    LogOnlyNotifier,
    MarketSnapshot,
    ReconciliationReport,
    SingleWriterLock,
    WriterLockBusyError,
    atomic_write_json,
    compute_next_retry_at,
    compute_snapshot_digest,
    dispatch_dedup_alert,
    ensure_shanghai,
    expected_due_day,
    is_official_session,
    next_official_session,
    open_sessions_between,
    parse_shanghai_timestamp,
    plan_witness_deadline,
    previous_official_session,
    remediation_deadline,
    sanitize_public_text,
)
from tools.paper_forward_leaderboard import build_batch_leaderboard
from tools.paper_forward_strategies import (
    EXTENSION_RULES,
    PlanConflict,
    RotationDataGap,
    compute_q004_plan,
    compute_q005_plans,
    evaluate_strategy_completion,
    extension_protocol_bundle,
    freeze_extension_rules_to_research_db,
    settle_q004_session,
    settle_q005_sessions,
    verify_extension_protocol,
    witnessed_orders,
)
from tools.quant_engine import (
    ASharePolicyContext,
    ExecutionConfig,
    FastMultiSourceFeed,
    NAIVE_RULE_VERSION,
    STANDARD_BENCHMARK_CASH,
    TREND_RULE_VERSION,
    WARMUP_BARS,
    _bar_price_limits,
    _lagged_etf_flow_confirmed,
    _try_limit_buy,
    _try_limit_sell,
    _try_open_buy,
    _try_open_sell,
    _try_stop_sell,
    calc_trade_fee,
    freeze_protocol_to_research_db,
    full_protocol_bundle,
    load_ashare_policy_context,
    load_readonly_history,
    round_tick,
)
from tools.splits import OhlcvBar

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_LEDGER_DB = ROOT / "data/paper_forward.sqlite"
DEFAULT_RESEARCH_DB = ROOT / "data/research.sqlite"
DEFAULT_HISTORY_DB = ROOT / "data/history.sqlite"
DEFAULT_CODES = ("588170", "512480", "515980", "562500", "510300")
MIN_FORWARD_DAYS = 120

FROZEN_RULES: tuple[tuple[str, int, str, str], ...] = (
    ("Q003_NAIVE_MA40_CAP", NAIVE_RULE_VERSION, "primary_paper_forward", "Naive-MA40-Cap"),
    ("Q001_TREND_CAP_SHIELD", TREND_RULE_VERSION, "shadow_paper_forward", "Trend-Cap-Shield"),
    ("Q002_TREND_CAP_HUNTER_SHADOW", TREND_RULE_VERSION, "shadow_paper_forward", "Trend-Cap-Hunter"),
)
ALL_REGISTERED_RULES: tuple[tuple[str, int, str, str], ...] = FROZEN_RULES + EXTENSION_RULES
LEGACY_KEY_GLOB = "[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]:*"


@dataclass(frozen=True)
class BatchRuleSpec:
    strategy_id: str
    rule_version: int
    role: str
    label: str
    start_day: str
    end_day: str | None = None
    protocol_sha256: str = ""

    def active_on(self, day: str) -> bool:
        if day < self.start_day:
            return False
        if self.end_day is not None and day > self.end_day:
            return False
        return True

    def to_dict(self) -> dict[str, object]:
        return {
            "strategy_id": self.strategy_id,
            "rule_version": self.rule_version,
            "role": self.role,
            "label": self.label,
            "start_day": self.start_day,
            "end_day": self.end_day,
            "protocol_sha256": self.protocol_sha256,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, object]) -> "BatchRuleSpec":
        end_raw = raw.get("end_day")
        return cls(
            strategy_id=str(raw["strategy_id"]),
            rule_version=int(raw["rule_version"]),
            role=str(raw.get("role", "")),
            label=str(raw.get("label", raw["strategy_id"])),
            start_day=str(raw["start_day"]),
            end_day=None if end_raw in (None, "") else str(end_raw),
            protocol_sha256=str(raw.get("protocol_sha256", "")),
        )


@dataclass(frozen=True)
class BatchManifest:
    batch_id: str
    started_day: str
    is_legacy_key_format: bool
    rules: tuple[BatchRuleSpec, ...]
    codes: tuple[str, ...]
    seed_cash: float
    min_days: int
    created_at: str

    def expected_keys_for_day(self, target_day: str) -> list[ExpectedKey]:
        keys: list[ExpectedKey] = []
        for code in sorted(self.codes):
            for r in sorted(self.rules, key=lambda x: (x.strategy_id, x.rule_version)):
                if r.active_on(target_day):
                    keys.append(
                        ExpectedKey(
                            batch_id=self.batch_id,
                            strategy_id=r.strategy_id,
                            rule_version=r.rule_version,
                            code=code,
                            target_day=target_day,
                        )
                    )
        return keys

    def rule_map(self) -> dict[str, BatchRuleSpec]:
        return {r.strategy_id: r for r in self.rules}


@dataclass(frozen=True)
class StrategyState:
    strategy_id: str
    rule_version: int
    role: str
    code: str
    as_of_day: str
    cash: float
    core_shares: int
    core_cost_yuan: float
    core_buy_day: str
    core_peak: float
    tactical_tranches: tuple[dict, ...]
    used_tiers: tuple[int, ...]
    active_days: int
    exposed_days: int
    peak_equity: float
    max_drawdown_pct: float
    prev_above_ma40: bool | None
    ma40_cross_down_count: int
    ma40_cross_up_count: int
    trade_count: int
    total_fees: float
    positive_wins: tuple[float, ...]
    extra_meta_json: str = "{}"

    def total_shares(self) -> int:
        return self.core_shares + sum(int(t["shares"]) for t in self.tactical_tranches)

    def equity_at(self, price: float) -> float:
        return round(self.cash + self.total_shares() * price, 6)

    def extra_meta_dict(self) -> dict[str, object]:
        if not self.extra_meta_json or self.extra_meta_json == "{}":
            return {}
        raw = json.loads(self.extra_meta_json)
        return raw if isinstance(raw, dict) else {}

    def to_json(self) -> str:
        payload: dict[str, object] = {
            "core_cost_yuan": self.core_cost_yuan,
            "core_buy_day": self.core_buy_day,
            "core_peak": self.core_peak,
            "tactical_tranches": list(self.tactical_tranches),
            "used_tiers": list(self.used_tiers),
            "positive_wins": list(self.positive_wins),
        }
        meta = self.extra_meta_dict()
        if meta:
            payload.update(meta)
        return json.dumps(payload, sort_keys=True, ensure_ascii=False)


def verify_frozen_protocol(research_db: Path = DEFAULT_RESEARCH_DB) -> dict[str, str]:
    """Fail closed if live `quant_engine.py` / `splits.py` drift from `research.sqlite` frozen rules."""
    if not research_db.is_file():
        raise RuntimeError(f"未找到冻结规则库: {research_db}")
    bundle = full_protocol_bundle()
    live_proto = str(bundle["protocol_sha256"])
    live_src = str(bundle["definition"]["source_sha256"])  # type: ignore[index]

    uri = research_db.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        for rule_id, ver, role, _label in FROZEN_RULES:
            row = db.execute(
                "SELECT definition FROM rules WHERE id=? AND version=?", (rule_id, ver)
            ).fetchone()
            if row is None:
                raise RuntimeError(f"规则库缺失冻结规则 {rule_id} v{ver}")
            defn = json.loads(row[0])
            if defn.get("protocol_sha256") != live_proto or defn.get("source_sha256") != live_src:
                raise RuntimeError(
                    f"冻结哈希漂移: {rule_id} v{ver} "
                    f"(db={str(defn.get('protocol_sha256',''))[:12]} vs live={live_proto[:12]})"
                )
            if defn.get("role") != role:
                raise RuntimeError(f"冻结角色不匹配: {rule_id} v{ver} db={defn.get('role')} vs expected={role}")

    return {"protocol_sha256": live_proto, "source_sha256": live_src}


def init_ledger_schema(db: sqlite3.Connection) -> None:
    db.execute(
        """CREATE TABLE IF NOT EXISTS forward_runs(
            run_id TEXT PRIMARY KEY,
            started_at TEXT NOT NULL,
            protocol_sha256 TEXT NOT NULL,
            source_sha256 TEXT NOT NULL,
            codes_json TEXT NOT NULL,
            seed_cash REAL NOT NULL,
            min_days INTEGER NOT NULL,
            note TEXT NOT NULL
        )"""
    )
    db.execute(
        """CREATE TABLE IF NOT EXISTS forward_states(
            state_key TEXT PRIMARY KEY,
            as_of_day TEXT NOT NULL,
            strategy_id TEXT NOT NULL,
            rule_version INTEGER NOT NULL,
            role TEXT NOT NULL,
            code TEXT NOT NULL,
            cash REAL NOT NULL,
            core_shares INTEGER NOT NULL,
            equity REAL NOT NULL,
            active_days INTEGER NOT NULL,
            exposed_days INTEGER NOT NULL,
            peak_equity REAL NOT NULL,
            max_drawdown_pct REAL NOT NULL,
            prev_above_ma40 INTEGER,
            ma40_cross_down_count INTEGER NOT NULL,
            ma40_cross_up_count INTEGER NOT NULL,
            trade_count INTEGER NOT NULL,
            total_fees REAL NOT NULL,
            extra_json TEXT NOT NULL,
            recorded_at TEXT NOT NULL
        )"""
    )
    db.execute(
        """CREATE TABLE IF NOT EXISTS forward_plans(
            plan_key TEXT PRIMARY KEY,
            signal_day TEXT NOT NULL,
            target_day TEXT NOT NULL,
            strategy_id TEXT NOT NULL,
            rule_version INTEGER NOT NULL,
            code TEXT NOT NULL,
            protocol_sha256 TEXT NOT NULL,
            signal_close REAL NOT NULL,
            ma20 REAL NOT NULL,
            ma40 REAL NOT NULL,
            atr_pct REAL NOT NULL,
            macro_shield INTEGER NOT NULL,
            macro_label TEXT NOT NULL,
            etf_flow_ok INTEGER NOT NULL,
            orders_json TEXT NOT NULL,
            summary TEXT NOT NULL,
            plan_digest TEXT NOT NULL,
            created_at TEXT NOT NULL
        )"""
    )
    db.execute(
        """CREATE TABLE IF NOT EXISTS forward_settlements(
            settle_key TEXT PRIMARY KEY,
            signal_day TEXT NOT NULL,
            target_day TEXT NOT NULL,
            strategy_id TEXT NOT NULL,
            rule_version INTEGER NOT NULL,
            code TEXT NOT NULL,
            protocol_sha256 TEXT NOT NULL,
            bar_open REAL NOT NULL,
            bar_high REAL NOT NULL,
            bar_low REAL NOT NULL,
            bar_close REAL NOT NULL,
            bar_shares REAL,
            fills_json TEXT NOT NULL,
            fill_count INTEGER NOT NULL,
            day_fees REAL NOT NULL,
            end_equity REAL NOT NULL,
            day_return_pct REAL NOT NULL,
            ma40_cross_event TEXT NOT NULL,
            settled_at TEXT NOT NULL
        )"""
    )
    # P0 additive append-only audit/manifest tables (backward-compatible with existing DBs)
    db.execute(
        """CREATE TABLE IF NOT EXISTS forward_batches(
            batch_id TEXT PRIMARY KEY,
            started_day TEXT NOT NULL,
            is_legacy_key_format INTEGER NOT NULL,
            rules_json TEXT NOT NULL,
            codes_json TEXT NOT NULL,
            seed_cash REAL NOT NULL,
            min_days INTEGER NOT NULL,
            created_at TEXT NOT NULL
        )"""
    )
    db.execute(
        """CREATE TABLE IF NOT EXISTS forward_batch_events(
            event_id TEXT PRIMARY KEY,
            batch_id TEXT NOT NULL,
            event_type TEXT NOT NULL,
            effective_day TEXT NOT NULL,
            reason TEXT NOT NULL,
            details_json TEXT NOT NULL,
            created_at TEXT NOT NULL
        )"""
    )
    db.execute(
        """CREATE TABLE IF NOT EXISTS forward_market_snapshots(
            snapshot_id TEXT PRIMARY KEY,
            as_of_day TEXT NOT NULL,
            captured_at TEXT NOT NULL,
            source_summary TEXT NOT NULL,
            codes_json TEXT NOT NULL,
            policy_cutoff_day TEXT NOT NULL,
            shares_cutoff_day TEXT NOT NULL,
            bars_digest TEXT NOT NULL,
            metadata_json TEXT NOT NULL
        )"""
    )
    db.execute(
        """CREATE TABLE IF NOT EXISTS forward_reconciliations(
            reconcile_id TEXT PRIMARY KEY,
            checked_at TEXT NOT NULL,
            batch_id TEXT NOT NULL,
            due_day TEXT NOT NULL,
            status TEXT NOT NULL,
            exit_code INTEGER NOT NULL,
            expected_count INTEGER NOT NULL,
            settled_count INTEGER NOT NULL,
            trade_fill_count INTEGER NOT NULL,
            next_plan_expected INTEGER NOT NULL,
            next_plan_actual INTEGER NOT NULL,
            latest_complete_day TEXT NOT NULL,
            snapshot_id TEXT NOT NULL,
            issues_json TEXT NOT NULL,
            next_retry_at TEXT NOT NULL,
            retry_count INTEGER NOT NULL
        )"""
    )
    db.execute(
        """CREATE TABLE IF NOT EXISTS forward_alerts(
            alert_id TEXT PRIMARY KEY,
            incident_key TEXT NOT NULL,
            event_kind TEXT NOT NULL,
            severity TEXT NOT NULL,
            channel TEXT NOT NULL,
            delivered INTEGER NOT NULL,
            summary TEXT NOT NULL,
            created_at TEXT NOT NULL,
            UNIQUE(incident_key, event_kind)
        )"""
    )
    for tbl, col in (
        ("forward_runs", "run_id"),
        ("forward_states", "state_key"),
        ("forward_plans", "plan_key"),
        ("forward_settlements", "settle_key"),
        ("forward_batches", "batch_id"),
        ("forward_batch_events", "event_id"),
        ("forward_market_snapshots", "snapshot_id"),
        ("forward_reconciliations", "reconcile_id"),
        ("forward_alerts", "alert_id"),
    ):
        protect(db, tbl, col)
    _ensure_legacy_batch_registered(db)


def verify_protocols_for_rules(
    research_db: Path,
    rule_ids: Sequence[str],
) -> tuple[dict[str, str], dict[str, str]]:
    """Verify frozen core rules (always) and extension rules (when requested); return (core_hashes, proto_by_rule)."""
    core_hashes = verify_frozen_protocol(research_db)
    proto_by_rule = {sid: core_hashes["protocol_sha256"] for sid, _v, _r, _l in FROZEN_RULES}
    ext_ids = {sid for sid, _v, _r, _l in EXTENSION_RULES}
    if any(rid in ext_ids for rid in rule_ids):
        ext_hashes = verify_extension_protocol(research_db)
        for sid in ext_ids:
            proto_by_rule[sid] = ext_hashes["protocol_sha256"]
    return core_hashes, proto_by_rule


def _rule_label_lookup(strategy_id: str) -> str:
    for sid, _v, _r, label in ALL_REGISTERED_RULES:
        if sid == strategy_id:
            return label
    return strategy_id


def _ensure_legacy_batch_registered(db: sqlite3.Connection) -> None:
    """Non-destructively migrate an existing pre-P0 ledger by registering its active batch manifest."""
    if db.execute("SELECT 1 FROM forward_batches WHERE is_legacy_key_format=1").fetchone():
        return
    run_row = db.execute(
        "SELECT run_id, started_at, protocol_sha256, codes_json, seed_cash, min_days FROM forward_runs ORDER BY started_at ASC LIMIT 1"
    ).fetchone()
    if run_row is None:
        return
    run_id, started_at, proto_sha, codes_json, seed_cash, min_days = run_row
    min_day_row = db.execute("SELECT MIN(as_of_day) FROM forward_states WHERE state_key GLOB ?", (LEGACY_KEY_GLOB,)).fetchone()
    started_day = str(min_day_row[0]) if min_day_row and min_day_row[0] else ""
    if not started_day:
        return
    first_due = next_official_session(started_day)
    state_rules = db.execute(
        """SELECT DISTINCT strategy_id, rule_version, role
           FROM forward_states
           WHERE as_of_day=? AND state_key GLOB ?
           ORDER BY strategy_id ASC, rule_version ASC""",
        (started_day, LEGACY_KEY_GLOB),
    ).fetchall()
    rules = [
        BatchRuleSpec(
            strategy_id=str(sid),
            rule_version=int(ver),
            role=str(role),
            label=_rule_label_lookup(str(sid)),
            start_day=first_due,
            end_day=None,
            protocol_sha256=str(proto_sha),
        ).to_dict()
        for sid, ver, role in state_rules
    ]
    db.execute(
        """INSERT INTO forward_batches(
            batch_id, started_day, is_legacy_key_format, rules_json, codes_json, seed_cash, min_days, created_at
        ) VALUES(?,?,?,?,?,?,?,?)""",
        (
            str(run_id),
            started_day,
            1,
            json.dumps(rules, ensure_ascii=False, sort_keys=True),
            str(codes_json),
            float(seed_cash),
            int(min_days),
            str(started_at),
        ),
    )


def _load_active_batch(db: sqlite3.Connection, batch_id: str | None = None) -> BatchManifest | None:
    if batch_id:
        row = db.execute(
            """SELECT batch_id, started_day, is_legacy_key_format, rules_json, codes_json, seed_cash, min_days, created_at
               FROM forward_batches WHERE batch_id=?""",
            (batch_id,),
        ).fetchone()
    else:
        row = db.execute(
            """SELECT batch_id, started_day, is_legacy_key_format, rules_json, codes_json, seed_cash, min_days, created_at
               FROM forward_batches ORDER BY is_legacy_key_format DESC, created_at ASC LIMIT 1"""
        ).fetchone()
    if row is None:
        return None
    rules_raw = json.loads(row[3])
    codes_raw = json.loads(row[4])
    return BatchManifest(
        batch_id=str(row[0]),
        started_day=str(row[1]),
        is_legacy_key_format=bool(row[2]),
        rules=tuple(BatchRuleSpec.from_dict(r) for r in rules_raw),
        codes=tuple(str(c) for c in codes_raw),
        seed_cash=float(row[5]),
        min_days=int(row[6]),
        created_at=str(row[7]),
    )


def _load_all_batches(db: sqlite3.Connection) -> list[BatchManifest]:
    rows = db.execute(
        """SELECT batch_id, started_day, is_legacy_key_format, rules_json, codes_json, seed_cash, min_days, created_at
           FROM forward_batches ORDER BY is_legacy_key_format DESC, created_at ASC"""
    ).fetchall()
    out: list[BatchManifest] = []
    for row in rows:
        out.append(
            BatchManifest(
                batch_id=str(row[0]),
                started_day=str(row[1]),
                is_legacy_key_format=bool(row[2]),
                rules=tuple(BatchRuleSpec.from_dict(r) for r in json.loads(row[3])),
                codes=tuple(str(c) for c in json.loads(row[4])),
                seed_cash=float(row[5]),
                min_days=int(row[6]),
                created_at=str(row[7]),
            )
        )
    return out


def _compute_indicators(bars: Sequence[OhlcvBar]) -> dict[str, float]:
    """Compute strictly backward-looking indicators from completed `bars` ending at `signal_day`."""
    if len(bars) < WARMUP_BARS + 1:
        raise ValueError(f"至少需要 {WARMUP_BARS + 1} 根已收盘日线，当前仅 {len(bars)} 根")
    prev_closes = [b.close for b in bars[-40:]]
    ma20 = sum(prev_closes[-20:]) / 20.0
    ma40 = sum(prev_closes) / 40.0
    ma20_prev = sum(b.close for b in bars[-21:-1]) / 20.0
    trs = [
        max(
            bars[k].high - bars[k].low,
            abs(bars[k].high - bars[k - 1].close),
            abs(bars[k].low - bars[k - 1].close),
        )
        / (bars[k - 1].close if bars[k - 1].close > 0 else 1.0)
        for k in range(len(bars) - 14, len(bars))
    ]
    atr_pct = max(0.015, min(0.055, sum(trs) / len(trs)))
    ref_high = max(b.high for b in bars[-20:])
    return {
        "prev_c": bars[-1].close,
        "prev_h": bars[-1].high,
        "ma20": ma20,
        "ma40": ma40,
        "ma20_prev": ma20_prev,
        "atr_pct": atr_pct,
        "ref_high": ref_high,
    }


def compute_next_day_plan(
    state: StrategyState,
    bars: Sequence[OhlcvBar],
    target_day: str,
    policy_ctx: ASharePolicyContext,
    decimals: int,
) -> dict[str, object]:
    """Generate deterministic next-session pre-placed orders strictly from `bars <= signal_day`."""
    ind = _compute_indicators(bars)
    prev_c = ind["prev_c"]
    prev_h = ind["prev_h"]
    ma20 = ind["ma20"]
    ma40 = ind["ma40"]
    ma20_prev = ind["ma20_prev"]
    atr_pct = ind["atr_pct"]
    ref_high = ind["ref_high"]

    prior_days = [b.timestamp for b in bars[-11:]]
    pol_ok, broad_ok, macro_label = policy_ctx.evaluate_prior_to(target_day, prior_days)
    macro_shield = pol_ok or broad_ok
    etf_flow_ok = _lagged_etf_flow_confirmed(list(bars), len(bars) - 1)

    orders: list[dict[str, object]] = []
    sid = state.strategy_id

    if sid == "Q003_NAIVE_MA40_CAP":
        core_peak = max(state.core_peak, prev_h) if state.core_shares > 0 else 0.0
        trailing_hit = (
            state.core_shares > 0
            and core_peak > 0
            and prev_c < core_peak * (1.0 - max(0.10, 2.8 * atr_pct))
        )
        trend_up = prev_c > ma40 and ma20 >= ma20_prev * 0.998 and not trailing_hit
        trend_broken = (prev_c < ma40 * 0.98 and ma20 < ma20_prev) or trailing_hit
        eq_prev = state.cash + state.core_shares * prev_c
        if trend_broken and state.core_shares > 0 and state.core_buy_day < target_day:
            orders.append({"action": "open_sell", "shares": state.core_shares, "reason": "朴素MA40止盈/破位退出"})
        elif trend_up and state.core_shares == 0:
            orders.append(
                {
                    "action": "open_buy",
                    "budget_yuan": round(min(state.cash - 1.0, eq_prev * 0.38), 2),
                    "reason": "朴素MA40建仓(38%)",
                }
            )
        else:
            orders.append(
                {
                    "action": "hold_position" if state.core_shares > 0 else "hold_flat",
                    "shares": state.core_shares,
                    "reason": "继续持有" if state.core_shares > 0 else "空仓观望(等待MA40上穿)",
                }
            )

    elif sid == "Q001_TREND_CAP_SHIELD":
        core_peak = max(state.core_peak, prev_h) if state.core_shares > 0 else 0.0
        trailing_hit = (
            state.core_shares > 0
            and core_peak > 0
            and prev_c < core_peak * (1.0 - max(0.10, 2.8 * atr_pct))
        )
        trend_up = prev_c > ma40 and ma20 >= ma20_prev * 0.998 and not trailing_hit
        trend_broken = (prev_c < ma40 * 0.98 and ma20 < ma20_prev) or trailing_hit
        eq_prev = state.cash + state.total_shares() * prev_c

        if trend_broken and state.core_shares > 0 and state.core_buy_day < target_day:
            orders.append({"action": "open_sell", "shares": state.core_shares, "reason": "底仓止盈/破位退出"})
        for tr in state.tactical_tranches:
            if str(tr["buy_day"]) < target_day:
                stop_p = round_tick(float(tr["buy_price"]) * 0.93, decimals)
                orders.append(
                    {
                        "action": "stop_sell",
                        "tier": int(tr["tier"]),
                        "shares": int(tr["shares"]),
                        "price": stop_p,
                        "reason": f"护盾-7%止损#{int(tr['tier'])+1}",
                    }
                )
        if trend_up and state.core_shares == 0:
            core_pct = 0.42 if macro_shield else 0.35
            orders.append(
                {
                    "action": "open_buy",
                    "budget_yuan": round(min(state.cash - 1.0, eq_prev * core_pct), 2),
                    "reason": f"顺势底仓({int(core_pct*100)}%)",
                }
            )
        stop_floor = round_tick(ref_high * (1.0 - max(0.19, 4.0 * atr_pct)), decimals)
        allow_dip = etf_flow_ok and (prev_c >= ma40 or macro_shield) and prev_c >= stop_floor
        if allow_dip and len(state.tactical_tranches) < 2:
            for t_idx, mult in enumerate((1.8, 2.7)):
                if t_idx in state.used_tiers:
                    continue
                min_dd = 0.065 * (t_idx + 1) if prev_c >= ma40 else (0.095 + 0.045 * t_idx)
                dd = min(0.20, max(min_dd, mult * atr_pct))
                limit_buy = round_tick(ref_high * (1.0 - dd), decimals)
                orders.append(
                    {
                        "action": "limit_buy",
                        "tier": t_idx,
                        "price": limit_buy,
                        "budget_yuan": round(eq_prev * 0.15, 2),
                        "reason": f"护盾低吸#{t_idx+1}",
                    }
                )
                break
        if state.tactical_tranches:
            rebound_pct = max(0.045, 1.7 * atr_pct)
            for tr in state.tactical_tranches:
                if str(tr["buy_day"]) < target_day:
                    target_sell = round_tick(float(tr["buy_price"]) * (1.0 + rebound_pct), decimals)
                    orders.append(
                        {
                            "action": "limit_sell",
                            "tier": int(tr["tier"]),
                            "shares": int(tr["shares"]),
                            "price": target_sell,
                            "reason": f"护盾止盈#{int(tr['tier'])+1}",
                        }
                    )
        if not orders:
            orders.append(
                {
                    "action": "hold_position" if state.total_shares() > 0 else "hold_flat",
                    "shares": state.total_shares(),
                    "reason": "继续持有" if state.total_shares() > 0 else "空仓观望",
                }
            )

    elif sid == "Q002_TREND_CAP_HUNTER_SHADOW":
        max_core_pct = 0.78
        eq_prev = state.cash + state.total_shares() * prev_c
        sim_core = state.core_shares
        sim_cost = state.core_cost_yuan
        sim_peak = state.core_peak
        sim_tranches = [dict(t) for t in state.tactical_tranches]
        sim_used = set(state.used_tiers)
        if prev_c > ma20 and prev_c > ma40 and sim_tranches:
            for tr in list(sim_tranches):
                if str(tr["buy_day"]) < target_day and prev_c > float(tr["buy_price"]):
                    if (sim_core + int(tr["shares"])) * prev_c <= eq_prev * (max_core_pct + 0.06):
                        sim_core += int(tr["shares"])
                        sim_cost += int(tr["shares"]) * float(tr["buy_price"]) + float(tr["buy_fee"])
                        sim_peak = max(sim_peak, prev_h, float(tr["buy_price"]))
                        sim_tranches.remove(tr)
                        sim_used.discard(int(tr["tier"]))
        if sim_core > 0:
            sim_peak = max(sim_peak, prev_h)
        trail_drop = max(0.13, min(0.20, 3.4 * atr_pct))
        trailing_hit = sim_core > 0 and sim_peak > 0 and prev_c < sim_peak * (1.0 - trail_drop)
        trend_up = prev_c > ma40 and ma20 >= ma20_prev * 0.997 and not trailing_hit
        trend_broken = (prev_c < ma40 * 0.972 and ma20 < ma20_prev) or trailing_hit

        if sim_core > 0 and state.core_buy_day < target_day:
            avg_c = sim_cost / sim_core
            orders.append(
                {
                    "action": "stop_sell",
                    "shares": sim_core,
                    "price": round_tick(avg_c * 0.88, decimals),
                    "reason": "主仓硬止损保护(-12%)",
                }
            )
            if trend_broken:
                orders.append({"action": "open_sell", "shares": sim_core, "reason": "主仓移动止盈/破位退出"})
        for tr in sim_tranches:
            if str(tr["buy_day"]) < target_day:
                orders.append(
                    {
                        "action": "stop_sell",
                        "tier": int(tr["tier"]),
                        "shares": int(tr["shares"]),
                        "price": round_tick(float(tr["buy_price"]) * 0.925, decimals),
                        "reason": f"伏击仓-7.5%止损#{int(tr['tier'])+1}",
                    }
                )
        target_pct = max_core_pct if macro_shield else max(0.35, max_core_pct - 0.07)
        if trend_up and sim_core * prev_c < eq_prev * (target_pct * 0.70):
            orders.append(
                {
                    "action": "open_buy",
                    "budget_yuan": round(min(state.cash - 1.0, max(0.0, eq_prev * target_pct - sim_core * prev_c)), 2),
                    "reason": f"顺势主仓({int(target_pct*100)}%)",
                }
            )
        stop_floor = round_tick(ref_high * (1.0 - max(0.20, 4.2 * atr_pct)), decimals)
        cur_inv = (sim_core + sum(int(t["shares"]) for t in sim_tranches)) * prev_c
        if etf_flow_ok and (prev_c >= ma40 or macro_shield) and prev_c >= stop_floor and cur_inv < eq_prev * max_core_pct:
            if len(sim_tranches) < 2:
                for t_idx, mult in enumerate((1.6, 2.5)):
                    if t_idx in sim_used:
                        continue
                    min_dd = 0.055 * (t_idx + 1) if prev_c >= ma40 else (0.085 + 0.045 * t_idx)
                    dd = min(0.20, max(min_dd, mult * atr_pct))
                    orders.append(
                        {
                            "action": "limit_buy",
                            "tier": t_idx,
                            "price": round_tick(ref_high * (1.0 - dd), decimals),
                            "budget_yuan": round(min(eq_prev * 0.22, max(0.0, eq_prev * max_core_pct - cur_inv)), 2),
                            "reason": f"托底伏击#{t_idx+1}",
                        }
                    )
                    break
        # The frozen hunter can take profit on a weak rebound. Publish this
        # contingent order before the session, just like its stop order.
        if prev_c < ma20:
            for tr in sim_tranches:
                if str(tr["buy_day"]) < target_day:
                    orders.append({
                        "action": "limit_sell", "tier": int(tr["tier"]),
                        "shares": int(tr["shares"]),
                        "price": round_tick(float(tr["buy_price"]) * (1 + max(0.06, 2 * atr_pct)), decimals),
                        "reason": f"弱反抽止盈#{int(tr['tier'])+1}",
                    })
        if not orders:
            orders.append(
                {
                    "action": "hold_position" if state.total_shares() > 0 else "hold_flat",
                    "shares": state.total_shares(),
                    "reason": "继续持有" if state.total_shares() > 0 else "空仓观望",
                }
            )
    elif sid == "Q004_LEFT_D_BATCH":
        return compute_q004_plan(
            strategy_id=sid,
            code=state.code,
            cash=state.cash,
            tranches=state.tactical_tranches,
            used_tiers=state.used_tiers,
            extra_meta=state.extra_meta_dict(),
            bars=bars,
            target_day=target_day,
            decimals=decimals,
            seed_cash=STANDARD_BENCHMARK_CASH,
        )
    else:
        raise ValueError(f"未知冻结策略ID: {sid}")

    summary_parts = []
    for od in orders:
        act = str(od["action"])
        if act == "open_buy":
            summary_parts.append(f"开盘买({od['budget_yuan']:.0f}元·{od['reason']})")
        elif act == "open_sell":
            summary_parts.append(f"开盘卖({od['shares']}份·{od['reason']})")
        elif act == "limit_buy":
            summary_parts.append(f"限价买@{od['price']:.{decimals}f}({od['budget_yuan']:.0f}元·{od['reason']})")
        elif act == "limit_sell":
            summary_parts.append(f"限价卖@{od['price']:.{decimals}f}({od['shares']}份·{od['reason']})")
        elif act == "stop_sell":
            summary_parts.append(f"止损@{od['price']:.{decimals}f}({od['shares']}份·{od['reason']})")
        else:
            summary_parts.append(str(od["reason"]))

    orders_json = json.dumps(orders, sort_keys=True, ensure_ascii=False)
    digest_payload = f"{bars[-1].timestamp}|{target_day}|{sid}|{state.code}|{prev_c:.6f}|{orders_json}"
    return {
        "signal_day": bars[-1].timestamp,
        "target_day": target_day,
        "signal_close": prev_c,
        "ma20": round(ma20, 6),
        "ma40": round(ma40, 6),
        "atr_pct": round(atr_pct, 6),
        "macro_shield": macro_shield,
        "macro_label": macro_label,
        "etf_flow_ok": etf_flow_ok,
        "orders": orders,
        "orders_json": orders_json,
        "summary": "；".join(summary_parts),
        "plan_digest": hashlib.sha256(digest_payload.encode("utf-8")).hexdigest()[:16],
    }


def settle_one_session(
    state: StrategyState,
    bars_before: Sequence[OhlcvBar],
    target_bar: OhlcvBar,
    policy_ctx: ASharePolicyContext,
    meta: SecurityMeta,
    exec_cfg: ExecutionConfig = ExecutionConfig(strict=True),
    *,
    recorded_plan: Mapping[str, object] | None = None,
) -> tuple[StrategyState, list[dict[str, object]], str]:
    """Use the stored order book in live cycles. Standalone replays generate it from prior bars."""
    ind = _compute_indicators(bars_before)
    prev_c = ind["prev_c"]
    prev_h = ind["prev_h"]
    ma20 = ind["ma20"]
    ma40 = ind["ma40"]
    ref_high = ind["ref_high"]
    decimals, kind = meta.decimals, meta.kind
    day = target_bar.timestamp
    lim_up, lim_dn, locked_up, locked_dn = _bar_price_limits(target_bar, prev_c, decimals)

    cash = state.cash
    core_shares = state.core_shares
    core_cost_yuan = state.core_cost_yuan
    core_buy_day = state.core_buy_day
    core_peak = state.core_peak
    tranches = [dict(t) for t in state.tactical_tranches]
    used_tiers = set(state.used_tiers)
    wins = list(state.positive_wins)
    fills: list[dict[str, object]] = []
    sid = state.strategy_id

    extra_meta = state.extra_meta_dict()
    extra_meta.pop("suspended_day", None)
    extra_meta_out = json.dumps(extra_meta, sort_keys=True, ensure_ascii=False)
    if sid == "Q004_LEFT_D_BATCH":
        res = settle_q004_session(
            cash=cash,
            tranches=tranches,
            used_tiers=tuple(sorted(used_tiers)),
            positive_wins=wins,
            extra_meta=state.extra_meta_dict(),
            bars_before=bars_before,
            target_bar=target_bar,
            meta=meta,
            exec_cfg=exec_cfg,
            seed_cash=STANDARD_BENCHMARK_CASH,
            recorded_plan=recorded_plan,
        )
        cash = float(res["cash"])
        tranches = [dict(t) for t in res["tranches"]]  # type: ignore[union-attr]
        used_tiers = set(int(x) for x in res["used_tiers"])  # type: ignore[union-attr]
        wins = list(res["positive_wins"])  # type: ignore[arg-type]
        fills = list(res["fills"])  # type: ignore[arg-type]
        extra_meta_out = json.dumps({"q004": res["q004_meta"]}, sort_keys=True, ensure_ascii=False)
    else:
        projected = compute_next_day_plan(state, bars_before, day, policy_ctx, decimals)
        assert isinstance(projected["orders"], list)
        orders = witnessed_orders(state.code, projected["orders"], recorded_plan, prev_c)

        # A hunter tranche promoted to the core is not a new trade.
        if sid == "Q002_TREND_CAP_HUNTER_SHADOW" and prev_c > max(ma20, ma40):
            eq_prev = state.equity_at(prev_c)
            for tr in list(tranches):
                qty = int(tr["shares"])
                if (str(tr["buy_day"]) < day and prev_c > float(tr["buy_price"])
                        and (core_shares + qty) * prev_c <= eq_prev * (0.78 + 0.06)):
                    core_shares += qty
                    core_cost_yuan += qty * float(tr["buy_price"]) + float(tr["buy_fee"])
                    core_buy_day = max(core_buy_day, str(tr["buy_day"]))
                    core_peak = max(core_peak, float(tr["buy_price"]))
                    tranches.remove(tr)
                    used_tiers.discard(int(tr["tier"]))
        if core_shares:
            core_peak = max(core_peak, prev_h)

        # An intraday low must never replace an opening exit.
        priority = {"open_sell": 0, "open_buy": 1, "stop_sell": 2, "limit_buy": 3, "limit_sell": 4}
        for od in sorted(orders, key=lambda item: priority.get(str(item["action"]), 5)):
            action = str(od["action"])
            if action not in priority:
                continue
            tier = int(od["tier"]) if "tier" in od else None
            if action in ("open_buy", "limit_buy"):
                if fills:
                    continue
                fp = (_try_open_buy(target_bar, decimals, lim_up, locked_up, exec_cfg)
                      if action == "open_buy" else
                      _try_limit_buy(target_bar, float(od["price"]), decimals, lim_up, locked_up, exec_cfg))
                if fp is None or fp <= 0:
                    continue
                budget = min(float(od["budget_yuan"]), cash - 1.0)
                qty = int(budget // (fp * 100)) * 100
                amt = qty * fp
                fee = calc_trade_fee(amt, "buy", kind, exec_cfg)
                if qty <= 0 or amt + fee > cash:
                    continue
                cash -= amt + fee
                if tier is None:
                    core_shares += qty
                    core_cost_yuan += amt + fee
                    core_buy_day = day
                    core_peak = max(core_peak, fp)
                else:
                    tranches.append({"tier": tier, "shares": qty, "buy_price": fp, "buy_fee": fee, "buy_day": day})
                    used_tiers.add(tier)
                fills.append({"side": "buy", "shares": qty, "price": fp, "fee": fee, "pnl": 0.0, "note": od["reason"]})
                continue

            if action == "limit_sell" and fills:
                continue
            tr = next((t for t in tranches if int(t["tier"]) == tier), None)
            if tier is None:
                if not core_shares or core_buy_day >= day:
                    continue
                qty, cost = core_shares, core_cost_yuan
            elif tr is not None and str(tr["buy_day"]) < day:
                qty = int(tr["shares"])
                cost = qty * float(tr["buy_price"]) + float(tr["buy_fee"])
            else:
                continue
            if qty != int(od["shares"]):
                raise PlanConflict(state.code)
            if action == "open_sell":
                fp = _try_open_sell(target_bar, decimals, lim_dn, locked_dn, exec_cfg)
            elif action == "stop_sell":
                fp = _try_stop_sell(target_bar, float(od["price"]), decimals, lim_dn, locked_dn, exec_cfg)
            else:
                fp = _try_limit_sell(target_bar, float(od["price"]), decimals, lim_dn, locked_dn, exec_cfg)
            if fp is None:
                continue
            amt = qty * fp
            fee = calc_trade_fee(amt, "sell", kind, exec_cfg)
            pnl = amt - fee - cost
            cash += amt - fee
            if tr is None:
                core_shares = 0
                core_cost_yuan = core_peak = 0.0
            else:
                tranches.remove(tr)
                if action == "limit_sell":
                    used_tiers.discard(tier)
            if pnl > 0:
                wins.append(round(pnl, 4))
            fills.append({"side": "sell", "shares": qty, "price": fp, "fee": fee, "pnl": round(pnl, 2), "note": od["reason"]})

        if prev_c >= ref_high * 0.985 and not tranches:
            used_tiers.clear()

    # Update MA40 cross tracking strictly on completed `target_bar.close` vs updated MA40
    after_closes = [b.close for b in bars_before[-39:]] + [target_bar.close]
    new_ma40 = sum(after_closes) / len(after_closes)
    now_above = target_bar.close >= new_ma40
    cross_event = ""
    c_down = state.ma40_cross_down_count
    c_up = state.ma40_cross_up_count
    if state.prev_above_ma40 is True and not now_above:
        c_down += 1
        cross_event = "DOWN"
    elif state.prev_above_ma40 is False and now_above:
        c_up += 1
        cross_event = "UP"

    total_shares = core_shares + sum(int(t["shares"]) for t in tranches)
    end_eq = cash + total_shares * target_bar.close
    peak_eq = max(state.peak_equity, end_eq)
    dd_pct = (end_eq / peak_eq - 1.0) * 100.0 if peak_eq > 0 else 0.0
    max_dd = min(state.max_drawdown_pct, dd_pct)
    day_fees = round(sum(float(f["fee"]) for f in fills), 2)

    new_state = StrategyState(
        strategy_id=sid,
        rule_version=state.rule_version,
        role=state.role,
        code=state.code,
        as_of_day=day,
        cash=round(cash, 6),
        core_shares=core_shares,
        core_cost_yuan=round(core_cost_yuan, 6),
        core_buy_day=core_buy_day,
        core_peak=round(core_peak, 6),
        tactical_tranches=tuple(tranches),
        used_tiers=tuple(sorted(used_tiers)),
        active_days=state.active_days + 1,
        exposed_days=state.exposed_days + (1 if total_shares > 0 else 0),
        peak_equity=round(peak_eq, 6),
        max_drawdown_pct=round(max_dd, 4),
        prev_above_ma40=now_above,
        ma40_cross_down_count=c_down,
        ma40_cross_up_count=c_up,
        trade_count=state.trade_count + len(fills),
        total_fees=round(state.total_fees + day_fees, 4),
        positive_wins=tuple(wins),
        extra_meta_json=extra_meta_out,
    )
    return new_state, fills, cross_event


def _row_to_strategy_state(row: tuple, strategy_id: str, code: str) -> StrategyState:
    extra = json.loads(row[15])
    base_keys = {"core_cost_yuan", "core_buy_day", "core_peak", "tactical_tranches", "used_tiers", "positive_wins"}
    extra_meta = {k: v for k, v in extra.items() if k not in base_keys}
    return StrategyState(
        strategy_id=strategy_id,
        rule_version=int(row[1]),
        role=str(row[2]),
        code=code,
        as_of_day=str(row[0]),
        cash=float(row[3]),
        core_shares=int(row[4]),
        core_cost_yuan=float(extra["core_cost_yuan"]),
        core_buy_day=str(extra["core_buy_day"]),
        core_peak=float(extra["core_peak"]),
        tactical_tranches=tuple(extra["tactical_tranches"]),
        used_tiers=tuple(int(x) for x in extra["used_tiers"]),
        active_days=int(row[6]),
        exposed_days=int(row[7]),
        peak_equity=float(row[8]),
        max_drawdown_pct=float(row[9]),
        prev_above_ma40=(None if row[10] is None else bool(row[10])),
        ma40_cross_down_count=int(row[11]),
        ma40_cross_up_count=int(row[12]),
        trade_count=int(row[13]),
        total_fees=float(row[14]),
        positive_wins=tuple(float(x) for x in extra.get("positive_wins", ())),
        extra_meta_json=json.dumps(extra_meta, sort_keys=True, ensure_ascii=False) if extra_meta else "{}",
    )


def _load_latest_state(
    db: sqlite3.Connection,
    strategy_id: str,
    code: str,
    *,
    rule_version: int | None = None,
    batch: BatchManifest | None = None,
) -> StrategyState | None:
    if batch is not None and not batch.is_legacy_key_format:
        prefix = f"{batch.batch_id}:"
        if rule_version is not None:
            row = db.execute(
                """SELECT as_of_day, rule_version, role, cash, core_shares, equity, active_days, exposed_days,
                          peak_equity, max_drawdown_pct, prev_above_ma40, ma40_cross_down_count, ma40_cross_up_count,
                          trade_count, total_fees, extra_json
                   FROM forward_states
                   WHERE instr(state_key, ?) = 1 AND strategy_id=? AND rule_version=? AND code=?
                   ORDER BY as_of_day DESC LIMIT 1""",
                (prefix, strategy_id, rule_version, code),
            ).fetchone()
        else:
            row = db.execute(
                """SELECT as_of_day, rule_version, role, cash, core_shares, equity, active_days, exposed_days,
                          peak_equity, max_drawdown_pct, prev_above_ma40, ma40_cross_down_count, ma40_cross_up_count,
                          trade_count, total_fees, extra_json
                   FROM forward_states
                   WHERE instr(state_key, ?) = 1 AND strategy_id=? AND code=?
                   ORDER BY as_of_day DESC LIMIT 1""",
                (prefix, strategy_id, code),
            ).fetchone()
    elif rule_version is not None:
        row = db.execute(
            """SELECT as_of_day, rule_version, role, cash, core_shares, equity, active_days, exposed_days,
                      peak_equity, max_drawdown_pct, prev_above_ma40, ma40_cross_down_count, ma40_cross_up_count,
                      trade_count, total_fees, extra_json
               FROM forward_states
               WHERE state_key GLOB ? AND strategy_id=? AND rule_version=? AND code=?
               ORDER BY as_of_day DESC LIMIT 1""",
            (LEGACY_KEY_GLOB, strategy_id, rule_version, code),
        ).fetchone()
    else:
        row = db.execute(
            """SELECT as_of_day, rule_version, role, cash, core_shares, equity, active_days, exposed_days,
                      peak_equity, max_drawdown_pct, prev_above_ma40, ma40_cross_down_count, ma40_cross_up_count,
                      trade_count, total_fees, extra_json
               FROM forward_states
               WHERE state_key GLOB ? AND strategy_id=? AND code=?
               ORDER BY as_of_day DESC LIMIT 1""",
            (LEGACY_KEY_GLOB, strategy_id, code),
        ).fetchone()
    if row is None:
        return None
    return _row_to_strategy_state(row, strategy_id, code)


def _load_state_by_key(db: sqlite3.Connection, state_key: str) -> tuple[StrategyState, float] | None:
    row = db.execute(
        """SELECT as_of_day, rule_version, role, cash, core_shares, equity, active_days, exposed_days,
                  peak_equity, max_drawdown_pct, prev_above_ma40, ma40_cross_down_count, ma40_cross_up_count,
                  trade_count, total_fees, extra_json, strategy_id, code
           FROM forward_states
           WHERE state_key=?""",
        (state_key,),
    ).fetchone()
    if row is None:
        return None
    return _row_to_strategy_state(row[:16], str(row[16]), str(row[17])), float(row[5])


def _insert_state(
    db: sqlite3.Connection,
    st: StrategyState,
    close_price: float,
    stamp: str,
    *,
    state_key: str | None = None,
) -> None:
    key = state_key or f"{st.as_of_day}:{st.strategy_id}:{st.code}"
    db.execute(
        """INSERT INTO forward_states(
            state_key, as_of_day, strategy_id, rule_version, role, code, cash, core_shares, equity,
            active_days, exposed_days, peak_equity, max_drawdown_pct, prev_above_ma40,
            ma40_cross_down_count, ma40_cross_up_count, trade_count, total_fees, extra_json, recorded_at
        ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (
            key,
            st.as_of_day,
            st.strategy_id,
            st.rule_version,
            st.role,
            st.code,
            st.cash,
            st.core_shares,
            st.equity_at(close_price),
            st.active_days,
            st.exposed_days,
            st.peak_equity,
            st.max_drawdown_pct,
            None if st.prev_above_ma40 is None else int(st.prev_above_ma40),
            st.ma40_cross_down_count,
            st.ma40_cross_up_count,
            st.trade_count,
            st.total_fees,
            st.to_json(),
            stamp,
        ),
    )


def _insert_plan(
    db: sqlite3.Connection,
    plan: dict[str, object],
    strategy_id: str,
    rule_version: int,
    code: str,
    protocol_sha: str,
    stamp: str,
    *,
    plan_key: str | None = None,
) -> bool:
    key = plan_key or f"{plan['target_day']}:{strategy_id}:{code}"
    if db.execute("SELECT 1 FROM forward_plans WHERE plan_key=?", (key,)).fetchone():
        return False
    db.execute(
        """INSERT INTO forward_plans(
            plan_key, signal_day, target_day, strategy_id, rule_version, code, protocol_sha256,
            signal_close, ma20, ma40, atr_pct, macro_shield, macro_label, etf_flow_ok,
            orders_json, summary, plan_digest, created_at
        ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (
            key,
            plan["signal_day"],
            plan["target_day"],
            strategy_id,
            rule_version,
            code,
            protocol_sha,
            plan["signal_close"],
            plan["ma20"],
            plan["ma40"],
            plan["atr_pct"],
            int(bool(plan["macro_shield"])),
            plan["macro_label"],
            int(bool(plan["etf_flow_ok"])),
            plan["orders_json"],
            plan["summary"],
            plan["plan_digest"],
            stamp,
        ),
    )
    return True


def _recompute_plan_digest(
    signal_day: str,
    target_day: str,
    strategy_id: str,
    code: str,
    signal_close: float,
    orders_json: str,
) -> str:
    payload = f"{signal_day}|{target_day}|{strategy_id}|{code}|{float(signal_close):.6f}|{orders_json}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def _validate_bar_ohlc(bar: OhlcvBar) -> str | None:
    vals = (bar.open, bar.high, bar.low, bar.close)
    if any(not math.isfinite(v) or v <= 0 for v in vals):
        return f"行情价格非法({bar.code} {bar.timestamp})"
    if bar.low > min(bar.open, bar.close) + 1e-6 or bar.high < max(bar.open, bar.close) - 1e-6:
        return f"行情高低价倒挂({bar.code} {bar.timestamp})"
    return None


def _validate_state_conservation(st: StrategyState, close_price: float, recorded_equity: float | None = None) -> str | None:
    if st.cash < -1e-4:
        return f"负现金异常({st.strategy_id} {st.code}: cash={st.cash:.4f})"
    if st.core_shares < 0 or any(int(t["shares"]) < 0 for t in st.tactical_tranches):
        return f"负份额异常({st.strategy_id} {st.code})"
    expected_eq = st.equity_at(close_price)
    if recorded_equity is not None and abs(expected_eq - recorded_equity) > 0.05:
        return f"权益守恒校验失败({st.strategy_id} {st.code}: recorded={recorded_equity:.2f} vs calc={expected_eq:.2f})"
    return None


def _validate_settlement_cashflow(
    old_st: StrategyState,
    new_st: StrategyState,
    fills: Sequence[Mapping[str, object]],
    close_price: float,
) -> str | None:
    err = _validate_state_conservation(new_st, close_price)
    if err:
        return err
    expected_cash = old_st.cash
    expected_shares = old_st.total_shares()
    for f in fills:
        qty = int(f["shares"])
        price = float(f["price"])
        fee = float(f["fee"])
        if f["side"] == "buy":
            expected_cash -= qty * price + fee
            expected_shares += qty
        elif f["side"] == "sell":
            expected_cash += qty * price - fee
            expected_shares -= qty
        else:
            return f"未知成交方向({f['side']})"
    if abs(new_st.cash - expected_cash) > 0.02:
        return f"现金流水不守恒({new_st.strategy_id} {new_st.code}: {new_st.cash:.2f} vs {expected_cash:.2f})"
    if new_st.total_shares() != expected_shares:
        return f"份额流水不守恒({new_st.strategy_id} {new_st.code}: {new_st.total_shares()} vs {expected_shares})"
    return None


def _frozen_bar(previous: OhlcvBar, day: str) -> OhlcvBar:
    return OhlcvBar(
        previous.code, day, previous.close, previous.close, previous.close, previous.close,
        0.0, 0.0, previous.shares,
    )


def _settle_confirmed_suspended_session(
    state: StrategyState,
    bars_before: Sequence[OhlcvBar],
    target_day: str,
) -> tuple[StrategyState, list[dict[str, object]], str, OhlcvBar]:
    """Freeze state cleanly for an explicitly confirmed suspended trading session (no fills, no fake prices)."""
    prev_bar = bars_before[-1]
    synthetic_bar = _frozen_bar(prev_bar, target_day)
    total_shares = state.total_shares()
    end_eq = state.equity_at(prev_bar.close)
    peak_eq = max(state.peak_equity, end_eq)
    dd_pct = (end_eq / peak_eq - 1.0) * 100.0 if peak_eq > 0 else 0.0
    max_dd = min(state.max_drawdown_pct, dd_pct)
    new_st = replace(
        state,
        as_of_day=target_day,
        active_days=state.active_days + 1,
        exposed_days=state.exposed_days + (1 if total_shares > 0 else 0),
        peak_equity=round(peak_eq, 6),
        max_drawdown_pct=round(max_dd, 4),
        extra_meta_json=json.dumps(
            {**state.extra_meta_dict(), "suspended_day": target_day}, sort_keys=True, ensure_ascii=False,
        ),
    )
    return new_st, [], "", synthetic_bar


def _load_bars_for_codes(
    codes: Sequence[str],
    *,
    through_day: str,
    now: datetime,
    suspended: Mapping[str, frozenset[str]] | None = None,
    fetch: bool = True,
    history_db: Path | None = None,
) -> tuple[dict[str, list[OhlcvBar]], dict[str, dict[str, object]]]:
    out: dict[str, list[OhlcvBar]] = {}
    meta: dict[str, dict[str, object]] = {}
    if fetch:
        channel = read_channel(through_day, now)
        failures = []
        with FastMultiSourceFeed() as feed:
            for code in codes:
                bars, splits = load_readonly_history(
                    code, db_path=history_db, through_day=through_day
                )
                try:
                    bars, source = complete_daily(bars, through_day, now, feed, channel, suspended)
                except RuntimeError as exc:
                    failures.append(str(exc))
                    continue
                out[code] = bars
                meta[code] = {
                    "source": source,
                    "split_count": len(splits),
                }
        if failures:
            raise RuntimeError(" / ".join(failures))
    else:
        for code in codes:
            bars, splits = load_readonly_history(code, db_path=history_db, through_day=through_day)
            out[code] = bars
            meta[code] = {
                "source": "history_readonly",
                "split_count": len(splits),
            }
    return out, meta


def _confirmed_suspensions(
    ledger_db: Path | None,
    as_of_day: str,
    codes: Sequence[str],
    supplied: Mapping[str, Sequence[str]] | None,
) -> dict[str, frozenset[str]]:
    """Recover only explicit, dated confirmations from immutable snapshots (including older ledgers)."""
    confirmed: dict[str, set[str]] = {}
    if ledger_db is not None and ledger_db.is_file():
        with closing(sqlite3.connect(ledger_db.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='forward_market_snapshots'").fetchone():
                for as_of, raw in db.execute(
                    "SELECT as_of_day, metadata_json FROM forward_market_snapshots WHERE as_of_day<=?",
                    (as_of_day,),
                ):
                    for day, suspended in json.loads(raw).get("suspended", {}).items():
                        if day <= as_of:
                            confirmed.setdefault(day, set()).update(suspended)
    for day, suspended in (supplied or {}).items():
        if day <= as_of_day:
            confirmed.setdefault(day, set()).update(suspended)
    return {
        day: frozenset(suspended.intersection(codes))
        for day, suspended in sorted(confirmed.items())
        if suspended.intersection(codes) and is_official_session(date.fromisoformat(day))
    }


def build_market_snapshot(
    codes: Sequence[str],
    *,
    as_of_day: str,
    now: datetime | None = None,
    fetch: bool = True,
    history_db: Path | None = None,
    bars_override: Mapping[str, Sequence[OhlcvBar]] | None = None,
    policy_ctx_override: ASharePolicyContext | None = None,
    suspended_by_day: Mapping[str, Sequence[str]] | None = None,
    ledger_db: Path | None = None,
) -> MarketSnapshot:
    """Load an immutable market snapshot ONCE for all codes, strictly excluding future/intraday bars."""
    cur = ensure_shanghai(now)
    today_str = cur.date().isoformat()
    allow_today_close = (cur.hour, cur.minute) >= CLOSE_CUTOFF_HHMM
    max_visible_day = as_of_day
    susp_norm = _confirmed_suspensions(ledger_db, max_visible_day, codes, suspended_by_day)

    if bars_override is not None:
        raw_map = {code: list(bars_override.get(code, ())) for code in codes}
        src_meta = {code: {"source": "injected_snapshot", "split_count": 0} for code in codes}
        source_summary = "injected_snapshot"
    else:
        raw_map, src_meta = _load_bars_for_codes(
            codes, through_day=max_visible_day, now=cur, suspended=susp_norm, fetch=fetch, history_db=history_db
        )
        source_summary = "+".join(sorted({m["source"] for m in src_meta.values()}))

    policy_ctx = (
        policy_ctx_override
        if policy_ctx_override is not None
        else load_ashare_policy_context(history_db)
    )
    bars_by_code: dict[str, tuple[OhlcvBar, ...]] = {}
    per_code_meta: dict[str, dict[str, object]] = {}
    all_share_days: list[str] = []

    for code in sorted(set(codes)):
        filtered: list[OhlcvBar] = []
        seen_days: set[str] = set()
        for b in sorted(raw_map.get(code, ()), key=lambda x: x.timestamp):
            if b.timestamp > max_visible_day:
                continue
            if bars_override is None and b.timestamp == today_str and not allow_today_close:
                continue
            if b.timestamp in seen_days:
                continue
            seen_days.add(b.timestamp)
            filtered.append(b)
        if susp_norm:
            by_day = {b.timestamp: b for b in filtered}
            for day, suspended in susp_norm.items():
                if code not in suspended:
                    continue
                if day in by_day and by_day[day].volume > 0:
                    raise ValueError(f"{code} 在 {day} 有成交量，与已确认停牌记录冲突")
                # Require the immediately preceding session, including consecutive confirmed halts.
                prior = by_day.get(previous_official_session(day))
                if prior is not None and math.isfinite(prior.close) and prior.close > 0:
                    by_day[day] = _frozen_bar(prior, day)
            filtered = [by_day[day] for day in sorted(by_day)]
        bars_by_code[code] = tuple(filtered)
        share_days = [
            b.timestamp for b in filtered
            if b.shares is not None and b.shares > 0 and code not in susp_norm.get(b.timestamp, ())
        ]
        last_share_day = share_days[-1] if share_days else ""
        if last_share_day:
            all_share_days.append(last_share_day)
        per_code_meta[code] = {
            **src_meta.get(code, {}),
            "bar_count": len(filtered),
            "first_day": filtered[0].timestamp if filtered else "",
            "last_day": filtered[-1].timestamp if filtered else "",
            "shares_last_day": last_share_day,
        }

    digest = compute_snapshot_digest(bars_by_code, policy_ctx, susp_norm)
    captured_at = cur.isoformat(timespec="seconds")
    shares_cutoff_day = min(all_share_days) if len(all_share_days) == len(bars_by_code) and all_share_days else ""
    policy_cutoff_day = max(policy_ctx.broad_computable_days) if policy_ctx.broad_computable_days else ""
    snap_id = f"snap-{as_of_day}-{digest[:12]}-{cur.strftime('%H%M%S')}"
    return MarketSnapshot(
        snapshot_id=snap_id,
        as_of_day=as_of_day,
        captured_at=captured_at,
        source_summary=source_summary,
        bars_by_code=bars_by_code,
        policy_ctx=policy_ctx,
        policy_cutoff_day=policy_cutoff_day,
        shares_cutoff_day=shares_cutoff_day,
        bars_digest=digest,
        per_code_meta=per_code_meta,
        suspended_by_day=susp_norm,
    )


def _record_market_snapshot(db: sqlite3.Connection, snap: MarketSnapshot) -> None:
    if db.execute("SELECT 1 FROM forward_market_snapshots WHERE snapshot_id=?", (snap.snapshot_id,)).fetchone():
        return
    db.execute(
        """INSERT INTO forward_market_snapshots(
            snapshot_id, as_of_day, captured_at, source_summary, codes_json,
            policy_cutoff_day, shares_cutoff_day, bars_digest, metadata_json
        ) VALUES(?,?,?,?,?,?,?,?,?)""",
        (
            snap.snapshot_id,
            snap.as_of_day,
            snap.captured_at,
            snap.source_summary,
            json.dumps(sorted(snap.bars_by_code), ensure_ascii=False),
            snap.policy_cutoff_day,
            snap.shares_cutoff_day,
            snap.bars_digest,
            json.dumps(
                {
                    "per_code": snap.per_code_meta,
                    "suspended": {d: sorted(cs) for d, cs in sorted(snap.suspended_by_day.items())},
                },
                ensure_ascii=False,
                sort_keys=True,
            ),
        ),
    )


def _record_batch_event(
    db: sqlite3.Connection,
    batch_id: str,
    event_type: str,
    effective_day: str,
    reason: str,
    details: Mapping[str, object],
    stamp: str,
) -> None:
    event_id = hashlib.sha256(f"{batch_id}|{event_type}|{effective_day}|{reason}".encode("utf-8")).hexdigest()[:20]
    if db.execute("SELECT 1 FROM forward_batch_events WHERE event_id=?", (event_id,)).fetchone():
        return
    db.execute(
        """INSERT INTO forward_batch_events(
            event_id, batch_id, event_type, effective_day, reason, details_json, created_at
        ) VALUES(?,?,?,?,?,?,?)""",
        (
            event_id,
            batch_id,
            event_type,
            effective_day,
            sanitize_public_text(reason),
            json.dumps(dict(details), ensure_ascii=False, sort_keys=True),
            stamp,
        ),
    )


def _count_waiting_retries(db: sqlite3.Connection, batch_id: str, due_day: str) -> int:
    row = db.execute(
        "SELECT COUNT(*) FROM forward_reconciliations WHERE batch_id=? AND due_day=? AND status='waiting'",
        (batch_id, due_day),
    ).fetchone()
    return int(row[0]) if row else 0


def _record_reconciliation(db: sqlite3.Connection, report: ReconciliationReport) -> None:
    seq = db.execute("SELECT COUNT(*) FROM forward_reconciliations").fetchone()[0] + 1
    rec_id = f"rec-{report.due_day}-{seq:06d}-{hashlib.sha256((report.checked_at + report.status).encode()).hexdigest()[:6]}"
    db.execute(
        """INSERT INTO forward_reconciliations(
            reconcile_id, checked_at, batch_id, due_day, status, exit_code,
            expected_count, settled_count, trade_fill_count, next_plan_expected, next_plan_actual,
            latest_complete_day, snapshot_id, issues_json, next_retry_at, retry_count
        ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (
            rec_id,
            report.checked_at,
            report.batch_id,
            report.due_day,
            report.status,
            report.exit_code,
            report.expected_count,
            report.settled_count,
            report.trade_fill_count,
            report.next_plan_expected,
            report.next_plan_actual,
            report.latest_complete_day,
            report.snapshot_id,
            json.dumps(list(report.issues), ensure_ascii=False, sort_keys=True),
            report.next_retry_at,
            report.retry_count,
        ),
    )


def _query_batch_rows_for_day(
    db: sqlite3.Connection,
    table: str,
    day_col: str,
    key_col: str,
    batch: BatchManifest,
    day: str,
) -> list[tuple]:
    if batch.is_legacy_key_format:
        return db.execute(
            f"SELECT {key_col}, strategy_id, rule_version, code FROM {table} WHERE {key_col} GLOB ? AND {day_col}=? ORDER BY {key_col} ASC",
            (LEGACY_KEY_GLOB, day),
        ).fetchall()
    prefix = f"{batch.batch_id}:"
    return db.execute(
        f"SELECT {key_col}, strategy_id, rule_version, code FROM {table} WHERE instr({key_col}, ?) = 1 AND {day_col}=? ORDER BY {key_col} ASC",
        (prefix, day),
    ).fetchall()


def _find_latest_complete_day(db: sqlite3.Connection, batch: BatchManifest) -> str:
    """Stop at the first missing or invalid session, even if later rows exist."""
    latest = batch.started_day
    if batch.is_legacy_key_format:
        cand_days = [
            str(r[0])
            for r in db.execute(
                "SELECT DISTINCT target_day FROM forward_settlements WHERE settle_key GLOB ? AND target_day > ? ORDER BY target_day ASC",
                (LEGACY_KEY_GLOB, batch.started_day),
            ).fetchall()
        ]
    else:
        prefix = f"{batch.batch_id}:"
        cand_days = [
            str(r[0])
            for r in db.execute(
                "SELECT DISTINCT target_day FROM forward_settlements WHERE instr(settle_key, ?) = 1 AND target_day > ? ORDER BY target_day ASC",
                (prefix, batch.started_day),
            ).fetchall()
        ]
    protocols = {rule.strategy_id: rule.protocol_sha256 for rule in batch.rules}
    for day in cand_days:
        try:
            if day != next_official_session(latest):
                break
        except CalendarUnavailable:
            # Also used when reporting an unavailable calendar year.
            break
        expected = batch.expected_keys_for_day(day)
        _, _, _, plan_issues = _inspect_day_plans(db, batch, day, latest, expected, protocols)
        if plan_issues:
            break
        settles, _, issues = _inspect_existing_settlements(db, batch, day, expected, protocols)
        if issues or len(settles) != len(expected):
            break
        latest = day
    return latest


def _check_batch_rules_against_live(
    batch: BatchManifest,
    proto_by_rule: Mapping[str, str],
) -> list[dict[str, object]]:
    live_map = {sid: (ver, role) for sid, ver, role, _label in ALL_REGISTERED_RULES}
    issues: list[dict[str, object]] = []
    for r in batch.rules:
        live = live_map.get(r.strategy_id)
        if live is None:
            issues.append(
                {
                    "code": "unknown_rule",
                    "key": f"{batch.batch_id}|{r.strategy_id}|v{r.rule_version}",
                    "message": f"批次包含未注册策略 {r.strategy_id} v{r.rule_version}",
                }
            )
            continue
        live_ver, live_role = live
        if r.rule_version != live_ver:
            issues.append(
                {
                    "code": "version_conflict",
                    "key": f"{batch.batch_id}|{r.strategy_id}|v{r.rule_version}",
                    "message": f"策略版本冲突: 台账批次为 {r.strategy_id} v{r.rule_version}，当前运行代码为 v{live_ver}，禁止跨版本续接",
                }
            )
        if r.role and r.role != live_role:
            issues.append(
                {
                    "code": "role_conflict",
                    "key": f"{batch.batch_id}|{r.strategy_id}|v{r.rule_version}",
                    "message": f"策略角色冲突: 台账={r.role} vs 当前={live_role}",
                }
            )
        expected_proto = proto_by_rule.get(r.strategy_id, "")
        if r.protocol_sha256 and expected_proto and r.protocol_sha256 != expected_proto:
            issues.append(
                {
                    "code": "protocol_conflict",
                    "key": f"{batch.batch_id}|{r.strategy_id}|v{r.rule_version}",
                    "message": f"批次协议哈希不匹配({r.protocol_sha256[:12]} vs {expected_proto[:12]})",
                }
            )
    return issues


def _inspect_day_plans(
    db: sqlite3.Connection,
    batch: BatchManifest,
    target_day: str,
    prev_day: str,
    expected: Sequence[ExpectedKey],
    proto_by_rule: Mapping[str, str],
) -> tuple[dict[str, dict[str, object]], list[str], list[str], list[dict[str, object]]]:
    """Reconcile stored plans for `target_day` strictly key-by-key against expected set E."""
    if batch.is_legacy_key_format:
        rows = db.execute(
            """SELECT plan_key, signal_day, target_day, strategy_id, rule_version, code, protocol_sha256,
                      signal_close, orders_json, plan_digest, created_at
               FROM forward_plans
               WHERE plan_key GLOB ? AND target_day=?
               ORDER BY plan_key ASC""",
            (LEGACY_KEY_GLOB, target_day),
        ).fetchall()
    else:
        rows = db.execute(
            """SELECT plan_key, signal_day, target_day, strategy_id, rule_version, code, protocol_sha256,
                      signal_close, orders_json, plan_digest, created_at
               FROM forward_plans
               WHERE instr(plan_key, ?) = 1 AND target_day=?
               ORDER BY plan_key ASC""",
            (f"{batch.batch_id}:", target_day),
        ).fetchall()

    exp_by_storage = {k.storage_key(legacy_format=batch.is_legacy_key_format): k for k in expected}
    by_key: dict[str, dict[str, object]] = {}
    extra_keys: list[str] = []
    issues: list[dict[str, object]] = []
    witness_dl = plan_witness_deadline(target_day)

    for row in rows:
        pkey, sig_d, tgt_d, sid, ver, code, proto, sig_c, orders_json, digest, created_at = row
        pkey_s = str(pkey)
        if pkey_s not in exp_by_storage:
            extra_keys.append(pkey_s)
            issues.append(
                {
                    "code": "extra_plan",
                    "key": pkey_s,
                    "message": f"目标日 {target_day} 出现预期之外的计划键 {pkey_s}",
                }
            )
            continue
        ek = exp_by_storage[pkey_s]
        if str(sid) != ek.strategy_id or int(ver) != ek.rule_version or str(code) != ek.code:
            issues.append(
                {
                    "code": "plan_identity_mismatch",
                    "key": ek.canonical_label(),
                    "message": f"计划字段与预期不符: db=({sid},v{ver},{code}) vs expected=({ek.strategy_id},v{ek.rule_version},{ek.code})",
                }
            )
        if str(sig_d) != prev_day:
            issues.append(
                {
                    "code": "plan_signal_day_mismatch",
                    "key": ek.canonical_label(),
                    "message": f"计划信号日断链: signal_day={sig_d} vs expected prev_day={prev_day}",
                }
            )
        exp_proto = proto_by_rule.get(ek.strategy_id, "")
        if exp_proto and str(proto) != exp_proto:
            issues.append(
                {
                    "code": "plan_protocol_mismatch",
                    "key": ek.canonical_label(),
                    "message": f"计划协议哈希不符({str(proto)[:12]} vs {exp_proto[:12]})",
                }
            )
        calc_digest = _recompute_plan_digest(str(sig_d), str(tgt_d), str(sid), str(code), float(sig_c), str(orders_json))
        if calc_digest != str(digest):
            issues.append(
                {
                    "code": "plan_digest_mismatch",
                    "key": ek.canonical_label(),
                    "message": f"计划摘要校验失败({str(digest)} vs {calc_digest})",
                }
            )
        try:
            witnessed = parse_shanghai_timestamp(str(created_at))
            if witnessed >= witness_dl:
                issues.append(
                    {
                        "code": "plan_witness_too_late",
                        "key": ek.canonical_label(),
                        "message": f"计划见证时间({witnessed.isoformat(timespec='seconds')})不早于开盘截止({witness_dl.isoformat(timespec='seconds')})",
                    }
                )
        except ValueError:
            issues.append(
                {
                    "code": "plan_witness_invalid",
                    "key": ek.canonical_label(),
                    "message": "计划见证时间格式非法",
                }
            )
        by_key[pkey_s] = {
            "plan_key": pkey_s,
            "signal_day": str(sig_d),
            "target_day": str(tgt_d),
            "strategy_id": str(sid),
            "rule_version": int(ver),
            "code": str(code),
            "protocol_sha256": str(proto),
            "signal_close": float(sig_c),
            "orders_json": str(orders_json),
            "plan_digest": str(digest),
            "created_at": str(created_at),
        }

    missing_keys = [
        ek.canonical_label()
        for sk, ek in exp_by_storage.items()
        if sk not in by_key
    ]
    for mk in missing_keys:
        issues.append(
            {
                "code": "missing_plan",
                "key": mk,
                "message": f"缺失目标日 {target_day} 预挂计划: {mk}",
            }
        )
    return by_key, missing_keys, extra_keys, issues


def _inspect_day_states(
    db: sqlite3.Connection,
    batch: BatchManifest,
    day: str,
    expected: Sequence[ExpectedKey],
) -> tuple[dict[str, tuple[StrategyState, float]], list[str], list[str], list[dict[str, object]]]:
    rows = _query_batch_rows_for_day(db, "forward_states", "as_of_day", "state_key", batch, day)
    exp_by_storage = {
        ExpectedKey(ek.batch_id, ek.strategy_id, ek.rule_version, ek.code, day).storage_key(
            legacy_format=batch.is_legacy_key_format
        ): ExpectedKey(ek.batch_id, ek.strategy_id, ek.rule_version, ek.code, day)
        for ek in expected
    }
    found: dict[str, tuple[StrategyState, float]] = {}
    extra_keys: list[str] = []
    issues: list[dict[str, object]] = []
    for sk, sid, ver, code in rows:
        sk_s = str(sk)
        if sk_s not in exp_by_storage:
            extra_keys.append(sk_s)
            issues.append(
                {
                    "code": "extra_state",
                    "key": sk_s,
                    "message": f"日期 {day} 存在预期之外的状态行 {sk_s}",
                }
            )
            continue
        ek = exp_by_storage[sk_s]
        if str(sid) != ek.strategy_id or int(ver) != ek.rule_version or str(code) != ek.code:
            issues.append(
                {
                    "code": "state_version_mismatch",
                    "key": ek.canonical_label(),
                    "message": f"状态版本或标的冲突: db=({sid},v{ver},{code}) vs expected=({ek.strategy_id},v{ek.rule_version},{ek.code})",
                }
            )
            continue
        loaded = _load_state_by_key(db, sk_s)
        if loaded is not None:
            found[sk_s] = loaded
    missing_keys = [ek.canonical_label() for sk, ek in exp_by_storage.items() if sk not in found]
    for mk in missing_keys:
        issues.append(
            {
                "code": "missing_state",
                "key": mk,
                "message": f"缺失前序状态行({day}): {mk}",
            }
        )
    return found, missing_keys, extra_keys, issues


def _inspect_existing_settlements(
    db: sqlite3.Connection,
    batch: BatchManifest,
    target_day: str,
    expected: Sequence[ExpectedKey],
    proto_by_rule: Mapping[str, str],
) -> tuple[dict[str, dict[str, object]], list[str], list[dict[str, object]]]:
    if batch.is_legacy_key_format:
        rows = db.execute(
            """SELECT settle_key, signal_day, target_day, strategy_id, rule_version, code, protocol_sha256,
                      bar_close, fill_count, day_fees, end_equity, fills_json
               FROM forward_settlements
               WHERE settle_key GLOB ? AND target_day=?
               ORDER BY settle_key ASC""",
            (LEGACY_KEY_GLOB, target_day),
        ).fetchall()
    else:
        rows = db.execute(
            """SELECT settle_key, signal_day, target_day, strategy_id, rule_version, code, protocol_sha256,
                      bar_close, fill_count, day_fees, end_equity, fills_json
               FROM forward_settlements
               WHERE instr(settle_key, ?) = 1 AND target_day=?
               ORDER BY settle_key ASC""",
            (f"{batch.batch_id}:", target_day),
        ).fetchall()
    exp_by_storage = {k.storage_key(legacy_format=batch.is_legacy_key_format): k for k in expected}
    found: dict[str, dict[str, object]] = {}
    extra_keys: list[str] = []
    issues: list[dict[str, object]] = []
    prev_day = previous_official_session(target_day)
    settle_keys = {str(row[0]) for row in rows}
    # An orphaned state cannot be repaired with INSERT on this append-only ledger.
    for sk, *_ in _query_batch_rows_for_day(db, "forward_states", "as_of_day", "state_key", batch, target_day):
        if sk not in settle_keys:
            if sk not in exp_by_storage:
                extra_keys.append(sk)
            issues.append({
                "code": "state_without_settlement",
                "key": exp_by_storage[sk].canonical_label() if sk in exp_by_storage else sk,
                "message": f"收盘状态缺少对应结算行: {sk}",
            })
    for sk, sig_d, tgt_d, sid, ver, code, proto, bar_close, fc, dfee, end_eq, fills_json in rows:
        sk_s = str(sk)
        if sk_s not in exp_by_storage:
            extra_keys.append(sk_s)
            issues.append(
                {
                    "code": "extra_settlement",
                    "key": sk_s,
                    "message": f"目标日 {target_day} 出现预期之外的结算行 {sk_s}",
                }
            )
            continue
        ek = exp_by_storage[sk_s]
        if str(sig_d) != prev_day:
            issues.append({
                "code": "settlement_signal_day_mismatch",
                "key": ek.canonical_label(),
                "message": f"结算信号日 {sig_d} 与上一交易日 {prev_day} 不符",
            })
            continue
        if str(sid) != ek.strategy_id or int(ver) != ek.rule_version or str(code) != ek.code:
            issues.append(
                {
                    "code": "settlement_version_mismatch",
                    "key": ek.canonical_label(),
                    "message": f"既有结算行版本或标的冲突: {sk_s}",
                }
            )
            continue
        exp_proto = proto_by_rule.get(ek.strategy_id, "")
        if exp_proto and str(proto) != exp_proto:
            issues.append(
                {
                    "code": "settlement_protocol_mismatch",
                    "key": ek.canonical_label(),
                    "message": f"既有结算行协议哈希冲突: {sk_s}",
                }
            )
            continue
        st_loaded = _load_state_by_key(db, sk_s)
        if st_loaded is None:
            issues.append(
                {
                    "code": "settlement_missing_state",
                    "key": ek.canonical_label(),
                    "message": f"既有结算行缺少对应收盘状态: {sk_s}",
                }
            )
            continue
        st_obj, st_eq = st_loaded
        prev_sk = ExpectedKey(ek.batch_id, ek.strategy_id, ek.rule_version, ek.code, prev_day).storage_key(
            legacy_format=batch.is_legacy_key_format
        )
        prev_loaded = _load_state_by_key(db, prev_sk)
        if (
            prev_loaded is None
            or prev_loaded[0].as_of_day != prev_day
            or st_obj.as_of_day != target_day
            or any(
                (st.strategy_id, st.rule_version, st.code) != (ek.strategy_id, ek.rule_version, ek.code)
                for st in (prev_loaded[0], st_obj)
            )
            or st_obj.active_days != prev_loaded[0].active_days + 1
        ):
            issues.append({
                "code": "settlement_state_mismatch",
                "key": ek.canonical_label(),
                "message": f"结算行与前后交易日状态不连续: {sk_s}",
            })
            continue
        prev_st = prev_loaded[0]
        cons_err = _validate_state_conservation(st_obj, float(bar_close), st_eq)
        try:
            fills = json.loads(fills_json)
            if (
                not isinstance(fills, list)
                or len(fills) != int(fc)
                or abs(round(sum(float(f["fee"]) for f in fills), 2) - float(dfee)) > 0.001
                or st_obj.trade_count != prev_st.trade_count + int(fc)
                or abs(st_obj.total_fees - prev_st.total_fees - float(dfee)) > 0.001
            ):
                cons_err = "成交明细、笔数或费用不一致"
            else:
                cons_err = cons_err or _validate_settlement_cashflow(prev_st, st_obj, fills, float(bar_close))
        except (TypeError, ValueError, KeyError, OverflowError):
            cons_err = "成交明细格式异常"
        if cons_err or abs(round(st_eq, 2) - round(float(end_eq), 2)) > 0.05:
            issues.append(
                {
                    "code": "settlement_conservation_error",
                    "key": ek.canonical_label(),
                    "message": cons_err or f"既有结算行与收盘状态权益不一致({sk_s})",
                }
            )
            continue
        found[sk_s] = {
            "settle_key": sk_s,
            "fill_count": int(fc),
            "day_fees": float(dfee),
            "end_equity": float(end_eq),
            "bar_close": float(bar_close),
        }
    return found, extra_keys, issues


def _check_lagged_shares_ready(
    snap: MarketSnapshot,
    expected: Sequence[ExpectedKey],
    required_share_day: str,
    *,
    strict_lagged_shares: bool,
) -> list[dict[str, object]]:
    if not strict_lagged_shares:
        return []
    issues: list[dict[str, object]] = []
    need_broad = False
    for ek in expected:
        if not RULE_REQUIRES_LAGGED_SHARES.get(ek.strategy_id, False):
            continue
        need_broad = True
        bars = snap.bars_by_code.get(ek.code, ())
        bar_map = {b.timestamp: b for b in bars}
        req_bar = bar_map.get(required_share_day)
        if req_bar is None or req_bar.shares is None or req_bar.shares <= 0:
            issues.append(
                {
                    "code": "lagged_etf_shares_missing",
                    "key": ek.canonical_label(),
                    "message": f"{ek.code} 缺失滞后披露份额({required_share_day})，{ek.strategy_id} 暂停推进",
                }
            )
    if need_broad and required_share_day not in snap.policy_ctx.broad_computable_days:
        for ek in expected:
            if RULE_REQUIRES_LAGGED_SHARES.get(ek.strategy_id, False):
                issues.append(
                    {
                        "code": "broad_etf_shares_missing",
                        "key": ek.canonical_label(),
                        "message": f"宽基ETF滞后份额未覆盖 {required_share_day}，{ek.strategy_id} 等待数据到齐",
                    }
                )
    return issues


def _dispatch_report_alert(
    db: sqlite3.Connection,
    notifier: AlertNotifier,
    report: ReconciliationReport,
) -> None:
    incident_key = f"{report.batch_id}:{report.due_day}"
    if report.status == "waiting":
        summary = (
            f"纸面前瞻等待数据({report.due_day}): 已结 {report.settled_count}/{report.expected_count}，"
            f"缺失 {len(report.missing_keys)} 项，下次重试 {report.next_retry_at or '待人工核查'}"
        )
        dispatch_dedup_alert(
            db,
            notifier,
            incident_key=incident_key,
            event_kind="first_alert",
            severity="waiting",
            summary=summary,
            stamp=report.checked_at,
        )
    elif report.status == "blocked":
        first_msg = str(report.issues[0]["message"]) if report.issues else "存在阻断性异常"
        summary = (
            f"纸面前瞻阻断({report.due_day}): {first_msg}（已结 {report.settled_count}/{report.expected_count}）"
        )
        had_waiting = (
            db.execute(
                "SELECT 1 FROM forward_alerts WHERE incident_key=? AND event_kind='first_alert'",
                (incident_key,),
            ).fetchone()
            is not None
        )
        ev_kind = "escalation" if had_waiting else "first_alert"
        dispatch_dedup_alert(
            db,
            notifier,
            incident_key=incident_key,
            event_kind=ev_kind,
            severity="blocked",
            summary=summary,
            stamp=report.checked_at,
        )
        if not had_waiting:
            dispatch_dedup_alert(
                db,
                notifier,
                incident_key=incident_key,
                event_kind="escalation",
                severity="blocked",
                summary=summary,
                stamp=report.checked_at,
            )
    elif report.status == "complete":
        had_incident = (
            db.execute(
                "SELECT 1 FROM forward_alerts WHERE incident_key=? AND event_kind IN ('first_alert','escalation')",
                (incident_key,),
            ).fetchone()
            is not None
        )
        if had_incident:
            summary = (
                f"纸面前瞻已恢复完整({report.due_day}): {report.settled_count}/{report.expected_count}，"
                f"成交 {report.trade_fill_count} 笔，次日计划 {report.next_plan_actual}/{report.next_plan_expected}"
            )
            dispatch_dedup_alert(
                db,
                notifier,
                incident_key=incident_key,
                event_kind="recovery",
                severity="recovered",
                summary=summary,
                stamp=report.checked_at,
            )


def _initial_plan_days(
    snap: MarketSnapshot,
    batch_id: str,
    codes: Sequence[str],
    rules: Sequence[tuple[str, int, str, str]],
    now: datetime,
) -> tuple[str, str]:
    last_days = {snap.bars_by_code[c][-1].timestamp if snap.bars_by_code.get(c) else "" for c in codes}
    if len(last_days) != 1 or "" in last_days:
        raise RuntimeError(f"初始化各标的最新行情日不一致或缺失: {sorted(last_days)}")
    started_day = next(iter(last_days))
    target_day = next_official_session(started_day)
    if now >= plan_witness_deadline(target_day):
        raise RuntimeError(f"初始化时间({now.isoformat(timespec='seconds')})已晚于目标日 {target_day} 开盘窗口，拒绝倒填计划")
    expected = [ExpectedKey(batch_id, sid, version, code, target_day) for sid, version, _, _ in rules for code in codes]
    issues = _check_lagged_shares_ready(
        snap, expected, previous_official_session(started_day), strict_lagged_shares=True,
    )
    if issues:
        raise RuntimeError(f"首次计划滞后份额未齐，暂停初始化。{issues[0]['message']}")
    return started_day, target_day


def cmd_init(
    ledger_db: Path,
    research_db: Path,
    codes: Sequence[str],
    *,
    through_day: str | None = None,
    fetch: bool = True,
    now: datetime | None = None,
    history_db: Path | None = None,
    bars_override: Mapping[str, Sequence[OhlcvBar]] | None = None,
    policy_ctx_override: ASharePolicyContext | None = None,
) -> int:
    hashes = verify_frozen_protocol(research_db)
    cur = ensure_shanghai(now)
    stamp = cur.isoformat(timespec="seconds")
    as_of = through_day or expected_due_day(cur)
    snap = build_market_snapshot(
        codes,
        as_of_day=as_of,
        ledger_db=ledger_db,
        now=cur,
        fetch=fetch,
        history_db=history_db,
        bars_override=bars_override,
        policy_ctx_override=policy_ctx_override,
    )

    with SingleWriterLock(ledger_db.with_suffix(ledger_db.suffix + ".lock")):
        with closing(sqlite3.connect(ledger_db)) as db:
            db.execute("BEGIN IMMEDIATE")
            init_ledger_schema(db)
            run_id = f"pf-{stamp[:19].replace(':', '')}"
            _, target_day = _initial_plan_days(snap, run_id, codes, FROZEN_RULES, cur)
            _record_market_snapshot(db, snap)
            prior = db.execute("SELECT protocol_sha256, codes_json FROM forward_runs LIMIT 1").fetchone()
            if prior and (prior[0] != hashes["protocol_sha256"] or sorted(json.loads(prior[1])) != sorted(codes)):
                raise RuntimeError("旧台账协议或标的池不同，保留原库并指定新 --ledger 起跑")
            if prior is None:
                db.execute(
                    "INSERT INTO forward_runs VALUES(?,?,?,?,?,?,?,?)",
                    (
                        run_id,
                        stamp,
                        hashes["protocol_sha256"],
                        hashes["source_sha256"],
                        json.dumps(list(codes)),
                        STANDARD_BENCHMARK_CASH,
                        MIN_FORWARD_DAYS,
                        "实盘零额外资金纸面前瞻：Q003主验证 + Q001/Q002影子观察",
                    ),
                )
            for code in codes:
                bars = snap.bars_by_code[code]
                last_bar = bars[-1]
                ma40 = sum(b.close for b in bars[-40:]) / 40.0
                meta = classify_security(code)
                for sid, ver, role, _label in FROZEN_RULES:
                    st = _load_latest_state(db, sid, code, rule_version=ver)
                    if st is None:
                        st = StrategyState(
                            strategy_id=sid,
                            rule_version=ver,
                            role=role,
                            code=code,
                            as_of_day=last_bar.timestamp,
                            cash=STANDARD_BENCHMARK_CASH,
                            core_shares=0,
                            core_cost_yuan=0.0,
                            core_buy_day="",
                            core_peak=0.0,
                            tactical_tranches=(),
                            used_tiers=(),
                            active_days=0,
                            exposed_days=0,
                            peak_equity=STANDARD_BENCHMARK_CASH,
                            max_drawdown_pct=0.0,
                            prev_above_ma40=(last_bar.close >= ma40),
                            ma40_cross_down_count=0,
                            ma40_cross_up_count=0,
                            trade_count=0,
                            total_fees=0.0,
                            positive_wins=(),
                        )
                        _insert_state(db, st, last_bar.close, stamp)
                    plan = compute_next_day_plan(st, bars, target_day, snap.policy_ctx, meta.decimals)
                    _insert_plan(db, plan, sid, ver, code, hashes["protocol_sha256"], stamp)
            _ensure_legacy_batch_registered(db)
            db.commit()

    print(render_status(ledger_db, research_db, codes))
    return EXIT_COMPLETE


def cmd_init_comparison_batch(
    ledger_db: Path,
    research_db: Path,
    batch_id: str,
    codes: Sequence[str] = DEFAULT_CODES,
    *,
    rules: Sequence[tuple[str, int, str, str]] = ALL_REGISTERED_RULES,
    through_day: str | None = None,
    fetch: bool = True,
    now: datetime | None = None,
    history_db: Path | None = None,
    bars_override: Mapping[str, Sequence[OhlcvBar]] | None = None,
    policy_ctx_override: ASharePolicyContext | None = None,
) -> int:
    """Initialize an isolated common-start multi-strategy comparison batch (e.g. 5 strategies x 5 codes = 25 units).

    Preserves any existing legacy track untouched; all keys are isolated under `{batch_id}:...`.
    """
    if not batch_id or not batch_id[0].isalpha() or ":" in batch_id or "\x00" in batch_id:
        raise ValueError("比较批次 ID 须以字母开头且不能包含键分隔符")
    rule_ids = [r[0] for r in rules]
    _core_hashes, proto_by_rule = verify_protocols_for_rules(research_db, rule_ids)
    cur = ensure_shanghai(now)
    stamp = cur.isoformat(timespec="seconds")
    as_of = through_day or expected_due_day(cur)
    snap = build_market_snapshot(
        codes,
        as_of_day=as_of,
        ledger_db=ledger_db,
        now=cur,
        fetch=fetch,
        history_db=history_db,
        bars_override=bars_override,
        policy_ctx_override=policy_ctx_override,
    )

    with SingleWriterLock(ledger_db.with_suffix(ledger_db.suffix + ".lock")):
        with closing(sqlite3.connect(ledger_db)) as db:
            db.execute("BEGIN IMMEDIATE")
            init_ledger_schema(db)
            if db.execute("SELECT 1 FROM forward_batches WHERE batch_id=?", (batch_id,)).fetchone():
                raise RuntimeError(f"比较批次已存在，禁止覆盖: {batch_id}")
            started_day, target_day = _initial_plan_days(snap, batch_id, codes, rules, cur)
            _record_market_snapshot(db, snap)

            rule_specs = [
                BatchRuleSpec(
                    strategy_id=sid,
                    rule_version=ver,
                    role=role,
                    label=label,
                    start_day=target_day,
                    end_day=None,
                    protocol_sha256=proto_by_rule[sid],
                )
                for sid, ver, role, label in rules
            ]
            batch = BatchManifest(
                batch_id=batch_id,
                started_day=started_day,
                is_legacy_key_format=False,
                rules=tuple(rule_specs),
                codes=tuple(codes),
                seed_cash=STANDARD_BENCHMARK_CASH,
                min_days=MIN_FORWARD_DAYS,
                created_at=stamp,
            )
            db.execute(
                """INSERT INTO forward_batches(
                    batch_id, started_day, is_legacy_key_format, rules_json, codes_json, seed_cash, min_days, created_at
                ) VALUES(?,?,?,?,?,?,?,?)""",
                (
                    batch.batch_id,
                    batch.started_day,
                    0,
                    json.dumps([r.to_dict() for r in rule_specs], ensure_ascii=False, sort_keys=True),
                    json.dumps(list(codes), ensure_ascii=False),
                    STANDARD_BENCHMARK_CASH,
                    MIN_FORWARD_DAYS,
                    stamp,
                ),
            )

            # Create flat 10,000-yuan initial states for all (strategy, code) slots
            states_by_rule_code: dict[tuple[str, str], StrategyState] = {}
            for code in codes:
                bars = snap.bars_by_code[code]
                last_bar = bars[-1]
                ma40 = sum(b.close for b in bars[-40:]) / 40.0
                for sid, ver, role, _label in rules:
                    st = StrategyState(
                        strategy_id=sid,
                        rule_version=ver,
                        role=role,
                        code=code,
                        as_of_day=started_day,
                        cash=STANDARD_BENCHMARK_CASH,
                        core_shares=0,
                        core_cost_yuan=0.0,
                        core_buy_day="",
                        core_peak=0.0,
                        tactical_tranches=(),
                        used_tiers=(),
                        active_days=0,
                        exposed_days=0,
                        peak_equity=STANDARD_BENCHMARK_CASH,
                        max_drawdown_pct=0.0,
                        prev_above_ma40=(last_bar.close >= ma40),
                        ma40_cross_down_count=0,
                        ma40_cross_up_count=0,
                        trade_count=0,
                        total_fees=0.0,
                        positive_wins=(),
                    )
                    sk = ExpectedKey(batch_id, sid, ver, code, started_day).storage_key(legacy_format=False)
                    _insert_state(db, st, last_bar.close, stamp, state_key=sk)
                    states_by_rule_code[(sid, code)] = st

            # Generate initial pre-placed plans for target_day
            for sid, ver, _role, _label in rules:
                if sid == "Q005_MOMENTUM_ROTATION":
                    q5_states = {
                        c: {
                            "cash": states_by_rule_code[(sid, c)].cash,
                            "core_shares": states_by_rule_code[(sid, c)].core_shares,
                            "core_buy_day": states_by_rule_code[(sid, c)].core_buy_day,
                            "extra_meta": states_by_rule_code[(sid, c)].extra_meta_dict(),
                        }
                        for c in codes
                    }
                    q5_plans = compute_q005_plans(
                        strategy_id=sid,
                        codes=codes,
                        states_by_code=q5_states,
                        bars_by_code=snap.bars_by_code,
                        target_day=target_day,
                        decimals_by_code={c: classify_security(c).decimals for c in codes},
                    )
                    for c in codes:
                        pk = ExpectedKey(batch_id, sid, ver, c, target_day).storage_key(legacy_format=False)
                        _insert_plan(db, q5_plans[c], sid, ver, c, proto_by_rule[sid], stamp, plan_key=pk)
                else:
                    for c in codes:
                        meta = classify_security(c)
                        plan = compute_next_day_plan(
                            states_by_rule_code[(sid, c)],
                            snap.bars_by_code[c],
                            target_day,
                            snap.policy_ctx,
                            meta.decimals,
                        )
                        pk = ExpectedKey(batch_id, sid, ver, c, target_day).storage_key(legacy_format=False)
                        _insert_plan(db, plan, sid, ver, c, proto_by_rule[sid], stamp, plan_key=pk)
            db.commit()

    return EXIT_COMPLETE


def run_daily_cycle(
    ledger_db: Path,
    research_db: Path,
    codes: Sequence[str] | None = None,
    *,
    batch_id: str | None = None,
    through_day: str | None = None,
    fetch: bool = True,
    now: datetime | None = None,
    history_db: Path | None = None,
    bars_override: Mapping[str, Sequence[OhlcvBar]] | None = None,
    policy_ctx_override: ASharePolicyContext | None = None,
    suspended_by_day: Mapping[str, Sequence[str]] | None = None,
    strict_lagged_shares: bool = True,
    notifier: AlertNotifier | None = None,
    do_settle: bool = True,
    do_plan: bool = True,
    json_out: Path | None = None,
    preloaded_snapshot: MarketSnapshot | None = None,
    preloaded_snapshot_error: str | None = None,
    lock_already_held: bool = False,
) -> ReconciliationReport:
    """Atomic, reconciled daily cycle: single lock, single immutable snapshot, 5-stage verification."""
    cur = ensure_shanghai(now)
    stamp = cur.isoformat(timespec="seconds")
    active_notifier = notifier or LogOnlyNotifier()

    def _finalize_and_maybe_export(
        db: sqlite3.Connection | None,
        report: ReconciliationReport,
        eff_codes: Sequence[str],
    ) -> ReconciliationReport:
        if db is not None:
            with db:
                _record_reconciliation(db, report)
            _dispatch_report_alert(db, active_notifier, report)
        if json_out is not None and ledger_db.is_file():
            payload = export_status_json(
                ledger_db,
                research_db,
                eff_codes,
                batch_id=batch_id,
                reconciliation=report,
                previous_payload=_read_status_json(json_out),
                now=cur,
                history_db=history_db,
            )
            atomic_write_json(json_out, payload)
        return report

    lock = SingleWriterLock(ledger_db.with_suffix(ledger_db.suffix + ".lock"))
    if not lock_already_held:
        try:
            lock.acquire()
        except WriterLockBusyError as exc:
            due = through_day or expected_due_day(cur)
            rep = ReconciliationReport(
                status="waiting",
                exit_code=EXIT_WAITING,
                batch_id=batch_id or "locked",
                due_day=due,
                latest_complete_day="",
                expected_count=0,
                settled_count=0,
                trade_fill_count=0,
                next_plan_day="",
                next_plan_expected=0,
                next_plan_actual=0,
                missing_keys=(),
                extra_keys=(),
                issues=({"code": "writer_lock_busy", "key": "", "message": sanitize_public_text(str(exc))},),
                next_retry_at=compute_next_retry_at(due, cur),
                retry_count=1,
                snapshot_id="",
                snapshot_digest="",
                checked_at=stamp,
            )
            return rep

    try:
        with closing(sqlite3.connect(ledger_db)) as db:
            with db:
                init_ledger_schema(db)
            batch = _load_active_batch(db, batch_id=batch_id)
            if batch is None:
                verify_frozen_protocol(research_db)
                rep = ReconciliationReport(
                    status="blocked",
                    exit_code=EXIT_BLOCKED,
                    batch_id=batch_id or "uninitialized",
                    due_day=through_day or cur.date().isoformat(),
                    latest_complete_day="",
                    expected_count=0,
                    settled_count=0,
                    trade_fill_count=0,
                    next_plan_day="",
                    next_plan_expected=0,
                    next_plan_actual=0,
                    missing_keys=(),
                    extra_keys=(),
                    issues=({"code": "ledger_not_initialized", "key": "", "message": "台账尚未初始化，缺少激活批次清单"},),
                    next_retry_at="",
                    retry_count=0,
                    snapshot_id="",
                    snapshot_digest="",
                    checked_at=stamp,
                    recovery_steps=("请先检查台账路径并在确认后执行 init 初始化批次",),
                )
                return _finalize_and_maybe_export(db, rep, list(codes or DEFAULT_CODES))

            _core_hashes, proto_by_rule = verify_protocols_for_rules(
                research_db, [r.strategy_id for r in batch.rules]
            )

            eff_codes = list(batch.codes)
            try:
                if through_day:
                    td_date = date.fromisoformat(through_day)
                    due_day = through_day if is_official_session(td_date) else previous_official_session(through_day)
                else:
                    due_day = expected_due_day(cur)
                next_after_due = next_official_session(due_day)
                today_is_open = is_official_session(cur.date())
            except CalendarUnavailable as exc:
                rep = ReconciliationReport(
                    status="blocked",
                    exit_code=EXIT_BLOCKED,
                    batch_id=batch.batch_id,
                    due_day=through_day or cur.date().isoformat(),
                    latest_complete_day=_find_latest_complete_day(db, batch),
                    expected_count=0,
                    settled_count=0,
                    trade_fill_count=0,
                    next_plan_day="",
                    next_plan_expected=0,
                    next_plan_actual=0,
                    missing_keys=(),
                    extra_keys=(),
                    issues=({"code": "calendar_unavailable", "key": "", "message": sanitize_public_text(str(exc))},),
                    next_retry_at="",
                    retry_count=_count_waiting_retries(db, batch.batch_id, through_day or cur.date().isoformat()),
                    snapshot_id="",
                    snapshot_digest="",
                    checked_at=stamp,
                    recovery_steps=("请更新 etf_monitor/calendar.py 的官方交易所休市日历后再恢复运行",),
                )
                return _finalize_and_maybe_export(db, rep, eff_codes)

            latest_complete = _find_latest_complete_day(db, batch)
            expected_due = batch.expected_keys_for_day(due_day)

            # Check for unrecovered forward_break on this batch
            break_row = db.execute(
                """SELECT effective_day, reason FROM forward_batch_events
                   WHERE batch_id=? AND event_type='forward_break'
                   ORDER BY created_at DESC LIMIT 1""",
                (batch.batch_id,),
            ).fetchone()
            if break_row is not None:
                rep = ReconciliationReport(
                    status="blocked",
                    exit_code=EXIT_BLOCKED,
                    batch_id=batch.batch_id,
                    due_day=due_day,
                    latest_complete_day=latest_complete,
                    expected_count=len(expected_due),
                    settled_count=0,
                    trade_fill_count=0,
                    next_plan_day=next_after_due,
                    next_plan_expected=len(batch.expected_keys_for_day(next_after_due)),
                    next_plan_actual=0,
                    missing_keys=(),
                    extra_keys=(),
                    issues=(
                        {
                            "code": "forward_break_active",
                            "key": f"{batch.batch_id}|{break_row[0]}",
                            "message": f"批次在 {break_row[0]} 存在未隔离的前瞻中断: {break_row[1]}",
                        },
                    ),
                    next_retry_at="",
                    retry_count=_count_waiting_retries(db, batch.batch_id, due_day),
                    snapshot_id="",
                    snapshot_digest="",
                    checked_at=stamp,
                    recovery_steps=("请保留当前断档证据，隔离受影响批次并开启新的可审计验证批次，严禁倒填历史计划",),
                )
                return _finalize_and_maybe_export(db, rep, eff_codes)

            # Check version / protocol alignment before any settlement
            ver_issues = _check_batch_rules_against_live(batch, proto_by_rule)
            if ver_issues:
                rep = ReconciliationReport(
                    status="blocked",
                    exit_code=EXIT_BLOCKED,
                    batch_id=batch.batch_id,
                    due_day=due_day,
                    latest_complete_day=latest_complete,
                    expected_count=len(expected_due),
                    settled_count=0,
                    trade_fill_count=0,
                    next_plan_day=next_after_due,
                    next_plan_expected=len(batch.expected_keys_for_day(next_after_due)),
                    next_plan_actual=0,
                    missing_keys=(),
                    extra_keys=(),
                    issues=tuple(ver_issues),
                    next_retry_at="",
                    retry_count=_count_waiting_retries(db, batch.batch_id, due_day),
                    snapshot_id="",
                    snapshot_digest="",
                    checked_at=stamp,
                    recovery_steps=("核对台账批次冻结版本与运行代码版本，禁止用新版本直接续接旧账",),
                )
                return _finalize_and_maybe_export(db, rep, eff_codes)

            pending_days = open_sessions_between(latest_complete, due_day)
            snapshot: MarketSnapshot | None = preloaded_snapshot

            def _ensure_snapshot() -> MarketSnapshot:
                nonlocal snapshot
                if preloaded_snapshot_error is not None:
                    raise RuntimeError(preloaded_snapshot_error)
                if snapshot is None:
                    snapshot = build_market_snapshot(
                        eff_codes,
                        as_of_day=due_day,
                        ledger_db=ledger_db,
                        now=cur,
                        fetch=fetch,
                        history_db=history_db,
                        bars_override=bars_override,
                        policy_ctx_override=policy_ctx_override,
                        suspended_by_day=suspended_by_day,
                    )
                with db:
                    _record_market_snapshot(db, snapshot)
                return snapshot

            # Stage 1..4: settle each pending due session chronologically
            if pending_days:
                # --through-day limits new work, not the search for an immutable later balance.
                key_pattern = LEGACY_KEY_GLOB if batch.is_legacy_key_format else f"{batch.batch_id}:"
                later_records = False
                for table, day_col, key_col in (
                    ("forward_settlements", "target_day", "settle_key"),
                    ("forward_states", "as_of_day", "state_key"),
                ):
                    match_key = f"{key_col} GLOB ?" if batch.is_legacy_key_format else f"instr({key_col}, ?) = 1"
                    if db.execute(
                        f"SELECT 1 FROM {table} WHERE {day_col}>? AND {match_key} LIMIT 1",
                        (pending_days[0], key_pattern),
                    ).fetchone():
                        later_records = True
                        break
                for t_day in pending_days:
                    prev_day = previous_official_session(t_day)
                    exp_t = batch.expected_keys_for_day(t_day)
                    exp_next = batch.expected_keys_for_day(next_official_session(t_day))

                    prev_states, st_missing, st_extra, st_issues = _inspect_day_states(db, batch, prev_day, exp_t)
                    plans_map, pl_missing, pl_extra, pl_issues = _inspect_day_plans(
                        db, batch, t_day, prev_day, exp_t, proto_by_rule
                    )
                    existing_settles, se_extra, se_issues = _inspect_existing_settlements(
                        db, batch, t_day, exp_t, proto_by_rule
                    )
                    remaining_keys = [
                        ek
                        for ek in exp_t
                        if ek.storage_key(legacy_format=batch.is_legacy_key_format) not in existing_settles
                    ]
                    issues = st_issues + pl_issues + se_issues
                    if later_records:
                        issues.append({
                            "code": "settlement_day_gap",
                            "key": t_day,
                            "message": f"{t_day} 未完整对账且已有后续交易日记录，禁止跨日续接",
                        })
                    # Inspect the ledger first. A data outage must not mask a known conflict.
                    blocked = bool(issues) or cur >= remediation_deadline(t_day)
                    if not issues and not do_settle:
                        issues.append({
                            "code": "unsettled_due_day",
                            "key": t_day,
                            "message": f"应结日 {t_day} 尚未完成结算",
                        })
                    if not issues:
                        try:
                            snap = _ensure_snapshot()
                        except Exception as exc:
                            issues.append({
                                "code": "data_fetch_failed",
                                "key": t_day,
                                "message": sanitize_public_text(f"行情加载异常({type(exc).__name__}): {exc}"),
                            })
                    if issues:
                        # Record forward_break if pre-placed plan is missing after witness window
                        if do_settle and pl_missing and cur >= plan_witness_deadline(t_day):
                            with db:
                                _record_batch_event(
                                    db,
                                    batch.batch_id,
                                    "forward_break",
                                    t_day,
                                    f"目标日 {t_day} 缺失事前预挂计划且已过开盘窗口",
                                    {"missing_plans": pl_missing},
                                    stamp,
                                )
                        missing = set(st_missing + pl_missing)
                        if se_issues or later_records or not (st_issues or pl_issues):
                            missing.update(ek.canonical_label() for ek in remaining_keys)
                        rep = ReconciliationReport(
                            status="blocked" if blocked else "waiting",
                            exit_code=EXIT_BLOCKED if blocked else EXIT_WAITING,
                            batch_id=batch.batch_id,
                            due_day=t_day,
                            latest_complete_day=latest_complete,
                            expected_count=len(exp_t),
                            settled_count=len(existing_settles),
                            trade_fill_count=sum(int(v["fill_count"]) for v in existing_settles.values()),
                            next_plan_day=next_official_session(t_day),
                            next_plan_expected=len(exp_next),
                            next_plan_actual=0,
                            missing_keys=tuple(sorted(missing)),
                            extra_keys=tuple(sorted(set(st_extra + pl_extra + se_extra))),
                            issues=tuple(issues),
                            next_retry_at="" if blocked else compute_next_retry_at(t_day, cur),
                            retry_count=_count_waiting_retries(db, batch.batch_id, t_day) + (0 if blocked else 1),
                            snapshot_id=snapshot.snapshot_id if snapshot else "",
                            snapshot_digest=snapshot.bars_digest if snapshot else "",
                            checked_at=stamp,
                            recovery_steps=("核查行情、前序状态、预挂计划及既有结算冲突，缺计划须隔离断档并另开批次",) if blocked else (),
                        )
                        return _finalize_and_maybe_export(db, rep, eff_codes)

                    if remaining_keys:
                        # Validate market data & lagged shares for ALL remaining keys BEFORE committing
                        data_issues: list[dict[str, object]] = []
                        missing_data_keys: list[str] = []
                        prepared_rows: list[tuple[ExpectedKey, StrategyState, OhlcvBar, list[dict[str, object]], str, float, float, float]] = []

                        settle_share_day = previous_official_session(prev_day)
                        share_issues = _check_lagged_shares_ready(
                            snap, remaining_keys, settle_share_day, strict_lagged_shares=strict_lagged_shares
                        )
                        if share_issues:
                            data_issues.extend(share_issues)
                            missing_data_keys.extend(str(it["key"]) for it in share_issues)

                        q005_remaining = [ek for ek in remaining_keys if ek.strategy_id == "Q005_MOMENTUM_ROTATION"]
                        single_remaining = [ek for ek in remaining_keys if ek.strategy_id != "Q005_MOMENTUM_ROTATION"]

                        for ek in single_remaining:
                            sk = ek.storage_key(legacy_format=batch.is_legacy_key_format)
                            prev_sk = ExpectedKey(
                                ek.batch_id, ek.strategy_id, ek.rule_version, ek.code, prev_day
                            ).storage_key(legacy_format=batch.is_legacy_key_format)
                            old_st, old_eq = prev_states[prev_sk]
                            plan_row = plans_map[sk]

                            bar_hit = snap.bar_for(ek.code, t_day)
                            if bar_hit is None:
                                if snap.is_confirmed_suspended(ek.code, t_day):
                                    all_bars = snap.bars_by_code.get(ek.code, ())
                                    bars_before = tuple(b for b in all_bars if b.timestamp < t_day)
                                    if not bars_before or bars_before[-1].timestamp != prev_day:
                                        data_issues.append(
                                            {
                                                "code": "bar_continuity_broken",
                                                "key": ek.canonical_label(),
                                                "message": f"停牌标的 {ek.code} 缺少前序日线 {prev_day}",
                                            }
                                        )
                                        missing_data_keys.append(ek.canonical_label())
                                        continue
                                    new_st, fills, cross_event, susp_bar = _settle_confirmed_suspended_session(
                                        old_st, bars_before, t_day
                                    )
                                    prev_eq = old_st.equity_at(bars_before[-1].close)
                                    new_eq = new_st.equity_at(susp_bar.close)
                                    prepared_rows.append((ek, new_st, susp_bar, fills, cross_event, prev_eq, new_eq, 0.0))
                                    continue
                                missing_data_keys.append(ek.canonical_label())
                                data_issues.append(
                                    {
                                        "code": "missing_market_bar",
                                        "key": ek.canonical_label(),
                                        "message": f"缺失 {ek.code} 在 {t_day} 的收盘行情",
                                    }
                                )
                                continue

                            bars_before, target_bar = bar_hit
                            ohlc_err = _validate_bar_ohlc(target_bar)
                            if ohlc_err:
                                missing_data_keys.append(ek.canonical_label())
                                data_issues.append({"code": "invalid_ohlc", "key": ek.canonical_label(), "message": ohlc_err})
                                continue
                            if not bars_before or bars_before[-1].timestamp != prev_day:
                                data_issues.append(
                                    {
                                        "code": "bar_continuity_broken",
                                        "key": ek.canonical_label(),
                                        "message": f"{ek.code} 交易日序列不连续: 期望前日 {prev_day}，实际 {bars_before[-1].timestamp if bars_before else '无'}",
                                    }
                                )
                                missing_data_keys.append(ek.canonical_label())
                                continue
                            if abs(float(plan_row["signal_close"]) - bars_before[-1].close) > max(1e-4, 0.002 * bars_before[-1].close):
                                data_issues.append(
                                    {
                                        "code": "signal_close_mismatch",
                                        "key": ek.canonical_label(),
                                        "message": f"{ek.code} 计划信号收盘价({plan_row['signal_close']})与历史前收({bars_before[-1].close})不一致",
                                    }
                                )
                                continue
                            prev_cons_err = _validate_state_conservation(old_st, bars_before[-1].close, old_eq)
                            if prev_cons_err:
                                data_issues.append(
                                    {"code": "prev_state_conservation_error", "key": ek.canonical_label(), "message": prev_cons_err}
                                )
                                continue

                            meta = classify_security(ek.code)
                            prev_eq = old_st.equity_at(bars_before[-1].close)
                            try:
                                new_st, fills, cross_event = settle_one_session(
                                    old_st, bars_before, target_bar, snap.policy_ctx, meta,
                                    recorded_plan=plan_row,
                                )
                            except PlanConflict as exc:
                                data_issues.append({"code": "plan_drift", "key": ek.canonical_label(), "message": str(exc)})
                                continue
                            cf_err = _validate_settlement_cashflow(old_st, new_st, fills, target_bar.close)
                            if cf_err:
                                data_issues.append({"code": "settlement_conservation_error", "key": ek.canonical_label(), "message": cf_err})
                                continue
                            new_eq = new_st.equity_at(target_bar.close)
                            day_fees = round(sum(float(f["fee"]) for f in fills), 2)
                            prepared_rows.append((ek, new_st, target_bar, fills, cross_event, prev_eq, new_eq, day_fees))

                        # Cross-slot portfolio settlement for Q005_MOMENTUM_ROTATION (all codes evaluated together!)
                        if q005_remaining:
                            q5_all_keys = [ek for ek in exp_t if ek.strategy_id == "Q005_MOMENTUM_ROTATION"]
                            q5_ok = True
                            q5_bars_before: dict[str, tuple[OhlcvBar, ...]] = {}
                            q5_target_bars: dict[str, OhlcvBar] = {}
                            q5_states_in: dict[str, dict[str, object]] = {}
                            q5_old_objs: dict[str, StrategyState] = {}
                            q5_metas: dict[str, SecurityMeta] = {}
                            q5_suspended: set[str] = set()
                            for ek in q5_all_keys:
                                sk = ek.storage_key(legacy_format=batch.is_legacy_key_format)
                                prev_sk = ExpectedKey(
                                    ek.batch_id, ek.strategy_id, ek.rule_version, ek.code, prev_day
                                ).storage_key(legacy_format=batch.is_legacy_key_format)
                                old_st, old_eq = prev_states[prev_sk]
                                plan_row = plans_map[sk]
                                bar_hit = snap.bar_for(ek.code, t_day)
                                if bar_hit is None:
                                    if snap.is_confirmed_suspended(ek.code, t_day):
                                        all_bars = snap.bars_by_code.get(ek.code, ())
                                        bb = tuple(b for b in all_bars if b.timestamp < t_day)
                                        if not bb or bb[-1].timestamp != prev_day:
                                            data_issues.append(
                                                {"code": "bar_continuity_broken", "key": ek.canonical_label(), "message": f"Q005 停牌标的 {ek.code} 缺少前序日线 {prev_day}"}
                                            )
                                            missing_data_keys.append(ek.canonical_label())
                                            q5_ok = False
                                            continue
                                        q5_suspended.add(ek.code)
                                        prev_b = bb[-1]
                                        tb = _frozen_bar(prev_b, t_day)
                                    else:
                                        missing_data_keys.append(ek.canonical_label())
                                        data_issues.append(
                                            {"code": "missing_market_bar", "key": ek.canonical_label(), "message": f"Q005 缺失 {ek.code} 在 {t_day} 的收盘行情，整组等待"}
                                        )
                                        q5_ok = False
                                        continue
                                else:
                                    bb, tb = bar_hit
                                    ohlc_err = _validate_bar_ohlc(tb)
                                    if ohlc_err:
                                        missing_data_keys.append(ek.canonical_label())
                                        data_issues.append({"code": "invalid_ohlc", "key": ek.canonical_label(), "message": ohlc_err})
                                        q5_ok = False
                                        continue
                                    if not bb or bb[-1].timestamp != prev_day:
                                        data_issues.append(
                                            {"code": "bar_continuity_broken", "key": ek.canonical_label(), "message": f"Q005 {ek.code} 交易日序列不连续"}
                                        )
                                        missing_data_keys.append(ek.canonical_label())
                                        q5_ok = False
                                        continue
                                    if abs(float(plan_row["signal_close"]) - bb[-1].close) > max(1e-4, 0.002 * bb[-1].close):
                                        data_issues.append(
                                            {"code": "signal_close_mismatch", "key": ek.canonical_label(), "message": f"Q005 {ek.code} 信号收盘价不一致"}
                                        )
                                        q5_ok = False
                                        continue
                                prev_cons_err = _validate_state_conservation(old_st, bb[-1].close, old_eq)
                                if prev_cons_err:
                                    data_issues.append({"code": "prev_state_conservation_error", "key": ek.canonical_label(), "message": prev_cons_err})
                                    q5_ok = False
                                    continue
                                q5_bars_before[ek.code] = bb
                                q5_target_bars[ek.code] = tb
                                q5_old_objs[ek.code] = old_st
                                q5_metas[ek.code] = classify_security(ek.code)
                                q5_states_in[ek.code] = {
                                    "cash": old_st.cash,
                                    "core_shares": old_st.core_shares,
                                    "core_cost_yuan": old_st.core_cost_yuan,
                                    "core_buy_day": old_st.core_buy_day,
                                    "positive_wins": old_st.positive_wins,
                                    "extra_meta": old_st.extra_meta_dict(),
                                }
                            if q5_ok:
                                try:
                                    q5_res = settle_q005_sessions(
                                        strategy_id="Q005_MOMENTUM_ROTATION",
                                        codes=[ek.code for ek in q5_all_keys],
                                        states_by_code=q5_states_in,
                                        bars_before_by_code=q5_bars_before,
                                        target_bars_by_code=q5_target_bars,
                                        metas_by_code=q5_metas,
                                        exec_cfg=ExecutionConfig(strict=True),
                                        suspended_codes=frozenset(q5_suspended),
                                        recorded_plans={
                                            key.code: plans_map[key.storage_key(legacy_format=batch.is_legacy_key_format)]
                                            for key in q5_all_keys
                                        },
                                    )
                                except RotationDataGap as exc:
                                    for key in q5_all_keys:
                                        missing_data_keys.append(key.canonical_label())
                                        data_issues.append({"code": "rotation_data_gap", "key": key.canonical_label(), "message": str(exc)})
                                    q5_ok = False
                                except PlanConflict as exc:
                                    conflict = next(key for key in q5_all_keys if key.code == exc.code)
                                    data_issues.append({"code": "plan_drift", "key": conflict.canonical_label(), "message": str(exc)})
                                    q5_ok = False
                            if q5_ok:
                                rem_codes = {ek.code for ek in q005_remaining}
                                for ek in q5_all_keys:
                                    if ek.code not in rem_codes:
                                        continue
                                    old_st = q5_old_objs[ek.code]
                                    bb = q5_bars_before[ek.code]
                                    tb = q5_target_bars[ek.code]
                                    res = q5_res[ek.code]
                                    fills = list(res["fills"])  # type: ignore[arg-type]
                                    after_closes = [b.close for b in bb[-39:]] + [tb.close]
                                    new_ma40 = sum(after_closes) / len(after_closes)
                                    now_above = tb.close >= new_ma40
                                    cross_event = ""
                                    c_down = old_st.ma40_cross_down_count
                                    c_up = old_st.ma40_cross_up_count
                                    if old_st.prev_above_ma40 is True and not now_above:
                                        c_down += 1
                                        cross_event = "DOWN"
                                    elif old_st.prev_above_ma40 is False and now_above:
                                        c_up += 1
                                        cross_event = "UP"
                                    new_cash = float(res["cash"])
                                    new_shares = int(res["core_shares"])
                                    new_eq = new_cash + new_shares * tb.close
                                    peak_eq = max(old_st.peak_equity, new_eq)
                                    dd_pct = (new_eq / peak_eq - 1.0) * 100.0 if peak_eq > 0 else 0.0
                                    max_dd = min(old_st.max_drawdown_pct, dd_pct)
                                    day_fees = round(sum(float(f["fee"]) for f in fills), 2)
                                    new_st = StrategyState(
                                        strategy_id=ek.strategy_id,
                                        rule_version=ek.rule_version,
                                        role=old_st.role,
                                        code=ek.code,
                                        as_of_day=t_day,
                                        cash=round(new_cash, 6),
                                        core_shares=new_shares,
                                        core_cost_yuan=float(res["core_cost_yuan"]),
                                        core_buy_day=str(res["core_buy_day"]),
                                        core_peak=0.0,
                                        tactical_tranches=(),
                                        used_tiers=(),
                                        active_days=old_st.active_days + 1,
                                        exposed_days=old_st.exposed_days + (1 if new_shares > 0 else 0),
                                        peak_equity=round(peak_eq, 6),
                                        max_drawdown_pct=round(max_dd, 4),
                                        prev_above_ma40=now_above,
                                        ma40_cross_down_count=c_down,
                                        ma40_cross_up_count=c_up,
                                        trade_count=old_st.trade_count + len(fills),
                                        total_fees=round(old_st.total_fees + day_fees, 4),
                                        positive_wins=tuple(res["positive_wins"]),  # type: ignore[arg-type]
                                        extra_meta_json=json.dumps(
                                            {"q005": res["q005_meta"], **({"suspended_day": t_day} if ek.code in q5_suspended else {})},
                                            sort_keys=True, ensure_ascii=False,
                                        ),
                                    )
                                    cf_err = _validate_settlement_cashflow(old_st, new_st, fills, tb.close)
                                    if cf_err:
                                        data_issues.append({"code": "settlement_conservation_error", "key": ek.canonical_label(), "message": cf_err})
                                        continue
                                    prev_eq = old_st.equity_at(bb[-1].close)
                                    prepared_rows.append((ek, new_st, tb, fills, cross_event, prev_eq, new_eq, day_fees))

                        if data_issues:
                            hard_codes = {"plan_drift", "signal_close_mismatch", "prev_state_conservation_error", "settlement_conservation_error"}
                            has_hard = any(str(it["code"]) in hard_codes for it in data_issues)
                            is_expired = cur >= remediation_deadline(t_day)
                            is_blocked = has_hard or is_expired
                            retries = _count_waiting_retries(db, batch.batch_id, t_day) + (0 if is_blocked else 1)
                            rep = ReconciliationReport(
                                status="blocked" if is_blocked else "waiting",
                                exit_code=EXIT_BLOCKED if is_blocked else EXIT_WAITING,
                                batch_id=batch.batch_id,
                                due_day=t_day,
                                latest_complete_day=latest_complete,
                                expected_count=len(exp_t),
                                settled_count=len(existing_settles),
                                trade_fill_count=sum(int(v["fill_count"]) for v in existing_settles.values()),
                                next_plan_day=next_official_session(t_day),
                                next_plan_expected=len(exp_next),
                                next_plan_actual=0,
                                missing_keys=tuple(sorted(set(missing_data_keys))),
                                extra_keys=(),
                                issues=tuple(data_issues),
                                next_retry_at="" if is_blocked else compute_next_retry_at(t_day, cur),
                                retry_count=retries,
                                snapshot_id=snap.snapshot_id,
                                snapshot_digest=snap.bars_digest,
                                checked_at=stamp,
                                recovery_steps=("已过补救窗口或存在数据冲突，请人工核查行情复权/份额后再决定恢复或新开批次",) if is_blocked else (),
                            )
                            return _finalize_and_maybe_export(db, rep, eff_codes)

                        # Atomic all-or-nothing commit for all remaining keys of day t_day
                        db.execute("BEGIN IMMEDIATE")
                        try:
                            for ek, new_st, target_bar, fills, cross_event, prev_eq, new_eq, day_fees in prepared_rows:
                                sk = ek.storage_key(legacy_format=batch.is_legacy_key_format)
                                day_ret = round((new_eq / prev_eq - 1.0) * 100.0, 2) if prev_eq > 0 else 0.0
                                _insert_state(db, new_st, target_bar.close, stamp, state_key=sk)
                                db.execute(
                                    """INSERT INTO forward_settlements(
                                        settle_key, signal_day, target_day, strategy_id, rule_version, code, protocol_sha256,
                                        bar_open, bar_high, bar_low, bar_close, bar_shares,
                                        fills_json, fill_count, day_fees, end_equity, day_return_pct, ma40_cross_event, settled_at
                                    ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                                    (
                                        sk,
                                        prev_day,
                                        t_day,
                                        ek.strategy_id,
                                        ek.rule_version,
                                        ek.code,
                                        proto_by_rule[ek.strategy_id],
                                        target_bar.open,
                                        target_bar.high,
                                        target_bar.low,
                                        target_bar.close,
                                        target_bar.shares,
                                        json.dumps(fills, ensure_ascii=False),
                                        len(fills),
                                        day_fees,
                                        round(new_eq, 2),
                                        day_ret,
                                        cross_event,
                                        stamp,
                                    ),
                                )
                            db.commit()
                        except Exception:
                            db.rollback()
                            raise

                    latest_complete = _find_latest_complete_day(db, batch)
                    if latest_complete < t_day:
                        rep = ReconciliationReport(
                            status="blocked",
                            exit_code=EXIT_BLOCKED,
                            batch_id=batch.batch_id,
                            due_day=t_day,
                            latest_complete_day=latest_complete,
                            expected_count=len(exp_t),
                            settled_count=0,
                            trade_fill_count=0,
                            next_plan_day=next_official_session(t_day),
                            next_plan_expected=len(exp_next),
                            next_plan_actual=0,
                            missing_keys=(),
                            extra_keys=(),
                            issues=({"code": "post_settle_verify_failed", "key": t_day, "message": "结算提交后终检未通过"},),
                            next_retry_at="",
                            retry_count=_count_waiting_retries(db, batch.batch_id, t_day),
                            snapshot_id=snap.snapshot_id,
                            snapshot_digest=snap.bars_digest,
                            checked_at=stamp,
                            recovery_steps=("检查台账完整性并核对结算记录",),
                        )
                        return _finalize_and_maybe_export(db, rep, eff_codes)

            # Stage 5: verify or generate next-day plans for `next_plan_day = next_official_session(latest_complete)`
            next_plan_day = next_official_session(latest_complete)
            exp_next = batch.expected_keys_for_day(next_plan_day)
            existing_next_plans, next_missing, next_extra, next_plan_issues = _inspect_day_plans(
                db, batch, next_plan_day, latest_complete, exp_next, proto_by_rule
            )
            non_missing_next_issues = [it for it in next_plan_issues if it["code"] != "missing_plan"]
            if non_missing_next_issues:
                rep = ReconciliationReport(
                    status="blocked",
                    exit_code=EXIT_BLOCKED,
                    batch_id=batch.batch_id,
                    due_day=due_day,
                    latest_complete_day=latest_complete,
                    expected_count=len(expected_due),
                    settled_count=len(expected_due) if latest_complete >= due_day else 0,
                    trade_fill_count=0,
                    next_plan_day=next_plan_day,
                    next_plan_expected=len(exp_next),
                    next_plan_actual=len(existing_next_plans),
                    missing_keys=tuple(next_missing),
                    extra_keys=tuple(next_extra),
                    issues=tuple(non_missing_next_issues),
                    next_retry_at="",
                    retry_count=_count_waiting_retries(db, batch.batch_id, due_day),
                    snapshot_id=snapshot.snapshot_id if snapshot else "",
                    snapshot_digest=snapshot.bars_digest if snapshot else "",
                    checked_at=stamp,
                    recovery_steps=("核查次日预挂计划冲突、摘要或见证时间异常",),
                )
                return _finalize_and_maybe_export(db, rep, eff_codes)

            if do_plan and next_missing:
                if cur >= plan_witness_deadline(next_plan_day):
                    with db:
                        _record_batch_event(
                            db,
                            batch.batch_id,
                            "forward_break",
                            next_plan_day,
                            f"次日计划({next_plan_day})未在开盘前生成，禁止事后补造",
                            {"missing_next_plans": next_missing},
                            stamp,
                        )
                    rep = ReconciliationReport(
                        status="blocked",
                        exit_code=EXIT_BLOCKED,
                        batch_id=batch.batch_id,
                        due_day=due_day,
                        latest_complete_day=latest_complete,
                        expected_count=len(expected_due),
                        settled_count=len(expected_due),
                        trade_fill_count=0,
                        next_plan_day=next_plan_day,
                        next_plan_expected=len(exp_next),
                        next_plan_actual=len(existing_next_plans),
                        missing_keys=tuple(next_missing),
                        extra_keys=tuple(next_extra),
                        issues=(
                            {
                                "code": "next_plan_window_expired",
                                "key": next_plan_day,
                                "message": f"次日 {next_plan_day} 开盘窗口已过，禁止事后补造预挂计划",
                            },
                        ),
                        next_retry_at="",
                        retry_count=_count_waiting_retries(db, batch.batch_id, due_day),
                        snapshot_id=snapshot.snapshot_id if snapshot else "",
                        snapshot_digest=snapshot.bars_digest if snapshot else "",
                        checked_at=stamp,
                        recovery_steps=("已记录前瞻中断，请隔离该段并另开新批次",),
                    )
                    return _finalize_and_maybe_export(db, rep, eff_codes)

                try:
                    snap = _ensure_snapshot()
                except Exception as exc:
                    is_expired = cur >= remediation_deadline(latest_complete)
                    retries = _count_waiting_retries(db, batch.batch_id, latest_complete) + (0 if is_expired else 1)
                    rep = ReconciliationReport(
                        status="blocked" if is_expired else "waiting",
                        exit_code=EXIT_BLOCKED if is_expired else EXIT_WAITING,
                        batch_id=batch.batch_id,
                        due_day=due_day,
                        latest_complete_day=latest_complete,
                        expected_count=len(expected_due),
                        settled_count=len(expected_due),
                        trade_fill_count=0,
                        next_plan_day=next_plan_day,
                        next_plan_expected=len(exp_next),
                        next_plan_actual=len(existing_next_plans),
                        missing_keys=tuple(next_missing),
                        extra_keys=(),
                        issues=(
                            {
                                "code": "plan_snapshot_failed",
                                "key": next_plan_day,
                                "message": sanitize_public_text(f"次日计划行情加载失败({type(exc).__name__}): {exc}"),
                            },
                        ),
                        next_retry_at="" if is_expired else compute_next_retry_at(latest_complete, cur),
                        retry_count=retries,
                        snapshot_id="",
                        snapshot_digest="",
                        checked_at=stamp,
                    )
                    return _finalize_and_maybe_export(db, rep, eff_codes)

                # Validate lagged shares cutoff (T-1) before generating T+1 plans
                plan_share_day = previous_official_session(latest_complete)
                remaining_next = [
                    ek
                    for ek in exp_next
                    if ek.storage_key(legacy_format=batch.is_legacy_key_format) not in existing_next_plans
                ]
                plan_issues = _check_lagged_shares_ready(
                    snap, remaining_next, plan_share_day, strict_lagged_shares=strict_lagged_shares
                )
                prepared_plans: list[tuple[ExpectedKey, dict[str, object]]] = []
                if not plan_issues:
                    q5_next_keys = [ek for ek in remaining_next if ek.strategy_id == "Q005_MOMENTUM_ROTATION"]
                    single_next_keys = [ek for ek in remaining_next if ek.strategy_id != "Q005_MOMENTUM_ROTATION"]

                    for ek in single_next_keys:
                        bars = snap.bars_by_code.get(ek.code, ())
                        if not bars or bars[-1].timestamp != latest_complete:
                            plan_issues.append(
                                {
                                    "code": "plan_bar_missing",
                                    "key": ek.canonical_label(),
                                    "message": f"生成次日计划缺失 {ek.code} 在 {latest_complete} 的收盘行情",
                                }
                            )
                            continue
                        st_sk = ExpectedKey(
                            ek.batch_id, ek.strategy_id, ek.rule_version, ek.code, latest_complete
                        ).storage_key(legacy_format=batch.is_legacy_key_format)
                        loaded_st = _load_state_by_key(db, st_sk)
                        if loaded_st is None:
                            plan_issues.append(
                                {
                                    "code": "missing_state_for_plan",
                                    "key": ek.canonical_label(),
                                    "message": f"生成次日计划缺少 {latest_complete} 状态行",
                                }
                            )
                            continue
                        st_obj, _ = loaded_st
                        meta = classify_security(ek.code)
                        plan_obj = compute_next_day_plan(st_obj, bars, next_plan_day, snap.policy_ctx, meta.decimals)
                        prepared_plans.append((ek, plan_obj))

                    if q5_next_keys:
                        q5_all_next = [ek for ek in exp_next if ek.strategy_id == "Q005_MOMENTUM_ROTATION"]
                        q5_bars_map: dict[str, tuple[OhlcvBar, ...]] = {}
                        q5_states_map: dict[str, dict[str, object]] = {}
                        q5_dec_map: dict[str, int] = {}
                        q5_plan_ok = True
                        for ek in q5_all_next:
                            bars = snap.bars_by_code.get(ek.code, ())
                            if not bars or bars[-1].timestamp != latest_complete:
                                plan_issues.append(
                                    {"code": "plan_bar_missing", "key": ek.canonical_label(), "message": f"Q005 生成次日计划缺失 {ek.code} 在 {latest_complete} 行情，整组等待"}
                                )
                                q5_plan_ok = False
                                continue
                            st_sk = ExpectedKey(
                                ek.batch_id, ek.strategy_id, ek.rule_version, ek.code, latest_complete
                            ).storage_key(legacy_format=batch.is_legacy_key_format)
                            loaded_st = _load_state_by_key(db, st_sk)
                            if loaded_st is None:
                                plan_issues.append(
                                    {"code": "missing_state_for_plan", "key": ek.canonical_label(), "message": f"Q005 缺少 {latest_complete} 状态行"}
                                )
                                q5_plan_ok = False
                                continue
                            st_obj, _ = loaded_st
                            q5_bars_map[ek.code] = bars
                            q5_dec_map[ek.code] = classify_security(ek.code).decimals
                            q5_states_map[ek.code] = {
                                "cash": st_obj.cash,
                                "core_shares": st_obj.core_shares,
                                "core_buy_day": st_obj.core_buy_day,
                                "extra_meta": st_obj.extra_meta_dict(),
                            }
                        if q5_plan_ok:
                            try:
                                q5_plans_map = compute_q005_plans(
                                    strategy_id="Q005_MOMENTUM_ROTATION",
                                    codes=[ek.code for ek in q5_all_next],
                                    states_by_code=q5_states_map,
                                    bars_by_code=q5_bars_map,
                                    target_day=next_plan_day,
                                    decimals_by_code=q5_dec_map,
                                )
                            except RotationDataGap as exc:
                                for ek in q5_next_keys:
                                    plan_issues.append({"code": "rotation_data_gap", "key": ek.canonical_label(), "message": str(exc)})
                            else:
                                for ek in q5_next_keys:
                                    prepared_plans.append((ek, q5_plans_map[ek.code]))

                if plan_issues:
                    is_expired = cur >= remediation_deadline(latest_complete)
                    retries = _count_waiting_retries(db, batch.batch_id, due_day) + (0 if is_expired else 1)
                    rep = ReconciliationReport(
                        status="blocked" if is_expired else "waiting",
                        exit_code=EXIT_BLOCKED if is_expired else EXIT_WAITING,
                        batch_id=batch.batch_id,
                        due_day=due_day,
                        latest_complete_day=latest_complete,
                        expected_count=len(expected_due),
                        settled_count=len(expected_due),
                        trade_fill_count=0,
                        next_plan_day=next_plan_day,
                        next_plan_expected=len(exp_next),
                        next_plan_actual=len(existing_next_plans),
                        missing_keys=tuple(sorted(set(str(it["key"]) for it in plan_issues))),
                        extra_keys=(),
                        issues=tuple(plan_issues),
                        next_retry_at="" if is_expired else compute_next_retry_at(latest_complete, cur),
                        retry_count=retries,
                        snapshot_id=snap.snapshot_id,
                        snapshot_digest=snap.bars_digest,
                        checked_at=stamp,
                    )
                    return _finalize_and_maybe_export(db, rep, eff_codes)

                db.execute("BEGIN IMMEDIATE")
                try:
                    for ek, plan_obj in prepared_plans:
                        pk = ek.storage_key(legacy_format=batch.is_legacy_key_format)
                        _insert_plan(
                            db,
                            plan_obj,
                            ek.strategy_id,
                            ek.rule_version,
                            ek.code,
                            proto_by_rule[ek.strategy_id],
                            stamp,
                            plan_key=pk,
                        )
                    # Verify before committing. A failed append must leave planning retryable.
                    verified, missing, extra, next_plan_issues = _inspect_day_plans(
                        db, batch, next_plan_day, latest_complete, exp_next, proto_by_rule
                    )
                    if next_plan_issues:
                        db.rollback()
                    else:
                        db.commit()
                        existing_next_plans, next_missing, next_extra = verified, missing, extra
                except Exception:
                    db.rollback()
                    raise

            # Only an explicit settle-only command may finish before next-day planning.
            final_issues = [] if do_settle and not do_plan else list(next_plan_issues)
            final_missing = list(next_missing)
            final_extra = list(next_extra)
            if due_day > batch.started_day:
                settles_due, se_extra, se_issues = _inspect_existing_settlements(
                    db, batch, due_day, expected_due, proto_by_rule
                )
                settled_cnt = len(settles_due)
                trade_fills = sum(int(v["fill_count"]) for v in settles_due.values())
                final_issues.extend(se_issues)
                final_extra.extend(se_extra)
                if settled_cnt != len(expected_due):
                    final_missing.extend(
                        ek.canonical_label() for ek in expected_due
                        if ek.storage_key(legacy_format=batch.is_legacy_key_format) not in settles_due
                    )
                    final_issues.append({
                        "code": "settlement_incomplete", "key": due_day,
                        "message": f"应结日 {due_day} 仅核验通过 {settled_cnt}/{len(expected_due)} 条结算",
                    })
            else:
                settled_cnt = 0
                trade_fills = 0

            is_not_due = (
                through_day is None
                and not pending_days
                and (not today_is_open or (cur.hour, cur.minute) < CLOSE_CUTOFF_HHMM)
                and latest_complete >= due_day
                and not next_missing
            )
            final_status = "not_due" if is_not_due else "complete"
            exit_code = EXIT_COMPLETE
            if final_issues:
                retryable = (
                    not do_plan and not do_settle
                    and all(issue["code"] == "missing_plan" for issue in final_issues)
                    and cur < remediation_deadline(latest_complete)
                )
                final_status = "waiting" if retryable else "blocked"
                exit_code = EXIT_WAITING if retryable else EXIT_BLOCKED
            rep = ReconciliationReport(
                status=final_status,
                exit_code=exit_code,
                batch_id=batch.batch_id,
                due_day=due_day,
                latest_complete_day=latest_complete,
                expected_count=len(expected_due) if due_day > batch.started_day else 0,
                settled_count=settled_cnt,
                trade_fill_count=trade_fills,
                next_plan_day=next_plan_day,
                next_plan_expected=len(exp_next),
                next_plan_actual=len(existing_next_plans),
                missing_keys=tuple(sorted(set(final_missing))),
                extra_keys=tuple(sorted(set(final_extra))),
                issues=tuple(final_issues),
                next_retry_at=compute_next_retry_at(latest_complete, cur) if exit_code == EXIT_WAITING else "",
                retry_count=_count_waiting_retries(db, batch.batch_id, due_day) + int(exit_code == EXIT_WAITING),
                snapshot_id=snapshot.snapshot_id if snapshot else "",
                snapshot_digest=snapshot.bars_digest if snapshot else "",
                checked_at=stamp,
                recovery_steps=("核查结算及次日计划差异，禁止开盘后补造计划",) if exit_code == EXIT_BLOCKED else (),
            )
            return _finalize_and_maybe_export(db, rep, eff_codes)
    finally:
        if not lock_already_held:
            lock.release()


def _read_status_json(path: Path) -> dict[str, object] | None:
    try:
        obj = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return obj if isinstance(obj, dict) else None


def _combined_report(reports: Sequence[ReconciliationReport]) -> ReconciliationReport:
    """Expose the worst status, the common completion date and totals across active batches."""
    if len(reports) == 1:
        return reports[0]
    ordered = sorted(reports, key=lambda r: r.exit_code, reverse=True)
    worst = ordered[0]
    return replace(
        worst,
        batch_id="all",
        due_day=max(r.due_day for r in reports),
        latest_complete_day=min(r.latest_complete_day for r in reports),
        expected_count=sum(r.expected_count for r in reports),
        settled_count=sum(r.settled_count for r in reports),
        trade_fill_count=sum(r.trade_fill_count for r in reports),
        next_plan_day=max(r.next_plan_day for r in reports),
        next_plan_expected=sum(r.next_plan_expected for r in reports),
        next_plan_actual=sum(r.next_plan_actual for r in reports),
        missing_keys=tuple(k for r in ordered for k in r.missing_keys),
        extra_keys=tuple(k for r in ordered for k in r.extra_keys),
        issues=tuple(
            {**issue, "message": f"{r.batch_id} · {issue.get('message', '')}"}
            for r in ordered for issue in r.issues
        ),
        next_retry_at=min((r.next_retry_at for r in reports if r.next_retry_at), default=""),
        retry_count=max(r.retry_count for r in reports),
        recovery_steps=tuple(dict.fromkeys(s for r in ordered for s in r.recovery_steps)),
    )


def run_all_batches(
    ledger_db: Path,
    research_db: Path,
    *,
    through_day: str | None = None,
    fetch: bool = True,
    now: datetime | None = None,
    history_db: Path | None = None,
    bars_override: Mapping[str, Sequence[OhlcvBar]] | None = None,
    policy_ctx_override: ASharePolicyContext | None = None,
    suspended_by_day: Mapping[str, Sequence[str]] | None = None,
    strict_lagged_shares: bool = True,
    notifier: AlertNotifier | None = None,
    json_out: Path | None = None,
    reconcile_only: bool = False,
) -> list[ReconciliationReport]:
    """Run all active batches sequentially in one process sharing a SINGLE immutable MarketSnapshot."""
    cur = ensure_shanghai(now)
    lock = SingleWriterLock(ledger_db.with_suffix(ledger_db.suffix + ".lock"))
    lock.acquire()
    try:
        with closing(sqlite3.connect(ledger_db)) as db:
            with db:
                init_ledger_schema(db)
            batches = _load_all_batches(db)
        if not batches:
            return [
                run_daily_cycle(
                    ledger_db,
                    research_db,
                    through_day=through_day,
                    fetch=fetch,
                    now=cur,
                    history_db=history_db,
                    bars_override=bars_override,
                    policy_ctx_override=policy_ctx_override,
                    suspended_by_day=suspended_by_day,
                    strict_lagged_shares=strict_lagged_shares,
                    notifier=notifier,
                    json_out=json_out,
                    lock_already_held=True,
                )
            ]
        union_codes = sorted({c for b in batches for c in b.codes})
        shared_snap: MarketSnapshot | None = None
        snapshot_error = None
        if not reconcile_only:
            try:
                due = through_day or expected_due_day(cur)
                shared_snap = build_market_snapshot(
                    union_codes,
                    as_of_day=due,
                    ledger_db=ledger_db,
                    now=cur,
                    fetch=fetch,
                    history_db=history_db,
                    bars_override=bars_override,
                    policy_ctx_override=policy_ctx_override,
                    suspended_by_day=suspended_by_day,
                )
            except Exception as exc:
                # Each batch that actually needs data must see the same failed attempt.
                snapshot_error = sanitize_public_text(f"{type(exc).__name__}: {exc}")

        reports: list[ReconciliationReport] = []
        for b in batches:
            rep = run_daily_cycle(
                ledger_db,
                research_db,
                list(b.codes),
                batch_id=b.batch_id,
                through_day=through_day,
                fetch=fetch,
                now=cur,
                history_db=history_db,
                bars_override=bars_override,
                policy_ctx_override=policy_ctx_override,
                suspended_by_day=suspended_by_day,
                strict_lagged_shares=strict_lagged_shares,
                notifier=notifier,
                do_settle=not reconcile_only,
                do_plan=not reconcile_only,
                preloaded_snapshot=shared_snap,
                preloaded_snapshot_error=snapshot_error,
                lock_already_held=True,
            )
            reports.append(rep)
        if json_out is not None:
            payload = export_status_json(
                ledger_db, research_db, union_codes, batch_reports=reports,
                previous_payload=_read_status_json(json_out), now=cur, history_db=history_db,
            )
            atomic_write_json(json_out, payload)
        return reports
    finally:
        lock.release()


def _watchdog_batch(
    db: sqlite3.Connection, batch: BatchManifest, cur: datetime, due_day: str, next_day: str,
) -> ReconciliationReport:
    latest = _find_latest_complete_day(db, batch)
    expected = batch.expected_keys_for_day(due_day) if due_day > batch.started_day else []
    next_keys = batch.expected_keys_for_day(next_day)
    deadline = datetime.combine(
        date.fromisoformat(due_day),
        datetime.min.time().replace(hour=WATCHDOG_EVENING_DEADLINE_HHMM[0], minute=WATCHDOG_EVENING_DEADLINE_HHMM[1]),
        tzinfo=cur.tzinfo,
    )
    issues: list[dict[str, object]] = []
    missing: list[str] = []
    extra: list[str] = []
    next_count = 0
    stored = _latest_reconciliation_from_db(db, batch.batch_id)
    blocked = False
    if stored and stored.exit_code != EXIT_COMPLETE and stored.latest_complete_day >= latest:
        blocked = stored.exit_code == EXIT_BLOCKED
        issues.extend(stored.issues or ({"code": "batch_unhealthy", "key": batch.batch_id, "message": "最近一次批次对账未通过"},))
    if db.execute(
        "SELECT 1 FROM forward_batch_events WHERE batch_id=? AND event_type='forward_break' LIMIT 1",
        (batch.batch_id,),
    ).fetchone():
        blocked = True
        issues.append({"code": "forward_break", "key": batch.batch_id, "message": "批次存在未隔离的前瞻中断"})
    if latest < due_day:
        if cur >= deadline:
            missing.extend(k.canonical_label() for k in expected)
            issues.append({
                "code": "stale_settlement", "key": due_day,
                "message": f"应结日 {due_day} 逾期未完成，最近完整日 {latest}",
            })
    else:
        plans, missing, extra, plan_issues = _inspect_day_plans(
            db, batch, next_day, due_day, next_keys, {r.strategy_id: r.protocol_sha256 for r in batch.rules},
        )
        next_count = len(plans)
        invalid = [i for i in plan_issues if i["code"] != "missing_plan"]
        if invalid:
            blocked = True
            issues.extend(invalid)
        if missing and cur >= deadline:
            issues.append({
                "code": "missing_next_plans", "key": next_day,
                "message": f"次日 {next_day} 预挂计划不完整({next_count}/{len(next_keys)})",
            })
    if issues:
        blocked = blocked or cur >= remediation_deadline(due_day)
        status = "blocked" if blocked else "waiting"
    else:
        before_close = not is_official_session(cur.date()) or (cur.hour, cur.minute) < CLOSE_CUTOFF_HHMM
        status = "not_due" if before_close or latest < due_day or missing else "complete"
    return ReconciliationReport(
        status=status, exit_code=EXIT_BLOCKED if blocked else EXIT_WAITING if issues else EXIT_COMPLETE,
        batch_id=batch.batch_id, due_day=due_day, latest_complete_day=latest,
        expected_count=len(expected), settled_count=len(expected) if latest >= due_day else 0,
        trade_fill_count=stored.trade_fill_count if stored and stored.due_day == due_day else 0,
        next_plan_day=next_day, next_plan_expected=len(next_keys), next_plan_actual=next_count,
        missing_keys=tuple(missing), extra_keys=tuple(extra), issues=tuple(issues),
        next_retry_at=compute_next_retry_at(due_day, cur) if issues and not blocked else "",
        retry_count=_count_waiting_retries(db, batch.batch_id, due_day),
        snapshot_id="", snapshot_digest="", checked_at=cur.isoformat(timespec="seconds"),
        recovery_steps=("检查定时任务与采集日志，必要时人工介入",) if blocked else (),
    )


def _published_json_issue(
    path: Path, public: dict[str, object] | None, reports: Sequence[ReconciliationReport],
    *, confirming_repair: bool,
) -> dict[str, object] | None:
    """Compare the served artifact with the ledger independently of the timer's deadline."""
    overall = _combined_report(reports)
    if not path.is_file():
        return {"code": "json_missing", "key": overall.due_day, "message": "公开状态文件缺失"}
    if public is None:
        return {"code": "json_corrupt", "key": overall.due_day, "message": "公开状态文件损坏或不可解析"}
    stale = {"code": "published_json_stale", "key": overall.due_day, "message": "公开状态与台账日期或批次不一致"}
    if public.get("latest_complete_day") != overall.latest_complete_day:
        return stale
    if overall.latest_complete_day >= overall.due_day and public.get("due_day") != overall.due_day:
        return stale
    if overall.exit_code != EXIT_COMPLETE:
        return None  # Report the underlying batch fault, even when its frozen board is older.
    summaries = public.get("batch_reports")
    boards = public.get("leaderboards")
    selected = public.get("leaderboard")
    if (
        not isinstance(summaries, dict) or not isinstance(boards, dict) or not isinstance(selected, dict)
        or public.get("primary_batch_id") != reports[0].batch_id
        or selected.get("batch_id") != reports[-1].batch_id
        or selected != boards.get(reports[-1].batch_id)
        or set(summaries) != {r.batch_id for r in reports}
    ):
        return stale
    if not confirming_repair and (
        public.get("state") not in ("ok", "complete", "not_due")
        or public.get("integrity_state") not in ("ok", "complete", "not_due")
        or public.get("stale")
    ):
        return stale
    for r in reports:
        summary = summaries.get(r.batch_id)
        board = boards.get(r.batch_id)
        if (
            not isinstance(summary, dict) or not isinstance(board, dict)
            or summary.get("latest_complete_day") != r.latest_complete_day
            or board.get("batch_id") != r.batch_id
            or (not board.get("retained_snapshot") and board.get("latest_complete_day") != r.latest_complete_day)
            or (not confirming_repair and summary.get("exit_code") != EXIT_COMPLETE)
        ):
            return {**stale, "key": r.batch_id}
    return None


def cmd_watchdog(
    ledger_db: Path,
    research_db: Path,
    *,
    json_path: Path | None = None,
    published_json: Path | None = None,
    history_db: Path | None = None,
    now: datetime | None = None,
    notifier: AlertNotifier | None = None,
) -> ReconciliationReport:
    """Check every active batch and the actual published file, writing only to the staging path."""
    cur = ensure_shanghai(now)
    active_notifier = notifier or LogOnlyNotifier()

    def failure(batch_id: str, code: str, message: str) -> ReconciliationReport:
        return ReconciliationReport(
            status="blocked", exit_code=EXIT_BLOCKED, batch_id=batch_id, due_day=cur.date().isoformat(),
            latest_complete_day="", expected_count=0, settled_count=0, trade_fill_count=0,
            next_plan_day="", next_plan_expected=0, next_plan_actual=0, missing_keys=(), extra_keys=(),
            issues=({"code": code, "key": "", "message": sanitize_public_text(message)},),
            next_retry_at="", retry_count=0, snapshot_id="", snapshot_digest="",
            checked_at=cur.isoformat(timespec="seconds"), recovery_steps=("检查台账存储卷与定时任务状态",),
        )

    if not ledger_db.is_file():
        return failure("missing_ledger", "ledger_missing", "巡检未发现纸面台账库")

    with SingleWriterLock(ledger_db.with_suffix(ledger_db.suffix + ".lock")), closing(sqlite3.connect(ledger_db)) as db:
        with db:
            init_ledger_schema(db)
        batches = _load_all_batches(db)
        if not batches:
            return failure("uninitialized", "batch_missing", "台账缺少批次清单")
        try:
            due_day = expected_due_day(cur)
            next_day = next_official_session(due_day)
            reports = [_watchdog_batch(db, b, cur, due_day, next_day) for b in batches]
        except CalendarUnavailable as exc:
            reports = [
                replace(failure(b.batch_id, "calendar_unavailable", str(exc)),
                        latest_complete_day=_find_latest_complete_day(db, b))
                for b in batches
            ]

        path = published_json or json_path
        public = _read_status_json(path) if path else None
        previous = _read_status_json(json_path) if json_path and json_path != path else public
        confirming_repair = bool(public and public.get("watchdog_publication_pending") and previous == public)
        overall = _combined_report(reports)
        issue = _published_json_issue(path, public, reports, confirming_repair=confirming_repair) if path else None
        publication_only = bool(issue and overall.exit_code == EXIT_COMPLETE)
        if issue:
            blocked = overall.exit_code == EXIT_BLOCKED or cur >= remediation_deadline(overall.due_day)
            reports[0] = replace(
                reports[0], status="blocked" if blocked else "waiting",
                exit_code=EXIT_BLOCKED if blocked else EXIT_WAITING,
                issues=(*reports[0].issues, issue),
                next_retry_at="" if blocked else compute_next_retry_at(overall.due_day, cur),
            )
            overall = _combined_report(reports)

        for report in reports:
            _dispatch_report_alert(db, active_notifier, report)
        if json_path and (overall.exit_code != EXIT_COMPLETE or confirming_repair):
            # A failed publication with a healthy ledger can stage the current
            # snapshot immediately. Clear the warning only after it is visible.
            payload = export_status_json(
                ledger_db, research_db, list(batches[0].codes), batch_reports=reports,
                previous_payload=None if publication_only else previous, now=cur, history_db=history_db,
            )
            if publication_only:
                payload["watchdog_publication_pending"] = True
                payload["last_complete_published_at"] = (previous or {}).get("last_complete_published_at", "")
            atomic_write_json(json_path, payload)
        return overall


def cmd_settle(
    ledger_db: Path,
    research_db: Path,
    codes: Sequence[str],
    *,
    through_day: str | None = None,
    fetch: bool = True,
    now: datetime | None = None,
    history_db: Path | None = None,
    bars_override: Mapping[str, Sequence[OhlcvBar]] | None = None,
    policy_ctx_override: ASharePolicyContext | None = None,
    strict_lagged_shares: bool = True,
) -> ReconciliationReport:
    report = run_daily_cycle(
        ledger_db,
        research_db,
        codes,
        through_day=through_day,
        fetch=fetch,
        now=now,
        history_db=history_db,
        bars_override=bars_override,
        policy_ctx_override=policy_ctx_override,
        strict_lagged_shares=strict_lagged_shares,
        do_settle=True,
        do_plan=False,
    )
    print(f"结算对账结果: status={report.status} ({report.settled_count}/{report.expected_count}, 成交{report.trade_fill_count}笔)")
    return report


def cmd_plan(
    ledger_db: Path,
    research_db: Path,
    codes: Sequence[str],
    *,
    through_day: str | None = None,
    fetch: bool = True,
    now: datetime | None = None,
    history_db: Path | None = None,
    bars_override: Mapping[str, Sequence[OhlcvBar]] | None = None,
    policy_ctx_override: ASharePolicyContext | None = None,
    strict_lagged_shares: bool = True,
) -> ReconciliationReport:
    report = run_daily_cycle(
        ledger_db,
        research_db,
        codes,
        through_day=through_day,
        fetch=fetch,
        now=now,
        history_db=history_db,
        bars_override=bars_override,
        policy_ctx_override=policy_ctx_override,
        strict_lagged_shares=strict_lagged_shares,
        do_settle=False,
        do_plan=True,
    )
    print(f"次日预挂单对账结果: status={report.status} ({report.next_plan_actual}/{report.next_plan_expected})")
    return report


def render_status(ledger_db: Path, research_db: Path, codes: Sequence[str]) -> str:
    hashes = verify_frozen_protocol(research_db)
    role_map = {sid: (label, "主验证" if role == "primary_paper_forward" else "影子") for sid, _v, role, label in FROZEN_RULES}
    lines: list[str] = []
    lines.append(f"# 观潮纸面前瞻台账状态 · {local_now().strftime('%Y-%m-%d %H:%M:%S')}")
    lines.append(f"- 冻结协议：`{hashes['protocol_sha256'][:16]}…`｜源码：`{hashes['source_sha256'][:16]}…`（**实盘零额外资金**）")
    lines.append(f"- 完结门槛：`>= {MIN_FORWARD_DAYS}` 个交易日 且 经历 `>= 1` 次 MA40 下穿与 `>= 1` 次 MA40 上穿")
    lines.append("")

    with closing(sqlite3.connect(ledger_db.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        lines.append("## 1. 各标的与策略纸面净值及 MA40 穿越进度")
        lines.append("| 标的 | 策略 (定位) | 最新日 | 权益(元) | 累计收益 | 最大回撤 | 成交/费用 | 前瞻天数 | MA40 下穿/上穿 | 达标 |")
        lines.append("|---|---|---|---:|---:|---:|---:|---:|---:|---|")
        for code in codes:
            for sid, _ver, _role, _label in FROZEN_RULES:
                st = _load_latest_state(db, sid, code)
                if st is None:
                    continue
                eq_row = db.execute(
                    "SELECT equity FROM forward_states WHERE strategy_id=? AND code=? ORDER BY as_of_day DESC LIMIT 1",
                    (sid, code),
                ).fetchone()
                eq = float(eq_row[0]) if eq_row else STANDARD_BENCHMARK_CASH
                ret_pct = (eq / STANDARD_BENCHMARK_CASH - 1.0) * 100.0
                label, role_cn = role_map[sid]
                done = st.active_days >= MIN_FORWARD_DAYS and st.ma40_cross_down_count >= 1 and st.ma40_cross_up_count >= 1
                lines.append(
                    f"| {code} | {label} ({role_cn}) | {st.as_of_day} | {eq:,.2f} | {ret_pct:+.2f}% | "
                    f"{st.max_drawdown_pct:.2f}% | {st.trade_count}/{st.total_fees:.2f} | "
                    f"{st.active_days}/{MIN_FORWARD_DAYS} | {st.ma40_cross_down_count}/{st.ma40_cross_up_count} | "
                    f"{'已达标' if done else '进行中'} |"
                )

        pending = db.execute(
            """SELECT p.signal_day, p.target_day, p.code, p.strategy_id, p.signal_close, p.ma40, p.summary, p.plan_digest
               FROM forward_plans p
               LEFT JOIN forward_settlements s ON s.settle_key = p.plan_key
               WHERE s.settle_key IS NULL
               ORDER BY p.target_day ASC, p.code ASC, p.strategy_id DESC"""
        ).fetchall()
        lines.append("")
        lines.append(f"## 2. 待结算的「次日预挂单」（共 {len(pending)} 条）")
        if not pending:
            lines.append("- 当前无待结算挂单")
        else:
            lines.append("| 信号日 | 目标交易日 | 标的 | 策略 | 信号收盘/MA40 | 预挂单指令 | 摘要哈希 |")
            lines.append("|---|---|---|---|---:|---|---|")
            for sig_d, tgt_d, code, sid, sig_c, ma40, summary, digest in pending:
                label, role_cn = role_map.get(sid, (sid, ""))
                dec = classify_security(code).decimals
                lines.append(
                    f"| {sig_d} | **{tgt_d}** | {code} | {label}({role_cn}) | "
                    f"{sig_c:.{dec}f} / {ma40:.{dec}f} | {summary} | `{digest}` |"
                )

        recent = db.execute(
            """SELECT target_day, code, strategy_id, bar_close, fill_count, day_return_pct, end_equity, ma40_cross_event
               FROM forward_settlements
               ORDER BY target_day DESC, code ASC, strategy_id DESC
               LIMIT 15"""
        ).fetchall()
        if recent:
            lines.append("")
            lines.append("## 3. 最近纸面结算记录")
            lines.append("| 交易日 | 标的 | 策略 | 收盘 | 成交笔数 | 当日收益 | 期末权益 | MA40穿越 |")
            lines.append("|---|---|---|---:|---:|---:|---:|---|")
            for td, code, sid, bc, fc, dr, eq, ce in recent:
                label, _ = role_map.get(sid, (sid, ""))
                dec = classify_security(code).decimals
                lines.append(
                    f"| {td} | {code} | {label} | {bc:.{dec}f} | {fc} | {dr:+.2f}% | {eq:,.2f} | {ce or '—'} |"
                )

    return "\n".join(lines) + "\n"


def _latest_reconciliation_from_db(
    db: sqlite3.Connection, batch_id: str,
) -> ReconciliationReport | None:
    """Never borrow the last written report from a different batch."""
    row = db.execute(
        """SELECT checked_at, due_day, status, exit_code, expected_count, settled_count,
                  trade_fill_count, next_plan_expected, next_plan_actual, latest_complete_day,
                  issues_json, next_retry_at, retry_count, snapshot_id
           FROM forward_reconciliations WHERE batch_id=?
           ORDER BY rowid DESC LIMIT 1""",
        (batch_id,),
    ).fetchone()
    if row is None:
        return None
    issues = tuple(json.loads(row[10] or "[]"))
    try:
        next_day = next_official_session(str(row[1]))
    except CalendarUnavailable:
        next_day = ""
    return ReconciliationReport(
        checked_at=str(row[0]), batch_id=batch_id, due_day=str(row[1]),
        status=str(row[2]), exit_code=int(row[3]), expected_count=int(row[4]),
        settled_count=int(row[5]), trade_fill_count=int(row[6]),
        next_plan_day=next_day, next_plan_expected=int(row[7]), next_plan_actual=int(row[8]),
        latest_complete_day=str(row[9]), issues=issues, next_retry_at=str(row[11]),
        retry_count=int(row[12]), snapshot_id=str(row[13]), snapshot_digest="",
        missing_keys=tuple(str(i["key"]) for i in issues if i.get("key")), extra_keys=(),
    )


def _publication_reports(
    db: sqlite3.Connection, batches: Sequence[BatchManifest],
    supplied: Sequence[ReconciliationReport], cur: datetime,
) -> list[ReconciliationReport]:
    """Use in-memory results first, then each batch's own persisted reconciliation."""
    by_id = {r.batch_id: r for r in supplied}
    for b in batches:
        if b.batch_id not in by_id:
            stored = _latest_reconciliation_from_db(db, b.batch_id)
            if stored is not None:
                by_id[b.batch_id] = stored
    try:
        # Re-exporting yesterday's JSON must not reset the clock for today's
        # settlement. Only an explicit cycle/replay can supply a historical date.
        due = max((r.due_day for r in supplied), default="") or expected_due_day(cur)
        next_day = next_official_session(due)
    except CalendarUnavailable:
        due, next_day = cur.date().isoformat(), ""
    reports = []
    for b in batches:
        report = by_id.get(b.batch_id)
        if report is not None and not supplied and report.exit_code == EXIT_COMPLETE:
            # A saved success can precede a failed export or restored partial ledger.
            # Read-only exports recheck the current evidence instead of replaying it.
            if _find_latest_complete_day(db, b) < due:
                report = None
            elif next_day:
                verified, missing, extra, faults = _inspect_day_plans(
                    db, b, next_day, due, b.expected_keys_for_day(next_day),
                    {r.strategy_id: r.protocol_sha256 for r in b.rules},
                )
                if faults:
                    blocked = any(f["code"] != "missing_plan" for f in faults) or cur >= remediation_deadline(due)
                    report = replace(
                        report, status="blocked" if blocked else "waiting",
                        exit_code=EXIT_BLOCKED if blocked else EXIT_WAITING, next_plan_actual=len(verified),
                        missing_keys=tuple(missing), extra_keys=tuple(extra), issues=tuple(faults),
                    )
        if report is not None and (report.due_day == due or report.exit_code != EXIT_COMPLETE):
            if report.exit_code == EXIT_COMPLETE and (
                report.settled_count != report.expected_count
                or report.next_plan_actual != report.next_plan_expected or report.missing_keys
            ):
                # 'settle' may succeed in isolation without a next-day plan.
                # That does not imply the full daily pipeline is complete.
                expired = not next_day or cur >= remediation_deadline(due)
                report = replace(
                    report, status="blocked" if expired else "waiting",
                    exit_code=EXIT_BLOCKED if expired else EXIT_WAITING,
                    issues=({"code": "incomplete_cycle", "key": b.batch_id,
                             "message": "结算或次日计划未齐，尚未完成整批对账"},),
                )
            reports.append(report)
            continue
        # A newly registered batch may have no reconciliation yet. Its initial
        # states do not count as settlements, nor do they validate a later day.
        latest = _find_latest_complete_day(db, b)
        count = len(b.expected_keys_for_day(due)) if due > b.started_day else 0
        behind = latest < due
        plans, missing, extra, faults = _inspect_day_plans(
            db, b, next_day, due, b.expected_keys_for_day(next_day),
            {r.strategy_id: r.protocol_sha256 for r in b.rules},
        ) if next_day else ({}, [], [], [{"code": "calendar_unavailable", "key": due, "message": "缺少交易日历"}])
        incomplete = behind or bool(faults)
        blocked = not next_day or (incomplete and cur >= remediation_deadline(due)) or any(
            fault["code"] != "missing_plan" for fault in faults
        )
        reports.append(ReconciliationReport(
            status="blocked" if blocked else "waiting" if incomplete else "complete",
            exit_code=EXIT_BLOCKED if blocked else EXIT_WAITING if incomplete else EXIT_COMPLETE, batch_id=b.batch_id,
            due_day=due, latest_complete_day=latest, expected_count=count,
            settled_count=0 if behind else count, trade_fill_count=0,
            next_plan_day=next_day, next_plan_expected=len(b.expected_keys_for_day(next_day)),
            next_plan_actual=len(plans), missing_keys=tuple(missing), extra_keys=tuple(extra),
            issues=({"code": "stale_settlement", "key": due, "message": "批次尚未完成当日对账"},) if behind else tuple(faults),
            next_retry_at="", retry_count=0, snapshot_id="", snapshot_digest="",
            checked_at=cur.isoformat(timespec="seconds"),
        ))
    return reports


def export_status_json(
    ledger_db: Path,
    research_db: Path,
    codes: Sequence[str],
    *,
    batch_id: str | None = None,
    run_state: str | None = None,
    error_note: str = "",
    reconciliation: ReconciliationReport | None = None,
    batch_reports: Sequence[ReconciliationReport] = (),
    previous_payload: Mapping[str, object] | None = None,
    now: datetime | None = None,
    history_db: Path | None = None,
    csi300_tr_series: Mapping[str, float] | None = None,
    csi300_tr_source: str = "",
) -> dict[str, object]:
    """Export sanitized, standardized (10,000 yuan) read-only status JSON for dashboard observability.

    Preserves the last complete snapshot's slots/orders/settlements when `waiting` or `blocked`,
    marking `stale=True` and never showing a green `ok`/`complete` state during failures.
    """
    hashes = verify_frozen_protocol(research_db)
    cur = ensure_shanghai(now)
    published_at = cur.isoformat(timespec="seconds")
    role_map = {
        sid: (label, "primary" if role == "primary_paper_forward" else "shadow")
        for sid, _v, role, label in ALL_REGISTERED_RULES
    }
    slots: list[dict[str, object]] = []
    pending_orders: list[dict[str, object]] = []
    recent_settlements: list[dict[str, object]] = []
    inferred_latest_day = ""
    all_batches_list: list[BatchManifest] = []
    reports = list(batch_reports)
    if reconciliation is not None:
        reports.append(reconciliation)

    with closing(sqlite3.connect(ledger_db.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        batch = None
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='forward_batches'").fetchone():
            batch = _load_active_batch(db, batch_id=batch_id)
            all_batches_list = _load_all_batches(db)
        if batch is not None:
            reports = _publication_reports(db, [batch] if batch_id else all_batches_list, reports, cur)
            active_rules = [(r.strategy_id, r.rule_version, r.role, r.label) for r in batch.rules]
            eff_codes = list(batch.codes)
        else:
            row_d = db.execute("SELECT MAX(as_of_day) FROM forward_states").fetchone()
            inferred_latest_day = str(row_d[0]) if row_d and row_d[0] else ""
            active_rules = list(FROZEN_RULES)
            eff_codes = list(codes)

        for code in eff_codes:
            for sid, ver, _role, _label in active_rules:
                st = _load_latest_state(db, sid, code, rule_version=ver, batch=batch)
                if st is None and batch is None:
                    st = _load_latest_state(db, sid, code)
                if st is None:
                    continue
                if batch is not None and not batch.is_legacy_key_format:
                    eq_row = db.execute(
                        "SELECT equity FROM forward_states WHERE instr(state_key, ?) = 1 AND strategy_id=? AND rule_version=? AND code=? ORDER BY as_of_day DESC LIMIT 1",
                        (f"{batch.batch_id}:", sid, ver, code),
                    ).fetchone()
                else:
                    eq_row = db.execute(
                        "SELECT equity FROM forward_states WHERE state_key GLOB ? AND strategy_id=? AND code=? ORDER BY as_of_day DESC LIMIT 1",
                        (LEGACY_KEY_GLOB, sid, code),
                    ).fetchone()
                eq = float(eq_row[0]) if eq_row else STANDARD_BENCHMARK_CASH
                label, role_key = role_map.get(sid, (_label, "shadow"))
                gate = evaluate_strategy_completion(
                    sid,
                    active_days=st.active_days,
                    ma40_cross_down=st.ma40_cross_down_count,
                    ma40_cross_up=st.ma40_cross_up_count,
                    extra_meta=st.extra_meta_dict(),
                    min_days=MIN_FORWARD_DAYS,
                )
                slots.append(
                    {
                        "code": code,
                        "strategy_id": sid,
                        "strategy": label,
                        "version": st.rule_version,
                        "role": role_key,
                        "as_of_day": st.as_of_day,
                        "equity": round(eq, 2),
                        "return_pct": round((eq / STANDARD_BENCHMARK_CASH - 1.0) * 100.0, 2),
                        "max_drawdown_pct": round(st.max_drawdown_pct, 2),
                        "trade_count": st.trade_count,
                        "total_fees": round(st.total_fees, 2),
                        "active_days": st.active_days,
                        "exposed_days": st.exposed_days,
                        "ma40_cross_down": st.ma40_cross_down_count,
                        "ma40_cross_up": st.ma40_cross_up_count,
                        "above_ma40": st.prev_above_ma40,
                        "completed": bool(gate["completed"]),
                        "evidence_sufficient": bool(gate["evidence_sufficient"]),
                        "gate_summary": str(gate["gate_summary"]),
                        "gate_metrics": gate["metrics"],
                    }
                )

        if batch is not None and not batch.is_legacy_key_format:
            pending = db.execute(
                """SELECT p.signal_day, p.target_day, p.code, p.strategy_id, p.signal_close, p.ma40, p.summary, p.plan_digest, p.orders_json
                   FROM forward_plans p
                   LEFT JOIN forward_settlements s ON s.settle_key = p.plan_key
                   WHERE instr(p.plan_key, ?) = 1 AND s.settle_key IS NULL
                   ORDER BY p.target_day ASC, p.code ASC, p.strategy_id DESC""",
                (f"{batch.batch_id}:",),
            ).fetchall()
        else:
            pending = db.execute(
                """SELECT p.signal_day, p.target_day, p.code, p.strategy_id, p.signal_close, p.ma40, p.summary, p.plan_digest, p.orders_json
                   FROM forward_plans p
                   LEFT JOIN forward_settlements s ON s.settle_key = p.plan_key
                   WHERE p.plan_key GLOB ? AND s.settle_key IS NULL
                   ORDER BY p.target_day ASC, p.code ASC, p.strategy_id DESC""",
                (LEGACY_KEY_GLOB,),
            ).fetchall()
        for sig_d, tgt_d, code, sid, sig_c, ma40, summary, digest, orders_json in pending:
            label, role_key = role_map.get(sid, (sid, "shadow"))
            dec = classify_security(code).decimals
            parsed_orders = json.loads(orders_json) if orders_json else []
            has_trade = any(o.get("action") in ("open_buy", "open_sell", "limit_buy", "limit_sell", "stop_sell") for o in parsed_orders)
            pending_orders.append(
                {
                    "signal_day": sig_d,
                    "target_day": tgt_d,
                    "code": code,
                    "strategy_id": sid,
                    "strategy": label,
                    "role": role_key,
                    "signal_close": round(float(sig_c), dec),
                    "ma40": round(float(ma40), dec),
                    "summary": summary,
                    "digest": digest,
                    "has_trade": has_trade,
                }
            )

        if batch is not None and not batch.is_legacy_key_format:
            recent = db.execute(
                """SELECT target_day, code, strategy_id, bar_close, fill_count, day_return_pct, end_equity, ma40_cross_event
                   FROM forward_settlements
                   WHERE instr(settle_key, ?) = 1
                   ORDER BY target_day DESC, code ASC, strategy_id DESC
                   LIMIT 15""",
                (f"{batch.batch_id}:",),
            ).fetchall()
        else:
            recent = db.execute(
                """SELECT target_day, code, strategy_id, bar_close, fill_count, day_return_pct, end_equity, ma40_cross_event
                   FROM forward_settlements
                   WHERE settle_key GLOB ?
                   ORDER BY target_day DESC, code ASC, strategy_id DESC
                   LIMIT 15""",
                (LEGACY_KEY_GLOB,),
            ).fetchall()
        for td, code, sid, bc, fc, dr, eq, ce in recent:
            label, _ = role_map.get(sid, (sid, "shadow"))
            dec = classify_security(code).decimals
            recent_settlements.append(
                {
                    "target_day": td,
                    "code": code,
                    "strategy": label,
                    "close": round(float(bc), dec),
                    "fills": int(fc),
                    "day_return_pct": round(float(dr), 2),
                    "end_equity": round(float(eq), 2),
                    "ma40_cross": ce or "",
                }
            )

    if reports:
        reconciliation = _combined_report(reports)
        integrity_state = reconciliation.status
        due_day = reconciliation.due_day
        latest_complete_day = reconciliation.latest_complete_day
        expected_count = reconciliation.expected_count
        settled_count = reconciliation.settled_count
        trade_fill_count = reconciliation.trade_fill_count
        next_plan_day = reconciliation.next_plan_day
        next_plan_expected = reconciliation.next_plan_expected
        next_plan_actual = reconciliation.next_plan_actual
        missing_keys = list(reconciliation.missing_keys)
        issues = [
            {
                "code": str(i.get("code", "")),
                "key": str(i.get("key", "")),
                "message": sanitize_public_text(str(i.get("message", ""))),
            }
            for i in reconciliation.issues
        ]
        next_retry_at = reconciliation.next_retry_at
        retry_count = reconciliation.retry_count
        snapshot_digest = reconciliation.snapshot_digest[:16] if reconciliation.snapshot_digest else ""
        recovery_steps = [sanitize_public_text(s) for s in reconciliation.recovery_steps]
        clean_err = sanitize_public_text(error_note or (issues[0]["message"] if issues else ""))
    else:
        integrity_state = run_state or "ok"
        try:
            due_day = expected_due_day(cur)
        except CalendarUnavailable:
            due_day = cur.date().isoformat()
        latest_complete_day = inferred_latest_day
        expected_count = len(slots)
        settled_count = len(slots) if latest_complete_day >= due_day else 0
        trade_fill_count = 0
        next_plan_day = next_official_session(latest_complete_day) if latest_complete_day else ""
        next_plan_expected = len(slots)
        next_plan_actual = len(pending_orders)
        missing_keys = []
        issues = []
        next_retry_at = ""
        retry_count = 0
        snapshot_digest = ""
        recovery_steps = []
        clean_err = sanitize_public_text(error_note)

    eff_state = run_state if run_state is not None else integrity_state
    if integrity_state in ("waiting", "blocked", "error"):
        eff_state = integrity_state
    is_unhealthy = eff_state in ("waiting", "blocked", "error")
    is_stale = is_unhealthy or (bool(due_day) and bool(latest_complete_day) and latest_complete_day < due_day)

    last_complete_published_at = published_at if not is_unhealthy else str(
        (previous_payload or {}).get("last_complete_published_at")
        or (previous_payload or {}).get("published_at")
        or (previous_payload or {}).get("generated_at")
        or ""
    )

    primary_id = batch.batch_id if batch else ""
    if is_unhealthy and previous_payload and previous_payload.get("primary_batch_id", primary_id) == primary_id:
        prev_slots = previous_payload.get("slots")
        prev_pending = previous_payload.get("pending_orders")
        prev_recent = previous_payload.get("recent_settlements")
        if isinstance(prev_slots, list) and prev_slots:
            slots = prev_slots
        if isinstance(prev_pending, list):
            pending_orders = prev_pending
        if isinstance(prev_recent, list):
            recent_settlements = prev_recent

    # Build server-side full-ledger leaderboards for every active batch (never uses LIMIT 15!)
    leaderboards: dict[str, dict[str, object]] = {}
    old_boards = (previous_payload or {}).get("leaderboards")
    old_selected = (previous_payload or {}).get("leaderboard")
    eff_hist = history_db if history_db is not None else (DEFAULT_HISTORY_DB if DEFAULT_HISTORY_DB.is_file() else None)
    tr_path = benchmark.cache_path(ledger_db)
    if csi300_tr_series is None and tr_path.is_file():
        try:
            csi300_tr_series = benchmark.read_cache(tr_path)
            csi300_tr_source = benchmark.SOURCE
        except (OSError, ValueError, OverflowError, CalendarUnavailable):
            # Never present a corrupted cache as an index observation.
            csi300_tr_series = {}
    if all_batches_list:
        with closing(sqlite3.connect(ledger_db.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            for b in all_batches_list:
                b_dict = {
                    "batch_id": b.batch_id,
                    "started_day": b.started_day,
                    "is_legacy_key_format": b.is_legacy_key_format,
                    "rules": [r.to_dict() for r in b.rules],
                    "codes": list(b.codes),
                    "seed_cash": b.seed_cash,
                    "min_days": b.min_days,
                }
                b_latest = _find_latest_complete_day(db, b)
                try:
                    lb = build_batch_leaderboard(
                        db,
                        b_dict,
                        due_day=due_day,
                        latest_complete_day=b_latest,
                        csi300_tr_series=csi300_tr_series,
                        csi300_tr_source=csi300_tr_source,
                        history_db=eff_hist,
                    )
                except CalendarUnavailable:
                    lb = {
                        "batch_id": b.batch_id, "frozen": True, "windows": {},
                        "latest_complete_day": b_latest, "due_day": due_day,
                        "freeze_reasons": [{"code": "calendar_unavailable", "message": "交易日历缺失"}],
                    }
                # An index gap outside a complete rolling window only freezes
                # the affected windows. Ledger faults still freeze every tab.
                partial_benchmark = (
                    lb.get("frozen") and any(not w.get("frozen") and w.get("available")
                                              for w in lb["windows"].values())
                )
                if is_unhealthy or (lb.get("frozen") and not partial_benchmark):
                    previous = old_boards.get(b.batch_id) if isinstance(old_boards, dict) else None
                    if not previous and isinstance(old_selected, dict) and old_selected.get("batch_id") == b.batch_id:
                        previous = old_selected
                    reasons = list(lb.get("freeze_reasons") or [])
                    if is_unhealthy:
                        reasons.insert(0, {
                            "code": "run_unhealthy",
                            "message": clean_err or "最近一次对账未完成，榜单已冻结",
                        })
                    if (
                        isinstance(previous, dict) and previous.get("batch_id") == b.batch_id
                        and previous.get("windows") and previous.get("common_days")
                        and (is_unhealthy or not previous.get("frozen") or previous.get("retained_snapshot"))
                    ):
                        lb = {
                            **previous, "due_day": due_day, "retained_snapshot": True,
                            "pending_missing_slots": lb.get("pending_missing_slots", 0),
                        }
                    lb["frozen"] = True
                    lb["freeze_reasons"] = reasons
                    lb["windows"] = {
                        name: {**window, "frozen": True, "freeze_reasons": reasons}
                        for name, window in lb["windows"].items()
                    }
                leaderboards[b.batch_id] = lb

    selected_lb: dict[str, object] | None = None
    if batch_id and batch_id in leaderboards:
        selected_lb = leaderboards[batch_id]
    elif leaderboards:
        # Prefer comparison batch (non-legacy) if present; otherwise legacy batch
        cmp_batches = [b.batch_id for b in all_batches_list if not b.is_legacy_key_format]
        chosen_id = cmp_batches[-1] if cmp_batches else all_batches_list[0].batch_id
        selected_lb = leaderboards.get(chosen_id)

    return {
        "primary_batch_id": primary_id,
        "batch_reports": {r.batch_id: r.to_public_dict() for r in reports},
        "generated_at": published_at,
        "published_at": published_at,
        "last_complete_published_at": last_complete_published_at,
        "state": eff_state,
        "integrity_state": integrity_state,
        "stale": is_stale,
        "error": clean_err,
        "due_day": due_day,
        "latest_complete_day": latest_complete_day,
        "expected_count": expected_count,
        "settled_count": settled_count,
        "trade_fill_count": trade_fill_count,
        "next_plan_day": next_plan_day,
        "next_plan_expected": next_plan_expected,
        "next_plan_actual": next_plan_actual,
        "missing_keys": missing_keys,
        "issues": issues,
        "next_retry_at": next_retry_at,
        "retry_count": retry_count,
        "recovery_steps": recovery_steps,
        "snapshot_digest": snapshot_digest,
        "protocol_sha256": hashes["protocol_sha256"][:16],
        "source_sha256": hashes["source_sha256"][:16],
        "seed_cash": STANDARD_BENCHMARK_CASH,
        "min_days": MIN_FORWARD_DAYS,
        "zero_real_capital": True,
        "backtest_separate_note": "本榜仅统计真实前瞻逐日台账，不与起跑前历史回测混排",
        "leaderboard": selected_lb,
        "leaderboards": leaderboards,
        "slots": slots,
        "pending_orders": pending_orders,
        "recent_settlements": recent_settlements,
    }


def _build_notifier(qq_notify: bool) -> AlertNotifier:
    # Default is strictly log-only. External QQ alert requires both CLI flag AND explicit env opt-in.
    if qq_notify and os.environ.get("PF_QQ_ALERT_ENABLED", "").strip() == "1":
        # Lazy opt-in hook; never sends unless explicitly authorized in production env.
        return LogOnlyNotifier()
    return LogOnlyNotifier()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="观潮纸面前瞻验证台账（只追加、零实盘资金、P0/P1多策略对比）")
    parser.add_argument(
        "command",
        choices=("init", "init-batch", "freeze-core", "freeze-extensions", "plan", "settle", "daily", "status", "export-json", "reconcile", "watchdog"),
    )
    parser.add_argument("--ledger", type=Path, default=DEFAULT_LEDGER_DB)
    parser.add_argument("--research", type=Path, default=DEFAULT_RESEARCH_DB)
    parser.add_argument("--history-db", type=Path, default=None)
    parser.add_argument("--json-out", type=Path, default=None, help="原子写出状态 JSON 路径")
    parser.add_argument("--published-json", type=Path, default=None, help="watchdog 只读核对的站点 JSON 路径")
    parser.add_argument("--batch-id", default=None, help="指定验证批次ID（如 cmp-2026-12-25）")
    parser.add_argument("--codes", default=",".join(DEFAULT_CODES))
    parser.add_argument("--through-day", default=None)
    parser.add_argument("--now", default=None, help="覆盖当前北京时间(ISO格式，仅测试/审计)")
    parser.add_argument("--no-fetch", action="store_true", help="仅读本地 history.sqlite，不联网补采")
    parser.add_argument("--sync-csi300-tr", action="store_true", help="daily 独立增量同步中证 H00300，缺失只冻结排名")
    parser.add_argument("--no-strict-shares", action="store_true", help="放宽滞后份额门槛(仅离线调试)")
    parser.add_argument("--qq-notify", action="store_true", help="预留QQ告警开关(须同时设置PF_QQ_ALERT_ENABLED=1)")
    args = parser.parse_args(argv)

    codes = [c.strip() for c in args.codes.split(",") if c.strip()]
    fetch = not args.no_fetch
    now_dt = parse_shanghai_timestamp(args.now) if args.now else None
    notifier = _build_notifier(args.qq_notify)
    strict_shares = not args.no_strict_shares
    if args.sync_csi300_tr:
        if args.command != "daily" or args.no_fetch or args.now or args.through_day:
            parser.error("--sync-csi300-tr 仅用于真实时钟下的联网 daily")
        benchmark.refresh_for_ledger(args.ledger, expected_due_day())

    if args.command in ("freeze-core", "freeze-extensions"):
        freeze = freeze_protocol_to_research_db if args.command == "freeze-core" else freeze_extension_rules_to_research_db
        info = freeze(args.research)
        print(json.dumps(info, ensure_ascii=False, indent=2))
        return EXIT_COMPLETE
    if args.command == "init-batch":
        bid = args.batch_id or f"cmp-{(now_dt or ensure_shanghai()).date().isoformat()}"
        return cmd_init_comparison_batch(
            args.ledger,
            args.research,
            bid,
            codes,
            through_day=args.through_day,
            fetch=fetch,
            now=now_dt,
            history_db=args.history_db,
        )
    if args.command == "init":
        return cmd_init(
            args.ledger,
            args.research,
            codes,
            through_day=args.through_day,
            fetch=fetch,
            now=now_dt,
            history_db=args.history_db,
        )
    if args.command == "settle":
        rep = cmd_settle(
            args.ledger,
            args.research,
            codes,
            through_day=args.through_day,
            fetch=fetch,
            now=now_dt,
            history_db=args.history_db,
            strict_lagged_shares=strict_shares,
        )
        print(render_status(args.ledger, args.research, codes))
        return rep.exit_code
    if args.command == "plan":
        rep = cmd_plan(
            args.ledger,
            args.research,
            codes,
            through_day=args.through_day,
            fetch=fetch,
            now=now_dt,
            history_db=args.history_db,
            strict_lagged_shares=strict_shares,
        )
        print(render_status(args.ledger, args.research, codes))
        return rep.exit_code
    if args.command == "daily":
        if args.batch_id:
            rep = run_daily_cycle(
                args.ledger,
                args.research,
                codes,
                batch_id=args.batch_id,
                through_day=args.through_day,
                fetch=fetch,
                now=now_dt,
                history_db=args.history_db,
                strict_lagged_shares=strict_shares,
                notifier=notifier,
                do_settle=True,
                do_plan=True,
                json_out=args.json_out,
            )
            print(json.dumps(rep.to_public_dict(), ensure_ascii=False, indent=2))
            return rep.exit_code
        reports = run_all_batches(
            args.ledger,
            args.research,
            through_day=args.through_day,
            fetch=fetch,
            now=now_dt,
            history_db=args.history_db,
            strict_lagged_shares=strict_shares,
            notifier=notifier,
            json_out=args.json_out,
        )
        print(json.dumps([r.to_public_dict() for r in reports], ensure_ascii=False, indent=2))
        if all(r.exit_code == EXIT_COMPLETE for r in reports):
            print(render_status(args.ledger, args.research, codes))
            return EXIT_COMPLETE
        if any(r.exit_code == EXIT_BLOCKED for r in reports):
            return EXIT_BLOCKED
        return EXIT_WAITING
    if args.command == "reconcile":
        if not args.batch_id:
            reports = run_all_batches(
                args.ledger, args.research, through_day=args.through_day, fetch=False, now=now_dt,
                history_db=args.history_db, strict_lagged_shares=strict_shares, notifier=notifier,
                json_out=args.json_out, reconcile_only=True,
            )
            print(json.dumps([r.to_public_dict() for r in reports], ensure_ascii=False, indent=2))
            return _combined_report(reports).exit_code
        rep = run_daily_cycle(
            args.ledger,
            args.research,
            codes,
            batch_id=args.batch_id,
            through_day=args.through_day,
            fetch=False,
            now=now_dt,
            history_db=args.history_db,
            strict_lagged_shares=strict_shares,
            notifier=notifier,
            do_settle=False,
            do_plan=False,
            json_out=args.json_out,
        )
        print(json.dumps(rep.to_public_dict(), ensure_ascii=False, indent=2))
        return rep.exit_code
    if args.command == "watchdog":
        rep = cmd_watchdog(
            args.ledger,
            args.research,
            json_path=args.json_out,
            published_json=args.published_json,
            history_db=args.history_db,
            now=now_dt,
            notifier=notifier,
        )
        print(json.dumps(rep.to_public_dict(), ensure_ascii=False, indent=2))
        return rep.exit_code
    if args.command == "export-json":
        payload = export_status_json(
            args.ledger,
            args.research,
            codes,
            batch_id=args.batch_id,
            previous_payload=_read_status_json(args.json_out) if args.json_out else None,
            history_db=args.history_db,
            now=now_dt,
        )
        if args.json_out:
            atomic_write_json(args.json_out, payload)
        else:
            print(json.dumps(payload, ensure_ascii=False, indent=2))
        return EXIT_COMPLETE
    print(render_status(args.ledger, args.research, codes))
    return EXIT_COMPLETE


if __name__ == "__main__":
    raise SystemExit(main())
