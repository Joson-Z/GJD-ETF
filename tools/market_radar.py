"""Read-only market radar metrics and market-radar.json v1.0 exporter."""
from __future__ import annotations

import argparse
import json
import os
import tempfile
import time
from datetime import date, datetime, timedelta
from decimal import Decimal as D, ROUND_HALF_UP, localcontext
from pathlib import Path

from tools import market_radar_data as data_cli
from tools import market_radar_fetch as feed
from tools import market_radar_store as store

SCHEMA_VERSION = "1.0"
MIN_READY = 12
STALE_HOURS = 26.0
FLOW_METHOD = "price_proxy"
DISCLAIMER = "ETF 申赎资金估算（份额变动 × 当日原价收盘），非特定机构买卖证据。"
BENCHMARK_CODE = "510300"
GOLD_CODE = "518880"
BOND_CODE = "511260"
HORIZONS = (5, 20, 60)

STYLE_META = (
    ("broad", "宽基"),
    ("tech", "科技成长"),
    ("cyclical", "周期资源"),
    ("consumer_health", "消费医药"),
    ("defense", "军工"),
    ("defensive", "防御配置"),
)
LEADER_LABELS = {
    "equity": "权益占优",
    "gold": "黄金占优",
    "bond": "国债占优",
    "tie": "持平",
}


def _q(value: D | None, places: str = "0.01") -> float | None:
    if value is None:
        return None
    return float(value.quantize(D(places), rounding=ROUND_HALF_UP))


def _is_session_safe(d: date) -> bool:
    try:
        return feed.is_session(d)
    except ValueError:
        return d.weekday() < 5


def _expected_closed_session(now_dt: datetime) -> date:
    cn_now = now_dt.astimezone(feed.CN)
    d = cn_now.date() - timedelta(days=int(cn_now.hour < 16))
    while not _is_session_safe(d):
        d -= timedelta(days=1)
    return d


def evaluate_staleness(trade_day: str, now_dt: datetime) -> tuple[bool, str | None]:
    """Trading-calendar-aware 26h staleness check. Never flags weekends/holidays/intraday."""
    cn_now = now_dt.astimezone(feed.CN)
    t_day = date.fromisoformat(trade_day)
    expected = _expected_closed_session(cn_now)
    if t_day >= expected:
        return False, None
    next_session = t_day + timedelta(days=1)
    while not _is_session_safe(next_session):
        next_session += timedelta(days=1)
    close_dt = datetime(next_session.year, next_session.month, next_session.day, 15, 0, tzinfo=feed.CN)
    lag_hours = (cn_now - close_dt).total_seconds() / 3600.0
    if lag_hours > STALE_HOURS:
        return True, f"lagging_session:{next_session}({lag_hours:.1f}h>{int(STALE_HOURS)}h)"
    return False, None


def _competition_ranks(values: dict[str, D | None]) -> dict[str, int | None]:
    valid = [(code, val) for code, val in values.items() if val is not None]
    valid.sort(key=lambda pair: pair[1], reverse=True)
    ranks: dict[str, int | None] = {code: None for code in values}
    prev_val: D | None = None
    prev_rank = 0
    for idx, (code, val) in enumerate(valid, start=1):
        rank = prev_rank if prev_val is not None and val == prev_val else idx
        ranks[code] = rank
        prev_val, prev_rank = val, rank
    return ranks


def _load_timestamps(db, target_day: str, units: dict) -> tuple[str | None, str | None, str | None]:
    """Strictly isolate core timestamps from fund_units timestamps (latest revisions only)."""
    core_row = db.execute(
        """SELECT ended_at FROM radar_runs
           WHERE kind IN ('backfill', 'update-core')
             AND state IN ('ok', 'degraded')
             AND target_day <= ?
             AND ended_at IS NOT NULL
           ORDER BY run_id DESC LIMIT 1""",
        (target_day,),
    ).fetchone()
    core_updated_at = core_row[0] if core_row else None
    if core_updated_at is None:
        raw_row = db.execute(
            "SELECT MAX(observed_at) FROM daily_raw WHERE day <= ?",
            (target_day,),
        ).fetchone()
        core_updated_at = raw_row[0] if raw_row else None

    ok_units = [
        (d, stamp)
        for (_, d), (_, st, _, stamp) in units.items()
        if d <= target_day and st == "ok"
    ]
    units_trade_day = max((d for d, _ in ok_units), default=None)
    units_updated_at = max((s for _, s in ok_units if s), default=None)
    if units_updated_at is None:
        unit_run_row = db.execute(
            """SELECT ended_at FROM radar_runs
               WHERE kind = 'update-units' AND ended_at IS NOT NULL AND target_day <= ?
               ORDER BY run_id DESC LIMIT 1""",
            (target_day,),
        ).fetchone()
        if unit_run_row:
            units_updated_at = unit_run_row[0]
        else:
            units_updated_at = max(
                (stamp for (_, d), (_, _, _, stamp) in units.items() if d <= target_day and stamp),
                default=None,
            )
    return core_updated_at, units_trade_day, units_updated_at


def _has_unconfirmed_split(db, code: str, prev_day: str, target_day: str, mapping: dict) -> bool:
    for _, (_, ev, state) in mapping.items():
        if ev.kind == "split" and state not in ("ok", "withdrawn"):
            if prev_day < ev.register_day <= target_day or prev_day < ev.effective_day <= target_day:
                return True
    row = db.execute(
        """SELECT c.state, c.detail FROM radar_checks c
           JOIN radar_runs r ON r.run_id = c.run_id
           WHERE c.code = ? AND c.check_type = 'core' AND r.target_day <= ?
           ORDER BY c.run_id DESC LIMIT 1""",
        (code, target_day),
    ).fetchone()
    if row and row[0] == "paused":
        detail = str(row[1] or "").lower()
        if "split" in detail or "unconfirmed" in detail:
            return True
    return False


def _compute_return(closes: list[D], horizon: int) -> D | None:
    if len(closes) < horizon + 1:
        return None
    base = closes[-(horizon + 1)]
    if base <= 0:
        return None
    return (closes[-1] / base - D(1)) * D(100)


def _compute_ma(closes: list[D], window: int) -> tuple[D | None, bool | None]:
    if len(closes) < window:
        return None, None
    ma = sum(closes[-window:], D(0)) / D(window)
    return ma, closes[-1] > ma


def _build_styles(
    ready_codes: set[str],
    exact_rets: dict[str, dict[int, D | None]],
) -> list[dict]:
    bench = exact_rets.get(BENCHMARK_CODE, {})
    styles = []
    for group_id, label in STYLE_META:
        codes = [c for c, (_, g, _) in feed.POOL.items() if g == group_id]
        valid_codes = [c for c in codes if c in ready_codes]
        entry: dict = {
            "group_id": group_id,
            "label": label,
            "codes": codes,
            "valid_count": len(valid_codes),
            "total_count": len(codes),
        }
        for h in HORIZONS:
            vals = [exact_rets[c][h] for c in valid_codes if exact_rets[c][h] is not None]
            avg = (sum(vals, D(0)) / D(len(vals))) if vals else None
            b_val = bench.get(h)
            excess = (avg - b_val) if (avg is not None and b_val is not None) else None
            entry[f"ret_{h}d"] = _q(avg)
            entry[f"excess_{h}d"] = _q(excess)
            entry[f"valid_{h}d"] = len(vals)
        styles.append(entry)
    return styles


def _build_risk_preference(
    ready_codes: set[str],
    exact_rets: dict[str, dict[int, D | None]],
    warnings: list[str],
) -> dict:
    equity_codes = [c for c, (_, _, ac) in feed.POOL.items() if ac == "equity"]
    ready_equities = [c for c in equity_codes if c in ready_codes]
    missing_safe = [c for c in (GOLD_CODE, BOND_CODE) if c not in ready_codes]
    if missing_safe or not ready_equities:
        reason = (
            f"missing_gold_or_bond:{','.join(missing_safe)}"
            if missing_safe
            else "missing_equity_pool"
        )
        warnings.append(f"risk_preference_suspended:{reason}")
        return {
            "available": False,
            "reason": reason,
            "equity_valid_count": len(ready_equities),
            "equity_total_count": len(equity_codes),
            "gold_code": GOLD_CODE,
            "bond_code": BOND_CODE,
            "horizons": {
                f"{h}d": {
                    "equity": None,
                    "gold": None,
                    "bond": None,
                    "leader": None,
                    "leader_label": None,
                }
                for h in HORIZONS
            },
        }

    horizons_out: dict[str, dict] = {}
    for h in HORIZONS:
        eq_vals = [exact_rets[c][h] for c in ready_equities if exact_rets[c][h] is not None]
        eq_ret = (sum(eq_vals, D(0)) / D(len(eq_vals))) if eq_vals else None
        gold_ret = exact_rets[GOLD_CODE][h]
        bond_ret = exact_rets[BOND_CODE][h]
        leader = None
        if eq_ret is not None and gold_ret is not None and bond_ret is not None:
            candidates = [("equity", eq_ret), ("gold", gold_ret), ("bond", bond_ret)]
            top_val = max(v for _, v in candidates)
            tops = [k for k, v in candidates if v == top_val]
            leader = tops[0] if len(tops) == 1 else "tie"
        horizons_out[f"{h}d"] = {
            "equity": _q(eq_ret),
            "gold": _q(gold_ret),
            "bond": _q(bond_ret),
            "equity_valid_count": len(eq_vals),
            "leader": leader,
            "leader_label": LEADER_LABELS.get(leader) if leader else None,
        }
    return {
        "available": True,
        "reason": None,
        "equity_valid_count": len(ready_equities),
        "equity_total_count": len(equity_codes),
        "gold_code": GOLD_CODE,
        "bond_code": BOND_CODE,
        "horizons": horizons_out,
    }


def _breadth_block(rows: list[dict]) -> dict:
    m20 = [r["above_ma20"] for r in rows if r["above_ma20"] is not None]
    m60 = [r["above_ma60"] for r in rows if r["above_ma60"] is not None]
    c20, t20 = sum(1 for v in m20 if v), len(m20)
    c60, t60 = sum(1 for v in m60 if v), len(m60)
    pct20 = _q(D(c20) * D(100) / D(t20)) if t20 else None
    pct60 = _q(D(c60) * D(100) / D(t60)) if t60 else None
    return {
        "above_ma20_count": c20,
        "ma20_total": t20,
        "above_ma20_pct": pct20,
        "above_ma60_count": c60,
        "ma60_total": t60,
        "above_ma60_pct": pct60,
    }


def _build_breadth(items: list[dict]) -> dict:
    by_code = {item["code"]: item for item in items}
    equities = [item for item in items if item["asset_class"] == "equity"]
    gold = by_code[GOLD_CODE]
    bond = by_code[BOND_CODE]
    return {
        "all": _breadth_block(items),
        "equity": _breadth_block(equities),
        "gold": {
            "code": GOLD_CODE,
            "name": gold["name"],
            "status": gold["status"],
            "above_ma20": gold["above_ma20"],
            "above_ma60": gold["above_ma60"],
        },
        "bond": {
            "code": BOND_CODE,
            "name": bond["name"],
            "status": bond["status"],
            "above_ma20": bond["above_ma20"],
            "above_ma60": bond["above_ma60"],
        },
    }


def build_radar_payload(
    db_path: Path,
    *,
    as_of: str | None = None,
    now_dt: datetime | None = None,
) -> tuple[dict, int]:
    """Compute the full market-radar.json v1.0 payload from a read-only ledger."""
    current = (now_dt or datetime.now(feed.CN)).astimezone(feed.CN)
    with store.reader(db_path) as db:
        if as_of is not None:
            date.fromisoformat(as_of)
            target_day = as_of
        else:
            row = db.execute("SELECT MAX(day) FROM daily_adjusted").fetchone()
            if not row or not row[0]:
                raise ValueError("no_core_data")
            target_day = row[0]

        units = store.unit_rows(db)
        core_updated_at, units_trade_day, units_updated_at = _load_timestamps(db, target_day, units)
        warnings: list[str] = []
        ready_codes: set[str] = set()
        exact_rets: dict[str, dict[int, D | None]] = {}
        items: list[dict] = []
        units_ready_count = 0

        with localcontext() as ctx:
            ctx.prec = 36
            for code, (name, group_id, asset_class) in feed.POOL.items():
                raw_all = {d: v for d, v in store.raw_rows(db, code).items() if d <= target_day}
                adj_all = {d: v for d, v in store.adj_rows(db, code).items() if d <= target_day}
                common_days = sorted(set(raw_all) & set(adj_all))
                has_target = target_day in raw_all and target_day in adj_all
                closes: list[D] = []
                if has_target:
                    for d in common_days:
                        c_adj = D(adj_all[d][1][4])
                        if c_adj <= 0:
                            has_target = False
                            break
                        closes.append(c_adj)

                if not has_target or raw_all[target_day][1][1] <= 0:
                    warnings.append(f"core_missing:{code}")
                    exact_rets[code] = {h: None for h in HORIZONS}
                    items.append({
                        "code": code,
                        "name": name,
                        "group_id": group_id,
                        "asset_class": asset_class,
                        "status": "missing",
                        "trade_day": None,
                        "bars_count": len(common_days),
                        "close": None,
                        "close_adj": None,
                        "ret_5d": None,
                        "ret_20d": None,
                        "ret_60d": None,
                        "rank_5d": None,
                        "rank_20d": None,
                        "rank_60d": None,
                        "ma20": None,
                        "ma60": None,
                        "above_ma20": None,
                        "above_ma60": None,
                        "shares": None,
                        "share_delta": None,
                        "units_state": "missing",
                        "flow_method": None,
                        "flow_estimate_yuan": None,
                    })
                    continue

                ready_codes.add(code)
                rets = {h: _compute_return(closes, h) for h in HORIZONS}
                exact_rets[code] = rets
                ma20, above_ma20 = _compute_ma(closes, 20)
                ma60, above_ma60 = _compute_ma(closes, 60)
                raw_close = D(raw_all[target_day][1][1]) / D(1000)

                cur_unit = units.get((code, target_day))
                cur_state = cur_unit[1] if cur_unit else "missing"
                cur_shares = cur_unit[2] if (cur_unit and cur_state == "ok") else None
                if cur_state == "ok":
                    units_ready_count += 1

                delta_val: int | None = None
                flow_yuan: D | None = None
                if len(common_days) >= 2 and cur_state == "ok" and cur_shares is not None:
                    prev_day = common_days[-2]
                    prev_unit = units.get((code, prev_day))
                    prev_state = prev_unit[1] if prev_unit else "missing"
                    prev_shares = prev_unit[2] if (prev_unit and prev_state == "ok") else None
                    mapping = store.action_map(db, code)
                    if (
                        prev_state == "ok"
                        and prev_shares is not None
                        and not _has_unconfirmed_split(db, code, prev_day, target_day, mapping)
                    ):
                        active_events = [e for _, _, e in store.active(mapping)]
                        delta = store.share_delta(prev_shares, cur_shares, active_events, prev_day, target_day)
                        if delta is not None:
                            delta_val = int(delta)
                            flow_yuan = delta * raw_close

                items.append({
                    "code": code,
                    "name": name,
                    "group_id": group_id,
                    "asset_class": asset_class,
                    "status": "ok",
                    "trade_day": target_day,
                    "bars_count": len(common_days),
                    "close": _q(raw_close, "0.001"),
                    "close_adj": _q(closes[-1], "0.0001"),
                    "ret_5d": _q(rets[5]),
                    "ret_20d": _q(rets[20]),
                    "ret_60d": _q(rets[60]),
                    "rank_5d": None,
                    "rank_20d": None,
                    "rank_60d": None,
                    "ma20": _q(ma20, "0.0001"),
                    "ma60": _q(ma60, "0.0001"),
                    "above_ma20": above_ma20,
                    "above_ma60": above_ma60,
                    "shares": cur_shares,
                    "share_delta": delta_val,
                    "units_state": cur_state,
                    "flow_method": FLOW_METHOD if flow_yuan is not None else None,
                    "flow_estimate_yuan": _q(flow_yuan),
                })

        for h in HORIZONS:
            ranks = _competition_ranks({c: exact_rets[c][h] for c in feed.POOL})
            for item in items:
                item[f"rank_{h}d"] = ranks[item["code"]]

        total_count = len(feed.POOL)
        ready_count = len(ready_codes)
        if units_ready_count < ready_count:
            warnings.append(f"units_incomplete:{units_ready_count}/{ready_count}")

        stale, stale_reason = evaluate_staleness(target_day, current)
        if stale and stale_reason:
            warnings.append(f"stale:{stale_reason}")

        if ready_count < MIN_READY:
            status = "blocked"
            warnings.append(f"core_blocked:{ready_count}/{total_count}")
        elif ready_count < total_count:
            status = "degraded"
            warnings.append(f"core_degraded:{ready_count}/{total_count}")
        else:
            status = "ok"

        styles = _build_styles(ready_codes, exact_rets)
        risk_preference = _build_risk_preference(ready_codes, exact_rets, warnings)
        breadth = _build_breadth(items)

    payload = {
        "schema_version": SCHEMA_VERSION,
        "pool_version": store.VERSION,
        "status": status,
        "trade_day": target_day,
        "units_trade_day": units_trade_day,
        "core_updated_at": core_updated_at,
        "units_updated_at": units_updated_at,
        "exported_at": current.isoformat(),
        "stale": stale,
        "stale_reason": stale_reason,
        "ready_count": ready_count,
        "total_count": total_count,
        "units_ready_count": units_ready_count,
        "warnings": warnings,
        "flow_method": FLOW_METHOD,
        "disclaimer": DISCLAIMER,
        "items": items,
        "styles": styles,
        "risk_preference": risk_preference,
        "breadth": breadth,
    }
    return payload, ready_count


def atomic_write_json(path: Path, payload: dict) -> int:
    if path.is_symlink():
        raise ValueError("unsafe_output")
    path.parent.mkdir(parents=True, exist_ok=True)
    blob = (json.dumps(payload, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    tmp: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=path.parent, prefix=".market-radar-", suffix=".tmp", delete=False
        ) as handle:
            tmp = Path(handle.name)
            handle.write(blob)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
        tmp = None
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)
    return len(blob)


def export_radar(
    folder: Path,
    output: Path,
    *,
    as_of: str | None = None,
    now_dt: datetime | None = None,
) -> tuple[dict, int]:
    db_path = folder / store.NAME
    payload, ready_count = build_radar_payload(db_path, as_of=as_of, now_dt=now_dt)
    if ready_count < MIN_READY:
        return payload, 0
    written = atomic_write_json(output, payload)
    return payload, written


def _parse_now(value: str | None) -> datetime:
    if value is None:
        return datetime.now(feed.CN)
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        raise ValueError("now_missing_timezone")
    return dt.astimezone(feed.CN)


def main(argv: list[str] | None = None) -> int:
    t0 = time.perf_counter()
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    exp = sub.add_parser("export", help="Export market-radar.json from local read-only SQLite")
    exp.add_argument("--folder", type=Path, default=store.DEFAULT)
    exp.add_argument("--output", type=Path, default=None)
    exp.add_argument("--as-of", default=None, help="Target trade day YYYY-MM-DD")
    exp.add_argument("--now", default=None, help="Current ISO-8601 timestamp with timezone")
    args = parser.parse_args(argv)

    output = args.output or (args.folder / "market-radar.json")
    try:
        now_dt = _parse_now(args.now)
        payload, written = export_radar(args.folder, output, as_of=args.as_of, now_dt=now_dt)
        summary = {
            "status": payload["status"],
            "trade_day": payload["trade_day"],
            "units_trade_day": payload["units_trade_day"],
            "ready": payload["ready_count"],
            "total": payload["total_count"],
            "units_ready": payload["units_ready_count"],
            "stale": payload["stale"],
            "bytes": written,
            "warnings": payload["warnings"],
            "seconds": round(time.perf_counter() - t0, 3),
            "peak_mib": data_cli.peak_mib(),
        }
        print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
        return 0 if payload["ready_count"] >= MIN_READY else 1
    except Exception as exc:
        print(json.dumps({"error": data_cli.reason(exc)}, ensure_ascii=False))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
