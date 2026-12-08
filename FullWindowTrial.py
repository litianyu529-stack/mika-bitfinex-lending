"""Account-bound authorization and observations for the V3.7.1 funding trial."""

import hashlib
import json
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

from StrategyV3 import LEGACY_QUICK_MODE, json_decimal, pool_for_period
from V36Validation import canonical_policy_fingerprint

DAY_MS = 86_400_000
WEEK_MS = 7 * DAY_MS
MINUTE_MS = 60_000
TRIAL_KEY = "full_window_live_trial_v1"


def binding_for(store_path, build_id, account_key):
    # Store a digest, never the API key or secret.
    values = [str(Path(store_path).resolve()).casefold(), build_id, account_key]
    return hashlib.sha256(json.dumps(values).encode()).hexdigest()


def _read(connection):
    row = connection.execute("SELECT value FROM schema_meta WHERE key=?", (TRIAL_KEY,)).fetchone()
    return json.loads(row[0]) if row else None


def trial_status(store):
    with store.read_connection() as connection:
        return _read(connection)


def _write(connection, trial):
    connection.execute(
        """INSERT INTO schema_meta(key,value) VALUES(?,?)
           ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
        (TRIAL_KEY, json.dumps(json_decimal(trial), sort_keys=True)),
    )


def arm_trial(store, policy, expected_active, binding, now_ms):
    if (policy.enable_full_7d_with_legacy_pricing or policy.uses_borrow_depth
            or policy.quick_pricing_mode != LEGACY_QUICK_MODE):
        raise ValueError("A trial requires the saved legacy policy.")
    with store.transaction(immediate=True) as connection:
        current = _read(connection)
        if current and current["state"] in {"ARMED", "RUNNING", "REVIEW", "APPROVED"}:
            raise ValueError("The account already has an active or unresolved window trial.")
        rows = connection.execute(
            "SELECT version_id,status FROM strategy_versions WHERE status IN ('ACTIVE','DRAFT','PENDING')"
        ).fetchall()
        if [(r["version_id"], r["status"]) for r in rows] != [(expected_active, "ACTIVE")]:
            raise ValueError("The active strategy changed or another strategy is awaiting application.")
        connection.execute(
            """CREATE TABLE IF NOT EXISTS full_window_trial_observations (
               trial_id TEXT NOT NULL, observed_at_ms INTEGER NOT NULL, payload TEXT NOT NULL,
               PRIMARY KEY(trial_id,observed_at_ms))"""
        )
        trial = {"id": uuid4().hex, "state": "ARMED", "armedAtMs": now_ms, "binding": binding,
                 "baselineVersion": expected_active, "baselineFingerprint": canonical_policy_fingerprint(policy),
                 "baselinePolicy": json_decimal(vars(policy)), "startMs": None, "endMs": None,
                 "lastObservationMs": None, "completeCycles": 0, "fallbackCycles": 0}
        _write(connection, trial)
    return public_trial(trial)


def public_trial(trial):
    fields = ("id", "state", "armedAtMs", "startMs", "endMs", "lastObservationMs",
              "completeCycles", "fallbackCycles", "reportDigest", "decision")
    return {key: trial[key] for key in fields if key in trial} if trial else None


def trial_requests_window(trial, policy, binding, now_ms):
    if (not trial or trial["binding"] != binding
            or trial["baselineFingerprint"] != canonical_policy_fingerprint(policy)):
        return False
    if trial["state"] == "ARMED":
        return now_ms >= trial["armedAtMs"]
    if trial["state"] == "RUNNING":
        return trial["lastObservationMs"] <= now_ms < trial["endMs"]
    return (trial["state"] == "APPROVED" and now_ms >= trial["endMs"]
            and len(trial.get("reportDigest", "")) == 64 and trial.get("decidedAtMs", 0) >= trial["endMs"])


def observation(account, offers, credit_rows, frr_rate, market_fresh):
    principal = {key: account[key] for key in ("total", "wallet", "offers", "credits")}
    frr = Decimal(frr_rate or 0)
    credit_map = {}
    for row in credit_rows:
        variable = str(row.get("rate_type") or "").upper() in {"VAR", "VARIABLE", "FRR", "FRRDELTAVAR"}
        rate = row.get("rate_real")
        if rate is None:
            rate = Decimal(row.get("rate") or 0) + (frr if variable else 0)
        credit_map[str(row["id"])] = {
            "amount": row["amount"], "rate": rate, "variable": variable,
            "openedAtMs": row.get("mts_opening"), "period": row["period"],
            "pool": row.get("pool") or pool_for_period(row["period"]),
            "layer": row.get("layer") or ("balanced" if row.get("managed") else "external"),
            "managed": bool(row.get("managed")), "hidden": bool(row.get("hidden")),
        }
    visible_offers = {str(row["id"]): {"amount": row["amount"], "managed": bool(row.get("managed")),
                                     "period": row["period"], "type": row.get("offer_type"),
                                     "rate": row.get("rate"), "flags": row.get("flags", 0)}
                      for row in offers if row.get("currency") == "USD"}
    return {**principal, "creditsById": credit_map, "offersById": visible_offers, "fresh": market_fresh}


def record_trial_observation(store, previous, now_ms, frame, *, window_ready, opening=None):
    """Persist the opening book and later observations before allowing the window on that cycle."""
    state = previous["state"]
    if state not in {"ARMED", "RUNNING"}:
        return previous
    if state == "ARMED" and (not window_ready or opening is None):
        return previous
    ending = state == "RUNNING" and now_ms >= previous["endMs"]
    if state == "RUNNING" and not ending:
        if now_ms // MINUTE_MS <= previous["lastObservationMs"] // MINUTE_MS:
            return previous
    with store.transaction(immediate=True) as connection:
        current = _read(connection)
        if current != previous:
            return current
        if state == "ARMED":
            current.update(state="RUNNING", startMs=now_ms, endMs=now_ms + WEEK_MS, opening=opening)
        if ending:
            current["state"] = "REVIEW"
        else:
            field = "completeCycles" if window_ready else "fallbackCycles"
            current[field] += 1
        current["lastObservationMs"] = now_ms
        frame["completeWindow"] = bool(window_ready and not ending)
        connection.execute("INSERT INTO full_window_trial_observations VALUES(?,?,?)",
                           (current["id"], now_ms, json.dumps(json_decimal(frame), sort_keys=True)))
        _write(connection, current)
        return current


def decide_trial(store, trial_id, digest, approved, reason, now_ms, binding):
    with store.transaction(immediate=True) as connection:
        trial = _read(connection)
        if (not trial or trial["id"] != trial_id or trial["state"] != "REVIEW"
                or trial["binding"] != binding or now_ms < trial["endMs"]):
            raise ValueError("The report is not for the current expired trial.")
        baseline = connection.execute(
            "SELECT version_id FROM strategy_versions WHERE status='ACTIVE'"
        ).fetchone()
        if approved and (baseline is None or baseline["version_id"] != trial["baselineVersion"]):
            approved, reason = False, "The account policy changed during the trial."
        trial.update(state="APPROVED" if approved else "REVERTED", reportDigest=digest,
                     decision=reason, decidedAtMs=now_ms)
        _write(connection, trial)
    return public_trial(trial)


def abort_trial(store, binding, expected_trial, reason, now_ms):
    with store.transaction(immediate=True) as connection:
        trial = _read(connection)
        if trial and trial["binding"] == binding and trial["id"] == expected_trial:
            trial.update(state="REVERTED", decision=reason, decidedAtMs=now_ms)
            _write(connection, trial)
    return public_trial(trial)
