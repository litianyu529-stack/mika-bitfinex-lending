"""Run and report the account-bound seven-day full-window trial."""

import argparse
import hashlib
import json
import os
import sys
import time
from contextlib import closing
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from AppContext import AppContext  # noqa: E402
from Configuration import strategy_v3_from_record  # noqa: E402
from EventReplay import DAY_MS, ReplayAssumptions, run_event_replay  # noqa: E402
from FullWindowTrial import abort_trial, arm_trial, binding_for, decide_trial, public_trial, trial_status  # noqa: E402
from StrategyResearch import ReplaySignalCache, write_research_report  # noqa: E402
from StrategyV3 import json_decimal  # noqa: E402
from lendingbot import LiveProcessLock, v3_store_for_config, worker_build_id  # noqa: E402


D = Decimal
CENT = D(".01")
LEDGER_UNIT = D(".00000001")
DAY_WAIT_MS = 36 * 3_600_000


class EvidenceMissing(ValueError):
    pass


def _sum(rows, key):
    return sum((D(row[key]) for row in rows), D(0))


def _external_offers(frame):
    return {ident: row for ident, row in frame["offersById"].items() if not row["managed"]}


def actual_week(points, closed, ledger, policy, start, end):
    """Accrue observed funding positions using their recorded provider credit intervals."""
    if not points or points[0][0] != start or points[-1][0] < end:
        raise EvidenceMissing("The account snapshot at either boundary is missing.")
    initial = points[0][1]
    external = _external_offers(initial)
    interest, loan_time = D(0), D(0)
    initial_funding_events = []
    daily = {start + n * DAY_MS: D(0) for n in range(7)}
    seen = set()
    for (left, old), (right, new) in zip(points, points[1:]):
        if right <= left or right - left > max(5 * 60_000, 3 * policy.rest_stale_seconds * 1000):
            raise EvidenceMissing("Account observations have an unreconciled gap.")
        if _external_offers(new) != external:
            raise EvidenceMissing("An external offer changed and cannot be paired with the simulated wallet.")
        before, after = old["creditsById"], new["creditsById"]
        seen.update(before)
        seen.update(after)
        for ident in before.keys() | after.keys():
            opened, stopped = left, right
            prior = before.get(ident)
            following = after.get(ident)
            position = prior or following
            if prior and following and D(prior["amount"]) != D(following["amount"]):
                raise EvidenceMissing("The same credit ID changed principal without an exact split record.")
            if prior is None:
                opened = int(following.get("openedAtMs") or 0)
                if not left <= opened <= right:
                    raise EvidenceMissing("A new funding credit lacks a precise opening record.")
            if following is None:
                stopped = closed.get(ident, 0)
                if not left <= stopped <= right:
                    raise EvidenceMissing("A funding credit lacks a reconciled closing timestamp.")
                if ident in initial["creditsById"] and stopped < end:
                    initial_funding_events.append({"credit_id": f"existing-{ident}", "mts": stopped})
            elif ident in initial["creditsById"] and prior and prior["rate"] != following["rate"] and right < end:
                if not prior["variable"]:
                    raise EvidenceMissing("A fixed starting credit unexpectedly changed rate.")
                initial_funding_events.append({"credit_id": f"existing-{ident}", "mts": right,
                                               "effective_rate": following["rate"]})
            if ident not in initial["creditsById"] and not position["managed"]:
                raise EvidenceMissing("New external funding cannot be paired with the old strategy.")
            upper = min(stopped, end)
            lower = max(opened, start)
            if upper <= lower:
                continue
            amount, rate = D(position["amount"]), D(position["rate"])
            if rate <= 0 or amount <= 0:
                raise EvidenceMissing("Missing observed rate or principal for a credit.")
            fee = policy.hidden_fee_rate if position["hidden"] else policy.normal_fee_rate
            daily_interest = amount * rate * (1 - fee)
            for day_start in daily:
                duration = max(0, min(upper, day_start + DAY_MS) - max(lower, day_start))
                daily[day_start] += daily_interest * D(duration) / DAY_MS
            days = D(upper - lower) / DAY_MS
            interest += daily_interest * days
            loan_time += amount * days
        if right >= end:
            break
    unobserved = {ident for ident, close in closed.items() if start < close < end} - seen
    if unobserved:
        raise EvidenceMissing("Some credits closed during the trial without an observed position.")
    ending_total = D(points[-1][1]["total"])
    if abs(ending_total - D(initial["total"]) - ledger) > CENT:
        raise EvidenceMissing("The funding wallet change cannot be reconciled to the settled-interest ledger.")
    principal = D(initial["wallet"]) + D(initial["offers"]) + D(initial["credits"])
    principal_time = principal * 7
    interest = interest.quantize(LEDGER_UNIT)
    return {
        "netInterest": interest, "netAprPercent": interest / principal_time * 36500,
        "utilizationPercent": loan_time / principal_time * 100, "principal": principal,
        "accruedDaily": [{"startMs": day, "netInterest": daily[day]} for day in daily],
        "netInterestSettledThroughClosingSnapshot": ledger,
    }, sorted(initial_funding_events, key=lambda row: row["mts"])


def _read_evidence(store, trial):
    start, end = trial["startMs"], trial["endMs"]
    with store.read_connection() as connection:
        connection.execute("BEGIN")
        points = [(r[0], json.loads(r[1])) for r in connection.execute(
            """SELECT observed_at_ms,payload FROM full_window_trial_observations
               WHERE trial_id=? ORDER BY observed_at_ms""", (trial["id"],)
        )]
        if not points or points[-1][0] < end:
            raise EvidenceMissing("The trial closing snapshot has not arrived.")
        cutoff = points[-1][0]
        closed = {str(r[0]): r[1] for r in connection.execute(
            """SELECT credit_id,mts_updated FROM credit_history WHERE currency='USD'
               AND UPPER(status) LIKE 'CLOSED%' AND mts_updated BETWEEN ? AND ?""", (start, cutoff)
        )}
        for row in connection.execute(
            """SELECT credit_id,closed_at_ms FROM credit_closures
               WHERE currency='USD' AND closed_at_ms BETWEEN ? AND ?""", (start, cutoff)
        ):
            closed.setdefault(str(row[0]), row[1])
        ledger = sum((D(r[0]) for r in connection.execute(
            """SELECT amount FROM ledger_entries WHERE category=28 AND wallet='funding'
               AND currency='USD' AND mts>? AND mts<=?""", (start, cutoff)
        )), D(0))
        fills = connection.execute(
            """SELECT f.amount,f.mts,COALESCE(o.mts_created,h.mts_created) FROM funding_trades f
               LEFT JOIN offers o ON o.offer_id=f.offer_id
               LEFT JOIN offer_history h ON h.offer_id=f.offer_id
               WHERE f.currency='USD' AND f.managed=1 AND f.mts>=? AND f.mts<?""", (start, end)
        ).fetchall()
        cancels = connection.execute(
            """SELECT COUNT(*) FROM offer_history WHERE currency='USD' AND managed=1
               AND UPPER(status) LIKE 'CANCELED%' AND mts_updated>=? AND mts_updated<?""", (start, end)
        ).fetchone()[0]
    valid_wait = [r for r in fills if r[2] is not None and r[1] >= r[2]]
    volume = sum((D(r[0]) for r in valid_wait), D(0))
    operations = {"fillCount": len(fills), "cancelConfirmed": cancels,
                  "averageWaitMinutes": (sum((D(r[0]) * (r[1]-r[2]) for r in valid_wait), D(0)) / volume / 60_000
                                         if volume and len(fills) == len(valid_wait) else None)}
    return points, closed, ledger, operations


def compare_week(store, trial, policy, audit_path):
    start, end = trial["startMs"], trial["endMs"]
    if not trial["completeCycles"]:
        raise EvidenceMissing("The complete window was never used.")
    if not store.market_coverage(start - 7 * DAY_MS, end)["complete"]:
        raise EvidenceMissing("Public trades have unresolved coverage in the input or trial interval.")
    coverage = store.market_coverage(start, end)
    points, closed, ledger, operations = _read_evidence(store, trial)
    if (store.income_sync_state("USD").get("last_success_ms") or 0) < points[-1][0]:
        raise EvidenceMissing("The settled-interest ledger has not reached the closing snapshot.")
    current, repayments = actual_week(points, closed, ledger, policy, start, end)
    current.update(operations)
    start_frame = points[0][1]
    initial_credits = [{"credit_id": f"existing-{ident}", "amount": row["amount"],
                        "effective_rate": row["rate"], "hidden": row["hidden"], "layer": row["layer"],
                        "offer_type": "FRRDELTAVAR" if row["variable"] else "LIMIT",
                        "pool": row["pool"], "period": row["period"], "fill_mts": row["openedAtMs"] or start}
                       for ident, row in start_frame["creditsById"].items()]
    orders = trial["opening"]["managedOffers"]
    external = _sum(_external_offers(start_frame).values(), "amount")
    if abs(_sum(orders, "amount") + external - D(start_frame["offers"])) > CENT:
        raise EvidenceMissing("The initial offer ledger does not reconcile.")
    if abs(_sum(initial_credits, "amount") - D(start_frame["credits"])) > CENT:
        raise EvidenceMissing("The initial funding ledger does not reconcile.")
    first = start - 7 * DAY_MS
    cache = ReplaySignalCache(directory=audit_path.parent)

    def progress(row):
        print(json.dumps({"phase": "baseline", **row}), flush=True)

    try:
        with closing(store.iter_market_trades(first, end)) as trades, \
                closing(store.iter_book_snapshots(start - 60_000, end)) as books:
            baseline = run_event_replay(
                policy, trades, store.funding_stats(first, end), current["principal"], book_snapshots=books,
                start_ms=start, now_ms=end, market_coverage=coverage, initial_orders=orders,
                initial_credits=initial_credits, external_reserved=external, repayment_events=repayments,
                assumptions=ReplayAssumptions(signal_mode="legacy_20k", match_observed_bids=True,
                                              queue_multiplier=1, delay_seconds=60, collect_events=False),
                signal_provider=cache, progress=progress,
            )
    finally:
        cache.close()
    if (not baseline["dataQuality"]["tradeCoverageComplete"] or not baseline["dataQuality"]["historicalBook"]
            or baseline["metrics"]["freshNaturalDays"] < 7):
        raise EvidenceMissing("The old-strategy replay lacks comparable public market data.")
    old = baseline["metrics"]
    old["netInterest"] = D(old["netInterest"]).quantize(LEDGER_UNIT)
    old["netAprPercent"] = old["netInterest"] / D(old["principalTime"]) * 36500
    gain = D(current["netAprPercent"]) - D(old["netAprPercent"])
    return {"actual": current, "oldStrategySimulation": old, "netAprGainPoints": gain,
            "approved": gain > 0, "comparison": "Actual observed net accrual vs. same-week legacy simulation",
            "openingCredits": len(initial_credits), "openingManagedOffers": len(orders),
            "trial": public_trial(trial), "confirmationSeconds": 60, "queueMultiplier": 1}


def trial_progress(store, trial, now_ms):
    start, end = trial["startMs"], min(now_ms, trial["endMs"])
    with store.read_connection() as connection:
        rows = connection.execute(
            """SELECT observed_at_ms,payload FROM full_window_trial_observations
               WHERE trial_id=? ORDER BY observed_at_ms DESC LIMIT 2""", (trial["id"],)
        ).fetchall()
        fills = connection.execute(
            """SELECT COUNT(*) FROM funding_trades WHERE currency='USD' AND managed=1 AND mts>=? AND mts<?""",
            (start, end),
        ).fetchone()[0]
        cancels = connection.execute(
            """SELECT COUNT(*) FROM offer_history WHERE currency='USD' AND managed=1
               AND UPPER(status) LIKE 'CANCELED%' AND mts_updated>=? AND mts_updated<?""", (start, end)
        ).fetchone()[0]
    latest = json.loads(rows[0][1]) if rows else None
    return {"elapsedHours": max(0, end - start) / 3_600_000, "managedFills": fills, "cancelConfirmed": cancels,
            "settledInterestUSD": str(store.realized_income("USD", start, end)),
            "latestUtilizationPercent": (str(D(latest["credits"]) / D(latest["total"]) * 100)
                                         if latest and D(latest["total"]) > 0 else None)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("arm", "status", "review", "abort"))
    parser.add_argument("--runtime-root", required=True)
    parser.add_argument("--config", required=True)
    parser.add_argument("--expected-active", help="Required for arming.")
    parser.add_argument("--trial-id", help="Required for aborting.")
    args = parser.parse_args()
    os.chdir(Path(args.runtime_root).resolve(strict=True))
    config = str(Path(args.config).resolve(strict=True))
    context = AppContext.for_project(args.runtime_root, config_path=config)
    store, settings = v3_store_for_config(config)
    binding = binding_for(store.path, worker_build_id(), settings.api_key)
    now_ms = int(time.time() * 1000)
    trial = trial_status(store)
    if args.action == "arm":
        active = store.strategy("ACTIVE")
        if not args.expected_active or not active or active["version_id"] != args.expected_active:
            parser.error("The active strategy does not match the requested baseline.")
        lock = LiveProcessLock(context.live_lock_path)
        if not lock.acquire(config, {"role": "full_window_trial_arm"}):
            raise ValueError("Stop the current LIVE worker before arming the trial.")
        try:
            result = arm_trial(store, strategy_v3_from_record(active, require_live=True),
                               args.expected_active, binding, now_ms)
        finally:
            lock.release()
    elif args.action == "abort":
        if not args.trial_id:
            parser.error("The trial id is required to abort.")
        result = abort_trial(store, binding, args.trial_id, "Operator reverted to legacy inputs.", now_ms)
    else:
        result = public_trial(trial)
        if (args.action == "review" and trial and trial["state"] == "RUNNING"
                and trial["endMs"] + DAY_WAIT_MS <= now_ms and trial["binding"] == binding):
            result = abort_trial(store, binding, trial["id"], "截止账户快照无法确认", now_ms)
        if args.action == "review" and trial and trial["state"] == "REVIEW" and trial["binding"] == binding:
            directory = Path(store.path).resolve().parent / "full-window-trials" / trial["id"]
            directory.mkdir(parents=True, exist_ok=True)
            report_path = directory / "report.json"
            lease = LiveProcessLock(directory / "review.lock")
            if lease.acquire(config, {"role": "full_window_trial_review"}):
                try:
                    try:
                        policy = strategy_v3_from_record({"policy": trial["baselinePolicy"]}, require_live=True)
                        report = compare_week(store, trial, policy, report_path)
                    except EvidenceMissing as exc:
                        if now_ms < trial["endMs"] + DAY_WAIT_MS:
                            print(json.dumps({"trial": result, "reviewPending": str(exc)}, ensure_ascii=False))
                            return
                        report = {"trial": result, "approved": False, "evidenceMissing": str(exc)}
                    write_research_report(report_path, json_decimal(report))
                    with report_path.open("rb") as stream:
                        digest = hashlib.file_digest(stream, "sha256").hexdigest()
                    why = report.get("evidenceMissing") or (
                        "七日净年化高于同周旧策略模拟" if report["approved"] else "七日净年化未高于同周旧策略模拟"
                    )
                    result = decide_trial(store, trial["id"], digest, report["approved"], why,
                                          int(time.time() * 1000), binding)
                    result["report"] = str(report_path)
                finally:
                    lease.release()
    monitoring = trial_progress(store, trial, now_ms) if trial and trial.get("startMs") else None
    print(json.dumps({"trial": result, "monitoring": monitoring}, ensure_ascii=False, default=str), flush=True)


if __name__ == "__main__":
    main()
