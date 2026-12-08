from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace

import pytest

from EventReplay import run_event_replay
from FullWindowTrial import (
    DAY_MS, MINUTE_MS, WEEK_MS, arm_trial, decide_trial, record_trial_observation, trial_requests_window, trial_status,
)
from MarketHistory import compute_window_snapshot
from RuntimeV3 import LendingRuntimeV3
from StateStore import LendingStateStore
from StrategyV3 import StrategyPolicyV3, json_decimal
from scripts.full_window_trial import EvidenceMissing, actual_week


NOW = 200 * DAY_MS
BINDING = "test-account-build"
POLICY = replace(StrategyPolicyV3(), short_floor_apr=D(".07"), medium_floor_apr=D(".0825"),
                 long_floor_apr=D(".0893"))


def live_store(tmp_path):
    store = LendingStateStore(tmp_path / "trial.db")
    ver = store.save_strategy(json_decimal(vars(POLICY)), "ACTIVE")
    return store, ver


def test_trial_state_is_durable_and_bound_to_time_policy_and_build(tmp_path):
    store, ver = live_store(tmp_path)
    arm_trial(store, POLICY, ver, BINDING, NOW)
    trial = trial_status(store)
    assert trial["startMs"] is None
    # A valid ticket cannot start on stale data or authorize any other policy or build.
    assert record_trial_observation(store, trial, NOW, {}, window_ready=False) == trial
    assert not trial_requests_window(trial, replace(POLICY, short_floor_apr=D(".08")), BINDING, NOW)
    assert not trial_requests_window(trial, POLICY, "other-build", NOW)
    trial = record_trial_observation(store, trial, NOW, {}, window_ready=True, opening={"managedOffers": []})
    assert trial["startMs"] == NOW and trial["endMs"] == NOW + WEEK_MS
    assert not trial_requests_window(trial, POLICY, BINDING, NOW - 1)
    restarted = LendingStateStore(store.path)
    persisted = trial_status(restarted)
    assert trial_requests_window(persisted, POLICY, BINDING, NOW + WEEK_MS - 1)
    assert not trial_requests_window(persisted, POLICY, BINDING, NOW + WEEK_MS)
    persisted = record_trial_observation(restarted, persisted, NOW + WEEK_MS, {}, window_ready=False)
    assert persisted["state"] == "REVIEW"
    assert not trial_requests_window(persisted, POLICY, BINDING, NOW + WEEK_MS)
    with pytest.raises(ValueError, match="current expired trial"):
        decide_trial(store, trial["id"], "f" * 64, True, "win", NOW + WEEK_MS, "other-build")
    decide_trial(store, trial["id"], "a" * 64, True, "win", NOW + WEEK_MS, BINDING)
    assert trial_requests_window(trial_status(restarted), POLICY, BINDING, NOW + WEEK_MS)


def test_expired_trial_can_restore_old_input(tmp_path):
    store, ver = live_store(tmp_path)
    arm_trial(store, POLICY, ver, BINDING, NOW)
    trial = record_trial_observation(store, trial_status(store), NOW, {}, window_ready=True, opening={})
    record_trial_observation(store, trial, NOW + WEEK_MS, {}, window_ready=False)
    result = decide_trial(store, trial["id"], "a" * 64, False, "tie", NOW + WEEK_MS, BINDING)
    assert result["state"] == "REVERTED"
    assert not trial_requests_window(trial_status(store), POLICY, BINDING, NOW + WEEK_MS)
    assert store.strategy("ACTIVE")["version_id"] == ver


def test_runtime_needs_ready_snapshot_and_persists_before_using_window(tmp_path):
    store, ver = live_store(tmp_path)
    store.set_mode("LIVE", "test")
    arm_trial(store, POLICY, ver, BINDING, NOW)
    available = {"status": "READY", "usable": True}
    window = compute_window_snapshot([], POLICY, NOW, coverage_complete=True)
    window.update(available, state="READY")
    history = SimpleNamespace(snapshot=lambda *args: window, status=lambda *args: available)
    worker = LendingRuntimeV3(SimpleNamespace(), POLICY, store, hub=SimpleNamespace(),
                              history_service=history, trial_binding=BINDING)
    account = {"total": D(1000), "wallet": D(1000), "offers": D(0), "credits": D(0),
               "reconciliationStatus": "MATCHED"}
    market = {"book": [], "trades": [], "offers": [], "safeRequired": False, "bookObservedAtMs": NOW}
    window["usable"] = False
    legacy = worker._market_signals(market, POLICY, NOW, trial_account=account)
    assert legacy["historyMode"] == "LEGACY_INPUT" and trial_status(store)["state"] == "ARMED"
    window["usable"] = True
    signal = worker._market_signals(market, POLICY, NOW, trial_account=account)
    assert signal["historyMode"] == "COMPLETE_WINDOW" and not signal["quickPricingEnabled"]
    assert trial_status(store)["state"] == "RUNNING"
    expired = worker._market_signals(market, POLICY, NOW + WEEK_MS, trial_account=account)
    assert expired["historyMode"] == "LEGACY_INPUT" and trial_status(store)["state"] == "REVIEW"


def test_opening_replay_preserves_existing_principal_and_interest():
    credit = {"credit_id": "existing-1", "pool": "short", "layer": "quick", "period": 2, "amount": "300",
              "effective_rate": ".0003", "fill_mts": NOW - DAY_MS, "hidden": False, "offer_type": "LIMIT"}
    return_at = NOW + DAY_MS
    result = run_event_replay(
        POLICY, [], [], 1000, start_ms=NOW, now_ms=NOW + 2 * DAY_MS,
        initial_credits=[credit], external_reserved=100,
        repayment_events=[{"credit_id": credit["credit_id"], "mts": return_at}],
    )
    assert D(result["netInterest"]) == D("300") * D(".0003") * (1 - POLICY.normal_fee_rate)
    assert D(result["finalState"]["reserved"]) == 100
    assert D(result["finalState"]["loanPrincipal"]) == 0


def test_week_actual_uses_credit_intervals_and_rejects_unreconciled_wallet():
    credit = {"amount": "400", "rate": ".00035", "openedAtMs": NOW - DAY_MS,
              "managed": True, "hidden": False, "variable": False}
    frame = {"total": "1000", "wallet": "600", "offers": "0", "credits": "400",
             "offersById": {}, "creditsById": {"loan-1": credit}}
    points = [(ts, frame.copy()) for ts in range(NOW, NOW + WEEK_MS + MINUTE_MS, 5 * MINUTE_MS)]
    interest, repayments = actual_week(points, {}, D(0), POLICY, NOW, NOW + WEEK_MS)
    assert not repayments
    assert interest["netInterest"] == D(400) * D(".00035") * (1 - POLICY.normal_fee_rate) * 7
    points[-1][1]["total"] = "1100"
    with pytest.raises(EvidenceMissing, match="cannot be reconciled"):
        actual_week(points, {}, D(0), POLICY, NOW, NOW + WEEK_MS)
