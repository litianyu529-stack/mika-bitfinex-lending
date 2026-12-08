from dataclasses import replace
from decimal import Decimal as D
from pathlib import Path
from types import SimpleNamespace
import copy
import json

import pytest

import lendingbot
import RuntimeV3
import StrategyResearch
from AppContext import AppContext
from EventReplay import DAY_MS
from MarketHistory import compute_window_snapshot
from StateStore import LendingStateStore
from StrategyV3 import EXECUTABLE_QUICK_MODE, StrategyPolicyV3, json_decimal, validate_policy_v3
from V36Validation import (
    FULL_WINDOW_ENGINE_VERSION, canonical_policy_fingerprint, create_validation_certificate, validation_status,
)
from test_v36_validation import _candidate, _valid_report


NOW = 200 * DAY_MS
BASE = replace(StrategyPolicyV3(), short_floor_apr=D(".07"), medium_floor_apr=D(".0825"), long_floor_apr=D(".0893"))
CANDIDATE = replace(BASE, enable_full_7d_with_legacy_pricing=True)


@pytest.fixture(scope="module")
def acceptance(tmp_path_factory):
    store = LendingStateStore(tmp_path_factory.mktemp("v371") / "data.db")
    store.record_market_coverage(NOW - 97 * DAY_MS, NOW, source="RESEARCH_REST")
    calls = []

    def replay(policy, trades, stats, principal, **kwargs):
        cfg = kwargs["assumptions"]
        assert (policy, cfg.signal_mode) in ((BASE, "legacy_20k"), (CANDIDATE, "full_7d"))
        assert cfg.match_observed_bids
        assert kwargs["start_ms"] == NOW - 90 * DAY_MS and kwargs["now_ms"] == NOW
        calls.append(cfg)
        delta = D(".001") if cfg.signal_mode == "full_7d" else D(".0001")
        return {
            "segments": {name: {"returnOnPrincipalTime": delta} for name in kwargs["segments"]},
            "daily": [{"startMs": t, "endMs": t + DAY_MS, "returnOnPrincipalTime": delta}
                      for t in range(kwargs["start_ms"], NOW, DAY_MS)],
            "finalState": {}, "dataQuality": {"historicalBook": True, "repaymentCalibrationUsable": True,
                                            "tradeCoverageComplete": True, "matchedObservedBids": True,
                                            "windowFallbackDecisions": 0},
        }

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(StrategyResearch, "book_coverage", lambda *args, **kw: {
            name: {"meetsMinimum": True, "freshMs": 8 * DAY_MS, "freshNaturalDays": 8}
            for name in kw["segments"]
        })
        report = StrategyResearch.evaluate_strategies(store, BASE, 1000, now_ms=NOW, replay_runner=replay,
                                                      full_window_only=True)
    assert len(calls) == 24
    assert report["engineVersion"] == FULL_WINDOW_ENGINE_VERSION
    assert report["comparison"]["strategyLabels"] == ["A", "C"]
    assert report["selection"]["eligibleForLiveCandidate"]
    return report


def test_window_candidate_runtime_requires_own_certificate_and_falls_back(tmp_path, acceptance):
    store = LendingStateStore(tmp_path / "state.db")
    older = _valid_report()
    older["selection"]["candidatePolicy"].pop("enable_full_7d_with_legacy_pricing")
    older_policy = older["selection"]["candidatePolicy"]
    older["selection"]["candidatePolicyFingerprint"] = canonical_policy_fingerprint(older_policy)
    create_validation_certificate(store, older)
    assert validation_status(store, _candidate())["approved"]
    trades = [{"id": "1", "mts": NOW - 2 * DAY_MS, "amount": D(2000), "rate": D(".0004"), "period": 120}]
    window = compute_window_snapshot(trades, CANDIDATE, NOW, coverage_complete=True)
    window.update(usable=True, state="READY")
    history = SimpleNamespace(status=lambda *args: {"state": "READY"}, snapshot=lambda *args: copy.deepcopy(window))
    runtime = RuntimeV3.LendingRuntimeV3(SimpleNamespace(), CANDIDATE, store,
                                         hub=SimpleNamespace(), history_service=history)
    market = {"book": [], "trades": []}
    blocked = runtime._market_signals(market, CANDIDATE, NOW)
    assert blocked["historyMode"] == "LEGACY_INPUT"
    assert runtime._history_status["fallbackReason"] == "VALIDATION_GATE_NOT_PASSED"

    create_validation_certificate(store, acceptance, CANDIDATE)
    ready = runtime._market_signals(market, CANDIDATE, NOW)
    assert ready["historyMode"] == "COMPLETE_WINDOW"
    assert ready["raw_trade_count"] == 1
    assert not ready["quickPricingEnabled"] and not ready["borrowDepthFresh"]
    assert runtime._history_status["quickPricingMode"] == BASE.quick_pricing_mode
    assert runtime._market_signals(market, BASE, NOW)["historyMode"] == "LEGACY_INPUT"

    for update, at_time, reason in [
        ({"asOfMs": NOW + 1}, NOW, "HISTORY_SNAPSHOT_REJECTED"),
        ({"asOfMs": NOW - 60_001}, NOW, "HISTORY_SNAPSHOT_REJECTED"),
        ({"policyFingerprint": "incorrect"}, NOW, "HISTORY_SNAPSHOT_REJECTED"),
        ({"coverage": {"complete": False}, "state": "BACKFILLING"}, NOW, "BACKFILLING"),
    ]:
        history.snapshot = lambda *args: {**copy.deepcopy(window), **update}
        actual = runtime._market_signals(market, CANDIDATE, at_time)
        assert actual["historyMode"] == "LEGACY_INPUT" and not actual["quickPricingEnabled"]
        assert runtime._history_status["fallbackReason"] == reason


@pytest.mark.parametrize("bad_change", [
    {"quick_pricing_mode": EXECUTABLE_QUICK_MODE},
    {"enable_small_balance_allocation": True},
])
def test_window_policy_rejects_new_pricing_and_allocation_controls(bad_change):
    with pytest.raises(ValueError, match="requires legacy pricing"):
        validate_policy_v3(replace(CANDIDATE, **bad_change))


@pytest.mark.parametrize("failure", ["old_report", "baseline", "warmup", "full_window_fallback", "calibration", "ci"])
def test_window_evidence_rejects_wrong_or_incomplete_results(tmp_path, acceptance, failure):
    store = LendingStateStore(tmp_path / "state.db")
    report = copy.deepcopy(acceptance)
    scenario = next(iter(report["scenarios"].values()))
    if failure == "old_report":
        report["engineVersion"] = "event-yield-observation-v1"
    elif failure == "baseline":
        report["selection"]["baselinePolicy"]["long_share"] = "35"
    elif failure == "warmup":
        report["data"]["warmupTradeCoverage"]["complete"] = False
    elif failure == "full_window_fallback":
        scenario["variants"]["C"]["dataQuality"]["windowFallbackDecisions"] = 1
    elif failure == "calibration":
        scenario["variants"]["C"]["dataQuality"]["repaymentCalibrationUsable"] = False
    else:
        report["comparison"]["scenarioResults"][0]["bootstrap"]["A"]["lower"] = "0"
    with pytest.raises(ValueError, match="validation rejected"):
        create_validation_certificate(store, report, CANDIDATE)
    assert not validation_status(store, CANDIDATE)["approved"]


def test_window_cli_activates_only_the_approved_pair_and_keeps_reprice_age(tmp_path, acceptance, capsys):
    context = AppContext.for_project(tmp_path)
    Path(context.config_path).write_text("[BOT]\n", encoding="utf-8")
    store = LendingStateStore(context.state_db_path)
    raw_policy = json_decimal(vars(BASE))
    raw_policy.pop("enable_full_7d_with_legacy_pricing")
    old_version = store.save_strategy(raw_policy, "ACTIVE")
    order = {"currency": "USD", "amount": D(200), "period": 2, "pool": "short", "layer": "quick",
             "offer_type": "LIMIT", "flags": 0, "slice_key": "base:short:quick:0",
             "submitted_rate": D(".00036"), "effective_rate": D(".00036"), "plan_hash": "base",
             "strategy_version": old_version}
    _, intent = store.reserve_intent(order, D(200))
    store.confirm_intent(intent["id"], 10)
    offer = {**order, "offer_id": 10, "rate": D(".00036"), "mts_created": NOW - 900_000}
    chain = store.ensure_reprice_chain(offer, old_version, NOW - 1000)

    path = tmp_path / "window-report.json"
    path.write_text(json.dumps(acceptance), encoding="utf-8")
    settings = SimpleNamespace(strategy_v3=BASE)
    legacy_args = lendingbot.parse_args(["--apply-validated-yield", str(path)])
    with pytest.raises(ValueError, match="does not match"):
        lendingbot.run_offline_commands(legacy_args, settings, context)

    args = lendingbot.parse_args(["--apply-validated-full-window", str(path)])
    lease = lendingbot.LiveProcessLock(context.live_lock_path)
    assert lease.acquire(context.config_path, {"role": "live_worker"})
    try:
        with pytest.raises(lendingbot.ConfigError, match="exclusive access"):
            lendingbot.run_offline_commands(args, settings, context)
    finally:
        lease.release()

    assert store.strategy("ACTIVE")["version_id"] == old_version
    assert lendingbot.run_offline_commands(args, settings, context) == 0
    active = store.strategy("ACTIVE")
    assert active["policy"] == json_decimal(vars(CANDIDATE))
    adopted = store.ensure_reprice_chain(offer, active["version_id"], NOW)
    assert (adopted["started_at_ms"], adopted["current_stage"]) == (chain["started_at_ms"], chain["current_stage"])
    assert store.release_boundary()["v36ActivatedAtMs"] is None
    assert json.loads(capsys.readouterr().out)["fullWindowActivation"]["strategyVersion"] == active["version_id"]
