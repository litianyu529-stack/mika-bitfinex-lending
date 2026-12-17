from decimal import Decimal as D
from dataclasses import replace

import pytest
from StrategyV3 import _price_new_limits, StrategyPolicyV3, build_market_signals_v3

NOW = 1800000000000
POLICY = replace(StrategyPolicyV3(), short_floor_apr=D(3), medium_floor_apr=D(3), long_floor_apr=D(3),
                 enable_frr=False, enable_frr_delta_fixed=False, enable_frr_delta_variable=False)


def fixture(count=20):
    trades = [dict(id=str(i), period=2, amount=D(150), rate=D('.0002'), mts=NOW-i-1) for i in range(count)]
    book = [dict(period=2, amount=D(900), rate=D('.00021'))]
    s = build_market_signals_v3(book, trades, [], POLICY, NOW)
    s['initialBorrowLevels'] = []
    return s


def offer(**other):
    row = dict(offer_type='LIMIT', hidden=False, pool='short', period=2, layer='quick',
               gross_daily_floor=D('.0001'), effective_rate=D('.0004'), amount=D(150),
               fixed_landing_rate=D('.0003'))
    return {**row, **other}


def test_no_depth_reuse_or_cross_term():
    signals = fixture()
    signals['initialBorrowLevels'] = [(2, '.0006', 150), (120, '.0008', 5000)]
    rows = [offer(layer='high'), offer(layer='high')]
    _price_new_limits(rows, signals, POLICY)
    assert [r['effective_rate'] for r in rows] == [D('.0006'), D('.0004')]
    assert rows[0]['submitted_rate'] == rows[0]['target_rate'] == D('.0006')


@pytest.mark.parametrize('changes', [dict(hidden=True), dict(flags=64), dict(quote_at_floor=True),
                                     dict(offer_type='FRR'), dict(layer='high')])
def test_exempt_from_price_cuts(changes):
    row = offer(**changes)
    _price_new_limits([row], fixture(), POLICY)
    assert row == offer(**changes)


def test_requires_evidence_and_preserves_floor():
    row = offer()
    _price_new_limits([row], fixture(2), POLICY)
    assert row == offer()
    quick, balanced = offer(), offer(layer='balanced')
    _price_new_limits([quick, balanced], fixture(), POLICY)
    assert quick['effective_rate'] == quick['fixed_landing_rate'] == D('.00021')
    assert balanced['effective_rate'] == D('.00021') + POLICY.minimum_rate_change
    row = offer(gross_daily_floor=D('.00032'))
    _price_new_limits([row], fixture(), POLICY)
    assert row['effective_rate'] == D('.00032')


def test_full_amount_needed_for_bid_and_no_stale_book():
    signals = fixture(0)
    signals['initialBorrowLevels'] = [(2, '.0006', 149)]
    row = offer()
    _price_new_limits([row], signals, POLICY)
    assert row == offer()


@pytest.mark.parametrize("age,safe,enabled", [(0, False, True), (60000, False, False), (0, True, False)])
def test_live_signals_only_price_fresh_book(monkeypatch, age, safe, enabled):
    from RuntimeV3 import LendingRuntimeV3
    monkeypatch.setattr("RuntimeV3.validation_status", lambda *args: {"approved": False})
    runtime = object.__new__(LendingRuntimeV3)
    runtime.store = runtime.trial_binding = runtime.history = None
    snapshot = dict(book=[dict(period=2, amount=-150, rate=".0006")], trades=[],
                    bookObservedAtMs=NOW-age, safeRequired=safe)
    runtime._stats = []
    signals = runtime._market_signals(snapshot, POLICY, NOW)
    assert ("initialBorrowLevels" in signals) == enabled
    assert runtime._history_status["initialPricing"] == ("G" if enabled else "STANDARD")
    if enabled:
        assert signals["initialBorrowLevels"] == [(2, D(".0006"), D(150))]
