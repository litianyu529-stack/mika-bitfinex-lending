from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace

import pytest

import RuntimeV3
import StrategyResearch
from EventReplay import DAY_MS, ReplayAssumptions, run_event_replay
from RuntimeV3 import LendingRuntimeV3
from StateStore import LendingStateStore
from StrategyV3 import (
    EXACT_TERM_EXPLORATION_CURVE,
    BorrowDepth,
    StrategyPolicyV3,
    build_market_signals_v3,
    build_strategy_plan_v3,
    depth_reprice_target,
    rate_below_pool_floor,
)
from V36Validation import create_validation_certificate, validation_status


START = 200 * DAY_MS
MINUTE = 60_000


def policy(**changes):
    active = StrategyPolicyV3(
        short_share=D(40), medium_share=D(30), long_share=D(30), short_floor_apr=D('.07'),
        medium_floor_apr=D('.0825'), long_floor_apr=D('.0893'), enable_frr=False,
        enable_frr_delta_fixed=False, enable_frr_delta_variable=False,
    )
    return replace(active, **changes)


def bids(*levels):
    return [{'period': period, 'rate': D(rate), 'amount': -D(amount), 'count': 1}
            for period, rate, amount in levels]


def plan(active, available, book, *, fresh=True, **exposure):
    signals = build_market_signals_v3(book, [], [], active, START)
    signals['borrowDepthFresh'] = fresh
    return build_strategy_plan_v3(D(2000), D(available), {}, active, signals, **exposure)


def test_depth_requires_whole_exact_term_and_rounds_down_above_floor():
    book = BorrowDepth([(2, '.000356089', '150'), (2, '.000354589', '150'), (7, '.0009', '300')])
    assert book.quote(2, '300', '.0002249') == D('.0003545')
    assert book.quote(2, '300', '.00035453') is None
    assert book.quote(2, '301', '.0002249') is None
    assert depth_reprice_target(book, 2, '300', '.00035455', '.0002249') is None
    assert depth_reprice_target(book, 2, '300', '.0003560', '.0002249') == D('.0003545')
    assert book.take(2, D('.0003545'), 300) == 300
    assert book.quote(2, 150, '.0002249') is None
    assert book.quote(7, 300, '.0002249') == D('.0009')


def test_quick_pricing_reserves_bid_depth_and_legacy_fallback_uses_original_price():
    active = policy(enable_depth_pricing=True, short_share=D(100), medium_share=D(0), long_share=D(0),
                    quick_share=D(100), balanced_share=D(0), high_share=D(0))
    book = bids((2, '.00038', '200'))
    original = plan(active, '300', book, fresh=False)['plan']
    updated = plan(active, '300', book)['plan']
    assert len(updated) == 2
    assert updated[0]['submitted_rate'] == D('.00038')
    assert updated[0]['borrowDepthQuote']['coveredAmount'] == D(150)
    assert updated[1].get('borrowDepthQuote') is None
    assert updated[1]['submitted_rate'] == original[1]['submitted_rate']
    assert updated[0]['offer_type'] == 'LIMIT' and not updated[0]['hidden']


def test_small_return_chooses_funded_medium_slice_or_highest_eligible_long():
    active = policy(enable_small_balance_allocation=True)
    book = bids((2, '.00013', '1000'), (30, '.000356', '350'), (120, '.00027', '2000'))
    updated = plan(active, '350', book)
    assert updated['allocationModel'] == 'SMALL_BALANCE_BORROW_DEPTH'
    assert [row['period'] for row in updated['plan']] == [30, 30]
    assert updated['planned_amount'] == D(350) and not updated['requires_short_confirmation']
    assert all(not rate_below_pool_floor(row['effective_rate'], active, row['pool']) for row in updated['plan'])
    long_book = book + bids((120, '.0004', '175'))
    assert [row['period'] for row in plan(active, '350', long_book)['plan']] == [120, 30]
    assert [row['period'] for row in plan(active, '200', long_book)['plan']] == [30]
    assert plan(active, '350', book, fresh=False)['allocationModel'] == 'GLOBAL_DEMAND_V1'
    assert plan(active, '350', book, offer_exposure_by_pool={'short': D(150)})['allocationModel'] == 'GLOBAL_DEMAND_V1'
    assert not plan(active, '149.9999', book)['plan']


def test_small_return_preserves_residual_and_prefers_shorter_when_executable_rates_tie():
    active = policy(enable_small_balance_allocation=True)
    book = bids((120, '.00038', '175'), (30, '.00038', '175'))
    assert [row['period'] for row in plan(active, '350', book)['plan']] == [30, 120]
    partial = plan(active, '350', bids((30, '.00038', '175')))
    assert partial['planned_amount'] == partial['idle_amount'] == D(175)
    capped = plan(replace(active, max_lend_amount=D(200)), '350', bids((30, '.00038', '350')))
    assert capped['planned_amount'] == D(200)


def test_live_depth_is_certificate_and_book_timestamp_bound(tmp_path, monkeypatch):
    active = policy(enable_depth_pricing=True)
    worker = LendingRuntimeV3(SimpleNamespace(), active, LendingStateStore(tmp_path / 'state.db'),
                              hub=SimpleNamespace())
    market = {'book': bids((2, '.00038', '200')), 'trades': [], 'bookObservedAtMs': START}
    assert not worker._market_signals(market, active, START)['borrowDepthFresh']
    monkeypatch.setattr(RuntimeV3, 'validation_status', lambda *args: {'approved': True})
    assert worker._market_signals(market, active, START + MINUTE - 1)['borrowDepthFresh']
    assert not worker._market_signals(market, active, START + MINUTE)['borrowDepthFresh']
    assert not worker._market_signals(market, active, START - 1)['borrowDepthFresh']


def test_live_reprice_keeps_chain_replacement_and_honors_minimum_age(tmp_path):
    active = policy(enable_depth_repricing=True)
    store = LendingStateStore(tmp_path / 'orders.db', clock=lambda: START / 1000)
    order = {'currency': 'USD', 'amount': D(200), 'period': 2, 'pool': 'short', 'layer': 'quick',
             'offer_type': 'LIMIT', 'display_type': 'LIMIT', 'flags': 0, 'slice_key': 'base:short:quick:0',
             'submitted_rate': D('.00036'), 'effective_rate': D('.00036'), 'plan_hash': 'base',
             'strategy_version': 'base', 'pricing_curve_version': EXACT_TERM_EXPLORATION_CURVE,
             'fixed_landing_rate': D('.00036')}
    _, intent = store.reserve_intent(order, D(200))
    store.confirm_intent(intent['id'], 10)
    store.reconcile_offers([{**order, 'id': 10, 'managed': True, 'rate': D('.00036'), 'status': 'ACTIVE',
                            'amount_original': D(200), 'mts_created': START}], START)
    writes = []

    def cancel(offer_id):
        writes.append(offer_id)
        return [0, 'SUCCESS']

    worker = LendingRuntimeV3(SimpleNamespace(cancel_funding_offer=cancel), active, store, hub=SimpleNamespace())
    market = {'borrowDepthFresh': True, 'availableBorrowLevels': [(2, '.000357', '200')]}
    assert not worker._cancel_reprice_candidates({'market': market}, {}, START + 4 * MINUTE, 'base')
    assert worker._cancel_reprice_candidates({'market': market}, {}, START + 5 * MINUTE, 'base') == [10]
    chain, = store.reprice_chains(active_only=True)
    assert chain['pending_action'] == 'BORROW_DEPTH'
    assert chain['pending_source_offer_id'] == 10
    assert D(chain['pending_target_rate']) == D('.000357')
    assert chain['started_at_ms'] == START and chain['current_stage'] == 1
    assert writes == [10]
    assert worker._submit_pending_reprices(D(200), 'base')[0] == []
    store.reconcile_offers([], START + 6 * MINUTE)
    with store.transaction() as connection:
        connection.execute("INSERT INTO funding_trades VALUES(1,'USD',10,'40','.00036',2,?,1)",
                           (START + 5 * MINUTE,))
    assert D(store.pending_reprices('base')[0]['source_amount']) == 160


def replay_books(book, minutes):
    return [{'mts': START + index * MINUTE, 'observed_at_ms': START + index * MINUTE, 'book': book}
            for index in range(minutes)]


def test_confirmed_orders_consume_bid_once_and_lender_print_cannot_reuse_it():
    active = policy()
    planned = {'period': 2, 'pool': 'short', 'layer': 'quick', 'amount': D(150), 'effective_rate': D('.00035')}
    prints = [{'id': 'lender', 'mts': START + 70_000, 'period': 2, 'amount': D(100), 'rate': D('.00035'),
               'raw_signed_amount': D(100)},
              {'id': 'borrower', 'mts': START + 90_000, 'period': 2, 'amount': D(100), 'rate': D('.00035'),
               'raw_signed_amount': -D(100)}]
    result = run_event_replay(active, prints, [], D(300), start_ms=START, now_ms=START + 3 * MINUTE,
                              book_snapshots=replay_books(bids((2, '.00035', '190')), 3),
                              signal_provider=lambda *args: {}, plan_builder=lambda *args, **kw: {'plan': [planned]*2},
                              assumptions=ReplayAssumptions(match_observed_bids=True, queue_multiplier=0))
    assert [D(row['amount']) for row in result['fills']] == [D(150), D(40), D(100)]
    assert [row['fill_mts'] for row in result['fills']] == [START + MINUTE, START + MINUTE, START + 90_000]
    assert [row['trade_id'] for row in result['fills']] == [None, None, 'borrower']
    assert D(result['finalState']['reserved']) == 10


def test_replay_depth_reprice_waits_for_cancel_and_replacement_confirmations():
    active = policy(enable_depth_repricing=True, quick_short_reprice_stages_minutes=tuple(range(1, 11)))
    existing = {'period': 2, 'pool': 'short', 'layer': 'quick', 'amount': D(200), 'effective_rate': D('.00036'),
                'fixed_landing_rate': D('.00036')}
    result = run_event_replay(active, [], [], D(200), start_ms=START, now_ms=START + 4 * MINUTE,
                              initial_orders=[existing], book_snapshots=replay_books(bids((2, '.000357', '200')), 4),
                              signal_provider=lambda *args: {}, plan_builder=lambda *args, **kw: {'plan': []},
                              assumptions=ReplayAssumptions(match_observed_bids=True))
    cancel = next(event for event in result['events'] if event['type'] == 'CANCEL_REQUEST')
    assert cancel['reason'] == 'BORROW_DEPTH' and cancel['mts'] == START + MINUTE
    assert result['orders'][1]['chain_started_at_ms'] == START
    assert [row['fill_mts'] for row in result['fills']] == [START + 3 * MINUTE]


def test_yield_report_freezes_training_winner_and_checks_all_twelve_holdouts(tmp_path, monkeypatch):
    monkeypatch.setattr(StrategyResearch, 'book_coverage', lambda *args, **kw: {
        key: {'meetsMinimum': True, 'freshNaturalDays': 8, 'freshMs': 8 * DAY_MS} for key in kw['segments']
    })
    store = LendingStateStore(tmp_path / 'study.db')
    store.record_market_coverage(START - 97 * DAY_MS, START, source='RESEARCH_REST')
    runs = []

    def replay(active, *args, **kw):
        runs.append((active, kw['now_ms'], kw['assumptions']))
        gain = D('.00001') * (1 + 3 * active.enable_depth_pricing + 2 * active.enable_small_balance_allocation)
        metrics = {key: {'returnOnPrincipalTime': gain, 'cancelConfirmed': 0} for key in kw['segments']}
        return {'segments': metrics, 'daily': [{'startMs': ts, 'endMs': ts + DAY_MS, 'returnOnPrincipalTime': gain}
                                               for ts in range(kw['start_ms'], kw['now_ms'], DAY_MS)],
                'finalState': {}, 'dataQuality': {'historicalBook': True, 'tradeCoverageComplete': True,
                                                 'repaymentCalibrationUsable': True, 'matchedObservedBids': True}}

    report = StrategyResearch.evaluate_strategies(store, policy(), 1000, now_ms=START,
                                                  replay_runner=replay, optimize_yield=True)
    assert all(end == START - 30 * DAY_MS for _, end, _ in runs[:-36])
    assert all(end == START and cfg.match_observed_bids for _, end, cfg in runs[-36:])
    assert report['trainingScreen']['selected'] == 'combined'
    assert report['selection']['eligibleForLiveCandidate']
    winning = policy(enable_depth_pricing=True, enable_small_balance_allocation=True)
    create_validation_certificate(store, report, winning)
    assert validation_status(store, winning)['approved']
    assert not validation_status(store, replace(winning, short_floor_apr=D('.06')))['approved']
    report['trainingScreen']['candidatePolicyFingerprint'] = 'invalid'
    with pytest.raises(ValueError, match='training-only selection'):
        create_validation_certificate(store, report, winning)
