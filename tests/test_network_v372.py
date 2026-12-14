from unittest.mock import Mock

import pytest
import urllib3

from bitfinex import Bitfinex, BitfinexAmbiguousWriteError, BitfinexTransientError
from MarketHistory import SharedPublicRateLimiter


@pytest.fixture
def transport(monkeypatch):
    factory = Mock()
    factory.return_value.request.return_value = urllib3.HTTPResponse(body=b"[]", status=200)
    monkeypatch.setattr("bitfinex.request.proxy_bypass", lambda host: False)
    monkeypatch.setattr("bitfinex.request.getproxies", lambda: {"https": "http://127.0.0.1:10808"})
    monkeypatch.setattr("bitfinex.urllib3.ProxyManager", factory)
    return Bitfinex("key", "secret", pooled_reads=True, retry_sleeper=lambda _: None), factory


def test_pool_reuses_route_and_changes_proxy(monkeypatch, transport):
    client, factory = transport
    client.funding_book("fUSD", 250)
    client.funding_trades("fUSD", limit=25)
    factory.assert_called_once_with("http://127.0.0.1:10808")
    calls = factory.return_value.request.call_args_list
    assert [call.kwargs["timeout"].total for call in calls] == [8, 20]
    assert all(call.kwargs["retries"] is False and call.kwargs["redirect"] is False for call in calls)
    monkeypatch.setattr("bitfinex.request.getproxies", lambda: {"https": "http://localhost:8090"})
    client.funding_book("fUSD", 250)
    factory.return_value.clear.assert_called_once()
    factory.assert_called_with("http://localhost:8090")


def test_reconnect_resigns_account_reads(transport):
    client, factory = transport
    send = factory.return_value.request
    send.side_effect = [urllib3.exceptions.ProtocolError(), urllib3.HTTPResponse(body=b"[]", status=200)]
    assert client.wallets() == []
    first, second = send.call_args_list
    assert int(first.kwargs["headers"]["Bfx-nonce"]) < int(second.kwargs["headers"]["Bfx-nonce"])
    assert first.kwargs["timeout"].total == 12


def test_ledger_releases_signing_lock_after_one_attempt(transport):
    client, factory = transport
    factory.return_value.request.side_effect = urllib3.exceptions.ProtocolError()
    with pytest.raises(BitfinexTransientError):
        client.ledgers("USD")
    factory.return_value.request.assert_called_once()


@pytest.mark.parametrize("path", ["funding/offer/submit", "funding/offer/cancel", "transfer"])
def test_write_timeout_remains_ambiguous_without_replay(monkeypatch, transport, path):
    client, factory = transport
    send = Mock(side_effect=TimeoutError())
    monkeypatch.setattr("bitfinex.request.urlopen", send)
    with pytest.raises(BitfinexAmbiguousWriteError):
        client._auth_post("v2/auth/w/" + path, {}, ambiguous_on_failure=True)
    send.assert_called_once()
    factory.assert_not_called()


def test_rate_limit_preserves_retry_after_for_both_readers(transport):
    client, factory = transport
    factory.return_value.request.return_value = urllib3.HTTPResponse(
        body=b"[]", status=429, headers={"Retry-After": "90"}
    )
    clock = [0]
    limiter = SharedPublicRateLimiter(clock=lambda: clock[0])
    with pytest.raises(BitfinexTransientError), limiter.foreground():
        client.funding_book("fUSD", 250)
    factory.return_value.request.assert_called_once()
    clock[0] = 89
    assert not limiter.try_acquire()
    assert not limiter.try_acquire(background=True)
    clock[0] = 90
    assert limiter.try_acquire()


def test_foreground_priority_and_background_only_cooldown():
    clock = [0]
    limiter = SharedPublicRateLimiter(clock=lambda: clock[0])
    with pytest.raises(TimeoutError), limiter.foreground():
        assert not limiter.try_acquire(background=True)
        assert limiter.try_acquire()
        raise TimeoutError()
    clock[0] = 5
    assert not limiter.try_acquire(background=True)
    assert limiter.try_acquire()
    clock[0] = 30
    assert limiter.try_acquire(background=True)
    limiter.back_off(TimeoutError(), 60)
    clock[0] = 35
    assert not limiter.try_acquire(background=True)
    assert limiter.try_acquire()
