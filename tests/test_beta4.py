"""Replay broker and cloud failures without connecting to appliances."""
import asyncio
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.update_coordinator import UpdateFailed

from custom_components import hon
from custom_components.hon import realtime, sensor
from custom_components.hon.diagnostics import async_get_config_entry_diagnostics
from test_cycles import create_tracker, sample
from test_laundry import appliance, connection, context, device
from test_realtime import FINISHED, TOPIC, listener

OK = SimpleNamespace(is_failure=False)
DENIED = SimpleNamespace(is_failure=True)


def broker(events, **options):
    client = MagicMock()
    client.subscribe.side_effect = options.get("results", [(0, 11), (0, 22)])
    events._create_client = MagicMock(return_value=client)
    started = asyncio.Event()

    def start():
        client.on_connect(client, None, None, options.get("connect", OK), None)
        started.set()
        return options.get("rc", 0)

    client.loop_start.side_effect = start
    return client, started


@pytest.mark.asyncio
@pytest.mark.parametrize("failure,status", [
    ("connect", "rejected"), ("subscribe", "subscription_failed"),
    ("denied", "subscription_failed"), ("empty", "subscription_failed"),
    ("missing", "timeout"), ("disconnect", "disconnected"), ("loop", "disconnected"),
])
async def test_incomplete_mqtt_connection(monkeypatch, failure, status):
    events, _ = listener()
    options = {"connect": {"connect": DENIED}, "subscribe": {"results": [(0, 11), (4, None)]},
               "loop": {"rc": 1}}.get(failure, {})
    if failure == "missing":
        monkeypatch.setattr(realtime, "CONNECT_TIMEOUT", 0.03)
    client, started = broker(events, **options)
    task = asyncio.create_task(events._connect_once())
    await asyncio.wait_for(started.wait(), 2)
    if failure in {"denied", "empty", "missing", "disconnect"}:
        client.on_subscribe(client, None, 11, [OK], None)
        client.on_subscribe(client, None, 11, [OK], None)
        client.on_subscribe(client, None, 99, [OK], None)
        await asyncio.sleep(0)
        assert events.status("one") == "subscribing"
        assert events.diagnostics("one")["subscribed_topics"] == 1
        if failure == "disconnect":
            client.on_disconnect(client, None, None, DENIED, None)
        elif failure != "missing":
            client.on_subscribe(client, None, 22, [DENIED] if failure == "denied" else [], None)
    await asyncio.wait_for(task, 2)
    assert events.status("one") == status
    assert events.diagnostics("one")["subscribed_topics"] == 0
    client.loop_stop.assert_called_once()
    client.disconnect.assert_called_once()
    client.publish.assert_not_called()


@pytest.mark.asyncio
async def test_mqtt_diagnostics_and_reconnect():
    events, _ = listener()
    dev, coord, api = device()
    events._hon.appliances[0]["macAddress"] = dev.mac_address
    api.realtime, api.coordinators, api.pending = events, [coord], set()
    health = sensor.HonDiagnosticSensor(coord, api, "mqtt", "MQTT")
    for index in range(2):
        client, started = broker(events)
        task = asyncio.create_task(events._connect_once())
        await asyncio.wait_for(started.wait(), 2)
        for mid in (22, 11):
            client.on_subscribe(client, None, mid, [OK], None)
        await asyncio.sleep(0)
        assert health.native_value == "connected"
        info = health.extra_state_attributes
        assert info["subscribed_topics"] == info["expected_topics"] == 2
        assert info["reconnects"] == index
        if index == 0:
            assert info["last_message"] is None
            client.on_message(client, None, SimpleNamespace(topic=TOPIC, retain=False, payload=FINISHED))
            await asyncio.sleep(0)
            assert datetime.fromisoformat(health.extra_state_attributes["last_message"]).tzinfo
            client.on_disconnect(client, None, None, OK, None)
        else:
            hass = SimpleNamespace(data={"hon": {"a": api}})
            diag = await async_get_config_entry_diagnostics(hass, SimpleNamespace(unique_id="a"))
            assert diag["appliances"][0]["mqtt_details"] == info
            assert TOPIC not in str(diag)
            events.close()
        await asyncio.wait_for(task, 2)
        assert health.native_value == "disconnected"
        client.loop_stop.assert_called_once()


@pytest.mark.asyncio
async def test_reconnect_backoff_resets_only_after_stable_connection():
    events, _ = listener()
    delays = []
    timeout = asyncio.timeout

    def record_delay(delay):
        delays.append(delay)
        return timeout(0)

    async def attempt():
        if len(delays) == 7:
            events.close()
        events._connected_at = events._hass.loop.time() - (61 if len(delays) == 6 else 1)

    events._connect_once = attempt
    with patch.object(realtime.asyncio, "timeout", record_delay):
        await events.run()
    assert delays == [30, 60, 120, 240, 480, 600, 30]


def reply(status):
    request = MagicMock()
    response = request.__aenter__.return_value
    response.status = status
    response.json = AsyncMock(return_value={"payload": {"resultCode": "0", "tokenSigned": "signed"}})
    return request


@pytest.mark.asyncio
async def test_concurrent_rejected_reads_share_one_login():
    api = connection()
    dev = device()[0]
    wait = asyncio.Event()
    requests = []

    def get(url, params, headers):
        old = headers["id-token"] == "test"
        request = reply(401 if old else 200)
        requests.append(request)
        if old:
            response = request.__aenter__.return_value

            async def enter():
                if len(requests) == 4:
                    wait.set()
                await wait.wait()
                return response

            request.__aenter__.side_effect = enter
        return request

    async def renew():
        api._id_token = "renewed"
        return True

    api._session.get.side_effect = get
    api.async_authorize = AsyncMock(side_effect=renew)
    info = dict(appliance(), code="code", eepromId="firmware")
    results = await asyncio.wait_for(asyncio.gather(
        api.async_get_context(dev), api.async_get_mqtt_signature(),
        api.load_statistics(dev), api.load_commands(info),
    ), 2)
    assert results[1] == "signed"
    assert len(requests) == 8
    assert all(req.__aexit__.await_count == 1 for req in requests)
    api.async_authorize.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("status,logins", [(401, 1), (403, 0), (503, 0)])
async def test_no_login_loop_or_unrelated_retry(status, logins):
    api = connection()
    api.async_authorize = AsyncMock(return_value=True)
    api._session.get.side_effect = lambda *a, **kw: reply(status)
    for _ in range(2):
        with pytest.raises(UpdateFailed, match=str(status)):
            await api.async_get_mqtt_signature()
    assert api.async_authorize.await_count == logins
    assert api._session.get.call_count == 2 + logins
    api._session.get.side_effect = [reply(200)]
    assert await api.async_get_mqtt_signature() == "signed"


@pytest.mark.asyncio
async def test_unauthorized_command_is_never_replayed():
    api = connection()
    api._session.post.return_value = reply(401)
    api.async_authorize = AsyncMock(return_value=True)
    with pytest.raises(HomeAssistantError, match="401"):
        await api.async_set("test", "WM", {})
    api.async_authorize.assert_not_awaited()
    api._session.get.return_value = reply(200)
    await api.async_get_context(device()[0])
    api.async_authorize.assert_awaited_once()
    api._session.post.assert_called_once()


@pytest.mark.asyncio
async def test_login_backoff_and_recovery():
    api = connection()
    api._start_time -= 601
    api.async_authorize = AsyncMock(return_value=False)
    for delay in (30, 60, 120, 240, 480, 600, 600):
        with pytest.raises(HomeAssistantError):
            await api._ensure_session()
        assert api._retry_after - asyncio.get_running_loop().time() == pytest.approx(delay, abs=1)
        api._retry_after = 0
    api.async_authorize.return_value = True
    await api._ensure_session()
    assert api._retry_after == 0 and api._retry_delay == 30


@pytest.mark.asyncio
async def test_poll_backoff_and_recovery():
    _, coord, api = device()
    api.async_get_context.side_effect = [{}] * 6 + [context(machMode=2)]
    for delay in (60, 60, 120, 240, 300, 300, 30):
        await coord.async_refresh()
        assert coord.update_interval.total_seconds() == delay
    assert coord.failed_polls == 0


@pytest.mark.asyncio
async def test_unconfirmed_restart_blocks_all_start_targets():
    dev, coord, _ = device()
    other = device("TD")[0]
    tracker = coord.cycle_tracker = create_tracker()
    for mode in (1, 2, 7, 2):
        await sample(tracker, dev, mode, prCode="15")
    with pytest.raises(HomeAssistantError, match="next cycle"), hon._reserve_starts([other, dev]):
        pytest.fail("No command should be dispatched")
    assert not other.start_pending and not dev.start_pending
    await sample(tracker, dev, 7, prCode="15")
    with hon._reserve_starts([dev]):
        assert dev.start_pending


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", [2, 3, 9])
@pytest.mark.parametrize("gap", ["offline", "restart", "missing_code"])
async def test_recovered_programme_has_independent_history(mode, gap):
    dev, _, _ = device()
    tracker = create_tracker()
    for state in (1, 2, 7, 1, 2):
        await sample(tracker, dev, state, prCode="10")
    old = tracker.record(dev)
    old["label"] = "cotton"
    assert old["started"]
    tracker._publish.reset_mock()
    if gap == "offline":
        await sample(tracker, dev, 0)
    if gap == "missing_code":
        await sample(tracker, dev, 2, recovery=True, prCode="unknown")
    await sample(tracker, dev, mode, recovery=gap == "restart", prCode="25")
    current = tracker.record(dev)
    assert current["cycle_id"] and current["cycle_id"] != old["cycle_id"]
    assert current["started"] is None and current["label"] == "25"
    tracker._publish.assert_not_called()
    await sample(tracker, dev, 7, prCode="25")
    latest, previous = tracker.record(dev)["history"]
    assert previous == old["history"][0]
    assert latest["id"] == current["cycle_id"] and latest["code"] == "25"
    assert latest["minutes"] is None
    tracker._publish.assert_called_once()
