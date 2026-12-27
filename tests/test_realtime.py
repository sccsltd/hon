"""Test the optional read-only event listener without a network connection."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from custom_components.hon.config_flow import HonFlowHandler, HonOptionsFlow
from custom_components.hon.const import CONF_ADAPTIVE, CONF_PRIMARY, CONF_REMINDERS, CONF_REALTIME
from custom_components.hon.realtime import HonRealtime, parse_parameters

TOPIC = "test/appliancestatus"
PRESENCE = "test/presence/washer"
FINISHED = b'{"parameters":[{"parName":"machMode","parNewVal":"7"}]}'


def listener():
    hass, api = MagicMock(), MagicMock()
    hass.loop = asyncio.get_running_loop()
    hass.async_create_task = hass.loop.create_task
    hass.async_add_executor_job = asyncio.to_thread
    api.appliances = [
        {"applianceTypeName": "WM", "macAddress": "one",
         "topics": {"subscribe": [TOPIC, PRESENCE, "unrelated", "other/appliancestatus/#"]}},
        {"applianceTypeName": "AC", "macAddress": "two",
         "topics": {"subscribe": ["ac/appliancestatus"]}},
    ]
    api.async_get_mqtt_signature = AsyncMock(return_value="test")
    api.id_token = api.mobile_id = "test"
    device = api.device_for_mac.return_value
    device.get.side_effect = {"machMode": "2"}.get
    device.coordinator.async_request_refresh = AsyncMock()
    return HonRealtime(hass, api), device


@pytest.mark.asyncio
async def test_options_flow_default_and_enable():
    entry = MagicMock(options={})
    flow = HonFlowHandler.async_get_options_flow(entry)
    assert isinstance(flow, HonOptionsFlow)
    flow.hass = MagicMock()
    flow.handler = "test"
    flow.hass.config_entries.async_get_known_entry.return_value = entry
    form = await flow.async_step_init()
    assert form["data_schema"]({}) == {CONF_REALTIME: False, CONF_ADAPTIVE: True, CONF_PRIMARY: False, CONF_REMINDERS: False}
    result = await flow.async_step_init({CONF_REALTIME: True})
    assert result["data"] == {CONF_REALTIME: True}


@pytest.mark.asyncio
async def test_event_scope_and_bursts():
    events, dev = listener()
    assert events.topics() == {TOPIC: "one", PRESENCE: "one"}
    events.handle_message(TOPIC, "one", FINISHED.replace(b'"7"', b'"2"'))
    events.handle_message(TOPIC, "one", b"invalid")
    events.handle_message(TOPIC, "one", FINISHED.replace(b'machMode', b'unrelated'))
    refresh = dev.coordinator.async_request_refresh
    refresh.assert_not_called()
    events.handle_message(TOPIC, "one", FINISHED)
    events.handle_message(TOPIC, "one", FINISHED)
    await asyncio.sleep(0)
    refresh.assert_awaited_once()
    dev.set.assert_not_called()
    events._last_request["one"] -= 10
    events.handle_message(PRESENCE, "one", b"")
    await asyncio.sleep(0)
    assert refresh.await_count == 2


@pytest.mark.parametrize("body", [b"bad", b"[]", b"{}", b'{"parameters":[null]}',
                                  b'{"parameters":[{"parNewVal":"2"}]}'])
def test_bad_event(body):
    assert parse_parameters(body) == {}


@pytest.mark.asyncio
async def test_event_transport_shutdown_and_retained_messages():
    events, dev = listener()
    client = MagicMock()
    events._create_client = MagicMock(return_value=client)
    connected = asyncio.Event()

    client.subscribe.side_effect = [(0, 1), (0, 2)]

    def start():
        client.on_connect(client, None, None, SimpleNamespace(is_failure=False), None)
        for mid in (1, 2):
            client.on_subscribe(client, None, mid, [SimpleNamespace(is_failure=False)], None)
        connected.set()
        return 0

    client.loop_start.side_effect = start
    task = asyncio.create_task(events._connect_once())
    await asyncio.wait_for(connected.wait(), 2)
    assert {c.args[0] for c in client.subscribe.call_args_list} == {TOPIC, PRESENCE}
    client.on_message(client, None, SimpleNamespace(topic=TOPIC, retain=True, payload=FINISHED))
    client.on_message(client, None, SimpleNamespace(topic="unknown", retain=False, payload=FINISHED))
    await asyncio.sleep(0)
    dev.coordinator.async_request_refresh.assert_not_called()
    client.on_message(client, None, SimpleNamespace(topic=TOPIC, retain=False, payload=FINISHED))
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    dev.coordinator.async_request_refresh.assert_awaited_once()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    client.disconnect.assert_called_once()
    client.loop_stop.assert_called_once()
    client.publish.assert_not_called()


@pytest.mark.asyncio
async def test_real_paho_client_creation_offline():
    events, _ = listener()
    client = await asyncio.to_thread(events._create_client, "test")
    assert not client.is_connected()

@pytest.mark.asyncio
async def test_phase_then_finish_queues_one_trailing_refresh(monkeypatch):
    from custom_components.hon import realtime
    monkeypatch.setattr(realtime, "REFRESH_INTERVAL", 0.04)
    events, dev = listener()
    refresh = dev.coordinator.async_request_refresh
    done = asyncio.Event()

    async def request():
        if refresh.await_count == 2:
            done.set()

    refresh.side_effect = request
    events.handle_message(TOPIC, "one", b'{"parameters":[{"parName":"prPhase","parNewVal":11}]}')
    for _ in range(5):
        events.handle_message(TOPIC, "one", FINISHED)
    await asyncio.sleep(0)
    refresh.assert_awaited_once()
    await asyncio.wait_for(done.wait(), 1)
    assert refresh.await_count == 2
    assert not events._pending


@pytest.mark.asyncio
async def test_unload_cancels_delayed_refresh():
    events, dev = listener()
    events.handle_message(TOPIC, "one", FINISHED)
    events.handle_message(TOPIC, "one", FINISHED)
    timer = events._pending["one"]
    events.close()
    assert timer.cancelled() and not events._pending
    events.handle_message(TOPIC, "one", FINISHED)
    await asyncio.sleep(0)
    dev.coordinator.async_request_refresh.assert_awaited_once()
    assert events.status("one") == "disconnected"
    assert events.status("two") == "unsupported"
