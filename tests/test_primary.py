"""Offline replay of MQTT deltas, polling deadlines and cloud verification."""
import asyncio
import json
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from homeassistant.exceptions import HomeAssistantError

from custom_components import hon
from custom_components.hon import sensor
from custom_components.hon.base import HonBaseCoordinator
from custom_components.hon.config_flow import HonFlowHandler
from custom_components.hon.const import CONF_PRIMARY, CONF_ADAPTIVE, CONF_REALTIME
from custom_components.hon.primary import PrimaryUpdates
from custom_components.hon.realtime import HonRealtime
from test_beta4 import OK, broker
from test_cycles import create_tracker
from test_laundry import appliance, context, device
from test_realtime import TOPIC, PRESENCE

ON = {CONF_REALTIME: True, CONF_ADAPTIVE: True, CONF_PRIMARY: True}


def packet(old=36, new=35, *, stamp=None, name="remainingTimeMM", extra=(), **metadata):
    return json.dumps({
        "timestamp": stamp if stamp is not None else datetime.now(timezone.utc).isoformat(),
        "parameters": [{"parName": name, "parOldVal": old, "parNewVal": new}, *extra],
        **metadata,
    }).encode()


async def running(kind="WM", mode=2, **values):
    dev, coord, api = device(kind)
    coord.cycle_tracker = create_tracker()
    coord.primary = PrimaryUpdates(coord)
    coord.hass.async_create_task = asyncio.get_running_loop().create_task
    coord.async_request_refresh = AsyncMock()
    api.appliances = [dict(appliance(kind), topics={"subscribe": [TOPIC, PRESENCE]})]
    api.device_for_mac.return_value = dev
    events = api.realtime = HonRealtime(coord.hass, api)
    api.async_get_context.return_value = context(
        **{"machMode": mode, "remainingTimeMM": 36, "onOffStatus": 1, "prCode": 12, **values})
    events._primary.add(coord.primary)
    coord.primary.link(True)
    await asyncio.sleep(0)
    coord.async_request_refresh.assert_awaited_once()
    coord.async_request_refresh.reset_mock()
    await coord.async_refresh()
    return dev, coord, api, events


@pytest.mark.asyncio
async def test_primary_requires_explicit_opt_in_and_adaptive_mqtt():
    entry = MagicMock(options={CONF_REALTIME: True})
    flow = HonFlowHandler.async_get_options_flow(entry)
    flow.hass, flow.handler = MagicMock(), "test"
    flow.hass.config_entries.async_get_known_entry.return_value = entry
    for missing in (CONF_REALTIME, CONF_ADAPTIVE):
        result = await flow.async_step_init({**ON, missing: False})
        assert result["errors"]["base"] == "primary_requires_mqtt"
    assert (await flow.async_step_init(ON))["data"] == ON
    dev, coord, api = device()
    for options, kind, expected in [({}, "WM", False), ({CONF_REALTIME: True}, "WM", False),
                                     (ON, "WM", True), (ON, "TD", True), (ON, "AC", False),
                                     ({**ON, CONF_ADAPTIVE: False}, "WM", False)]:
        entry.options = options
        candidate = HonBaseCoordinator(coord.hass, api, appliance(kind), config_entry=entry)
        assert bool(candidate.primary) == expected
        assert candidate.update_source == "polling"


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,timeout", [("WM", 60), ("TD", 150), ("WD", 150)])
async def test_live_delta_updates_countdown_without_moving_deadline(kind, timeout):
    dev, coord, api, events = await running(kind)
    assert coord.update_interval.total_seconds() == 30
    last = coord.last_success
    entity = sensor.HonBaseRemainingTime(None, coord, None, dev.appliance)
    source = sensor.HonDiagnosticSensor(coord, api, "update_source", "Update source")
    assert source.native_value == "polling"
    entity.async_write_ha_state = MagicMock()
    coord.hass.is_stopping = False
    unsub = coord.async_add_listener(entity._handle_coordinator_update)
    try:
        deadline = coord._unsub_refresh
        events.handle_message(TOPIC, dev.mac_address, packet())
        assert entity.native_value == 35
        assert source.native_value == "mqtt" and coord.last_success == last
        assert coord._unsub_refresh == deadline
        assert coord.primary._timer.when() - coord.hass.loop.time() == pytest.approx(timeout, abs=1)
        coord.async_request_refresh.assert_not_called()
        coord.cycle_tracker._publish.assert_not_called()
        api.async_get_context.return_value = context(machMode=2, remainingTimeMM=35, prCode=12)
        await coord.async_refresh()
        assert coord.update_interval.total_seconds() == 600
        deadline = coord._unsub_refresh
        assert deadline is not None and deadline.__self__.when() - coord.hass.loop.time() == pytest.approx(600, abs=2)
        events.handle_message(TOPIC, dev.mac_address, packet(35, 34))
        assert entity.native_value == 34
        assert coord._unsub_refresh == deadline
        assert api.async_get_context.await_count == 2
        timer = coord.primary._timer
        events.close()
        assert timer.cancelled()
    finally:
        unsub()


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", [
    b"no", b"{}", b'{"parameters":[]}', packet(stamp="bad"), packet(stamp="2099-01-01T00:00:00Z"),
    packet(stamp="2000-01-01T00:00:00Z"), packet(stamp="2026-12-27T18:01:00"),
    packet(applianceTypeName="TD"), packet(new=True), packet(new=-1), packet(new=4.2), packet(new="NaN"), packet(new=None),
    packet(new=""), packet(macAddress="other"), packet(name="unknown"), packet(old=35),
    packet(extra=[{"parName": "remainingTimeMM", "parNewVal": 34}]),
])
async def test_bad_data_cannot_prove_stream_health(bad):
    dev, coord, api, events = await running()
    events.handle_message(TOPIC, dev.mac_address, bad)
    assert dev.getInt("remainingTimeMM") == 36
    assert coord.primary._timer is None and coord.update_source == "polling"
    coord.async_request_refresh.assert_not_called()
    events.close()


@pytest.mark.asyncio
async def test_duplicate_out_of_order_and_cross_device_isolation():
    dev, coord, _, events = await running()
    other, dryer, _, second = await running("TD")
    stamp = datetime.now(timezone.utc) + timedelta(seconds=1)
    first = packet(stamp=stamp.isoformat())
    events.handle_message(TOPIC, dev.mac_address, first)
    timer = coord.primary._timer
    events.handle_message(TOPIC, dev.mac_address, first)
    events.handle_message(TOPIC, dev.mac_address, packet(35, 34))
    assert coord.primary._timer is timer
    assert dev.getInt("remainingTimeMM") == 35
    second.handle_message(TOPIC, other.mac_address, packet())
    timer.cancel()
    coord.primary._silent()
    await asyncio.sleep(0)
    coord.async_request_refresh.assert_awaited_once()
    assert coord.update_source == "polling" and dryer.update_source == "mqtt"
    await coord.async_refresh()
    assert coord.update_interval.total_seconds() == 30
    events.close()
    second.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("name,value", [
    ("machMode", 7), ("errors", "E03"), ("error", "E03"), ("doorStatus", 1),
    ("onOffStatus", 0), ("remoteCtrValid", 0), ("prPhase", 4), ("prCode", 10),
])
async def test_safety_and_cycle_hints_wait_for_cloud(name, value):
    dev, coord, api, events = await running()
    events.handle_message(TOPIC, dev.mac_address, packet(extra=[{"parName": name, "parNewVal": value}]))
    await asyncio.sleep(0)
    coord.async_request_refresh.assert_awaited_once()
    assert dev.getInt("remainingTimeMM") == 36 and dev.getInt("machMode") == 2
    coord.cycle_tracker._publish.assert_not_called()
    await coord.async_refresh()  # immediate cloud response may still show Running
    assert coord.update_interval.total_seconds() == 15
    api.async_get_context.return_value = context(machMode=7, prCode=12)
    await coord.async_refresh()
    await coord.async_refresh()
    coord.cycle_tracker._publish.assert_called_once()
    assert len(coord.cycle_tracker.record(dev)["history"]) == 1
    assert coord.update_interval.total_seconds() == 1800
    events.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("old,new", [(36, 35), (40, 39), (36, 0), (36, 13), (36, 37)])
async def test_discontinuous_or_idle_countdowns_require_verification(old, new):
    dev, coord, _, events = await running(mode=7 if new == 35 else 2)
    events.handle_message(TOPIC, dev.mac_address, packet(old, new))
    await asyncio.sleep(0)
    assert dev.getInt("remainingTimeMM") == 36
    coord.async_request_refresh.assert_awaited_once()
    events.close()


@pytest.mark.asyncio
async def test_no_long_interval_for_reminders_or_ambiguous_restart():
    dev, coord, api, events = await running(doorStatus=0)
    coord.cycle_tracker.reminders = True
    api.async_get_context.return_value = context(machMode=7, doorStatus=0, prCode=12)
    await coord.async_refresh()
    assert coord.update_interval.total_seconds() == 30
    assert coord.update_source == "polling"
    api.async_get_context.return_value = context(machMode=2, prCode=12)
    await coord.async_refresh()
    assert coord.update_interval.total_seconds() == 15
    assert coord.cycle_tracker.confirming(dev)
    events.close()


@pytest.mark.asyncio
async def test_disconnect_and_reconnect_both_require_a_new_snapshot():
    dev, coord, api, events = await running(mode=1)
    assert coord.update_interval.total_seconds() == 1800
    coord.primary.link(False)
    await asyncio.sleep(0)
    assert coord.update_source == "reconnecting"
    await coord.async_refresh()
    assert coord.update_interval.total_seconds() == 120
    coord.primary.link(True)
    await asyncio.sleep(0)
    assert coord.async_request_refresh.await_count == 2
    assert coord.update_source == "polling"
    await coord.async_refresh()
    assert coord.update_interval.total_seconds() == 1800
    events.handle_message(PRESENCE, dev.mac_address, b"")
    await asyncio.sleep(0)
    assert coord.async_request_refresh.await_count == 3
    events.close()


@pytest.mark.asyncio
async def test_paho_link_lifecycle_refreshes_each_supported_device():
    dev, coord, api, events = await running()
    events = HonRealtime(coord.hass, api)
    coord.primary = PrimaryUpdates(coord)
    coord.hass.async_add_executor_job = asyncio.to_thread
    client, started = broker(events)
    task = asyncio.create_task(events._connect_once())
    await asyncio.wait_for(started.wait(), 2)
    client.on_subscribe(client, None, 11, [OK], None)
    await asyncio.sleep(0)
    coord.async_request_refresh.assert_not_called()
    client.on_subscribe(client, None, 22, [OK], None)
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    coord.async_request_refresh.assert_awaited_once()
    client.on_disconnect(client, None, None, OK, None)
    await asyncio.wait_for(task, 2)
    assert coord.async_request_refresh.await_count == 2
    assert coord.update_source == "reconnecting"
    events.close()


@pytest.mark.asyncio
async def test_read_failure_invalidates_mqtt_and_blocks_stale_start():
    dev, coord, api, events = await running()
    events.handle_message(TOPIC, dev.mac_address, packet())
    assert coord.update_source == "mqtt"
    api.async_get_context.return_value = {}
    with pytest.raises(HomeAssistantError, match="stale"):
        await hon._verify_control(dev)
    assert coord.update_source == "polling" and coord.primary._timer is None
    events.handle_message(TOPIC, dev.mac_address, packet(35, 34))
    assert dev.getInt("remainingTimeMM") == 35
    assert coord.update_interval.total_seconds() == 60
    events.close()


@pytest.mark.asyncio
async def test_steady_end_time_real_revisions_and_estimated_progress():
    dev, coord, api, events = await running(remainingTimeMM=35)
    base = datetime(2026, 1, 1, 10, 0, 45, tzinfo=timezone.utc)
    coord.cycle_tracker.record(dev)["started"] = base.timestamp() - 25 * 60
    with patch.object(sensor, "datetime", wraps=datetime) as clock:
        clock.now.return_value = base
        end = sensor.HonBaseEnd(None, coord, None, dev.appliance)
        summary = sensor.HonLaundrySummary(coord, api)
        assert summary.extra_state_attributes["progress"] == 42
        assert summary.extra_state_attributes["progress_source"] == "estimated"
        first = end.native_value
        clock.now.return_value = base + timedelta(seconds=30)
        end.coordinator_update()
        assert end.native_value == first
        dev.set("remainingTimeMM", "34")
        end.coordinator_update()
        assert end.native_value == first
        dev.set("remainingTimeMM", "16")
        end.coordinator_update()
        assert end.native_value == first - timedelta(minutes=18)
        dev.set("machMode", "3")
        end.coordinator_update()
        assert end.native_value is None
        assert summary.extra_state_attributes["progress"] is None
    events.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode,code,expected", [(2, 12, 35), (2, 15, 36), (7, 12, 36)])
async def test_late_read_cannot_reverse_a_newer_tick_or_move_it_to_a_new_programme(mode, code, expected):
    dev, coord, api, events = await running()

    async def slow_reply(device):
        events.handle_message(TOPIC, dev.mac_address, packet())
        assert dev.getInt("remainingTimeMM") == 35
        return context(machMode=mode, remainingTimeMM=36, prCode=code)

    api.async_get_context.side_effect = slow_reply
    await coord.async_refresh()
    assert dev.getInt("remainingTimeMM") == expected
    assert dev.getInt("machMode") == mode
    events.close()


@pytest.mark.asyncio
async def test_disconnect_during_full_read_cannot_enable_long_interval():
    dev, coord, api, events = await running()
    events.handle_message(TOPIC, dev.mac_address, packet())

    async def slow_reply(device):
        coord.primary.link(False)
        coord.primary.link(True)
        return context(machMode=2, remainingTimeMM=35, prCode=12)

    api.async_get_context.side_effect = slow_reply
    await coord.async_refresh()
    assert coord.update_source == "polling"
    assert coord.update_interval.total_seconds() == 30
    assert not coord.primary.synced
    events.close()


@pytest.mark.asyncio
async def test_stream_keeps_reporting_motor_readings_without_raw_sensor_writes():
    dev, coord, api, events = await running()
    events.handle_message(TOPIC, dev.mac_address, packet(400, 0, name="motS"))
    assert coord.update_source == "mqtt"
    assert dev.get("motS") is None
    assert coord.primary._timer is not None
    coord.async_request_refresh.assert_not_called()
    events.close()


@pytest.mark.asyncio
async def test_real_duration_revision_and_phase_change_are_visible():
    dev, coord, api, events = await running(remainingTimeMM=26, prPhase=2)
    with patch.object(sensor, "datetime", wraps=datetime) as clock:
        clock.now.return_value = datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc)
        end = sensor.HonBaseEnd(None, coord, None, dev.appliance)
        first = end.native_value
        events.handle_message(TOPIC, dev.mac_address, packet(26, 19))
        await asyncio.sleep(0)
        coord.async_request_refresh.assert_awaited_once()
        assert dev.getInt("remainingTimeMM") == 26
        api.async_get_context.return_value = context(
            machMode=2, prCode=12, remainingTimeMM=19, prPhase=2, onOffStatus=1)
        await coord.async_refresh()
        end.coordinator_update()
        assert end.native_value == first - timedelta(minutes=7)
        dev.set("remainingTimeMM", 20)
        dev.set("prPhase", 4)
        end.coordinator_update()
        assert end.native_value == first - timedelta(minutes=6)
    events.close()


@pytest.mark.asyncio
async def test_command_checks_current_permission_while_idle():
    dev, coord, api, events = await running(mode=1, remoteCtrValid=1)
    assert coord.update_interval.total_seconds() == 1800
    api.async_get_context.return_value = context(machMode=1, remoteCtrValid=0)
    with pytest.raises(HomeAssistantError, match="remote control"):
        await hon._verify_control(dev)
    assert api.async_get_context.await_count == 2
    api.send_command.assert_not_called()
    events.close()


@pytest.mark.asyncio
async def test_countdown_and_idle_hints_are_unchanged_without_opt_in():
    dev, coord, api = device()
    coord.hass.async_create_task = asyncio.get_running_loop().create_task
    coord.async_request_refresh = AsyncMock()
    api.async_get_context.return_value = context(machMode=2, remainingTimeMM=36)
    api.device_for_mac.return_value = dev
    events = HonRealtime(coord.hass, api)
    await coord.async_refresh()
    events.handle_message(TOPIC, dev.mac_address, packet())
    assert dev.getInt("remainingTimeMM") == 36
    assert coord.update_source == "polling" and coord.update_interval.total_seconds() == 30
    coord.async_request_refresh.assert_not_called()
    events.close()


@pytest.mark.asyncio
async def test_switch_verifies_remote_permission_before_sending():
    from custom_components.hon.switch import HonSwitchEntity, HonSwitchEntityDescription
    dev, coord, api, events = await running(mode=1, remoteCtrValid=1, echoStatus=0)
    switch = HonSwitchEntity(coord.hass, coord, None, dev.appliance,
                             HonSwitchEntityDescription(key="echoStatus", name="Echo"))
    api.async_get_context.return_value = context(machMode=1, remoteCtrValid=0, echoStatus=0)
    with pytest.raises(HomeAssistantError, match="remote control"):
        await switch.async_turn_on()
    api.async_set.assert_not_called()
    api.send_command.assert_not_called()
    events.close()


@pytest.mark.asyncio
async def test_silence_wakes_polling_immediately_and_recovers():
    dev, coord, api, events = await running()
    done = asyncio.Event()

    async def poll():
        await coord.async_refresh()
        done.set()

    coord.async_request_refresh.side_effect = poll
    with patch("custom_components.hon.primary.WASHER_TIMEOUT", 0.05):
        events.handle_message(TOPIC, dev.mac_address, packet(402, 410, name="motS"))
        await coord.async_refresh()
        assert coord.update_interval.total_seconds() == 600
        await asyncio.wait_for(done.wait(), timeout=2)
    assert coord.update_source == "polling" and coord.update_interval.total_seconds() == 30
    events.handle_message(TOPIC, dev.mac_address, packet())
    assert coord.update_source == "mqtt" and dev.getInt("remainingTimeMM") == 35
    events.close()
