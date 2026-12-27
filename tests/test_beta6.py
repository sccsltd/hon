"""Offline tests for laundry timing, health counters and private capture."""
import asyncio
from datetime import datetime, timezone
import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from homeassistant.const import EntityCategory

from custom_components.hon import button, cycles, recording, sensor, switch
from custom_components.hon.diagnostics import async_get_config_entry_diagnostics
from test_cycles import create_tracker, sample
from test_laundry import context, device
from test_primary import TOPIC, PRESENCE, packet, running


@pytest.mark.asyncio
@pytest.mark.parametrize("gap,reload,estimate", [(98, False, True), (181, False, False),
                                                (98, True, False), (-1, False, False)])
async def test_ready_disconnect_running(gap, reload, estimate):
    dev, coord, api = device("TD")
    tracker = create_tracker()
    with patch.object(cycles, "time") as clock:
        clock.time.return_value = 1000
        await sample(tracker, dev, 1)
        clock.time.return_value = 1081
        await sample(tracker, dev, 0)
        if reload:
            other = create_tracker()
            other.records = tracker.records.copy()
            tracker = other
        coord.cycle_tracker = tracker
        clock.time.return_value = 1000 + gap
        await sample(tracker, dev, 2, recovery=reload, prCode=12, remainingTimeMM=90)
        record = tracker.record(dev)
        assert record["cycle_id"]
        assert record["started"] == (1000 + gap if estimate else None)
        api.realtime = None
        summary = sensor.HonLaundrySummary(coord, api)
        assert summary.extra_state_attributes["start_estimated"] is estimate
        tracker._publish.assert_not_called()
        clock.time.return_value += 600
        await sample(tracker, dev, 7, prCode=12)
        last = tracker.record(dev)["history"][0]
        assert last["start_estimated"] is estimate
        assert last["minutes"] == (10 if estimate else None)
        assert [call.args[1] for call in tracker._publish.call_args_list] == ["hon_cycle_finished"]


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,minutes", [("WM", 1), ("TD", 10)])
async def test_hold_requires_cloud_confirmation_and_clears_on_resume(kind, minutes):
    dev, coord, api, events = await running(kind, remainingTimeMM=minutes + 1)
    try:
        summary = sensor.HonLaundrySummary(coord, api)
        events.handle_message(TOPIC, dev.mac_address, packet(minutes + 1, minutes))
        timer = coord._hold_timer
        assert timer and not summary.extra_state_attributes["final_processing"]
        assert not coord.async_request_refresh.called
        api.async_get_context.return_value = context(
            machMode=2, prCode=12, remainingTimeMM=minutes, onOffStatus=1)
        coord._hold_since -= 119
        await coord.async_refresh()
        assert not coord.final_processing
        coord._hold_since -= 2
        timer.cancel()
        coord._verify_hold()
        await asyncio.sleep(0)
        coord.async_request_refresh.assert_awaited_once()
        assert not coord.final_processing
        await coord.async_refresh()
        assert summary.extra_state_attributes["final_processing"]
        assert summary.native_value == "Running"
        assert sensor.HonBaseEnd(None, coord, None, dev.appliance).native_value is None
        coord.cycle_tracker._publish.assert_not_called()
        if kind == "TD":
            events.handle_message(TOPIC, dev.mac_address, packet(10, 9))
            assert not coord.final_processing
            assert sensor.HonBaseEnd(None, coord, None, dev.appliance).native_value
        api.async_get_context.return_value = context(machMode=7)
        await coord.async_refresh()
        assert not coord.final_processing
        assert summary.native_value == "Finished"
        coord.cycle_tracker._publish.assert_called_once()
    finally:
        events.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("next_values", [None, {"machMode": 0}, {"machMode": 3},
                                        {"machMode": 2, "prCode": 13}, {"machMode": 2, "remainingTimeMM": 9}])
async def test_hold_does_not_cross_gaps_or_programmes(next_values):
    dev, coord, api, events = await running("TD", remainingTimeMM=10)
    try:
        coord._hold_since -= 121
        await coord.async_refresh()
        assert coord.final_processing
        api.async_get_context.return_value = context(
            **{"prCode": 12, "remainingTimeMM": 10, **next_values}) if next_values else {}
        await coord.async_refresh()
        assert not coord.final_processing
        if next_values is None:
            assert coord.update_details["fallback_reason"] == "cloud_read_failed"
        coord.cycle_tracker._publish.assert_not_called()
    finally:
        events.close()


@pytest.mark.asyncio
async def test_polling_and_unrelated_countdowns():
    for kind, minutes, expected in [("WD", 10, False), ("TD", 1, False), ("WM", 1, True)]:
        _, coord, api = device(kind)
        api.async_get_context.return_value = context(machMode=2, remainingTimeMM=minutes)
        await coord.async_refresh()
        if coord._hold_since:
            coord._hold_since -= 121
        await coord.async_refresh()
        assert coord.final_processing is expected
        assert coord.update_details["fallback_reason"] == "primary_disabled"
        assert coord.update_details["estimated_polls_saved"] == 0


@pytest.mark.asyncio
async def test_health_counts_and_fallback_reasons():
    dev, coord, api, events = await running()
    try:
        source = sensor.HonDiagnosticSensor(coord, api, "update_source", "Update source")
        assert source.extra_state_attributes["fallback_reason"] == "waiting_for_telemetry"
        coord._last_read_at -= 600
        await coord.async_refresh()
        assert source.extra_state_attributes["estimated_polls_saved"] == 0
        assert events.diagnostics(dev.mac_address)["last_message_age_seconds"] is None
        events.handle_message(TOPIC, dev.mac_address, packet())
        assert events.diagnostics(dev.mac_address)["message_count"] == 1
        assert events.diagnostics(dev.mac_address)["last_message_age_seconds"] == 0
        assert source.extra_state_attributes["fallback_reason"] is None
        # A healthy ten-minute interval requires the cloud to agree with the tick.
        api.async_get_context.return_value = context(machMode=2, remainingTimeMM=35, prCode=12)
        await coord.async_refresh()
        assert source.extra_state_attributes["cloud_reads"] == 3
        coord._last_read_at -= 600
        await coord.async_refresh()
        assert source.extra_state_attributes["estimated_polls_saved"] == 18
        coord.primary._silent()
        await asyncio.sleep(0)
        await coord.async_refresh()
        assert source.extra_state_attributes["fallback_reason"] == "stream_silent"
        coord.primary.link(False)
        await asyncio.sleep(0)
        assert source.extra_state_attributes["fallback_reason"] == "broker_disconnected"
    finally:
        events.close()


@pytest.mark.asyncio
async def test_recorder_controls_and_export():
    dev, coord, api, events = await running()
    hass = SimpleNamespace(data={"hon": {"test": api}})
    entry = SimpleNamespace(unique_id="test")
    api.coordinators, api.pending = [coord], set()
    api.async_get_coordinator.return_value = coord
    entities = []
    for platform in (switch, button):
        await platform.async_setup_entry(hass, entry, entities.extend)
    control, = [e for e in entities if isinstance(e, switch.HonCaptureSwitch)]
    clear, = [e for e in entities if isinstance(e, button.HonClearCaptureButton)]
    assert control.entity_category == clear.entity_category == EntityCategory.CONFIG
    control.async_write_ha_state = MagicMock()
    await control.async_added_to_hass()

    async def export():
        report = await async_get_config_entry_diagnostics(hass, entry)
        assert all(secret not in json.dumps(report) for secret in
                   ("PRIVATE", "123456789", dev.mac_address, TOPIC, PRESENCE))
        return report["appliances"][0].get("mqtt_capture")

    try:
        assert not control.is_on and await export() is None
        assert events.capture_for("other") is None
        await control.async_turn_on()
        assert control.is_on
        events.handle_message(TOPIC, dev.mac_address, packet(
            name="motS", serial="PRIVATE", extra=[
                {"parName": "unknown_PRIVATE", "parNewVal": 55},
                {"parName": "ntcD", "parNewVal": "PRIVATE"},
                {"parName": "apsFreq", "parNewVal": 123456789}]))
        events.handle_message(PRESENCE, dev.mac_address, b"PRIVATE")
        await control.async_turn_off()
        events.handle_message(TOPIC, dev.mac_address, packet())
        result = await export()
        assert not result["active"] and result["total"] == 2
        status, presence = result["messages"]
        assert status["changes"] == {"motS": {"old": "36", "new": "35"}}
        assert status["omitted"] == 3
        assert set(presence) == {"kind", "received"}
        assert "messages" not in str(events.diagnostics(dev.mac_address))
        await control.async_turn_on()
        assert (await export())["total"] == 0
        await clear.async_press()
        assert not control.is_on and await export() is None
        assert control.async_write_ha_state.call_count == 4
        assert not api.async_set.called and not api.send_command.called
    finally:
        await control.async_will_remove_from_hass()
        events.close()
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_recorder_bounds_expiry_and_unload():
    dev, coord, api, events = await running()
    capture = events.capture_for(dev.mac_address)
    now = datetime.now(timezone.utc)
    capture.start()
    timer = capture._timer
    assert 14398 <= timer.when() - coord.hass.loop.time() <= 14400
    for _ in range(recording.MAX_MESSAGES):
        capture.append(now, False, b"not json")
    capture.append(now, False, b"x" * (recording.MAX_BYTES + 1))
    capture.stop()
    data = capture.export()
    assert timer.cancelled() and not data["active"]
    assert len(data["messages"]) == recording.MAX_MESSAGES
    assert data["overwritten"] == 1
    assert data["messages"][0]["skipped"] == "invalid"
    assert data["messages"][-1]["skipped"] == "oversize"
    with patch.object(recording, "CAPTURE_SECONDS", 0):
        capture.start()
        await asyncio.sleep(0.01)
        assert not capture.active
    capture.start()
    capture.append(now, False, packet())
    events.close()
    assert not capture.active and capture.export() is None
