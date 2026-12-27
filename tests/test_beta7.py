"""Offline coverage for beta.7 verification, holds and telemetry decisions."""

import asyncio
from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.update_coordinator import UpdateFailed

from custom_components import hon
from custom_components.hon import cycles, sensor
from test_cycles import create_tracker, sample
from test_laundry import call, catalogue, connection, context, device
from test_primary import PRESENCE, TOPIC, packet, running


def clock_for(coord):
    """Advance the coordinator's clock independently of the asyncio scheduler."""
    loop = MagicMock(wraps=asyncio.get_running_loop())
    loop.time.return_value = 1000
    coord.hass.loop = loop
    return loop.time


@pytest.mark.asyncio
@pytest.mark.parametrize("before,after,label", [(1, 2, "start"), (2, 7, "finish")])
async def test_confirmation_survives_steady_telemetry(before, after, label):
    dev, co, api, events = await running(mode=before)
    try:
        clock = clock_for(co)
        events.handle_message(TOPIC, dev.mac_address, packet(before, after, name="machMode"))
        await asyncio.sleep(0)
        co.async_request_refresh.assert_awaited_once()
        for elapsed, seconds in [(0, 15), (15, 15), (30, 30), (60, 60)]:
            clock.return_value = 1000 + elapsed
            await co.async_refresh()
            assert co.update_details["pending_confirmation"] == label
            assert co.update_interval.total_seconds() == seconds
            co.cycle_tracker._publish.assert_not_called()
            events.handle_message(TOPIC, dev.mac_address, packet(200, 300, name="motS"))
        clock.return_value = 1120
        api.async_get_context.return_value = context(machMode=after, prCode=12)
        await co.async_refresh()
        await co.async_refresh()
        assert co.update_details["pending_confirmation"] is None
        assert [c.args[1] for c in co.cycle_tracker._publish.call_args_list] == [
            "hon_cycle_started" if after == 2 else "hon_cycle_finished"]
        assert not api.send_command.called
    finally:
        events.close()


@pytest.mark.asyncio
async def test_duplicate_hints_cannot_extend_checks_or_invent_a_start():
    dev, co, api, events = await running(mode=1)
    try:
        clock = clock_for(co)
        for seconds in (0, 12, 55, 111):
            clock.return_value = 1000 + seconds
            events.handle_message(TOPIC, dev.mac_address, packet(1, 2, name="machMode"))
            await asyncio.sleep(0)
            await co.async_refresh()
            assert co.update_interval.total_seconds() <= min(15, 120 - seconds)
        clock.return_value = 1120
        await co.async_refresh()
        assert co.update_details["pending_confirmation"] is None
        assert co.update_interval.total_seconds() == 1800
        co.cycle_tracker._publish.assert_not_called()
        assert not api.send_command.called
    finally:
        events.close()


@pytest.mark.asyncio
async def test_stale_hint_cannot_set_expected_mode_and_failure_keeps_backoff():
    dev, co, api, events = await running()
    try:
        old = datetime.now(timezone.utc) - timedelta(seconds=65)
        events.handle_message(TOPIC, dev.mac_address, packet(
            2, 7, name="machMode", stamp=old.isoformat()))
        await asyncio.sleep(0)
        assert co.update_details["pending_confirmation"] is None
        events.handle_message(TOPIC, dev.mac_address, packet(2, 7, name="machMode"))
        assert co.update_details["pending_confirmation"] == "finish"
        api.async_get_context.return_value = {}
        await co.async_refresh()
        assert co.update_interval.total_seconds() == 60
        assert co.update_details["fallback_reason"] == "cloud_read_failed"
        co.cycle_tracker._publish.assert_not_called()
    finally:
        events.close()
    assert co.update_details["pending_confirmation"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,minutes", [("TD", 10), ("WM", 1)])
async def test_hold_uses_two_minutes_and_fault_or_disconnect_overrides(kind, minutes):
    dev, co, api, events = await running(kind, remainingTimeMM=minutes, prPhase=2)
    try:
        events.handle_message(TOPIC, dev.mac_address, packet(12, 13, name="motS"))
        co._hold_since -= 121
        await co.async_refresh()
        assert co.final_processing and co.update_interval.total_seconds() == 120
        co.primary._silent()
        await asyncio.sleep(0)
        await co.async_refresh()
        assert co.update_details["fallback_reason"] == "stream_silent"
        assert co.update_interval.total_seconds() == 120
        co.async_request_refresh.reset_mock()
        events.handle_message(TOPIC, dev.mac_address, packet(0, "E03", name="errors"))
        await asyncio.sleep(0)
        co.async_request_refresh.assert_awaited_once()
        api.async_get_context.return_value = context(
            machMode=2, prPhase=2, remainingTimeMM=minutes, prCode=12, errors="E03")
        await co.async_refresh()
        assert not co.final_processing and co.update_interval.total_seconds() <= 30
        assert [c.args[1] for c in co.cycle_tracker._publish.call_args_list] == ["hon_fault_detected"]
        co.primary.link(False)
        await asyncio.sleep(0)
        await co.async_refresh()
        assert co.update_interval.total_seconds() == 30
    finally:
        events.close()


@pytest.mark.asyncio
async def test_hold_ends_on_phase_change_without_waiting_for_timer():
    _, co, api, events = await running("TD", remainingTimeMM=10, prPhase=2)
    try:
        co._hold_since -= 125
        await co.async_refresh()
        assert co.final_processing
        api.async_get_context.return_value = context(
            machMode=2, prPhase=3, remainingTimeMM=10, prCode=12)
        await co.async_refresh()
        assert not co.final_processing
        assert co.update_interval.total_seconds() == 30
    finally:
        events.close()


@pytest.mark.asyncio
async def test_lagging_cloud_rechecks_once_before_reversing_recent_tick():
    dev, co, api, events = await running("TD", remainingTimeMM=11)
    try:
        events.handle_message(TOPIC, dev.mac_address, packet(11, 10))
        assert dev.getInt("remainingTimeMM") == 10
        pending = co._hold_timer
        await co.async_refresh()  # first cloud reply still says 11
        assert dev.getInt("remainingTimeMM") == 10
        assert 49 <= co.update_interval.total_seconds() <= 50 and not pending.cancelled()
        await co.async_refresh()  # repeated cloud confirmation wins
        assert dev.getInt("remainingTimeMM") == 11 and pending.cancelled()
        events.handle_message(TOPIC, dev.mac_address, packet(11, 10))
        api.async_get_context.return_value = context(machMode=2, prCode=99, remainingTimeMM=11)
        await co.async_refresh()
        assert dev.getInt("remainingTimeMM") == 11
        co.cycle_tracker._publish.assert_not_called()
    finally:
        events.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("restart", [False, True])
async def test_identical_rebounds_are_not_new_cycles_but_real_progress_is(restart):
    dev, _, _ = device()
    tracker = create_tracker()
    with patch.object(cycles, "time") as clock:
        clock.time.return_value = 1000
        for mode, minutes in [(1, 0), (2, 1), (7, 0)]:
            await sample(tracker, dev, mode, remainingTimeMM=minutes, prCode=12)
        for elapsed in (3, 18, 33):
            clock.time.return_value = 1000 + elapsed
            await sample(tracker, dev, 2, remainingTimeMM=45 if restart else 1, prCode=12)
            assert tracker.confirming(dev) and dev.getInt("machMode") == 7
        if restart:
            clock.time.return_value += 30
            await sample(tracker, dev, 2, remainingTimeMM=44, prCode=12)
            assert not tracker.confirming(dev)
        await sample(tracker, dev, 7, remainingTimeMM=0, prCode=12)
        expected = ["hon_cycle_started", "hon_cycle_finished"] * (2 if restart else 1)
        assert [c.args[1] for c in tracker._publish.call_args_list] == expected
        assert len(tracker.record(dev)["history"]) == (2 if restart else 1)


@pytest.mark.asyncio
async def test_progress_only_reaches_100_after_verified_finish():
    dev, co, api, events = await running(prTime=215, remainingTimeMM=1)
    try:
        summary = sensor.HonLaundrySummary(co, api)
        assert summary.extra_state_attributes["progress"] == 99
        api.async_get_context.return_value = context(machMode=2, prTime=215, remainingTimeMM=0)
        await co.async_refresh()
        assert summary.extra_state_attributes["progress"] == 99
        co.cycle_tracker._publish.assert_not_called()
        api.async_get_context.return_value = context(machMode=7)
        await co.async_refresh()
        assert summary.extra_state_attributes["progress"] == 100
        assert summary.extra_state_attributes["progress_source"] == "finished"
    finally:
        events.close()


@pytest.mark.asyncio
async def test_arrival_quality_and_filtered_outcome_are_distinct():
    dev, co, api, events = await running("TD", remainingTimeMM=40)
    try:
        capture = events.capture_for(dev.mac_address)
        capture.start()
        now = datetime.now(timezone.utc)
        delayed = packet(40, 39, stamp=(now - timedelta(seconds=37)).isoformat())
        events.handle_message(TOPIC, dev.mac_address, delayed)
        d = events.diagnostics(dev.mac_address)
        assert d["last_message"] and d["last_usable_status"] is None
        assert d["delayed_count"] == d["rejected_count"] == 1
        assert dev.getInt("remainingTimeMM") == 40
        events.handle_message(TOPIC, dev.mac_address, packet(40, 39))
        d = events.diagnostics(dev.mac_address)
        assert d["last_usable_status"] == d["last_countdown"] == d["last_message"]
        assert d["countdown_updates"] == 1
        events.handle_message(TOPIC, dev.mac_address, b"***")
        events.handle_message(PRESENCE, dev.mac_address, b"PRIVATE")
        await asyncio.sleep(0)
        after = events.diagnostics(dev.mac_address)
        assert after["last_countdown"] == d["last_countdown"]
        assert after["message_count"] == 4 and after["rejected_count"] == 2
        assert after["last_outcome"] == "presence"
        rows = capture.export()["messages"]
        assert rows[0]["outcome"] == "delayed" and rows[0]["delay_ms"] >= 37000
        assert rows[1]["outcome"] == "countdown" and rows[2]["outcome"] == "invalid"
        assert all(s not in json.dumps(rows) for s in ("PRIVATE", dev.mac_address, TOPIC))
    finally:
        events.close()


@pytest.mark.asyncio
async def test_idle_discovery_retry_not_postponed_for_half_an_hour():
    _, co, api, events = await running(mode=1)
    try:
        api.load_commands.side_effect = [UpdateFailed("test"), catalogue(["eco"])]
        await co.device.discover_commands()
        await co.async_refresh()
        assert 0 < co.update_interval.total_seconds() <= 60
        co.device._retry_commands = 0
        await co.async_refresh()
        assert co.device.command_status == "ready" and co.update_interval.total_seconds() == 1800
    finally:
        events.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("accepted", [True, False])
async def test_start_program_schedules_reads_only_after_acceptance(accepted):
    api = connection()
    hass = api._hass
    hass.data = {}
    hass.async_create_task = asyncio.get_running_loop().create_task
    hass.config_entries.async_forward_entry_setups = AsyncMock()
    api.async_authorize = AsyncMock(return_value=True)
    with patch.object(hon, "HonConnection", return_value=api):
        await hon.async_setup_entry(hass, MagicMock(unique_id="first", options={}))
    handlers = {item.kwargs["service"]: item.kwargs["service_func"]
                for item in hass.services.async_register.call_args_list}
    dev, co, transport, events = await running(mode=1, remoteCtrValid=1)
    try:
        api._coordinator_dict[dev.mac_address] = co
        transport.load_commands.return_value = catalogue(["eco"])
        await dev.load_commands()
        transport.send_command.return_value = accepted
        target = SimpleNamespace(identifiers={("hon", dev.mac_address, "WM")})
        with patch("custom_components.hon.hon.dr.async_get") as registry:
            registry.return_value.async_get.return_value = target
            request = handlers["start_program"](call(device_id="washer", program="eco"))
            if accepted:
                await request
                await asyncio.sleep(0)
                co.async_request_refresh.assert_awaited_once()
                await co.async_refresh()
                assert co.update_details["pending_confirmation"] == "start"
                assert co.update_interval.total_seconds() == 15
            else:
                with pytest.raises(HomeAssistantError):
                    await request
                co.async_request_refresh.assert_not_called()
                assert co.update_details["pending_confirmation"] is None
        assert not api._session.post.called
        transport.send_command.assert_awaited_once()
        co.cycle_tracker._publish.assert_not_called()
    finally:
        events.close()


@pytest.mark.asyncio
async def test_mismatched_minute_uses_normal_fallback_after_one_read():
    dev, co, api, events = await running("TD", remainingTimeMM=64)
    try:
        events.handle_message(TOPIC, dev.mac_address, packet(63, 62))
        await asyncio.sleep(0)
        co.async_request_refresh.assert_awaited_once()
        await co.async_refresh()
        assert dev.getInt("remainingTimeMM") == 64
        assert co.update_interval.total_seconds() == 30
        assert events.diagnostics(dev.mac_address)["last_outcome"] == "verify_drift"
        events.handle_message(TOPIC, dev.mac_address, packet(64, 63))
        assert co.update_source == "mqtt" and dev.getInt("remainingTimeMM") == 63
    finally:
        events.close()


@pytest.mark.asyncio
async def test_hold_does_not_slow_disconnected_or_poll_only_devices():
    dev, co, api, events = await running("WM", remainingTimeMM=1)
    try:
        co.primary.link(False)
        await asyncio.sleep(0)
        await co.async_refresh()
        co._hold_since -= 121
        await co.async_refresh()
        assert co.final_processing and co.update_interval.total_seconds() == 30
        co.primary.link(True)
        await asyncio.sleep(0)
        await co.async_refresh()
        assert co.update_interval.total_seconds() == 120
        api.async_get_context.return_value = context(machMode=2, prCode=12, remainingTimeMM=1, errors="E03")
        await co.async_refresh()
        assert not co.final_processing
        assert co.update_details["fallback_reason"] == "fault_active"
        assert co.update_interval.total_seconds() == 30
    finally:
        events.close()


@pytest.mark.asyncio
async def test_misrouted_message_cannot_be_applied_or_captured_as_device_data():
    dev, co, _, events = await running()
    try:
        cap = events.capture_for(dev.mac_address)
        cap.start()
        events.handle_message(TOPIC, dev.mac_address, packet(
            2, 7, name="machMode", macAddress="PRIVATE"))
        await asyncio.sleep(0)
        assert cap.export()["messages"][0]["outcome"] == "wrong_device"
        assert "changes" not in cap.export()["messages"][0]
        assert "PRIVATE" not in json.dumps(cap.export())
        co.async_request_refresh.assert_not_called()
        assert co.update_details["pending_confirmation"] is None
        co.cycle_tracker._publish.assert_not_called()
    finally:
        events.close()
