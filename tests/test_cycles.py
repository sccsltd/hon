"""Offline replay of verified hOn readings, including real Home Assistant storage."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from homeassistant.core import HomeAssistant, CoreState, callback
from homeassistant.const import EVENT_HOMEASSISTANT_STARTED
from homeassistant.helpers.update_coordinator import UpdateFailed

from custom_components.hon import button, cycles, sensor, switch, async_remove_entry
from custom_components.hon.binary_sensor import HonBaseRemoteControl, HonBaseOnOff
from custom_components.hon.diagnostics import async_get_config_entry_diagnostics
from test_laundry import catalogue, context, device


def create_tracker():
    hass = MagicMock(state=CoreState.running)
    entry = MagicMock(entry_id="account")
    with patch.object(cycles, "cycle_store", return_value=AsyncMock()):
        tracker = cycles.CycleTracker(hass, entry)
    tracker._publish = MagicMock()
    return tracker


async def sample(tracker, dev, mode, recovery=False, **fields):
    dev._attributes = {"parameters": {"machMode": mode, **fields}}
    await tracker.observe(dev, recovery=recovery)


@pytest.mark.asyncio
async def test_home_assistant_storage_and_startup_event(tmp_path):
    entry = MagicMock(entry_id="test-account")
    dev, _, _ = device()
    hass = HomeAssistant(str(tmp_path))
    events = []

    @callback
    def capture(event):
        events.append(event.data)

    hass.bus.async_listen("hon_cycle_finished", capture)
    registry_device = SimpleNamespace(id="washer-id", identifiers={("hon", dev.mac_address, "WM")})
    try:
        first = cycles.CycleTracker(hass, entry)
        await first.load()
        await sample(first, dev, 2, recovery=True, prCode="15")
        cycle_id = first.records[dev.mac_address]["cycle_id"]
        assert cycle_id
        assert (tmp_path / ".storage" / "hon.cycles.test-account").is_file()
        with (patch.object(cycles.dr, "async_get"),
              patch.object(cycles.dr, "async_entries_for_config_entry", return_value=[registry_device])):
            restarted = cycles.CycleTracker(hass, entry)
            await restarted.load()
            await sample(restarted, dev, 7, recovery=True, prCode="15")
            assert not events
            hass.state = CoreState.running
            hass.bus.async_fire(EVENT_HOMEASSISTANT_STARTED)
            await hass.async_block_till_done()
            again = cycles.CycleTracker(hass, entry)
            await again.load()
            await sample(again, dev, 7, recovery=True)
            assert len(events) == 1
            assert events[0]["cycle_id"] == cycle_id
            assert events[0]["device_id"] == "washer-id" and events[0]["recovered"]
        await async_remove_entry(hass, entry)
        assert not (tmp_path / ".storage" / "hon.cycles.test-account").exists()
    finally:
        hass.import_executor.shutdown(wait=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["WM", "TD", "WD"])
async def test_one_start_and_finish_including_pause(kind):
    dev, _, _ = device(kind)
    tracker = create_tracker()
    for mode in ["1", "4", "2", "2", "3", "2", "9", "7", "7", "0", "7"]:
        await sample(tracker, dev, mode)
    start, finish = tracker._publish.call_args_list
    assert [start.args[1], finish.args[1]] == ["hon_cycle_started", "hon_cycle_finished"]
    assert start.args[2] == finish.args[2] and start.args[2]
    assert not finish.args[3]


@pytest.mark.asyncio
@pytest.mark.parametrize("modes", [[7, 7], [1, 7], [2, 1, 7], [2, 6, 7], [3, 7], [2, 4, 7]])
async def test_no_unconfirmed_finish(modes):
    dev, _, _ = device()
    tracker = create_tracker()
    for mode in modes:
        await sample(tracker, dev, mode)
    tracker._publish.assert_not_called()


@pytest.mark.asyncio
async def test_multiple_appliances_have_independent_cycles():
    tracker = create_tracker()
    washer, dryer = device()[0], device("TD")[0]
    for mode in [1, 2, 7]:
        await asyncio.gather(*(sample(tracker, dev, mode) for dev in (washer, dryer)))
    assert tracker._publish.call_count == 4
    assert len({call.args[2] for call in tracker._publish.call_args_list}) == 2
    assert len(tracker.store.async_save.await_args.args[0]) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("age,code", [(7201, "1"), (-15, "1"), (2, "different")])
async def test_no_recovery_for_stale_or_mismatched_cycle(age, code):
    dev, _, _ = device()
    tracker = create_tracker()
    await sample(tracker, dev, 2, prCode="1")
    tracker.records[dev.mac_address]["seen"] -= age
    await sample(tracker, dev, 7, recovery=True, prCode=code)
    tracker._publish.assert_not_called()


@pytest.mark.asyncio
async def test_fault_changes_only_and_clear():
    dev, _, _ = device()
    tracker = create_tracker()
    for fault in ["00", "E03", "E03", None, "N/A", "E03", "E05", 0, "E05", "00"]:
        await sample(tracker, dev, 2, error=fault)
    assert [c.args[4] for c in tracker._publish.call_args_list] == ["E03", "E05", "E05"]
    assert all(c.args[1] == "hon_fault_detected" for c in tracker._publish.call_args_list)


@pytest.mark.asyncio
async def test_completion_after_sustained_outage():
    dev, coord, api = device()
    tracker = coord.cycle_tracker = create_tracker()
    api.async_get_context.side_effect = [context(machMode=2), {}, TimeoutError(),
                                         context(machMode=7), context(machMode=7)]
    for _ in range(5):
        await coord.async_refresh()
    tracker._publish.assert_called_once()
    assert tracker._publish.call_args.args[1] == "hon_cycle_finished"
    assert tracker._publish.call_args.args[3] is True


@pytest.mark.asyncio
async def test_storage_retry_does_not_republish():
    dev, _, _ = device()
    tracker = create_tracker()
    tracker.store.async_save.side_effect = [None, OSError("unavailable"), None]
    for mode in (2, 7, 7):
        await sample(tracker, dev, mode)
    assert tracker.store.async_save.await_count == 3
    tracker._publish.assert_called_once()


@pytest.mark.asyncio
async def test_discovery_retry_adds_controls_once():
    dev, coord, api = device()
    entry, hass = MagicMock(unique_id="one"), MagicMock()
    hass.data = {"hon": {"one": api}}
    api.appliances = [dev.appliance]
    api.async_get_coordinator.return_value = coord
    api.load_commands.side_effect = [UpdateFailed("HTTP 503"), {}, catalogue(["eco"])]
    api.async_get_context.return_value = context(machMode="1", echoStatus="0")
    await dev.discover_commands()
    assert dev.command_status == "retrying"
    added = []
    for platform in (button, switch):
        await platform.async_setup_entry(hass, entry, added.extend)
    await coord.async_refresh()
    api.load_commands.assert_awaited_once()
    assert not added
    for _ in range(2):
        dev._retry_commands = 0
        await coord.async_refresh()
        assert coord.last_update_success
    await coord.async_refresh()
    assert dev.command_status == "ready"
    assert api.load_commands.await_count == 3
    assert len(added) == 3
    assert len({entity.unique_id for entity in added}) == 3
    hass.config_entries.async_schedule_reload.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["1", 6, 7])
async def test_washer_idle(mode):
    dev, coord, api = device()
    api.async_get_context.return_value = context(machMode=mode, onOffStatus=1, remainingTimeMM=144)
    await dev.load_context()
    assert sensor.HonBaseRemainingTime(None, coord, None, dev.appliance).native_value == 0
    assert sensor.HonBaseStart(None, coord, None, dev.appliance).native_value is None
    assert sensor.HonBaseEnd(None, coord, None, dev.appliance).native_value is None


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", ["N/A", "", None, "NaN", "inf", {}, "unknown"])
async def test_bad_numeric_values_are_unknown_and_do_not_break_sensors(bad):
    dev, coord, api = device()
    api.async_get_context.return_value = context(machMode=2, spinSpeed=bad, totalWashCycle=bad,
                                                temp=bad, totalWaterUsed=bad)
    await dev.load_context()
    for cls in (sensor.HonBaseSpinSpeed, sensor.HonBaseTotalWashCycle, sensor.HonBaseTotalWaterUsed,
                sensor.HonBaseMeanWaterConsumption):
        assert cls(None, coord, None, dev.appliance).native_value is None


@pytest.mark.asyncio
@pytest.mark.parametrize("raw,expected", [(1, True), ("1", True), (0, False), ("0", False), ("N/A", None)])
async def test_binary_and_counter_normalization(raw, expected):
    dev, coord, api = device()
    api.async_get_context.return_value = context(machMode=2, totalWashCycle=0,
                                                onOffStatus=raw, remoteCtrValid=raw)
    await dev.load_context()
    for cls in (HonBaseRemoteControl, HonBaseOnOff):
        assert cls(None, coord, None, dev.appliance).is_on is expected
    assert sensor.HonBaseTotalWashCycle(None, coord, None, dev.appliance).native_value == 0


@pytest.mark.asyncio
async def test_diagnostics_survive_failures_without_secrets():
    dev, coord, api = device()
    hass, entry = MagicMock(), MagicMock(unique_id="one")
    hass.data = {"hon": {"one": api}}
    api.coordinators = [coord]
    api.pending = set()
    api.realtime = None
    api.async_get_context.side_effect = [context(machMode="2"), {}, {}, context(machMode=0)]
    health = sensor.HonDiagnosticSensor(coord, api, "connection", "Connection")
    for state in ("online", "stale", "unreachable", "offline"):
        await coord.async_refresh()
        assert health.available and health.native_value == state
        info = (await async_get_config_entry_diagnostics(hass, entry))["appliances"][0]
        assert info["connection"] == state and info["mqtt"] == "disabled"
        assert info["last_success"] and info["last_response_ms"] >= 0
        assert dev.mac_address not in str(info)

@pytest.mark.asyncio
async def test_reconnect_after_explicit_disconnect_checks_program():
    dev, _, _ = device()
    tracker = create_tracker()
    await sample(tracker, dev, 2, prCode="10")
    await sample(tracker, dev, 0)
    await sample(tracker, dev, 7, prCode="21")
    tracker._publish.assert_not_called()


@pytest.mark.asyncio
async def test_recovery_after_pause_without_repeat_start():
    dev, _, _ = device()
    tracker = create_tracker()
    await sample(tracker, dev, 2)
    await sample(tracker, dev, 3)
    await sample(tracker, dev, 0)
    await sample(tracker, dev, 7)
    tracker._publish.assert_called_once()
    assert tracker._publish.call_args.args[1] == "hon_cycle_finished"
    assert tracker._publish.call_args.args[3] is True
