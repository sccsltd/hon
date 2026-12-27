"""Regression tests for laundry cycle history, polling, reminders and starts."""
import asyncio
from unittest.mock import patch

import pytest
from homeassistant.exceptions import HomeAssistantError

from custom_components import hon
from custom_components.hon import sensor
from test_cycles import create_tracker, sample
from test_laundry import device, context


@pytest.mark.asyncio
async def test_concurrent_starts_are_not_queued_or_replayed():
    washer, dryer = device()[0], device("TD")[0]
    calls = []

    async def start(dev):
        with hon._reserve_starts([dev]) as attempted:
            attempted.add(dev.mac_address)
            calls.append(dev.mac_address)
            await asyncio.sleep(0)

    results = await asyncio.gather(start(washer), start(washer), start(dryer), return_exceptions=True)
    assert len(calls) == 2
    assert isinstance(results[1], HomeAssistantError)
    with pytest.raises(HomeAssistantError):
        await start(washer)
    washer.start_blocked_until -= 11
    await start(washer)
    assert len(calls) == 3


@pytest.mark.asyncio
async def test_timeout_blocks_only_attempted_devices():
    washer, dryer = device()[0], device("TD")[0]
    with pytest.raises(TimeoutError), hon._reserve_starts([washer, dryer]) as attempted:
        attempted.add(washer.mac_address)
        raise TimeoutError
    assert not washer.start_pending and not dryer.start_pending
    assert washer.start_blocked_until > 0 and dryer.start_blocked_until == 0


@pytest.mark.asyncio
async def test_stale_rebound_has_no_second_cycle_or_mode_change():
    dev, coord, api = device()
    tracker = coord.cycle_tracker = create_tracker()
    api.async_get_context.side_effect = [
        context(machMode=m, prCode="10") for m in [1, 2, 7, 2, 7, 7]
    ]
    modes = []
    for _ in range(6):
        await coord.async_refresh()
        modes.append(str(dev.get("machMode")))
    assert modes == ["1", "2", "7", "7", "7", "7"]
    assert len(tracker.record(dev)["history"]) == 1
    assert tracker._publish.call_count == 2
    assert api.load_statistics.await_count == 2


@pytest.mark.asyncio
async def test_real_restart_after_finish_can_be_confirmed():
    dev, _, _ = device()
    tracker = create_tracker()
    for mode in [1, 2, 7, 2]:
        await sample(tracker, dev, mode, prCode=15)
    assert tracker.confirming(dev)
    tracker._candidates[dev.mac_address] -= 15
    await sample(tracker, dev, 2, prCode=15)
    await sample(tracker, dev, 7, prCode=15)
    assert len(tracker.record(dev)["history"]) == 2
    assert tracker._publish.call_count == 4


@pytest.mark.asyncio
async def test_persisted_start_pause_resume_and_history():
    dev, coord, api = device()
    tracker = coord.cycle_tracker = create_tracker()
    api.realtime = None
    with patch("custom_components.hon.cycles.time.time", return_value=10000):
        await sample(tracker, dev, 1)
        await sample(tracker, dev, 2, prCode=8, onOffStatus=1)
    saved = tracker.store.async_save.await_args.args[0]
    tracker = coord.cycle_tracker = create_tracker()
    tracker.store.async_load.return_value = saved
    await tracker.load()
    with patch("custom_components.hon.cycles.time.time", return_value=11200):
        await sample(tracker, dev, 3, recovery=True, remainingTimeMM=30, prTime=60, onOffStatus=1)
        start = sensor.HonBaseStart(None, coord, None, dev.appliance)
        end = sensor.HonBaseEnd(None, coord, None, dev.appliance)
        summary = sensor.HonLaundrySummary(coord, api)
        assert summary.native_value == "Paused"
        assert summary.extra_state_attributes["progress"] == 50
        assert start.native_value.timestamp() == 10000 and end.native_value is None
        await sample(tracker, dev, 2, remainingTimeMM=25, onOffStatus=1)
        end.coordinator_update()
        assert end.native_value is not None
        await sample(tracker, dev, 7)
    last = summary.extra_state_attributes["history"][0]
    assert last["minutes"] == 20 and last["programme"] == "8"
    assert last["started"] == 10000 and last["finished"] == 11200


@pytest.mark.asyncio
@pytest.mark.parametrize("door", [0, "0", None, 1, "unknown"])
async def test_once_only_reminder_for_confirmed_closed_door(door):
    dev, _, _ = device()
    tracker = create_tracker()
    tracker.reminders = True
    with patch("custom_components.hon.cycles.time.time") as clock:
        clock.return_value = 10000
        for mode in [1, 2, 7]:
            await sample(tracker, dev, mode, doorStatus=door)
        for elapsed in (899, 900, 950, 1000):
            clock.return_value = 10000 + elapsed
            await sample(tracker, dev, 7, doorStatus=door)
    events = [c.args[1] for c in tracker._publish.call_args_list]
    assert events.count("hon_unload_reminder") == int(door in (0, "0"))


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["open", "missing", "recovery", "restart", "off", "fault"])
async def test_reminder_cancellation(reason):
    dev, _, _ = device()
    tracker = create_tracker()
    tracker.reminders = reason != "off"
    with patch("custom_components.hon.cycles.time.time") as clock:
        clock.return_value = 5000
        for mode in [1, 2, 7]:
            await sample(tracker, dev, mode, doorStatus=0)
        clock.return_value = 5200
        await sample(tracker, dev, 1 if reason == "restart" else 7,
                     doorStatus={"open": 1, "missing": None}.get(reason, 0),
                     error="E05" if reason == "fault" else "00", recovery=reason == "recovery")
        clock.return_value = 5900
        await sample(tracker, dev, 7, doorStatus=0)
    assert all(c.args[1] != "hon_unload_reminder" for c in tracker._publish.call_args_list)


@pytest.mark.asyncio
async def test_adaptive_poll_and_recovered_stats():
    dev, coord, api = device()
    coord.cycle_tracker = create_tracker()
    api.async_get_context.side_effect = [context(machMode=m) for m in (1, 2, 3, 2, 0, 7, 7)]
    for interval in [120, 30, 60, 30, 60, 120]:
        await coord.async_refresh()
        assert coord.update_interval.total_seconds() == interval
    assert api.load_statistics.await_count == 2
    coord.adaptive = False
    await coord.async_refresh()
    assert len(coord.cycle_tracker.record(dev)["history"]) == 1


@pytest.mark.asyncio
async def test_bounded_history_survives_expiry():
    dev, _, _ = device()
    tracker = create_tracker()
    for index in range(15):
        await sample(tracker, dev, 1, errors="00")
        await sample(tracker, dev, 2, prCode=index + 1, errors=f"E{index}")
        await sample(tracker, dev, 7, errors="00")
    tracker.record(dev)["seen"] -= 8000
    await sample(tracker, dev, 1, recovery=True)
    data = tracker.record(dev)
    assert len(data["history"]) == len(data["faults"]) == 10
    assert data["history"][0]["code"] == "15"
    assert data["faults"][0]["code"] == "E14"
