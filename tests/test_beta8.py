"""Exercise the offline fallback and wake paths without appliance access."""
import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from test_primary import PRESENCE, TOPIC, context, packet, running


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["WM", "TD", "WD"])
async def test_backoff_wake_and_recovery(kind):
    dev, co, api, events = await running(kind, mode=0)
    assert co.update_interval.total_seconds() == 60
    for delay in (120, 300, 300):
        await co.async_refresh()
        assert co.update_interval.total_seconds() == delay
    assert co.update_details["fallback_reason"] == "appliance_offline"
    stamp = (datetime.now(timezone.utc) - timedelta(minutes=2)).isoformat()
    events.handle_message(TOPIC, dev.mac_address, packet(stamp=stamp))
    await asyncio.sleep(0)
    co.async_request_refresh.assert_not_awaited()
    events.handle_message(TOPIC, dev.mac_address, packet())
    await asyncio.sleep(0)
    co.async_request_refresh.assert_awaited_once()
    assert str(dev.get("machMode")) == "0"
    await co.async_refresh()
    assert co.update_interval.total_seconds() == 60
    api.async_get_context.return_value = context(machMode=1, remainingTimeMM=0)
    # Keep the existing quick confirmation after a wake hint.
    await co.async_refresh()
    assert co.update_interval.total_seconds() == 15
    await co.async_refresh()
    assert co.update_interval.total_seconds() == 1800
    api.async_get_context.return_value = context(machMode=0)
    await co.async_refresh()
    assert co.update_interval.total_seconds() == 60
    events.close()


@pytest.mark.asyncio
async def test_presence_loss_and_broker_fallback():
    dev, co, api, events = await running(mode=1)
    api.async_get_context.return_value = dict(context(machMode=1), lastConnEvent={"category": "DISCONNECTED"})
    for delay in (60, 120, 300):
        await co.async_refresh()
        assert co.update_interval.total_seconds() == delay
    events.handle_message(PRESENCE, dev.mac_address, b"{}")
    await asyncio.sleep(0)
    co.async_request_refresh.assert_awaited_once()
    co.primary.link(False)
    await asyncio.sleep(0)
    for _ in range(4):
        await co.async_refresh()
        assert co.update_interval.total_seconds() == 60
    events.close()
