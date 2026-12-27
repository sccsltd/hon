"""Per-appliance health and conservative MQTT countdown updates."""
import json
import re
from datetime import datetime

from homeassistant.core import callback

ACTIVE_CHECK = 600
IDLE_CHECK = 1800
WASHER_TIMEOUT = 60
DRYER_TIMEOUT = 150
COUNTDOWN = "remainingTimeMM"
# These have been observed changing during cycles. They prove delivery only.
TELEMETRY = {"motS", "apsFreq", "ntcD", "ntcW", "dryLevelMgmt", COUNTDOWN}


def _number(value):
    if isinstance(value, (int, str)) and re.fullmatch(r"[0-9]{1,5}", str(value)):
        return int(value)
    return None


def _reading(payload, device, now):
    """Reject ambiguous or stale deltas. Only the appliance's topic is subscribed."""
    try:
        data = json.loads(payload)
        if (not isinstance(data, dict)
                or data.get("macAddress", device.mac_address) != device.mac_address
                or data.get("applianceTypeName", device.appliance_type) != device.appliance_type):
            return None
        stamp = datetime.fromisoformat(data["timestamp"])
        if stamp.tzinfo is None or not -5 <= (now - stamp).total_seconds() <= 30:
            return None
        fields = {}
        for item in data["parameters"]:
            name = item["parName"]
            if not isinstance(name, str) or name in fields:
                return None
            fields[name] = (item.get("parOldVal"), item["parNewVal"])
        return stamp, fields
    except (TypeError, ValueError, AttributeError, KeyError, OverflowError, RecursionError):
        return None


class PrimaryUpdates:
    """A healthy broker is shared, but each running appliance must prove delivery."""

    def __init__(self, coordinator):
        self.coordinator = coordinator
        self.connected = False
        self.synced = False
        self.revision = 0
        self._timer = None
        self._watermark = None
        self._delta = None
        self._follow_up = False
        self._idle = False
        self._closed = False
        self._ever_connected = False
        self._reason = "waiting_for_connection"

    @property
    def reason(self):
        return None if self.source == "mqtt" else self._reason

    @property
    def source(self):
        if not self.connected:
            return "reconnecting" if self._ever_connected and not self._closed else "polling"
        if self.synced and (self._idle or self._timer is not None):
            return "mqtt"
        return "polling"

    @callback
    def _cancel_timer(self):
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    @callback
    def invalidate(self, *, follow_up=False, reason="verifying_change"):
        """Reads already in flight cannot validate a subsequent change."""
        self._reason = reason
        self.revision += 1
        self.synced = self._idle = False
        self._delta = None
        self._follow_up |= follow_up
        self._cancel_timer()

    @callback
    def link(self, connected):
        if self._closed or self.connected == connected:
            return
        self.connected = connected
        self._ever_connected |= connected
        self.invalidate(reason="synchronizing" if connected else "broker_disconnected")
        if not connected:
            self.coordinator.reset_hold()
        self.coordinator.async_update_listeners()
        self._request()

    @callback
    def _request(self):
        self.coordinator.hass.async_create_task(self.coordinator.async_request_refresh())

    @callback
    def close(self):
        self._closed = True
        self.connected = False
        self.invalidate(reason="closed")
        self.coordinator.reset_hold()

    @callback
    def _silent(self):
        self.invalidate(reason="stream_silent")
        self.coordinator.async_update_listeners()
        self._request()

    @callback
    def verified_interval(self, revision, started, fallback):
        """Select the next full read only after a successful cloud snapshot."""
        dev = self.coordinator.device
        mode = str(dev.get("machMode"))
        tracker = self.coordinator.cycle_tracker
        if not self.connected or revision != self.revision:
            return fallback
        reason = None
        if mode == "0" or dev.get("attributes.lastConnEvent.category") == "DISCONNECTED":
            reason = "appliance_offline"
        elif mode not in {"1", "2", "7"}:
            reason = "mode_requires_polling"
        elif tracker and tracker.confirming(dev):
            reason = "confirming_start"
        elif tracker and tracker.record(dev).get("reminder"):
            reason = "reminder_pending"
        if reason:
            self.invalidate(reason=reason)
            return fallback
        if self._reason != "stream_silent":
            self._reason = "waiting_for_telemetry"
        # A slow full read can return the old minute after a newer MQTT tick.
        # Only reconcile an exact match on the same running programme.
        if self._delta:
            stamp, code, old, new = self._delta
            if (stamp > started and mode == "2" and code == dev.get("prCode")
                    and dev.getInt(COUNTDOWN) == old):
                dev.attributes["parameters"][COUNTDOWN] = str(new)
            self._delta = None
        self._watermark = max(started, self._watermark or started)
        self.synced = True
        self._idle = mode in {"1", "7"}
        if self._idle:
            self._cancel_timer()
        if self._follow_up:
            # A change notification can precede the cloud snapshot. Check again
            # before entering a long interval even if the first reply looked idle.
            self._follow_up = False
            return min(15, fallback)
        if self._idle:
            return IDLE_CHECK
        return ACTIVE_CHECK if self._timer is not None else fallback

    @callback
    def receive(self, payload, now):
        """Return True when a full read is needed. Never infer a lifecycle change."""
        coord = self.coordinator
        dev = coord.device
        if (not self.connected or not self.synced or not coord.last_update_success
                or coord.data is False or coord.failed_polls):
            return False
        sample = _reading(payload, dev, now)
        if not sample:
            return False
        stamp, fields = sample
        if self._watermark and stamp <= self._watermark:
            return False
        observed = {key: (_number(old), _number(new)) for key, (old, new) in fields.items()
                    if key in TELEMETRY}
        if not observed or any(old is None or new is None or old == new
                               for old, new in observed.values()):
            return False
        self._watermark = stamp
        if self._idle:
            # Detect a missed start from an active countdown, even without machMode.
            return COUNTDOWN in observed and observed[COUNTDOWN][1] > 0
        if str(dev.get("machMode")) != "2":
            return False
        changed = False
        if COUNTDOWN in observed:
            old, new = observed[COUNTDOWN]
            current = dev.getInt(COUNTDOWN)
            if new != current:
                if old != current or old - new != 1 or new < 1:
                    return True
                # Publish the one measured delta without resetting the full-read
                # deadline, the cloud success timestamp or the command debounce.
                dev.attributes["parameters"][COUNTDOWN] = str(new)
                self._delta = (stamp, dev.get("prCode"), old, new)
                changed = True
        first = self._timer is None
        self._cancel_timer()
        timeout = WASHER_TIMEOUT if dev.appliance_type == "WM" else DRYER_TIMEOUT
        self._timer = coord.hass.loop.call_later(timeout, self._silent)
        if first or changed:
            coord.observe_countdown(verified=False)
            coord.async_update_listeners()
        return False
