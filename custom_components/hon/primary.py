"""Per-appliance health and conservative MQTT countdown updates."""
import json
import math
import re
from dataclasses import dataclass
from datetime import datetime

from homeassistant.core import callback

ACTIVE_CHECK = 600
IDLE_CHECK = 1800
OFFLINE_CHECKS = (60, 120, 300)
HOLD_CHECK = 120
CONFIRM_AT = (15, 30, 60, 120)
FRESH_SECONDS = 30
# A fresh tick covers one displayed minute. Leave time for the cloud to catch
# up before the next expected tick, without deferring a repeated revision.
TICK_LIFETIME = 60
RECHECK_AT = 50
WASHER_TIMEOUT = 60
DRYER_TIMEOUT = 150
COUNTDOWN = "remainingTimeMM"
# These have been observed changing during cycles. They prove delivery only.
TELEMETRY = {"motS", "apsFreq", "ntcD", "ntcW", "dryLevelMgmt", COUNTDOWN}


def _number(value):
    if isinstance(value, (int, str)) and re.fullmatch(r"[0-9]{1,5}", str(value)):
        return int(value)
    return None


@dataclass(frozen=True, slots=True)
class Status:
    """Untrusted fields are transient. Only fixed outcome names enter diagnostics."""

    fields: dict
    stamp: datetime | None = None
    delay_ms: int | None = None
    error: str | None = None


def read_status(payload, device, now):
    """Decode once for both change hints and direct countdown updates."""
    try:
        data = json.loads(payload)
        if not isinstance(data, dict):
            return Status({}, error="invalid")
        if device is not None and (
                data.get("macAddress", device.mac_address) != device.mac_address
                or data.get("applianceTypeName", device.appliance_type) != device.appliance_type):
            return Status({}, error="wrong_device")
        fields = {}
        for item in data["parameters"]:
            name = item["parName"]
            if not isinstance(name, str) or name in fields:
                return Status({}, error="invalid")
            fields[name] = (item.get("parOldVal"), item["parNewVal"])
        if not fields:
            return Status({}, error="invalid")
    except (TypeError, ValueError, AttributeError, KeyError, RecursionError):
        return Status({}, error="invalid")
    try:
        stamp = datetime.fromisoformat(data["timestamp"])
        delay = (now - stamp).total_seconds()
    except (TypeError, ValueError, KeyError, OverflowError):
        # Some models omit timestamps. They can only request cloud verification.
        return Status(fields, error="undated")
    error = "delayed" if delay > FRESH_SECONDS else "future" if delay < -5 else None
    return Status(fields, stamp, round(delay * 1000), error)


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
        self._expected = None
        self._idle = False
        self._closed = False
        self._ever_connected = False
        self._reason = "waiting_for_connection"
        self._offline_reads = 0

    @property
    def pending_confirmation(self):
        if self._expected is None:
            return None
        return "start" if self._expected[0] == "2" else "finish"

    @callback
    def expect_mode(self, mode):
        """Repeated hints must not restart the verification window."""
        if self._closed:
            return
        if mode not in {"2", "7"}:
            self._expected = None
        elif self._expected is None or self._expected[0] != mode:
            self._expected = (mode, self.coordinator.hass.loop.time())

    def _confirmation_delay(self, mode):
        if self._expected is not None:
            expected, since = self._expected
            if mode != expected:
                elapsed = self.coordinator.hass.loop.time() - since
                for offset in CONFIRM_AT:
                    if elapsed < offset:
                        return math.ceil(offset - elapsed)
            self._expected = None
        return None

    @callback
    def start_accepted(self):
        """The caller must request a read after this, never replay the command."""
        if not self._closed:
            self.expect_mode("2")
            self.invalidate(reason="verifying_change")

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
        if reason != "appliance_offline":
            self._offline_reads = 0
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
        self._expected = None
        self.connected = False
        self.invalidate(reason="closed")
        self.coordinator.reset_hold()

    @callback
    def _silent(self):
        self.invalidate(reason="stream_silent")
        self.coordinator.async_update_listeners()
        self._request()

    @callback
    def reconcile_countdown(self, revision, started):
        """Check an exact rollback once before accepting a cloud time revision."""
        if not self._delta or revision != self.revision:
            return None
        stamp, code, phase, old, new = self._delta
        self._delta = None
        dev = self.coordinator.device
        if (self.connected and str(dev.get("machMode")) == "2"
                and dev.get("attributes.lastConnEvent.category") != "DISCONNECTED"
                and code == dev.get("prCode") and phase == dev.get("prPhase")
                and dev.getInt(COUNTDOWN) == old
                and (started - stamp).total_seconds() <= TICK_LIFETIME):
            dev.attributes["parameters"][COUNTDOWN] = str(new)
            age = max(0, (self.coordinator.last_success - stamp).total_seconds())
            return max(15, math.ceil(RECHECK_AT - age))
        return None

    @callback
    def verified_interval(self, revision, started, fallback):
        """Select the next full read only after a successful cloud snapshot."""
        dev = self.coordinator.device
        mode = str(dev.get("machMode"))
        tracker = self.coordinator.cycle_tracker
        if revision != self.revision:
            return fallback
        if self._expected and mode == self._expected[0]:
            self._follow_up = False
        delay = self._confirmation_delay(mode)
        if not self.connected:
            return min(fallback, delay) if delay else fallback
        reason = None
        if mode == "0" or dev.get("attributes.lastConnEvent.category") == "DISCONNECTED":
            reason = "appliance_offline"
        elif mode not in {"1", "2", "7"}:
            reason = "mode_requires_polling"
        elif tracker and tracker.confirming(dev):
            reason = "confirming_start"
        elif tracker and tracker.record(dev).get("fault"):
            reason = "fault_active"
        elif tracker and tracker.record(dev).get("reminder"):
            reason = "reminder_pending"
        if reason:
            self.invalidate(reason=reason)
            # Only slow down confirmed offline laundry with a functioning
            # MQTT subscription. Keep the normal limits for ongoing work.
            if (reason == "appliance_offline" and mode in {"0", "1", "7"}
                    and not delay and not (tracker and (
                        tracker.confirming(dev) or tracker.record(dev).get("fault")
                        or tracker.record(dev).get("reminder")))):
                self._offline_reads = min(len(OFFLINE_CHECKS), self._offline_reads + 1)
                return OFFLINE_CHECKS[self._offline_reads - 1]
            self._offline_reads = 0
            return min(fallback, delay) if delay else fallback
        self._offline_reads = 0
        if self._reason != "stream_silent":
            self._reason = "waiting_for_telemetry"
        self._watermark = max(started, self._watermark or started)
        self.synced = True
        self._idle = mode in {"1", "7"}
        if self._idle:
            self._cancel_timer()
        # A heartbeat cannot confirm or cancel a pending lifecycle change.
        interval = fallback
        if self._idle:
            interval = IDLE_CHECK
        elif self.coordinator.final_processing:
            interval = HOLD_CHECK
        elif self._timer is not None:
            interval = ACTIVE_CHECK
        if self._follow_up:
            self._follow_up = False
            interval = min(interval, 15)
        return min(interval, delay) if delay else interval

    @callback
    def receive(self, sample, changed):
        """Classify the message. Only trusted deltas can change a timer directly."""
        coord = self.coordinator
        dev = coord.device
        if sample.error:
            return sample.error
        stamp, fields = sample.stamp, sample.fields
        if self._watermark and stamp <= self._watermark:
            return "out_of_order"
        if "machMode" in fields:
            old_mode, new_mode = fields["machMode"]
            mode = str(new_mode)
            if mode in {"0", "1", "2", "3", "4", "5", "6", "7", "9"}:
                if mode != str(dev.get("machMode")):
                    self.expect_mode(mode)
                elif old_mode is not None and str(old_mode) != mode and self._expected:
                    self.expect_mode(None)
        if changed:
            self._watermark = stamp
            return "verify_change"
        if self._offline_reads and any(
                key in TELEMETRY and _number(new) is not None and old != new
                for key, (old, new) in fields.items()):
            self._watermark = stamp
            return "verify_wake"
        if (not self.connected or not self.synced or not coord.last_update_success
                or coord.data is False or coord.failed_polls):
            return "unsynced"
        observed = {key: (_number(old), _number(new)) for key, (old, new) in fields.items()
                    if key in TELEMETRY}
        if not observed:
            return "ignored"
        if any(old is None or new is None or old == new for old, new in observed.values()):
            return "invalid_telemetry"
        self._watermark = stamp
        if self._idle:
            if COUNTDOWN in observed and observed[COUNTDOWN][1] > 0:
                self.expect_mode("2")
                return "verify_countdown"
            return "ignored"
        if str(dev.get("machMode")) != "2":
            return "ignored"
        tick = False
        if COUNTDOWN in observed:
            old, new = observed[COUNTDOWN]
            current = dev.getInt(COUNTDOWN)
            if new != current:
                if new == 0:
                    self.expect_mode("7")
                    return "verify_countdown"
                if old - new != 1:
                    return "verify_countdown"
                if old != current:
                    # A regular tick that does not match the cloud needs one
                    # immediate check. Let normal fallback polling handle lag.
                    return "verify_drift"
                dev.attributes["parameters"][COUNTDOWN] = str(new)
                self._delta = (stamp, dev.get("prCode"), dev.get("prPhase"), old, new)
                tick = True
        first = self._timer is None
        self._cancel_timer()
        timeout = WASHER_TIMEOUT if dev.appliance_type == "WM" else DRYER_TIMEOUT
        self._timer = coord.hass.loop.call_later(timeout, self._silent)
        if first or tick:
            coord.observe_countdown(verified=False)
        return "countdown" if tick else "telemetry"
