"""Bounded, opt-in laundry MQTT capture for downloaded diagnostics."""
from collections import deque
import json
import re

from homeassistant.core import callback

CAPTURE_SECONDS = 4 * 3600
MAX_MESSAGES = 1000
MAX_BYTES = 65536
FIELDS = frozenset({
    "machMode", "prPhase", "prCode", "remainingTimeMM", "doorStatus",
    "remoteCtrValid", "onOffStatus", "errors", "error", "dryLevelMgmt",
    "dryFilterStatus", "tumblingStatus", "dryCottonBone", "program3",
    "program3t", "apsFreq", "apsOff", "motS", "ntcD", "ntcW", "chartL",
    "t0R", "unbC", "unbF", "temp40",
})


def _safe_value(name, value):
    if type(value) not in (str, int):
        return None
    pattern = r"E?[0-9]{1,6}" if name in {"error", "errors"} else r"-?[0-9]{1,6}"
    return str(value) if re.fullmatch(pattern, str(value)) else None


def _status(payload):
    if len(payload) > MAX_BYTES:
        return {"skipped": "oversize"}
    try:
        items = json.loads(payload)["parameters"]
    except (ValueError, TypeError, KeyError, RecursionError):
        return {"skipped": "invalid"}
    if not isinstance(items, list):
        return {"skipped": "invalid"}
    changes = {}
    for item in items:
        if not isinstance(item, dict):
            continue
        name = item.get("parName")
        if not isinstance(name, str) or name not in FIELDS:
            continue
        new = _safe_value(name, item.get("parNewVal"))
        if new is not None:
            changes[name] = {"old": _safe_value(name, item.get("parOldVal")), "new": new}
    return {"changes": changes, "omitted": len(items) - len(changes)}


class MessageCapture:
    """One appliance, on the HA event loop. Never store topics or raw packets."""

    def __init__(self, hass):
        self._hass = hass
        self._rows = deque(maxlen=MAX_MESSAGES)
        self._total = 0
        self._timer = None
        self.on_change = None

    @property
    def active(self):
        return self._timer is not None

    @callback
    def start(self):
        if self.active:
            return
        self._rows.clear()
        self._total = 0
        self._timer = self._hass.loop.call_later(CAPTURE_SECONDS, self.stop)
        if self.on_change:
            self.on_change()

    @callback
    def stop(self):
        if self.active:
            self._timer.cancel()
            self._timer = None
            if self.on_change:
                self.on_change()

    @callback
    def clear(self):
        self.stop()
        self._rows.clear()
        self._total = 0

    @callback
    def append(self, now, presence, payload, *, outcome=None, delay_ms=None):
        if not self.active:
            return
        row = {"received": now.isoformat(), "kind": "presence" if presence else "status"}
        if not presence:
            if outcome != "wrong_device":
                row.update(_status(payload))
            if outcome is not None:
                row["outcome"] = outcome
            if delay_ms is not None:
                row["delay_ms"] = delay_ms
        self._rows.append(row)
        self._total += 1

    def export(self):
        if self.active or self._total:
            return {"active": self.active, "total": self._total,
                    "overwritten": self._total - len(self._rows), "messages": list(self._rows)}
        return None
