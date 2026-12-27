"""Record verified laundry transitions across Home Assistant restarts."""
import asyncio
import logging
import re
import time
from uuid import uuid4

from homeassistant.core import CoreState, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers.start import async_at_started
from homeassistant.helpers.storage import Store

from .const import CONF_REMINDERS, DOMAIN

_LOGGER = logging.getLogger(__name__)
LAUNDRY = {"WM", "WD", "TD"}
RECOVERY_WINDOW = 2 * 3600
CHECKPOINT_INTERVAL = 300
HISTORY_LIMIT = 10
REMINDER_DELAY = 15 * 60
RESTART_CONFIRMATION = 180


def cycle_store(hass, entry):
    return Store(hass, 1, f"{DOMAIN}.cycles.{entry.entry_id}", private=True, atomic_writes=True)


def _fault(value):
    """Keep the distinction between a missing sample and a confirmed clear."""
    if value is None:
        return None
    code = str(value).strip().upper()
    if code in {"OK", "NORMAL", "FALSE", "NO_ERROR"} or re.fullmatch("0+", code):
        return ""
    if code in {"NONE", "NULL", "UNKNOWN", "UNAVAILABLE", "N/A", "NA", "TRUE"}:
        return None
    return code if re.fullmatch("[A-Z0-9][A-Z0-9_-]{0,31}", code) else None


class CycleTracker:
    """A single writer for the independent appliance records of one account."""

    def __init__(self, hass, entry):
        self.hass = hass
        self.entry = entry
        self.store = cycle_store(hass, entry)
        self.records = {}
        self._lock = asyncio.Lock()
        self._dirty = False
        self._disconnected = set()
        # Never infer a start across a restart from a stored checkpoint.
        self._last_ready = {}
        self._candidates = {}
        self._candidate_minutes = {}
        self.reminders = entry.options.get(CONF_REMINDERS, False) is True

    async def load(self):
        try:
            saved = await self.store.async_load()
        except (OSError, HomeAssistantError, ValueError):
            _LOGGER.warning("Could not restore hOn cycles, starting with current readings")
            return
        if isinstance(saved, dict):
            self.records = {key: value for key, value in saved.items() if isinstance(value, dict)}

    def record(self, device):
        return self.records.get(device.mac_address, {})

    def confirming(self, device):
        return device.mac_address in self._candidates

    def _confirm_run(self, device, old, program, now):
        """Confirm a brief return to Running after Finished against another poll."""
        key = device.mac_address
        history = old.get("history", [])
        if old.get("mode") != "7" or not history:
            return True
        last = history[0]
        changed = program and last.get("code") and program != last["code"]
        if changed or now - last["finished"] > RESTART_CONFIRMATION:
            return True
        remaining = device.getInt("remainingTimeMM")
        first = self._candidates.setdefault(key, now)
        initial = self._candidate_minutes.setdefault(key, remaining)
        if now - first < 10:
            return False
        # Two copies of the last running snapshot can arrive after Finished.
        # Wait for progress or a fresh timer on appliances with a countdown.
        # Mode-only models retain the two-sample confirmation.
        if remaining is None:
            return initial is None
        return remaining > 0 and remaining != initial

    def _clear_candidate(self, key):
        self._candidates.pop(key, None)
        self._candidate_minutes.pop(key, None)

    async def observe(self, device, *, recovery=False):
        """Only verified snapshots can complete a cycle or raise a reminder."""
        mode = str(device.get("machMode"))
        key = device.mac_address
        if mode == "0" or device.get("attributes.lastConnEvent.category") == "DISCONNECTED":
            self._disconnected.add(key)
            self._clear_candidate(key)
            return False
        if mode not in {"1", "2", "3", "4", "5", "6", "7", "9"}:
            self._disconnected.add(key)
            self._clear_candidate(key)
            return False
        recovery = recovery or key in self._disconnected
        self._disconnected.discard(key)
        async with self._lock:
            now = time.time()
            before = self.records.get(key, {})
            seen = before.get("seen")
            recent = isinstance(seen, (int, float)) and 0 <= now - seen <= RECOVERY_WINDOW
            old = before if recent else {}
            previous = old.get("mode")
            cycle = old.get("cycle_id")
            started = old.get("started")
            estimated = old.get("start_estimated", False)
            ready_at = self._last_ready.pop(key, None)
            if mode in {"1", "4", "5"}:
                self._last_ready[key] = now
            program = str(device.get("prCode") or "").strip()
            if program.upper() in {"0", "NULL", "N/A", "NONE", "UNKNOWN", "UNAVAILABLE"}:
                program = ""
            history = before.get("history", [])
            faults = before.get("faults", [])
            reminder = old.get("reminder") if self.reminders and not recovery else None
            door_closed = device.get_bool("doorStatus") is False
            if mode != "7" or not door_closed:
                reminder = None
            suspect = mode == "2" and not self._confirm_run(device, old, program, now)
            if suspect:
                # Preserve the public mode across one stale snapshot, including for state listeners.
                device.attributes["parameters"]["machMode"] = "7"
                mode = "7"
            else:
                self._clear_candidate(key)

            events = []
            finished = False
            label = old.get("label")
            verify_program = recovery or old.get("verify_program", False)
            mismatch = bool(verify_program and program and old.get("program") and program != old["program"])
            if cycle and mismatch and mode in {"2", "3", "9"}:
                # A different programme was already underway when readings resumed.
                # Its start time and the previous cycle's outcome are both unknown.
                cycle = uuid4().hex
                started = None
                estimated = False
                label = device.getProgramName() or program
            if mode == "2":
                if not cycle:
                    cycle = uuid4().hex
                    if previous in {"1", "4", "5", "7"} and not recovery:
                        started = now
                        events.append(("hon_cycle_started", cycle, None))
                    elif (recovery and previous in {"1", "4", "5"} and ready_at is not None
                          and 0 <= now - ready_at <= RESTART_CONFIRMATION):
                        # Use the first verified running sample as an upper bound.
                        # A recovery must not emit a delayed start announcement.
                        started = now
                        estimated = True
                label = device.getProgramName() or label
            elif mode == "7":
                if cycle and previous in {"2", "3", "9"} and not mismatch:
                    finished = True
                    events.append(("hon_cycle_finished", cycle, None))
                    history = [{
                        "id": cycle, "code": old.get("program") or program,
                        "programme": label or old.get("program") or program or None,
                        "start_estimated": estimated,
                        "started": started, "finished": now, "recovered": recovery,
                        "minutes": max(0, round((now - started) / 60)) if started else None,
                    }, *history[:HISTORY_LIMIT - 1]]
                    if self.reminders and door_closed and not recovery:
                        reminder = {"id": cycle, "due": now + REMINDER_DELAY}
                cycle = None
            elif mode not in {"3", "9"}:
                cycle = None

            fault = _fault(device.get("errors", device.get("error")))
            if fault is None:
                fault = old.get("fault")
            elif fault and previous and fault != old.get("fault"):
                faults = [{"code": fault, "at": now}, *faults[:HISTORY_LIMIT - 1]]
                events.append(("hon_fault_detected", cycle or old.get("cycle_id"), fault))
            if fault:
                reminder = None
            if reminder and now >= reminder["due"]:
                if now - reminder["due"] < 180:
                    events.append(("hon_unload_reminder", reminder["id"], None))
                reminder = None

            state = {"mode": mode, "cycle_id": cycle, "fault": fault,
                     "program": (program or old.get("program")) if cycle else None,
                     "verify_program": bool(cycle and verify_program and not program),
                     "start_estimated": bool(cycle and estimated),
                     "started": started if cycle else None, "label": label if cycle else None,
                     "history": history, "faults": faults, "reminder": reminder}
            checkpoint = CHECKPOINT_INTERVAL if cycle else 3600
            if not recent or now - seen >= checkpoint or any(state[k] != before.get(k) for k in state):
                self.records[key] = {**state, "seen": now}
                self._dirty = True
            if self._dirty:
                try:
                    await self.store.async_save(dict(self.records))
                    self._dirty = False
                except (OSError, HomeAssistantError):
                    _LOGGER.warning("Unable to save hOn cycle state, will retry on next poll")
            for name, cycle_id, error in events:
                self._publish(device, name, cycle_id, recovery, error)
            return finished

    def _publish(self, device, name, cycle_id, recovery, error):
        data = {"appliance_type": device.appliance_type, "cycle_id": cycle_id,
                "recovered": recovery, "config_entry_id": self.entry.entry_id}
        if error:
            data["error_code"] = error

        @callback
        def fire(hass):
            registry = dr.async_get(hass)
            for item in dr.async_entries_for_config_entry(registry, self.entry.entry_id):
                if any(ident[:2] == (DOMAIN, device.mac_address) for ident in item.identifiers):
                    data["device_id"] = item.id
                    break
            hass.bus.async_fire(name, data)

        if self.hass.state is CoreState.running:
            fire(self.hass)
        else:
            self.entry.async_on_unload(async_at_started(self.hass, fire))
