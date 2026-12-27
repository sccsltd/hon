from homeassistant.helpers.update_coordinator import (
    DataUpdateCoordinator,
    UpdateFailed,
    CoordinatorEntity,
)

from homeassistant.components.binary_sensor import ( BinarySensorEntity )
from homeassistant.components.sensor import ( SensorEntity )
from homeassistant.components.switch import SwitchEntity


from homeassistant.core import callback
from homeassistant.helpers.debounce import Debouncer
import logging
import re
import time

import aiohttp
from homeassistant.exceptions import HomeAssistantError
from datetime import datetime, timedelta, timezone
from .const import CONF_ADAPTIVE, CONF_PRIMARY, CONF_REALTIME, DOMAIN, APPLIANCE_DEFAULT_NAME
from .primary import PrimaryUpdates
from .cycles import LAUNDRY

_LOGGER = logging.getLogger(__name__)

# Cooldown between two refresh requests (e.g. right after a command).
# Home Assistant's default is 10 s, which makes state feedback after a
# command feel very slow. 1.5 s still coalesces bursts of requests while
# giving near-immediate feedback.
REQUEST_REFRESH_COOLDOWN = 1.5
FINAL_MINUTES = {"WM": 1, "TD": 10}
HOLD_SECONDS = 120

class HonBaseCoordinator(DataUpdateCoordinator):
    def __init__(self, hass, hon, appliance, *, config_entry=None):
        """Initialize my coordinator."""
        super().__init__(
            hass,
            _LOGGER,
            name="hOn Device",
            config_entry=config_entry,
            update_interval=timedelta(seconds=60),
            request_refresh_debouncer=Debouncer(
                hass, _LOGGER, cooldown=REQUEST_REFRESH_COOLDOWN, immediate=True
            ),
        )
        self._hon       = hon
        self._device    = None
        self._last_good = None
        self._missed_poll = False
        self.cycle_tracker = None
        self.adaptive = (appliance.get("applianceTypeName") in LAUNDRY and
                         (config_entry is None or config_entry.options.get(CONF_ADAPTIVE, True)))
        self.primary = None
        if (self.adaptive and config_entry is not None
                and config_entry.options.get(CONF_PRIMARY) is True
                and config_entry.options.get(CONF_REALTIME) is True):
            self.primary = PrimaryUpdates(self)
        self.last_success = None
        self.response_ms = None
        self.failed_polls = 0
        self._appliance = appliance
        self._hold_key = self._hold_since = self._hold_timer = None
        self.final_processing = False
        self._cloud_reads = 0
        self._nominal_reads = 0.0
        self._last_read_at = self._baseline_seconds = None

        try:
            self._mac           = appliance["macAddress"]
            self._type_name     = appliance["applianceTypeName"]
            self._type_id       = appliance["applianceTypeId"]
            self._name          = appliance.get("nickName", APPLIANCE_DEFAULT_NAME.get(str(self._type_id), "Device ID: " + str(self._type_id)))
            self._brand         = appliance["brand"]
            self._model         = appliance["modelName"]
            self._fw_version    = appliance["fwVersion"]
        except:
            _LOGGER.warning("Invalid hOn appliance metadata")


    @property
    def update_source(self):
        return self.primary.source if self.primary else "polling"

    def _elapsed_polls(self, now):
        if self._last_read_at is None or not self._baseline_seconds:
            return 0
        # Do not credit event-loop stalls or overdue fallback polls to MQTT.
        elapsed = min(max(0, now - self._last_read_at), self.update_interval.total_seconds())
        return elapsed / self._baseline_seconds

    @property
    def update_details(self):
        nominal = self._nominal_reads + self._elapsed_polls(self.hass.loop.time())
        saved = max(0, int(nominal) - max(0, self._cloud_reads - 1))
        return {
            "cloud_reads": self._cloud_reads,
            "estimated_polls_saved": saved if self.primary else 0,
            "fallback_reason": self.primary.reason if self.primary else "primary_disabled",
            "pending_confirmation": self.primary.pending_confirmation if self.primary else None,
        }

    @callback
    def reset_hold(self):
        if self._hold_timer is not None:
            self._hold_timer.cancel()
        self._hold_key = self._hold_since = self._hold_timer = None
        self.final_processing = False

    @callback
    def _verify_hold(self):
        self._hold_timer = None
        self.hass.async_create_task(self.async_request_refresh())

    @callback
    def observe_countdown(self, *, verified):
        """Only a fresh cloud reading can confirm prolonged final processing."""
        dev = self.device
        target = FINAL_MINUTES.get(dev.appliance_type)
        if (target is None or str(dev.get("machMode")) != "2"
                or dev.getInt("remainingTimeMM") != target
                or dev.get("attributes.lastConnEvent.category") == "DISCONNECTED"):
            self.reset_hold()
            return
        record = self.cycle_tracker.record(dev) if self.cycle_tracker else {}
        if record.get("fault"):
            self.reset_hold()
            return
        key = (record.get("cycle_id"), dev.get("prCode"), dev.get("prPhase"))
        now = self.hass.loop.time()
        if key != self._hold_key:
            self.reset_hold()
            self._hold_key, self._hold_since = key, now
        left = HOLD_SECONDS - (now - self._hold_since)
        if verified and left <= 0:
            self.final_processing = True
            if self._hold_timer is not None:
                self._hold_timer.cancel()
                self._hold_timer = None
        elif (left > 0 and self._hold_timer is None and self.primary
              and self.primary.source == "mqtt"):
            # Healthy MQTT can otherwise postpone verification for ten minutes.
            self._hold_timer = self.hass.loop.call_later(left, self._verify_hold)

    async def _async_update_data(self):
        now = self.hass.loop.time()
        self._nominal_reads += self._elapsed_polls(now)
        self._last_read_at = now
        self._cloud_reads += 1
        revision = self.primary.revision if self.primary else None
        requested_at = datetime.now(timezone.utc)
        started = time.monotonic()
        initial = self._last_good is None
        previous = self._device.get("machMode")
        try:
            await self._device.load_context()
        except (UpdateFailed, HomeAssistantError, aiohttp.ClientError, TimeoutError, ValueError) as err:
            if self.primary:
                self.primary.invalidate(reason="cloud_read_failed")
            self.reset_hold()
            self.failed_polls += 1
            if self.adaptive:
                delay = (60, 60, 120, 240, 300)[min(self.failed_polls - 1, 4)]
                self._baseline_seconds = delay
                self.update_interval = timedelta(seconds=delay)
            # Bridge one short cloud interruption without inventing a mode change.
            # False tells the entity listeners to skip this snapshot.
            if (self._last_good is not None and not self._missed_poll
                    and time.monotonic() - self._last_good < 90):
                self._missed_poll = True
                _LOGGER.debug("Keeping last hOn state for one missed poll")
                return False
            raise UpdateFailed("Unable to refresh hOn appliance state") from err
        self._last_good = time.monotonic()
        self.last_success = datetime.now(timezone.utc)
        self.response_ms = round((self._last_good - started) * 1000)
        recovered = self.failed_polls > 0 or str(previous) == "0"
        self.failed_polls = 0
        self._missed_poll = False
        if self.cycle_tracker is not None:
            finished = await self.cycle_tracker.observe(self._device, recovery=initial or recovered)
        else:
            finished = (self._type_name in LAUNDRY and str(previous) in ("2", "3", "9")
                        and str(self._device.get("machMode")) == "7")
        recheck = self.primary.reconcile_countdown(revision, requested_at) if self.primary else None
        if self._type_name in LAUNDRY:
            self.observe_countdown(verified=recheck is None)
        if self.adaptive:
            mode = str(self._device.get("machMode"))
            interval = 60
            if self.cycle_tracker and self.cycle_tracker.confirming(self._device):
                interval = 15
            elif mode in ("2", "9") or (self.cycle_tracker and self.cycle_tracker.record(self._device).get("reminder")):
                interval = 30
            elif mode in ("1", "7"):
                interval = 120
            if self._device.get("attributes.lastConnEvent.category") == "DISCONNECTED":
                interval = 60
            self._baseline_seconds = interval
            if self.primary:
                interval = self.primary.verified_interval(revision, requested_at, interval)
                if recheck is not None:
                    interval = min(interval, recheck)
            self.update_interval = timedelta(seconds=interval)
        await self._device.load_statistics(finished=finished)
        await self._device.discover_commands(retry=True)
        if self.adaptive:
            self.limit_discovery_delay()
        return self._device.attributes

    @callback
    def limit_discovery_delay(self):
        """A long interval for idle state must not postpone recovering controls."""
        retry = self._device.command_retry_seconds
        if retry is not None:
            self.update_interval = min(self.update_interval, timedelta(seconds=retry))

    @property
    def device(self):
        return self._device


    @device.setter
    def device(self, value):
        self._device = value

    async def async_set(self, parameters):
        if not await self._hon.async_set(self._mac, self._type_name, parameters):
            raise HomeAssistantError("hOn rejected the command")
        
    def get(self, key):
        return (self.data or {}).get(key, "")


    @property
    def device_info(self):
        return {
            "identifiers": {
                (DOMAIN, self._mac, self._type_name)
            },
            "name": self._name,
            "manufacturer": self._brand,
            "model": self._model,
            "sw_version": self._fw_version,
        }

class HonBaseBinarySensorEntity(CoordinatorEntity, BinarySensorEntity):
    def __init__(self, coordinator, appliance, key, sensor_name) -> None:
        super().__init__(coordinator)
        self._coordinator   = coordinator
        self._mac           = appliance["macAddress"]
        self._type_id       = appliance["applianceTypeId"]
        self._name          = appliance.get("nickName", APPLIANCE_DEFAULT_NAME.get(str(self._type_id), "Device ID: " + str(self._type_id)))
        self._brand         = appliance["brand"]
        self._model         = appliance["modelName"]
        self._fw_version    = appliance["fwVersion"]
        self._type_name     = appliance["applianceTypeName"]
        self._key           = key
        self._device        = coordinator.device

        #Generate unique ID from key
        key_formatted = re.sub(r'(?<!^)(?=[A-Z])', '_', key).lower()
        if( len(key_formatted) <= 0 ): 
            key_formatted = re.sub(r'(?<!^)(?=[A-Z])', '_', sensor_name).lower()
        self._attr_unique_id = self._mac + "_" + key_formatted
        
        self._attr_name = self._name + " " + sensor_name
        self.coordinator_update()

    @property
    def device_info(self):
        return {
            "identifiers": {
                (DOMAIN, self._mac, self._type_name)
            },
            "name": self._name,
            "manufacturer": self._brand,
            "model": self._model,
            "sw_version": self._fw_version,
        }

    @callback
    def _handle_coordinator_update(self):
        if self._coordinator.data is False and self._coordinator.last_update_success:
            return
        self.coordinator_update()
        self.async_write_ha_state()

    def coordinator_update(self):
        self._attr_is_on = self._device.get_bool(self._key)

class HonBaseSensorEntity(CoordinatorEntity, SensorEntity):
    def __init__(self, coordinator, appliance, key, sensor_name) -> None:
        super().__init__(coordinator)
        self._coordinator   = coordinator
        self._mac           = appliance["macAddress"]
        self._type_id       = appliance["applianceTypeId"]
        self._name          = appliance.get("nickName", APPLIANCE_DEFAULT_NAME.get(str(self._type_id), "Device ID: " + str(self._type_id)))
        self._brand         = appliance["brand"]
        self._model         = appliance["modelName"]
        self._fw_version    = appliance["fwVersion"]
        self._type_name     = appliance["applianceTypeName"]
        self._key           = key
        self._device        = coordinator.device


        #Generate unique ID from key
        key_formatted = re.sub(r'(?<!^)(?=[A-Z])', '_', key).lower()
        if( len(key_formatted) <= 0 ): 
            key_formatted = re.sub(r'(?<!^)(?=[A-Z])', '_', sensor_name).lower()
        self._attr_unique_id = self._mac + "_" + key_formatted
        
        self._attr_name = self._name + " " + sensor_name
        self.coordinator_update()

    @property
    def device_info(self):
        return {
            "identifiers": {
                (DOMAIN, self._mac, self._type_name)
            },
            "name": self._name,
            "manufacturer": self._brand,
            "model": self._model,
            "sw_version": self._fw_version,
        }

    @callback
    def _handle_coordinator_update(self):
        if self._coordinator.data is False and self._coordinator.last_update_success:
            return
        self.coordinator_update()
        self.async_write_ha_state()

    def coordinator_update(self):
        self._attr_native_value = self._device.get(self._key)


        
class HonBaseSwitchEntity(CoordinatorEntity, SwitchEntity):
    def __init__(self, coordinator, appliance, entity_description) -> None:
        super().__init__(coordinator)
        self._coordinator   = coordinator
        self._mac           = appliance["macAddress"]
        self._type_id       = appliance["applianceTypeId"]
        self._name          = appliance.get("nickName", APPLIANCE_DEFAULT_NAME.get(str(self._type_id), "Device ID: " + str(self._type_id)))
        self._brand         = appliance["brand"]
        self._model         = appliance["modelName"]
        self._fw_version    = appliance["fwVersion"]
        self._type_name     = appliance["applianceTypeName"]
        self._key           = entity_description.key
        self._device        = coordinator.device
        self.entity_description = entity_description

        self._attr_icon         = entity_description.icon
        self.translation_key    = entity_description.translation_key

        #Generate unique ID from key
        key_formatted = re.sub(r'(?<!^)(?=[A-Z])', '_', entity_description.key).lower()
        if( len(key_formatted) <= 0 ): 
            key_formatted = re.sub(r'(?<!^)(?=[A-Z])', '_', entity_description.name).lower()
        self._attr_unique_id = self._mac + "_" + key_formatted
        
        self._attr_name = self._name + " " + entity_description.name
        self.coordinator_update()

    @property
    def device_info(self):
        return {
            "identifiers": {
                (DOMAIN, self._mac, self._type_name)
            },
            "name": self._name,
            "manufacturer": self._brand,
            "model": self._model,
            "sw_version": self._fw_version,
        }

    @callback
    def _handle_coordinator_update(self):
        if( self._key == "screenDisplayStatus" ):
            _LOGGER.warning(f"screenDisplayStatus value {self._device.get(self._key)}" )
        if( self._key == "echoStatus" ):
            _LOGGER.warning(f"echoStatus value {self._device.get(self._key)}" )
        if self._coordinator.data is False and self._coordinator.last_update_success:
            return
        self.coordinator_update()
        self.async_write_ha_state()

    def coordinator_update(self):
        self._attr_native_value = self._device.get(self._key)