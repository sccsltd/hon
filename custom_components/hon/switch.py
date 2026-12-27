import logging
from dataclasses import dataclass
from typing import Any


from . import _verify_control
from .const import DOMAIN
from homeassistant.const import EntityCategory
from .device import HonDevice, STICKY_PARAMETERS
from .parameter import HonParameterRange
from .base import HonBaseCoordinator, HonBaseSwitchEntity


from homeassistant.core import callback
from homeassistant.const import STATE_ON, STATE_OFF
from homeassistant.helpers.restore_state import RestoreEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.components.switch import SwitchEntityDescription, SwitchEntity

_LOGGER = logging.getLogger(__name__)

@dataclass(frozen=True)
class HonControlSwitchEntityDescription(SwitchEntityDescription):
    turn_on_key: str = ""
    turn_off_key: str = ""


@dataclass(frozen=True)
class HonSwitchEntityDescription(SwitchEntityDescription):
    pass



async def async_setup_entry(hass, entry: ConfigEntry, async_add_entities) -> None:

    hon = hass.data[DOMAIN][entry.unique_id]

    appliances = []
    for appliance in hon.appliances:
        coordinator = await hon.async_get_coordinator(appliance)
        if realtime := getattr(hon, "realtime", None):
            if capture := realtime.capture_for(coordinator.device.mac_address):
                appliances.append(HonCaptureSwitch(coordinator.device, capture))

        def add_controls(coord=coordinator, item=appliance):
            async_add_entities(_controls(hass, coord, entry, item))

        coordinator.device.on_commands_ready(add_controls)
        appliances.extend(_controls(hass, coordinator, entry, appliance))
    async_add_entities(appliances)


def _controls(hass, coordinator, entry, appliance):
    appliances = []
    device = coordinator.device

    if (("settings" in device.commands)
        and (device.get("silentSleepStatus", "N/A") != "N/A")):

        description = HonSwitchEntityDescription(
            key="silentSleepStatus",
            name="Sleep Mode",
            icon="mdi:bed",
            translation_key="sleep_mode",
        )
        appliances.extend([HonSwitchEntity(hass, coordinator, entry, appliance, description)])

    if (("settings" in device.commands)
        and (device.get("screenDisplayStatus", "N/A") != "N/A")):

        description = HonSwitchEntityDescription(
            key="screenDisplayStatus",
            name="Screen Display",
            icon="mdi:monitor-small",
            translation_key="screen_display_status",
        )
        appliances.extend([HonSwitchEntity(hass, coordinator, entry, appliance, description)])


    if (("settings" in device.commands)
        and (device.get("muteStatus", "N/A") != "N/A")):

        description = HonSwitchEntityDescription(
            key="muteStatus",
            name="Silent Mode",
            icon="mdi:volume-off",
            translation_key="silent_mode",
        )
        appliances.extend([HonSwitchEntity(hass, coordinator, entry, appliance, description)])


    if (("settings" in device.commands)
        and (device.get("echoStatus", "N/A") != "N/A")):

        description = HonSwitchEntityDescription(
            key="echoStatus",
            name="Echo",
            icon="mdi:account-voice",
            translation_key="echo_status"
        )
        appliances.extend([HonSwitchEntity(hass, coordinator, entry, appliance, description, True)])


    if (("settings" in device.commands)
        and (device.get("rapidMode", "N/A") != "N/A")):

        description = HonSwitchEntityDescription(
            key="rapidMode",
            name="Rapid Mode",
            icon="mdi:car-turbocharger",
            translation_key="rapid_mode",
        )
        appliances.extend([HonSwitchEntity(hass, coordinator, entry, appliance, description)])


    if (("settings" in device.commands)
        and (device.get("10degreeHeatingStatus", "N/A") != "N/A")):

        description = HonSwitchEntityDescription(
            key="10degreeHeatingStatus",
            name="10° Heating",
            icon="mdi:heat-wave",
            translation_key="10_degree_heating",
        )
        appliances.extend([HonSwitchEntity(hass, coordinator, entry, appliance, description)])


    if (("settings" in device.commands)
        and (device.get("ecoMode", "N/A") != "N/A")):

        description = HonSwitchEntityDescription(
            key="ecoMode",
            name="Eco Mode",
            icon="mdi:sprout",
            translation_key="eco_mode",
        )
        appliances.extend([HonSwitchEntity(hass, coordinator, entry, appliance, description)])

    if (("settings" in device.commands)
        and (device.get("turboMode", "N/A") != "N/A")):

        description = HonSwitchEntityDescription(
            key="turboMode",
            name="Turbo Mode",
            icon="mdi:rocket-launch",
            translation_key="turbo_mode",
        )
        appliances.extend([HonSwitchEntity(hass, coordinator, entry, appliance, description)])

    if (("settings" in device.commands)
        and (device.get("healthMode", "N/A") != "N/A")):

        description = HonSwitchEntityDescription(
            key="healthMode",
            name="Health Mode",
            icon="mdi:heart",
            translation_key="health_mode",
        )
        appliances.extend([HonSwitchEntity(hass, coordinator, entry, appliance, description)])

    if (("settings" in device.commands)
        and (device.get("lightStatus", "N/A") != "N/A")):

        description = HonSwitchEntityDescription(
            key="lightStatus",
            name="Light",
            icon="mdi:lightbulb",
            translation_key="light_status",
        )
        appliances.extend([HonSwitchEntity(hass, coordinator, entry, appliance, description)])
    return appliances





class HonSwitchEntity(HonBaseSwitchEntity, RestoreEntity):
    entity_description: HonSwitchEntityDescription

    def __init__(self, hass, coordinator, entry, appliance, entity_description, invert = False) -> None:
        super().__init__(coordinator, appliance, entity_description)
        self.invert = invert

    async def async_added_to_hass(self) -> None:
        await super().async_added_to_hass()
        # The cloud reports an unreliable value for some parameters (e.g. echoStatus,
        # issue #268). Restore the last state chosen in Home Assistant so it survives
        # a restart and is sent with the next command, instead of the cloud value.
        if self.entity_description.key not in STICKY_PARAMETERS:
            return
        last_state = await self.async_get_last_state()
        if last_state is None or last_state.state not in (STATE_ON, STATE_OFF):
            return
        self._device.set_sticky(self.entity_description.key,
                                self._target_value(last_state.state == STATE_ON))
        self._attr_is_on = self.is_on
        self.async_write_ha_state()

    def _setting_key(self) -> str:
        return f"settings.{self.entity_description.key}"

    def _setting(self):
        return self._device.settings.get(self._setting_key())

    def _target_value(self, turn_on: bool) -> str:
        value = "1" if turn_on else "0"
        if self.invert:
            value = "0" if turn_on else "1"
        return value

    @property
    def is_on(self) -> bool | None:
        """Return True if entity is on."""
        state = self._device.get_bool(self.entity_description.key)
        return not state if self.invert and state is not None else state

    async def _set_state(self, turn_on):
        if self.coordinator.primary is not None:
            await _verify_control(self._device)
        key = self.entity_description.key
        value = self._target_value(turn_on)
        setting = self._setting()
        if setting is None or key == "lightStatus":
            await self.coordinator.async_set({key: value})
        else:
            if isinstance(setting, HonParameterRange):
                value = str(setting.max if value == "1" else setting.min)
            await self._device.settings_command({key: value}).send()
        self._device.set(key, value)
        self.async_write_ha_state()
        self.coordinator.async_set_updated_data(self._device.attributes)

    async def async_turn_on(self, **kwargs: Any) -> None:
        await self._set_state(True)

    async def async_turn_off(self, **kwargs: Any) -> None:
        await self._set_state(False)

    @property
    def available(self) -> bool:
        """Return True if entity is available."""
        if not super().available or self.coordinator.data is False:
            return False
        if self._device.has("remoteCtrValid") and self._device.get_bool("remoteCtrValid") is not True:
            return False
        if self._device.get("attributes.lastConnEvent.category") == "DISCONNECTED":
            return False

        setting = self._setting()

        if setting is None:
            return self._device.get(self.entity_description.key, None) is not None

        #_LOGGER.warning(setting)
        #if isinstance(setting, HonParameterRange) and len(setting.values) < 2:
        #    return False
        return True

    @callback
    def _handle_coordinator_update(self, update: bool = True) -> None:
        #if( self._key == "screenDisplayStatus" ):
        #    _LOGGER.warning(f"HonSwitchEntity screenDisplayStatus value {self._device.get(self._key)}" )
        #if( self._key == "echoStatus" ):
        #    _LOGGER.warning(f"HonSwitchEntity echoStatus value {self._device.get(self._key)}" )
        self._attr_is_on = self.is_on
        if update:
            self.async_write_ha_state()


class HonCaptureSwitch(SwitchEntity):
    """Control only the in-memory recorder, including during cloud outages."""

    _attr_has_entity_name = True
    _attr_name = "Record MQTT diagnostics"
    _attr_entity_category = EntityCategory.CONFIG
    _attr_should_poll = False
    _attr_icon = "mdi:record-rec"

    def __init__(self, device, capture):
        self._capture = capture
        self._attr_unique_id = f"{device.mac_address}_hon_record_mqtt"
        self._attr_device_info = device.device_info

    async def async_added_to_hass(self):
        await super().async_added_to_hass()
        self._capture.on_change = self.async_write_ha_state

    async def async_will_remove_from_hass(self):
        self._capture.on_change = None
        await super().async_will_remove_from_hass()

    @property
    def is_on(self):
        return self._capture.active

    async def async_turn_on(self, **kwargs):
        self._capture.start()

    async def async_turn_off(self, **kwargs):
        self._capture.stop()
