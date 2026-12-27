import logging
from .const import DOMAIN
from homeassistant.const import EntityCategory
from homeassistant.config_entries import ConfigEntry

from homeassistant.helpers import entity_registry as er
from homeassistant.components.button import ButtonEntity
from homeassistant.helpers.update_coordinator import CoordinatorEntity
from homeassistant.components.persistent_notification import create
#from homeassistant.helpers.template import device_id as get_device_id

_LOGGER = logging.getLogger(__name__)

async def async_setup_entry(hass, entry: ConfigEntry, async_add_entities) -> None:

    hon = hass.data[DOMAIN][entry.unique_id]

    appliances = []
    for appliance in hon.appliances:

        coordinator = await hon.async_get_coordinator(appliance)
        if realtime := getattr(hon, "realtime", None):
            if capture := realtime.capture_for(coordinator.device.mac_address):
                appliances.append(HonClearCaptureButton(coordinator.device, capture))

        def add_controls(coord=coordinator, item=appliance):
            async_add_entities(_controls(hass, coord, entry, item))

        coordinator.device.on_commands_ready(add_controls)
        appliances.extend(_controls(hass, coordinator, entry, appliance))
    async_add_entities(appliances)


def _controls(hass, coordinator, entry, appliance):
    appliances = []
    device = coordinator.device
    if "startProgram" in device.commands and device.commands["startProgram"].get_programs():
        appliances.append(HonBaseButtonEntity(coordinator, appliance))
    if( "settings" in device.commands ):
        appliances.extend([HonBaseSettingsButtonEntity(coordinator, appliance)])
    return appliances




class HonBaseButtonEntity(CoordinatorEntity, ButtonEntity):
    def __init__(self, coordinator, appliance) -> None:
        super().__init__(coordinator)
        self._coordinator   = coordinator
        self._device        = coordinator.device

        self._attr_unique_id = self._device.mac_address + "_start_button"
        self._attr_name = self._device.name + " Get programs details"

    @property
    def device_info(self):
        return self._device.device_info

    async def async_press(self) -> None:
        """Handle the button press."""
        command = self._device.commands.get("startProgram")
        programs = command.get_programs()
        #device_id = get_device_id(self._coordinator.hass, self.entity_id)
        device_id = None
        entry = er.async_get(self._coordinator.hass).async_get(self.entity_id)
        if entry:
            device_id = entry.device_id

        for program, command in programs.items():
            alert_text, example = command.dump()

            text = f"""#### Parameters:
{alert_text}
#### Start this program with default parameters:
    service: hon.start_program
    data:
      program: {program}
    target:
      device_id: {device_id}

#### Start this program with customized parameters:
    service: hon.start_program
    data:
      program: {program}
      parameters: >-
        {example}
    target:
      device_id: {device_id}
"""
            create(self._coordinator.hass, text, "Program ["+program+"]")



class HonBaseSettingsButtonEntity(CoordinatorEntity, ButtonEntity):
    def __init__(self, coordinator, appliance) -> None:
        super().__init__(coordinator)
        self._coordinator   = coordinator
        self._device        = coordinator.device

        self._attr_unique_id = self._device.mac_address + "_settings_button"
        self._attr_name = self._device.name + " Get settings details"

    @property
    def device_info(self):
        return self._device.device_info

    async def async_press(self) -> None:
        """Handle the button press."""
        #device_id = get_device_id(self._coordinator.hass, self.entity_id)
        device_id = None
        entry = er.async_get(self._coordinator.hass).async_get(self.entity_id)
        if entry:
            device_id = entry.device_id
        command = self._device.commands.get("settings")
        alert_text, example = command.dump()

        text = f"""#### Parameters:
{alert_text}
#### Update settings:
    service: hon.update_settings
    data:
      parameters: >-
        {example}
    target:
      device_id: {device_id}
"""
        create(self._coordinator.hass, text, "Get all settings")



class HonClearCaptureButton(ButtonEntity):
    """Remove the local diagnostic sample without contacting the appliance."""

    _attr_has_entity_name = True
    _attr_name = "Clear MQTT recording"
    _attr_entity_category = EntityCategory.CONFIG
    _attr_icon = "mdi:delete-outline"

    def __init__(self, device, capture):
        self._capture = capture
        self._attr_unique_id = f"{device.mac_address}_hon_clear_mqtt"
        self._attr_device_info = device.device_info

    async def async_press(self):
        self._capture.clear()
