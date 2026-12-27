import logging
import math
import time

import aiohttp
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError

from homeassistant.helpers.update_coordinator import CoordinatorEntity, UpdateFailed

from .const import DOMAIN, APPLIANCE_DEFAULT_NAME
from .command import HonCommand
from .parameter import HonParameterFixed

_LOGGER = logging.getLogger(__name__)

# Parameters whose value reported by the hOn cloud is unreliable: the appliance
# accepts the new value, but the cloud keeps reporting the old/invalid one
# (see issue #268 for echoStatus). Because every command re-sends the full
# parameter set from the last cloud state, the stale value would be sent again
# with the next command. For these keys the value chosen in Home Assistant is
# kept locally and wins over the cloud value.
STICKY_PARAMETERS = ("echoStatus",)

class HonDevice(CoordinatorEntity):
    def __init__(self, hon, coordinator, appliance) -> None:
        super().__init__(coordinator)

        self._hon           = hon
        self._coordinator   = coordinator
        self._appliance     = appliance
        self._brand         = appliance["brand"]
        self._type_name     = appliance["applianceTypeName"]
        self._type_id       = appliance["applianceTypeId"]
        self._name          = appliance.get("nickName", APPLIANCE_DEFAULT_NAME.get(str(self._type_id), "Device ID: " + str(self._type_id)))
        self._mac           = appliance["macAddress"]
        self._model         = appliance["modelName"]
        self._series        = appliance.get("series", "")
        self._model_id      = appliance["applianceModelId"]
        self._serial_number = appliance["serialNumber"]
        self._fw_version    = appliance["fwVersion"]

        self._commands              = {}
        self._appliance_model       = {}
        self._attributes            = {}
        self._statistics            = {}
        self._next_statistics = 0.0
        self._retry_commands = None
        self._command_delay = 60
        self._command_listeners = []
        self._sticky_parameters     = {}
        self.start_pending = False
        self.start_blocked_until = 0.0


    def __getitem__(self, item):
        if "." in item:
            result = self.data
            for key in item.split("."):
                if all([k in "0123456789" for k in key]) and type(result) is list:
                    result = result[int(key)]
                else:
                    result = result[key]
            return result
        else:
            if item in self.data:
                return self.data[item]
            if item in self.attributes["parameters"]:
                return self.attributes["parameters"].get(item)
            return self.appliance[item]

    def set_sticky(self, item, value):
        """Remember a locally chosen value for a parameter the cloud reports unreliably."""
        if item not in STICKY_PARAMETERS or value is None:
            return
        value = str(value)
        self._sticky_parameters[item] = value
        self._attributes.setdefault("parameters", {})[item] = value

    def _remember_sticky(self, parameters):
        for key in STICKY_PARAMETERS:
            if key in parameters:
                self.set_sticky(key, parameters[key])

    def _apply_sticky(self):
        if self._sticky_parameters:
            self._attributes.setdefault("parameters", {}).update(self._sticky_parameters)

    def set(self, item, value):
        if item in STICKY_PARAMETERS:
            self.set_sticky(item, value)
            return
        if item in self.data:
            self.data[item] = value
        elif item in self.attributes["parameters"]:
            self.attributes["parameters"][item] = value
        else: 
            self.appliance[item] = value
    
    def get(self, item, default=None):
        try:
            return self[item]
        except (KeyError, IndexError, TypeError):
            return default
    
    def getInt(self, item):
        value = self.getFloat(item)
        return int(value) if value is not None and value.is_integer() else None

    def getFloat(self, item):
        try:
            value = float(self.get(item))
        except (TypeError, ValueError, OverflowError):
            return None
        return value if math.isfinite(value) else None

    def get_bool(self, item):
        value = self.get(item)
        if value in (1, "1"):
            return True
        if value in (0, "0"):
            return False
        return None

    def has(self, item, default=None):
        return self.get(item) != None

    def getProgramName(self):
        try:
            # Önce activity.attributes içinde ara
            activity = self._attributes.get("activity", {})
            if activity:
                program_name = activity.get("attributes", {}).get("programName")
                if program_name:
                    _LOGGER.debug(f"[{self._name}] Found program name in activity.attributes: {program_name}")
                    name = program_name.lower()
                    parts = name.split('.')
                    if len(parts) == 3:
                        return parts[2]
                    return name
            
            # Sonra direkt attributes içinde ara
            program_name = self._attributes.get("programName")
            if program_name:
                _LOGGER.debug(f"[{self._name}] Found program name in attributes: {program_name}")
                name = program_name.lower()
                parts = name.split('.')
                if len(parts) == 3:
                    return parts[2]
                return name
            
            # Sonra commandHistory içinde ara
            command_history = self._attributes.get("commandHistory", {})
            if command_history:
                command = command_history.get("command", {})
                program_name = command.get("programName")
                if program_name:
                    _LOGGER.debug(f"[{self._name}] Found program name in commandHistory: {program_name}")
                    name = program_name.lower()
                    parts = name.split('.')
                    if len(parts) == 3:
                        return parts[2]
                    return name
            
            _LOGGER.debug(f"[{self._name}] Program name not found in any location")
                
        except Exception as e:
            _LOGGER.warning(f"[{self._name}] Failed to get program name: {e}")
        
        return None

    async def load_context(self):
        """Build a complete snapshot before replacing any known good state."""
        data = await self._hon.async_get_context(self)
        shadow = data.get("shadow") if isinstance(data, dict) else None
        fields = shadow.get("parameters") if isinstance(shadow, dict) else None
        if not isinstance(fields, dict) or not fields:
            raise UpdateFailed("Missing hOn appliance state")
        values = {}
        for name, item in fields.items():
            if not isinstance(item, dict) or "parNewVal" not in item:
                raise UpdateFailed("Incomplete hOn parameter data")
            values[name] = item["parNewVal"]
        if not any(value is not None for value in values.values()):
            raise UpdateFailed("Empty hOn parameter data")
        if (self.appliance_type in ("WM", "WD", "TD") and self.has("machMode")
                and values.get("machMode") in (None, "")):
            raise UpdateFailed("Missing laundry mode")
        for key in ("machMode", "remainingTimeMM", "delayTime"):
            if self.appliance_type in ("WM", "WD", "TD") and key in values:
                try:
                    int(values[key])
                except (ValueError, TypeError, OverflowError) as err:
                    if values[key] is None and not self.has(key):
                        values.pop(key)
                    else:
                        raise UpdateFailed(f"Invalid laundry field: {key}") from err
        snapshot = dict(data)
        snapshot.pop("shadow")
        snapshot["parameters"] = values
        self._attributes = snapshot
        self._apply_sticky()

    @property
    def data(self):
        return {"attributes": self.attributes, "appliance": self.appliance, "statistics": self.statistics, **self.parameters}

    @property
    def appliance_type(self):
        return self._appliance.get("applianceTypeName")

    @property
    def mac_address(self):
        return self._appliance.get("macAddress")

    @property
    def model_name(self):
        return self._appliance.get("modelName")

    @property
    def name(self):
        return self._name

    @property
    def commands_options(self):
        return self._appliance_model.get("options")

    @property
    def commands(self):
        return self._commands
    
    @property
    def attributes(self):
        return self._attributes

    @property
    def statistics(self):
        return self._statistics

    @property
    def appliance(self):
        return self._appliance

    @property
    def settings(self):
        result = {}
        for name, command in self._commands.items():
            for key, setting in command.settings.items():
                result[f"{name}.{key}"] = setting
        return result

    @property
    def parameters(self):
        result = {}
        for name, command in self._commands.items():
            for key, parameter in command.parameters.items():
                result.setdefault(name, {})[key] = parameter.value
        return result
        
    def _prepare_command(self, name, parameters, program=None):
        """Stage changes separately so invalid or rejected calls leave no state behind."""
        template = self._commands.get(name)
        if template is None:
            raise ServiceValidationError(f"{self.name} does not support {name}")
        if program is not None:
            programs = template.get_programs()
            if not isinstance(program, str) or program not in programs:
                raise ServiceValidationError(f"Choose a valid programme for {self.name}: {', '.join(programs)}")
            template = programs[program]
        command = template.copy_for_send()
        current = self.attributes.get("parameters", {})
        for key, param in command.parameters.items():
            if key == "program" or key not in current or isinstance(param, HonParameterFixed):
                continue
            try:
                param.value = current[key]
            except (ValueError, TypeError, OverflowError):
                # A cloud snapshot may contain idle values outside the programme range.
                _LOGGER.debug("Ignoring incompatible reported value for %s", key)

        for key, value in (parameters or {}).items():
            param = command.parameters.get(key)
            if param is None or key == "program":
                raise ServiceValidationError(f"Unsupported {name} parameter: {key}")
            try:
                param.value = value
            except (ValueError, TypeError, OverflowError) as err:
                raise ServiceValidationError(f"Invalid {key} for {self.name}: {err}") from err
        command.requested_keys = set(parameters or {})
        return command

    def command_accepted(self, name, parameters):
        if name in ("settings", "startProgram"):
            # Never invent cycle transitions from the programme's default values.
            state_fields = {"program", "machMode", "prPhase", "errors", "error", "remainingTimeMM"}
            values = {k: str(v) for k, v in parameters.items() if k not in state_fields}
            self.attributes.setdefault("parameters", {}).update(values)
            self._remember_sticky(values)

    def settings_command(self, parameters=None):
        return self._prepare_command("settings", parameters)

    def start_command(self, program=None, parameters=None):
        return self._prepare_command("startProgram", parameters, program)

    def get_setting(self, setting_key):
        command_name, parameter_key = setting_key.split(".", 1)
        command = self._commands.get(command_name)
        if command is None:
            return None
        return command.settings.get(parameter_key)

    def has_current_setting(self, setting_key):
        command_name, parameter_key = setting_key.split(".", 1)
        command = self._commands.get(command_name)
        if command is None:
            return False
        return parameter_key in command.parameters

    def stop_command(self, parameters=None):
        return self._prepare_command("stopProgram", parameters)

    @property
    def command_retry_seconds(self):
        if self._retry_commands is None:
            return None
        return max(1, math.ceil(self._retry_commands - time.monotonic()))

    @property
    def command_status(self):
        if self._retry_commands is not None:
            return "retrying"
        return "ready" if self._commands else "unsupported"

    def on_commands_ready(self, listener):
        if self._retry_commands is not None:
            self._command_listeners.append(listener)

    async def discover_commands(self, *, retry=False):
        """Retry temporary failures on healthy polls, without reloading the account."""
        if retry and (self._retry_commands is None or time.monotonic() < self._retry_commands):
            return
        try:
            await self.load_commands()
        except (UpdateFailed, HomeAssistantError, aiohttp.ClientError, TimeoutError,
                ValueError, KeyError, TypeError, AttributeError, OverflowError):
            self._retry_commands = time.monotonic() + self._command_delay
            self._command_delay = min(1800, self._command_delay * 2)
            if not retry:
                if self.coordinator.adaptive:
                    self.coordinator.limit_discovery_delay()
                _LOGGER.warning("Command discovery failed for %s, will retry", self.appliance_type)
            return
        self._retry_commands = None
        listeners, self._command_listeners = self._command_listeners, []
        for listener in listeners:
            try:
                listener()
            except Exception:
                _LOGGER.exception("Could not add recovered controls for %s", self.name)

    async def load_commands(self):
        commands = await self._hon.load_commands(self._appliance)
        if not commands:
            # Some devices genuinely have no commands. Laundry normally has a catalogue.
            if self.appliance_type in ("WM", "WD", "TD"):
                raise UpdateFailed("Empty laundry command catalogue")
            return
        commands = dict(commands)
        model = commands.pop("applianceModel")
        if not isinstance(model, dict):
            raise UpdateFailed("Invalid appliance model")
        parsed = {}
        for item in ("options", "dictionaryId"):
            commands.pop(item, None)

        for command, attr in commands.items():
            if not isinstance(attr, dict):
                continue
            if "parameters" in attr:
                parsed[command] = HonCommand(command, attr, self._hon, self)
            elif isinstance(attr.get("setParameters"), dict):
                parsed[command] = HonCommand(command, attr["setParameters"], self._hon, self)
            else:
                multi = {}
                for key, definition in attr.items():
                    if not isinstance(definition, dict) or "parameters" not in definition:
                        continue
                    program = key.split(".")[-1].lower()
                    cmd = HonCommand(command, definition, self._hon, self, multi=multi, program=program)
                    multi[program] = cmd
                    parsed[command] = cmd

        self._appliance_model = model
        self._commands = parsed

    async def load_statistics(self, *, finished=False):
        """Statistics are optional. A failure must not invalidate current mode."""
        now = time.monotonic()
        if not finished and now < self._next_statistics:
            return
        try:
            result = await self._hon.load_statistics(self)
            if not isinstance(result, dict) or not result:
                raise UpdateFailed("Missing statistics")
        except (UpdateFailed, HomeAssistantError, aiohttp.ClientError, TimeoutError, ValueError):
            self._next_statistics = now + 300
            _LOGGER.debug("Could not refresh hOn statistics")
            return
        self._statistics = result
        self._next_statistics = now + 12 * 3600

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
