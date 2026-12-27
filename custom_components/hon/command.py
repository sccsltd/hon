#All credits to https://github.com/Andre0512/pyhOn
from .parameter import HonParameterFixed, HonParameterEnum, HonParameterRange, HonParameterProgram

from copy import copy
from homeassistant.exceptions import HomeAssistantError

class HonCommand:
    def __init__(self, name, attributes, connector, device, multi=None, program=""):
        self._connector = connector
        self.requested_keys = set()
        self._device = device
        self._name = name
        self._multi = multi if multi is not None else {}
        self._program = program
        self._description = attributes.get("description", "")
        self._parameters = self._create_parameters(attributes.get("parameters", {}))
        self._ancillary_parameters = self._create_parameters(attributes.get("ancillaryParameters", {}))

    def __repr__(self):
        return f"{self._name} command"

    def _create_parameters(self, parameters):
        result = {}
        for parameter, attributes in parameters.items():
            match attributes.get("typology"):
                case "range":
                    result[parameter] = HonParameterRange(parameter, attributes)
                case "enum":
                    result[parameter] = HonParameterEnum(parameter, attributes)
                case "fixed":
                    result[parameter] = HonParameterFixed(parameter, attributes)
        if self._program:
            result["program"] = HonParameterProgram("program", self)
        return result

    @property
    def parameters(self):
        return self._parameters

    @property
    def ancillary_parameters(self):
        return {key: parameter.value for key, parameter in self._ancillary_parameters.items()}

    def copy_for_send(self):
        command = copy(self)
        command._parameters = {k: copy(param) for k, param in self.parameters.items()}
        return command

    async def send(self):
        parameters = {name: parameter.value for name, parameter in self._parameters.items()}
        if not await self._connector.send_command(self._device, self._name, parameters, self.ancillary_parameters):
            raise HomeAssistantError(f"hOn rejected {self._name}")
        self._device.command_accepted(
            self._name, {key: parameters[key] for key in self.requested_keys}
        )
        return True

    def get_programs(self):
        return self._multi

    def set_program(self, program):
        self._multi[program]._multi = self._multi
        self._device.commands[self._name] = self._multi[program]
    
    def _get_settings_keys(self, command=None):
        command = command or self
        keys = []
        for key, parameter in command._parameters.items():
            if isinstance(parameter, HonParameterFixed):
                continue
            if key not in keys:
                keys.append(key)
        return keys

    @property
    def setting_keys(self):
        if not self._multi:
            return self._get_settings_keys()
        result = [key for cmd in self._multi.values() for key in self._get_settings_keys(cmd)]
        return list(set(result + ["program"]))

    @property
    def settings(self):
        """Parameters with typology enum and range"""
        if not self._multi:
            return {
                key: parameter
                for key, parameter in self._parameters.items()
                if not isinstance(parameter, HonParameterFixed)
            }

        result = {}
        for key in self.setting_keys:
            parameter = self._parameters.get(key)
            if parameter is None:
                for command in self._multi.values():
                    parameter = command.parameters.get(key)
                    if parameter is not None:
                        break
            if parameter is not None:
                result[key] = parameter
        return result

    def dump(self):
        editable = {key: param for key, param in self._parameters.items()
                    if not isinstance(param, HonParameterFixed) and key != "program"}
        text = "\n".join(param.dump() for param in editable.values())
        return text, repr({key: param.default for key, param in editable.items()})
