import logging
import time
from contextlib import contextmanager
from collections.abc import Mapping
import voluptuous as vol
import ast

from datetime import datetime
from dateutil.tz import gettz
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import CONF_EMAIL, CONF_PASSWORD
from homeassistant.helpers import config_validation as cv
from homeassistant.core import HomeAssistant, ServiceCall, callback

from homeassistant.helpers import entity_registry as er
from homeassistant.exceptions import HomeAssistantError, ConfigEntryNotReady, ServiceValidationError

from .const import CONF_REALTIME, DOMAIN, PLATFORMS
from .realtime import HonRealtime
from .hon import HonConnection, get_hOn_mac
from .device import HonDevice
from .cycles import CycleTracker, LAUNDRY, cycle_store


_LOGGER = logging.getLogger(__name__)
SERVICE_REGISTRY = "service_registry"


HON_SCHEMA = vol.Schema(
    {
        vol.Required(CONF_EMAIL): cv.string,
        vol.Required(CONF_PASSWORD): cv.string,
    }
)

CONFIG_SCHEMA = vol.Schema(
    {DOMAIN: vol.Schema(vol.All(cv.ensure_list, [HON_SCHEMA]))},
    extra=vol.ALLOW_EXTRA,
)

def get_parameters(call):
    parameters = call.data.get("parameters", {})
    if isinstance(parameters, str):
        try:
            parameters = ast.literal_eval(parameters)
        except (ValueError, SyntaxError, RecursionError) as err:
            raise ServiceValidationError("Invalid hOn parameters") from err
    if not isinstance(parameters, Mapping) or any(
        not isinstance(key, str) or not isinstance(value, (str, int, float))
        for key, value in parameters.items()
    ):
        raise ServiceValidationError("Expected a mapping of hOn parameter names to values")
    return dict(parameters)


def _minutes_until(target: datetime, now: datetime) -> int:
    """Return the number of whole minutes until the target time."""
    return max(0, int((target - now).total_seconds() / 60))

def get_device_ids(hass, call):
    """Accept UI selectors and YAML targets without iterating over string IDs."""
    ids = []
    for key in ("device_id", "device", "entity_id"):
        for target in cv.ensure_list(call.data.get(key)):
            if not isinstance(target, str) or not target:
                raise ServiceValidationError("Invalid hOn target")
            if key == "entity_id":
                entity = er.async_get(hass).async_get(target)
                if not entity or not entity.device_id:
                    raise ServiceValidationError(f"Unknown appliance entity: {target}")
                target = entity.device_id
            ids.append(target)
    if not ids:
        raise ServiceValidationError("Select at least one hOn appliance")
    return list(dict.fromkeys(ids))


def _targets(hass, call):
    """Resolve every appliance before the first write, including across accounts."""
    connections = [conn for key, conn in hass.data[DOMAIN].items() if key != SERVICE_REGISTRY]
    targets = {}
    for device_id in get_device_ids(hass, call):
        mac = get_hOn_mac(device_id, hass)
        matches = [dev for conn in connections if (dev := conn.device_for_mac(mac)) is not None]
        if len(matches) != 1:
            raise ServiceValidationError("The selected hOn appliance is unavailable or ambiguous")
        if matches[0] not in targets.values():
            targets[device_id] = matches[0]
    return targets


def _check_control(device):
    laundry = device.appliance_type in ("WM", "WD", "TD")
    if (not device.coordinator.last_update_success or device.coordinator.data is False
            or device.get("attributes.lastConnEvent.category") == "DISCONNECTED"
            or (laundry and str(device.get("machMode")) == "0")):
        raise HomeAssistantError(f"{device.name} is offline or has stale data")
    if laundry and device.has("remoteCtrValid") and device.get_bool("remoteCtrValid") is not True:
        raise HomeAssistantError(f"Enable remote control on {device.name} first")


async def _verify_control(device):
    """A long MQTT verification interval must not authorize a stale command."""
    coordinator = device.coordinator
    if device.appliance_type in LAUNDRY and coordinator.primary is not None:
        await coordinator.async_refresh()
    _check_control(device)


def _check_cycle_confirmed(device):
    tracker = device.coordinator.cycle_tracker
    if tracker is not None and tracker.confirming(device) is True:
        raise HomeAssistantError(f"Wait for the next cycle reading from {device.name} before starting")


@contextmanager
def _reserve_starts(devices):
    """Reserve all laundry targets before yielding to the network."""
    laundry = [device for device in devices if device.appliance_type in LAUNDRY]
    now = time.monotonic()
    for device in laundry:
        if device.coordinator.primary is None:
            _check_control(device)
        _check_cycle_confirmed(device)
        if device.start_pending or device.start_blocked_until > now:
            raise HomeAssistantError(f"Start already requested for {device.name}. Check the appliance before retrying.")
    for device in laundry:
        device.start_pending = True
    attempted = set()
    try:
        yield attempted
    finally:
        for device in laundry:
            device.start_pending = False
            if device.mac_address in attempted:
                # A timeout is ambiguous. Do not dispatch the same start again immediately.
                device.start_blocked_until = time.monotonic() + 10


def _watch_recovery(hass, entry, coordinator):
    """Run discovery again when an initially unreachable appliance comes online."""
    scheduled = False

    @callback
    def recovered():
        nonlocal scheduled
        if coordinator.last_update_success and not scheduled:
            scheduled = True
            hass.config_entries.async_schedule_reload(entry.entry_id)

    entry.async_on_unload(coordinator.async_add_listener(recovered))


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry):
    hon = HonConnection(hass, entry)
    try:
        if not await hon.async_authorize():
            raise ConfigEntryNotReady("hOn authentication failed")
        waiting = []
        tracker = None
        for appliance in hon.appliances:
            coordinator = await hon.async_get_coordinator(appliance)
            coordinator.device = HonDevice(hon, coordinator, appliance)
            if coordinator.device.appliance_type in LAUNDRY:
                if tracker is None:
                    tracker = CycleTracker(hass, entry)
                    await tracker.load()
                coordinator.cycle_tracker = tracker
            await coordinator.async_refresh()
            if not coordinator.last_update_success:
                hon.pending.add(appliance["macAddress"])
                waiting.append(coordinator)
                continue
            await coordinator.device.discover_commands()
        if waiting and not hon.appliances:
            raise ConfigEntryNotReady("No hOn appliance returned a usable state")

        domain = hass.data.setdefault(DOMAIN, {})
        domain[entry.unique_id] = hon
        domain.setdefault(SERVICE_REGISTRY, set())
        if entry.options.get(CONF_REALTIME, False):
            hon.realtime = HonRealtime(hass, hon)
        await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)
        for coordinator in waiting:
            _watch_recovery(hass, entry, coordinator)
        if hon.realtime is not None:
            if hon.realtime.topics():
                entry.async_create_background_task(hass, hon.realtime.run(), "hOn laundry updates")
            else:
                _LOGGER.warning("No hOn laundry event topics available, continuing to poll")
    except BaseException:
        hass.data.get(DOMAIN, {}).pop(entry.unique_id, None)
        await hon.async_close()
        raise

    async def send_direct(call, parameters, appliance_type=None):
        targets = _targets(hass, call)
        starts = (appliance_type == "WM" or "prCode" in parameters or
                  str(parameters.get("machMode")) == "2" or
                  str(parameters.get("onOffStatus")) == "1")
        with _reserve_starts(targets.values() if starts else ()) as attempted:
            for device in targets.values():
                if appliance_type and device.appliance_type != appliance_type:
                    raise ServiceValidationError(f"Expected a {appliance_type} appliance")
                await _verify_control(device)
            for device in targets.values():
                _check_control(device)
                if starts and device.appliance_type in LAUNDRY:
                    _check_cycle_confirmed(device)
                attempted.add(device.mac_address)
                await device.coordinator.async_set(parameters)
                primary = device.coordinator.primary
                if primary is not None and (appliance_type == "WM" or "prCode" in parameters
                                            or str(parameters.get("machMode")) == "2"):
                    primary.start_accepted()
                await device.coordinator.async_request_refresh()

    async def handle_oven_start(call):

        delay_time = 0
        tz = gettz(hass.config.time_zone)

        if "start" in call.data:
            date = datetime.strptime(call.data.get("start"), "%Y-%m-%d %H:%M:%S").replace(tzinfo=tz)
            delay_time = _minutes_until(date, datetime.now(tz))

        if "end" in call.data and "duration" in call.data:
            date = datetime.strptime(call.data.get("end"), "%Y-%m-%d %H:%M:%S").replace(tzinfo=tz)
            duration = call.data.get("duration")
            delay_time = max(0, _minutes_until(date, datetime.now(tz)) - duration)

        parameters = {
            "delayTime": delay_time,
            "onOffStatus": "1",
            "prCode": call.data.get("program"),
            "prPosition": "1",
            "recipeId": "NULL",
            "recipeStep": "1",
            "prTime": call.data.get("duration", "0"),
            "tempSel": call.data.get("temperature"),
            "preheatStatus": "1" if call.data.get("preheat", False) else "0",
        }

        await send_direct(call, parameters, "OV")

    
    async def handle_dishwasher_start(call):

        delay_time = 0
        tz = gettz(hass.config.time_zone)

        if "start" in call.data:
            date = datetime.strptime(call.data.get("start"), "%Y-%m-%d %H:%M:%S").replace(tzinfo=tz)
            delay_time = _minutes_until(date, datetime.now(tz))

        if "end" in call.data and "duration" in call.data:
            date = datetime.strptime(call.data.get("end"), "%Y-%m-%d %H:%M:%S").replace(tzinfo=tz)
            duration = call.data.get("duration")
            delay_time = max(0, _minutes_until(date, datetime.now(tz)) - duration)

        parameters = {
            "delayTime": delay_time,
            "onOffStatus": "1",
            "prCode": call.data.get("program"),
            "prPosition": "1",
            "prTime": call.data.get("duration", "0"),
 #           "extraDry": "1" if call.data.get("extra_dry", False) else "0",
 #           "openDoor": "1" if call.data.get("open_door", False) else "0", ##conditional program
 #           "halfLoad": "1" if call.data.get("half_load", False) else "0", ##conditional programm
 #           "prStrDisp": call.data.get("string_display"),
        }

        await send_direct(call, parameters, "DW")
    
    async def handle_washingmachine_start(call):

        delay_time = 0
        tz = gettz(hass.config.time_zone)
        if "end" in call.data:
            date = datetime.strptime(call.data.get("end"), "%Y-%m-%d %H:%M:%S").replace(tzinfo=tz)
            delay_time = _minutes_until(date, datetime.now(tz))

        parameters = {
                    "haier_MainWashSpeed": "50",
                    "creaseResistSoakStatus": "0",
                    "haier_SoakPrewashSelection": "0",
                    "prCode": "999",
                    "soakWashStatus": "0",
                    "strongStatus": "0",
                    "energySavingStatus": "0",
                    "spinSpeed": call.data.get("spinSpeed", "400"),
                    "haier_MainWashWaterLevel": "2",
                    "rinseIterationTime": "8",
                    "haier_SoakPrewashSpeed": "0",
                    "permanentPressStatus": "1",
                    "nightWashStatus": "0",
                    "intelligenceStatus": "0",
                    "haier_SoakPrewashStopTime": "0",
                    "weight": "5",
                    "highWaterLevelStatus": "0",
                    "voiceStatus": "0",
                    "haier_SoakPrewashTime": "0",
                    "autoDisinfectantStatus": "0",
                    "cloudProgSrc": "2",
                    "haier_SoakPrewashRotateTime": "0",
                    "cloudProgId": "255",
                    "haier_SoakPrewashTemperature": "0",
                    "dryProgFlag": "0",
                    "dryLevel": "0",
                    "haier_RinseRotateTime": "20",
                    "uvSterilizationStatus": "0",
                    "dryTime": "0",
                    "delayStatus": "0",
                    "dryLevelAllowed": "0",
                    "rinseIterations": call.data.get("rinseIterations", "2"),
                    "lockStatus": "0",
                    "mainWashTime": call.data.get("mainWashTime", "15"),
                    "autoSoftenerStatus": call.data.get("autoSoftenerStatus", "0"),
                    "washerDryIntensity": "1",
                    "autoDetergentStatus": "0",
                    "antiAllergyStatus": "0",
                    "speedUpStatus": "0",
                    "temp": call.data.get("temp", "30"),
                    "haier_MainWashRotateTime": "20",
                    "detergentBStatus": "0",
                    "haier_MainWashStopTime": "5",
                    "texture": "1",
                    "operationName": "grOnlineWash",
                    "haier_RinseSpeed": "50",
                    "haier_ConstantTempStatus": "1",
                    "haier_RinseStopTime": "5",
                    "delayTime": delay_time
                }

        choices = {
            "temp": {"20", "30", "40", "60", "90"},
            "spinSpeed": {"400", "800", "1000", "1200", "1400"},
            "mainWashTime": {"5", "10", "15", "20"},
            "rinseIterations": {"1", "2", "3", "4"},
            "autoSoftenerStatus": {"0", "1"},
        }
        for key, allowed in choices.items():
            value = parameters[key]
            if isinstance(value, float) and value.is_integer():
                value = int(value)
            if str(value) not in allowed:
                raise ServiceValidationError(f"Invalid washer setting: {key}")
            parameters[key] = str(value)
        await send_direct(call, parameters, "WM")

    async def handle_purifier_start(call):

        parameters = {
            "onOffStatus": "1",
            "machMode": "2",
        }

        await send_direct(call, parameters, "AP")

    async def handle_purifier_maxmode(call):

        parameters = { "machMode": "4" }

        await send_direct(call, parameters, "AP")

    async def handle_purifier_automode(call):

        parameters = { "machMode": "2" }

        await send_direct(call, parameters, "AP")

    async def handle_purifier_sleepmode(call):
        parameters = { "machMode": "1" }
        await send_direct(call, parameters, "AP")


    async def handle_set_mode(call):
        await send_direct(call, {"onOffStatus": "1", "machMode": call.data.get("mode", 1)})

    async def handle_turn_off(call):
        await send_direct(call, {"onOffStatus": "0", "machMode": "1"})

    async def handle_light_on(call):
        await send_direct(call, {"lightStatus": "1"})

    async def handle_light_off(call):
        await send_direct(call, {"lightStatus": "0"})

    async def handle_health_mode_on(call):
        await send_direct(call, {"healthMode": "1"})

    async def handle_health_mode_off(call):
        await send_direct(call, {"healthMode": "0"})

    async def handle_start_program(call):
        program = call.data.get("program")
        if not isinstance(program, str) or not program:
            raise ServiceValidationError("Choose a programme to start")
        parameters = get_parameters(call)
        commands = []
        devices = list(_targets(hass, call).values())
        with _reserve_starts(devices) as attempted:
            for device in devices:
                await _verify_control(device)
                commands.append(device.start_command(program, parameters))
            for device, command in zip(devices, commands, strict=True):
                _check_control(device)
                if device.appliance_type in LAUNDRY:
                    _check_cycle_confirmed(device)
                attempted.add(device.mac_address)
                await command.send()
                if device.coordinator.primary is not None:
                    device.coordinator.primary.start_accepted()
                    hass.async_create_task(device.coordinator.async_request_refresh())

    async def handle_custom_request(call):
        parameters = get_parameters(call)
        if not parameters:
            raise ServiceValidationError("Provide at least one hOn parameter")
        await send_direct(call, parameters)

    async def handle_update_settings(call):
        parameters = get_parameters(call)
        if not parameters:
            raise ServiceValidationError("Provide at least one hOn setting")
        commands = []
        for device in _targets(hass, call).values():
            await _verify_control(device)
            commands.append(device.settings_command(parameters))
        for command in commands:
            await command.send()

    async def async_get_setting(call: ServiceCall):
        parameter = call.data.get("parameter")
        if not isinstance(parameter, str) or not parameter:
            raise ServiceValidationError("Select an hOn setting")
        results = {key: device.get(parameter) for key, device in _targets(hass, call).items()}
        hass.bus.async_fire("hon_get_setting_result", {"results": results})
        return results

    services = {
        "turn_on_washingmachine": handle_washingmachine_start,
        "turn_on_oven": handle_oven_start,
        "turn_on_dishwasher": handle_dishwasher_start,
        "turn_on_purifier": handle_purifier_start,
        "set_auto_mode_purifier": handle_purifier_automode,
        "set_sleep_mode_purifier": handle_purifier_sleepmode,
        "set_max_mode_purifier": handle_purifier_maxmode,
        "set_mode": handle_set_mode,
        "turn_off": handle_turn_off,
        "turn_light_on": handle_light_on,
        "turn_light_off": handle_light_off,
        "send_custom_request": handle_custom_request,
        "climate_turn_health_mode_on": handle_health_mode_on,
        "climate_turn_health_mode_off": handle_health_mode_off,
        "start_program": handle_start_program,
        "update_settings": handle_update_settings,
        "get_setting": async_get_setting,
    }

    registered_services = hass.data[DOMAIN][SERVICE_REGISTRY]
    for service_name, handler in services.items():
        if service_name in registered_services:
            continue
        hass.services.async_register(
            domain=DOMAIN,
            service=service_name,
            service_func=handler,
            schema=None,
        )
        registered_services.add(service_name)

    return True


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Unload a config entry."""
    unload_ok = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
    if not unload_ok:
        return False

    hon = hass.data[DOMAIN].pop(entry.unique_id, None)
    if hon is not None:
        await hon.async_close()

    remaining_entries = [
        key for key in hass.data.get(DOMAIN, {}) if key != SERVICE_REGISTRY
    ]
    if not remaining_entries:
        for service_name in hass.data[DOMAIN].get(SERVICE_REGISTRY, set()):
            hass.services.async_remove(DOMAIN, service_name)
        hass.data.pop(DOMAIN, None)

    return True

async def async_remove_entry(hass: HomeAssistant, entry: ConfigEntry):
    """Forget saved laundry cycles only when the account is removed."""
    await cycle_store(hass, entry).async_remove()
