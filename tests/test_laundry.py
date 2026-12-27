"""Offline tests for laundry polling, discovery, services and command delivery."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from homeassistant.exceptions import ConfigEntryNotReady, HomeAssistantError, ServiceValidationError
from homeassistant.helpers.update_coordinator import UpdateFailed

from custom_components import hon
from custom_components.hon.base import HonBaseCoordinator
from custom_components.hon.device import HonDevice
from custom_components.hon.hon import HonConnection
from custom_components.hon.parameter import HonParameterRange
from custom_components.hon.sensor import HonBaseEnd, HonBaseRemainingTime, HonBaseMode, HonBaseError


def appliance(kind="WM"):
    return dict(brand="test", applianceTypeName=kind, applianceTypeId=8 if kind == "TD" else 1,
                macAddress=f"mac-{kind}", modelName=kind, applianceModelId="1", serialNumber="s",
                fwVersion="1", nickName=kind)


def context(**values):
    return {"shadow": {"parameters": {k: {"parNewVal": v} for k, v in values.items()}}}


def device(kind="WM"):
    info = appliance(kind)
    api, hass = MagicMock(spec=HonConnection), MagicMock()
    api.load_statistics.return_value = {"programsCounter": 12}
    hass.loop = asyncio.get_running_loop()
    coord = HonBaseCoordinator(hass, api, info)
    dev = coord.device = HonDevice(api, coord, info)
    return dev, coord, api


@pytest.mark.asyncio
@pytest.mark.parametrize("invalid", [
    None, {}, {"shadow": {}}, {"shadow": {"parameters": []}},
    {"shadow": {"parameters": {"machMode": {"parNewVal": "7"}, "error": {}}}},
    context(machMode=None), context(errors="E03"), context(machMode="bad"),
    context(machMode="2", remainingTimeMM="invalid"),
])
async def test_invalid_snapshot_does_not_replace_state(invalid):
    dev, coord, api = device()
    api.async_get_context.side_effect = [context(machMode="2", errors="00"), invalid]
    await dev.load_context()
    before = dev.attributes
    with pytest.raises(UpdateFailed):
        await dev.load_context()
    assert dev.attributes is before
    assert HonBaseMode(None, coord, None, dev.appliance).native_value == "2"
    assert HonBaseError(None, coord, None, dev.appliance).native_value == "00"


@pytest.mark.asyncio
async def test_missing_fields_do_not_become_literal_none():
    dev, coord, _ = device()
    for cls in (HonBaseMode, HonBaseError):
        assert cls(None, coord, None, dev.appliance).native_value is None


@pytest.mark.asyncio
async def test_poll_gap_and_finish_refresh_statistics_once():
    dev, coord, api = device()
    api.async_get_context.side_effect = [
        context(machMode="2"), {}, context(machMode="7"), context(machMode="7")
    ]
    api.load_statistics.side_effect = [{"programsCounter": 12}, {"programsCounter": 13}]
    observations = []
    for _ in range(4):
        await coord.async_refresh()
        assert coord.last_update_success
        observations.append(dev.get("machMode"))
        if coord.data is False:
            with pytest.raises(HomeAssistantError):
                hon._check_control(dev)
    assert observations == ["2", "2", "7", "7"]
    assert api.load_statistics.await_count == 2
    assert dev.get("statistics.programsCounter") == 13


@pytest.mark.asyncio
async def test_sustained_failure_and_recovery():
    dev, coord, api = device()
    api.async_get_context.side_effect = [context(machMode=2), TimeoutError(), {}, context(machMode=7)]
    sensor = HonBaseMode(None, coord, None, dev.appliance)
    writes = []
    sensor.async_write_ha_state = lambda: writes.append((sensor.available, sensor.native_value))
    unsubscribe = coord.async_add_listener(sensor._handle_coordinator_update)
    try:
        for expected in [True, True, False, True]:
            await coord.async_refresh()
            assert coord.last_update_success is expected
        assert writes == [(True, "2"), (False, "2"), (True, "7")]
    finally:
        unsubscribe()


@pytest.mark.asyncio
async def test_old_snapshot_is_not_eligible_for_grace():
    _, coord, api = device()
    api.async_get_context.side_effect = [context(machMode=2), {}]
    await coord.async_refresh()
    coord._last_good -= 100
    await coord.async_refresh()
    assert not coord.last_update_success


@pytest.mark.asyncio
async def test_failed_optional_statistics_do_not_break_refresh():
    dev, coord, api = device()
    api.async_get_context.side_effect = [context(machMode="2"), context(machMode="7"), context(machMode="1")]
    api.load_statistics.side_effect = [{"programsCounter": 12}, UpdateFailed("down"), {"programsCounter": 13}]
    await coord.async_refresh()
    await coord.async_refresh()
    assert coord.last_update_success and dev.get("machMode") == "7"
    assert dev.get("statistics.programsCounter") == 12
    dev._next_statistics = 0
    await coord.async_refresh()
    assert dev.get("statistics.programsCounter") == 13


@pytest.mark.asyncio
@pytest.mark.parametrize("mode,minutes,delay,expected", [
    ("1", 144, 0, 0), (7, 2, 0, 0), ("2", 36, 0, 36),
    ("3", 24, 0, 24), ("5", 30, 60, 90), (None, 45, 10, 55),
])
async def test_dryer_times(mode, minutes, delay, expected):
    dev, coord, api = device("TD")
    api.async_get_context.return_value = context(machMode=mode, remainingTimeMM=minutes,
                                                delayTime=delay, onOffStatus="1")
    await dev.load_context()
    assert HonBaseRemainingTime(None, coord, None, dev.appliance).native_value == expected
    assert (HonBaseEnd(None, coord, None, dev.appliance).native_value is not None) == (bool(expected) and str(mode) != "3")


def catalogue(names):
    def enum(default, other):
        return {"typology": "enum", "defaultValue": default, "enumValues": [default, other]}
    options = {"temp": enum("40", "30"), "spinSpeed": enum("1200", "400")}
    return {"applianceModel": {}, "options": {}, "dictionaryId": "test",
            "settings": {"parameters": {"echoStatus": enum("0", "1")}},
            "startProgram": {f"startProgram.{key}": {"parameters": options} for key in names}}


@pytest.mark.asyncio
@pytest.mark.parametrize("names", [["one"], ["one", "two"]])
async def test_first_and_only_programmes(names):
    dev, _, api = device()
    api.load_commands.return_value = catalogue(names)
    await dev.load_commands()
    command = dev.commands["startProgram"]
    assert list(command.get_programs()) == names
    assert hon.get_parameters(SimpleNamespace(data={"parameters": command.dump()[1]}))["temp"] == "40"
    await dev.start_command("one", {"temp": 30, "spinSpeed": 400}).send()
    assert api.send_command.await_args.args[2] == {"temp": "30", "spinSpeed": "400", "program": "one"}


@pytest.mark.asyncio
@pytest.mark.parametrize("params", [{"temp": 60}, {"spin": 400}, {"program": "two"}])
async def test_explicit_bad_parameters_rejected(params):
    dev, _, api = device()
    api.load_commands.return_value = catalogue(["one", "two"])
    await dev.load_commands()
    with pytest.raises(ServiceValidationError):
        dev.start_command("one", params)
    api.send_command.assert_not_called()
    assert not dev.attributes


def test_fractional_range_and_step_offset():
    param = HonParameterRange("temp", dict(minimumValue=1, maximumValue=9, incrementValue=2))
    param.value = "3"
    assert param.value == 3
    for val in ("2", "3.5", "NaN", "infinity", 12):
        with pytest.raises(ValueError):
            param.value = val
    param = HonParameterRange("temp", dict(minimumValue=0.1, maximumValue=1, incrementValue="0,1"))
    param.value = "0.3"
    assert param.value == 0.3


@pytest.mark.asyncio
async def test_rejected_command_cannot_poison_next_send_or_sticky_state():
    dev, _, api = device()
    api.load_commands.return_value = catalogue(["one"])
    await dev.load_commands()
    api.send_command.return_value = False
    with pytest.raises(HomeAssistantError):
        await dev.settings_command({"echoStatus": 1}).send()
    assert dev.get("echoStatus") is None
    assert dev.settings_command().parameters["echoStatus"].value == "0"
    api.send_command.return_value = True
    await dev.settings_command({"echoStatus": 1}).send()
    api.async_get_context.return_value = context(echoStatus="0")
    await dev.load_context()
    assert dev.get("echoStatus") == "1"


def connection():
    with patch("custom_components.hon.hon.aiohttp.ClientSession"):
        api = HonConnection(MagicMock(), None, "test", "test")
    api._id_token = api._cognitoToken = "test"
    api._session.close = AsyncMock()
    return api


@pytest.mark.asyncio
@pytest.mark.parametrize("ok", [True, False])
async def test_concurrent_session_renewal(ok):
    api = connection()
    api._start_time -= 601

    async def renew():
        await asyncio.sleep(0)
        return ok

    api.async_authorize = AsyncMock(side_effect=renew)
    results = await asyncio.gather(*(api._ensure_session() for _ in range(4)), return_exceptions=True)
    api.async_authorize.assert_awaited_once()
    for result in results:
        if ok:
            assert result is None
        else:
            assert isinstance(result, HomeAssistantError)


@pytest.mark.asyncio
@pytest.mark.parametrize("status,body", [
    (503, {"payload": {"resultCode": "0"}}), (200, {}), (200, {"payload": None}),
    (200, {"payload": {"resultCode": 7}}), (200, ValueError("bad JSON")),
])
async def test_command_response_rejected_without_retry(status, body):
    api = connection()
    response = api._session.post.return_value.__aenter__.return_value
    response.status = status
    response.json = AsyncMock(side_effect=[body])
    with pytest.raises(HomeAssistantError):
        await api.async_set("mac", "WM", {})
    api._session.post.assert_called_once()


@pytest.mark.asyncio
async def test_setup_partial_outage_recovers_and_unloads():
    api = connection()
    hass = api._hass
    hass.data = {}
    hass.loop = asyncio.get_running_loop()
    hass.config_entries.async_forward_entry_setups = AsyncMock()
    hass.config_entries.async_unload_platforms = AsyncMock(return_value=True)
    entry = MagicMock(unique_id="test", options={})
    api._appliances = [appliance(), appliance("TD")]
    api.async_authorize = AsyncMock(return_value=True)
    api.async_get_context = AsyncMock(side_effect=[{}, context(machMode="2"), context(machMode="1")])
    api.load_commands = AsyncMock(return_value={})
    api.load_statistics = AsyncMock(return_value={"programsCounter": 1})
    storage = AsyncMock()
    storage.async_load.return_value = {}
    with (patch.object(hon, "HonConnection", return_value=api),
          patch("custom_components.hon.cycles.cycle_store", return_value=storage)):
        assert await hon.async_setup_entry(hass, entry)
    storage.async_save.assert_awaited_once()
    assert api.appliances == [appliance("TD")]
    assert api.device_for_mac("mac-WM") is None
    entry.async_create_background_task.assert_not_called()
    coord = await api.async_get_existing_coordinator("mac-WM")
    await coord.async_refresh()
    hass.config_entries.async_schedule_reload.assert_called_once_with(entry.entry_id)
    entry.async_on_unload.call_args.args[0]()
    assert await hon.async_unload_entry(hass, entry)
    api._session.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_failed_setup_closes_http_session():
    api = connection()
    api.async_authorize = AsyncMock(return_value=False)
    with patch.object(hon, "HonConnection", return_value=api), pytest.raises(ConfigEntryNotReady):
        await hon.async_setup_entry(api._hass, MagicMock())
    api._session.close.assert_awaited_once()

def call(**data):
    return SimpleNamespace(data=data)


@pytest.mark.asyncio
@pytest.mark.parametrize("key,value", [
    ("device", "one"), ("device_id", ["one"]), ("device_id", "one"),
    ("entity_id", "sensor.mode"), ("entity_id", ["sensor.mode"]),
])
async def test_scalar_list_and_duplicate_targets(key, value):
    with patch.object(hon.er, "async_get") as reg:
        reg.return_value.async_get.side_effect = {"sensor.mode": SimpleNamespace(device_id="one")}.get
        assert hon.get_device_ids(None, call(**{key: value})) == ["one"]
        assert hon.get_device_ids(None, call(entity_id="sensor.mode", device_id="one")) == ["one"]


@pytest.mark.parametrize("params", ["[1]", "broken", 2, {"a": []}, {"a": None}])
def test_invalid_parameter_payload(params):
    with pytest.raises(ServiceValidationError):
        hon.get_parameters(call(parameters=params))


@pytest.mark.asyncio
async def test_registered_actions_and_multi_account_routing():
    api = connection()
    hass = api._hass
    hass.data = {}
    hass.config.time_zone = "UTC"
    hass.config_entries.async_forward_entry_setups = AsyncMock()
    api.async_authorize = AsyncMock(return_value=True)
    with patch.object(hon, "HonConnection", return_value=api):
        await hon.async_setup_entry(hass, MagicMock(unique_id="first", options={}))
    handlers = {item.kwargs["service"]: item.kwargs["service_func"]
                for item in hass.services.async_register.call_args_list}
    other = connection()
    hass.data["hon"]["other"] = other
    dev, coord, transport = device()
    other._coordinator_dict["mac-WM"] = coord
    coord.async_set = AsyncMock()
    coord.async_request_refresh = AsyncMock()
    transport.load_commands.return_value = catalogue(["first"])
    await dev.load_commands()
    transport.send_command.return_value = True
    target = SimpleNamespace(identifiers={("other", "invalid"), ("hon", "mac-WM", "WM")})
    with patch("custom_components.hon.hon.dr.async_get") as registry:
        registry.return_value.async_get.side_effect = {"washer": target}.get
        await handlers["start_program"](call(device_id="washer", program="first",
                                             parameters="{'temp':30, 'spinSpeed':400}"))
        transport.send_command.assert_awaited_once()
        assert transport.send_command.await_args.args[2]["spinSpeed"] == "400"
        with pytest.raises(ServiceValidationError):
            await handlers["start_program"](call(device_id=["washer", "missing"], program="first"))
        transport.send_command.assert_awaited_once()
        with pytest.raises(ServiceValidationError):
            await handlers["start_program"](call(program="first"))
        await handlers["send_custom_request"](call(device="washer", parameters={"a": "1"}))
        coord.async_set.assert_awaited_once_with({"a": "1"})
        with pytest.raises(HomeAssistantError, match="already requested"):
            await handlers["turn_on_washingmachine"](call(device="washer", temp="30", rinseIterations=2.0))
        dev.start_blocked_until = 0  # simulate expiry before testing the legacy action
        await handlers["turn_on_washingmachine"](call(device="washer", temp="30", rinseIterations=2.0))
        assert coord.async_set.await_args.args[0]["rinseIterations"] == "2"
        transport.send_command.return_value = False
        with pytest.raises(HomeAssistantError):
            await handlers["update_settings"](call(device_id="washer", parameters={"echoStatus": 1}))
        dev.attributes["parameters"]["remoteCtrValid"] = "0"
        with pytest.raises(HomeAssistantError, match="remote control"):
            await handlers["start_program"](call(device_id="washer", program="first"))
        with pytest.raises(HomeAssistantError, match="remote control"):
            await handlers["turn_on_washingmachine"](call(device="washer"))
        assert coord.async_set.await_count == 2
        api._session.post.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("status,body", [(400, {"payload": {}}), (200, None),
                                         (200, {"payload": {"resultCode": 12}})])
async def test_invalid_http_snapshot(status, body):
    api = connection()
    response = api._session.get.return_value.__aenter__.return_value
    response.status = status
    response.json = AsyncMock(return_value=body)
    with pytest.raises(UpdateFailed):
        await api.async_get_context(MagicMock())


@pytest.mark.asyncio
async def test_context_failure_before_discovery_is_retryable():
    api = connection()
    api._hass.data = {}
    api._hass.loop = asyncio.get_running_loop()
    api._appliances = [appliance()]
    api.async_authorize = AsyncMock(return_value=True)
    api.async_get_context = AsyncMock(return_value={})
    with (patch.object(hon, "HonConnection", return_value=api),
          patch("custom_components.hon.cycles.cycle_store", return_value=AsyncMock()),
          pytest.raises(ConfigEntryNotReady)):
        await hon.async_setup_entry(api._hass, MagicMock())
    api._session.close.assert_awaited_once()
    assert "hon" not in api._hass.data

@pytest.mark.asyncio
async def test_delivered_command_contains_selected_values_and_keeps_cycle_state():
    dev, _, api = device()
    commands = catalogue(["one"])
    commands["startProgram"]["startProgram.one"]["parameters"]["machMode"] = {
        "typology": "fixed", "fixedValue": "2"
    }
    api.load_commands.return_value = commands
    await dev.load_commands()
    api.async_get_context.return_value = context(machMode="1", spinSpeed="0", temp="0")
    await dev.load_context()
    connection_api = connection()
    response = connection_api._session.post.return_value.__aenter__.return_value
    response.status = 200
    response.json = AsyncMock(return_value={"payload": {"resultCode": 0}})
    api.send_command.side_effect = connection_api.send_command
    await dev.start_command("one", {"temp": 30, "spinSpeed": 400}).send()
    payload = connection_api._session.post.call_args.kwargs["json"]
    assert payload["programName"] == "PROGRAMS.WM_WD.ONE"
    assert payload["parameters"]["temp"] == "30"
    assert payload["parameters"]["spinSpeed"] == "400"
    assert dev.get("machMode") == "1"
    assert dev.get("temp") == "30"
    assert payload["transactionId"].endswith(payload["timestamp"])


@pytest.mark.asyncio
async def test_bad_login_response_does_not_log_body(caplog):
    api = connection()
    response = api._session.get.return_value.__aenter__.return_value
    response.status = 200
    response.json = AsyncMock(return_value={"session_id": "test"})
    response = api._session.post.return_value.__aenter__.return_value
    response.status = 200
    response.json = AsyncMock(return_value={"unexpected": "example-private-text"})
    response.text = AsyncMock(return_value="example-private-text")
    assert not await api.async_authorize()
    assert "example-private-text" not in caplog.text
    response.text.assert_not_awaited()
