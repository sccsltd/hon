import asyncio
import base64
from datetime import datetime, timezone
import hashlib
import json
import logging
import secrets
import time

import aiohttp
from homeassistant.const import CONF_EMAIL, CONF_PASSWORD
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers.update_coordinator import UpdateFailed

_LOGGER = logging.getLogger(__name__)

from .const import (
    DOMAIN,
    CONF_ID_TOKEN,
    CONF_COGNITO_TOKEN,
    CONF_REFRESH_TOKEN,
    API_URL,
    APP_VERSION,
    OS_VERSION,
    OS,
    DEVICE_MODEL,
)

# CIAM access tokens expire after ~15 minutes, so refresh well before that.
SESSION_TIMEOUT     = 600 # seconds

from .base import HonBaseCoordinator



class HonConnection:
    def __init__(self, hass, entry, email = None, password = None) -> None:
        self._hass = hass
        self._entry = entry
        self._coordinator_dict  = {}
        self._mobile_id = secrets.token_hex(8)

        # Only used during registration (Login/password check)
        if( email != None ) and ( password != None ):
            self._email = email
            self._password = password
        else:
            self._email = entry.data[CONF_EMAIL]
            self._password = entry.data[CONF_PASSWORD]
            self._id_token = entry.data.get(CONF_ID_TOKEN, "")
            self._refresh_token = entry.data.get(CONF_REFRESH_TOKEN, "")
            self._cognitoToken = entry.data.get(CONF_COGNITO_TOKEN, "")

        self._start_time = time.monotonic()
        self._renew_lock = asyncio.Lock()
        self._retry_after = 0.0
        self._retry_delay = 30
        self._generation = 0
        self._next_forced_login = 0.0

        self._header = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/102.0.0.0 Safari/537.36"
        }
        self._session = aiohttp.ClientSession(
            headers=self._header, timeout=aiohttp.ClientTimeout(total=20)
        )
        self._appliances = []
        self.pending = set()
        self.realtime = None

    async def async_close(self):
        if self.realtime is not None:
            self.realtime.close()
        await self._session.close()

    @property
    def coordinators(self):
        return self._coordinator_dict.values()

    @property
    def appliances(self):
        return [item for item in self._appliances if item["macAddress"] not in self.pending]

    @property
    def mobile_id(self):
        return self._mobile_id

    @property
    def id_token(self):
        return self._id_token

    async def async_get_mqtt_signature(self):
        data = await self._read_payload(f"{API_URL}/auth/v1/introspection", {})
        return data.get("tokenSigned")

    async def async_get_existing_coordinator(self, mac):
        if mac in self._coordinator_dict:
            return self._coordinator_dict[mac]
        return None

    async def async_get_coordinator(self, appliance):
        mac = appliance.get("macAddress", "")
        if mac in self._coordinator_dict:
            return self._coordinator_dict[mac]
        coordinator = HonBaseCoordinator(self._hass, self, appliance, config_entry=self._entry)
        self._coordinator_dict[mac] = coordinator
        return coordinator


    async def _ensure_session(self, rejected_generation=None):
        """Share a renewal between all reads that used the same expired tokens."""
        async with self._renew_lock:
            now = time.monotonic()
            if rejected_generation == self._generation:
                if now < self._next_forced_login:
                    raise UpdateFailed("hOn returned HTTP 401 after session renewal")
                self._start_time = float("-inf")
            if now - self._start_time < SESSION_TIMEOUT:
                return
            if now >= self._retry_after:
                if await self.async_authorize():
                    self._generation += 1
                    self._start_time = time.monotonic()
                    self._retry_after = 0
                    self._retry_delay = 30
                    # An optional endpoint may reject even a fresh token. Avoid a
                    # login loop while other endpoints continue to work.
                    self._next_forced_login = self._start_time + 30
                    return
                self._retry_after = time.monotonic() + self._retry_delay
                self._retry_delay = min(600, self._retry_delay * 2)
            raise HomeAssistantError("Unable to renew the hOn connection")

    async def async_authorize(self):
        """Authenticate against the hOn CIAM endpoint and load the appliances.

        Replaces the legacy Salesforce Aura / OAuth2 login that Haier retired in
        2026-06: the app now logs in through /ciam/authorize + /ciam/token (PKCE)
        and reads appliances from /unified-api/v1/view/appliance-list. The old
        /commands/v1/appliance endpoint now returns an empty list.
        """
        try:
            return await self._login()
        except (aiohttp.ClientError, TimeoutError, ValueError, KeyError, TypeError, AttributeError):
            # Login requests may contain credentials in the URL.
            _LOGGER.warning("hOn authentication service unavailable or invalid response")
            return False

    async def _login(self):
        # PKCE (S256) verifier + challenge
        code_verifier = base64.urlsafe_b64encode(secrets.token_bytes(64)).rstrip(b"=").decode()
        code_challenge = base64.urlsafe_b64encode(
            hashlib.sha256(code_verifier.encode()).digest()
        ).rstrip(b"=").decode()

        # 1) Submit credentials, receive a one-time session id
        params = {
            "username": self._email,
            "password": self._password,
            "code_challenge": code_challenge,
        }
        async with self._session.get(f"{API_URL}/ciam/authorize", params=params) as resp:
            if resp.status != 200:
                _LOGGER.error("Unable to connect to the CIAM authorize service: " + str(resp.status))
                return False
            session_id = (await resp.json()).get("session_id")
            if not session_id:
                _LOGGER.error("Unable to get [session_id] - check your email/password")
                return False

        # 2) Exchange the session id (+ PKCE verifier) for the tokens
        async with self._session.post(
            f"{API_URL}/ciam/token",
            json={"session_id": session_id, "code_verifier": code_verifier},
        ) as resp:
            if resp.status != 200:
                _LOGGER.error("hOn token request failed (HTTP %s)", resp.status)
                return False
            try:
                tokens = (await resp.json())["tokens"]
                self._cognitoToken = tokens["cognito_token"]
                self._id_token = tokens["id_token"]
                self._refresh_token = tokens.get("refresh_token", "")
            except (KeyError, TypeError):
                _LOGGER.error("Invalid hOn token response (HTTP %s)", resp.status)
                return False

        # 3) Load the appliance list from the unified-api view
        url = f"{API_URL}/unified-api/v1/view/appliance-list"
        async with self._session.post(url, headers=self._headers, json={"deviceId": "homeassistant"}) as resp:
            if resp.status != 200:
                _LOGGER.error("hOn appliance list failed (HTTP %s)", resp.status)
                return False
            try:
                json_data = await resp.json()
                appliances = json_data["modules"]["applianceList"]["payload"]["appliances"]
                if not isinstance(appliances, list):
                    return False
            except (KeyError, TypeError):
                _LOGGER.error("Invalid appliance list (HTTP %s)", resp.status)
                return False

            _LOGGER.debug("Found %d appliances", len(appliances))

            # Keep only appliances that expose a MAC address and a type id
            self._appliances = [
                appliance for appliance in appliances
                if isinstance(appliance, dict) and appliance.get("macAddress")
                and "applianceTypeId" in appliance and appliance.get("applianceTypeName")
            ]

        self._start_time = time.monotonic()
        return True


    async def load_commands(self, appliance):
        params = {
            "applianceType": appliance["applianceTypeId"],
            "code": appliance["code"],
            "applianceModelId": appliance["applianceModelId"],
            "firmwareId": appliance["eepromId"],
            "macAddress": appliance["macAddress"],
            "fwVersion": appliance["fwVersion"],
            "os": OS,
            "appVersion": APP_VERSION,
            "series": appliance.get("series", ""),
        }
        url = f"{API_URL}/commands/v1/retrieve"
        data = await self._get_json(url, params)
        if not isinstance(data, dict) or not isinstance(data.get("payload"), dict):
            raise UpdateFailed("Invalid command response")
        result = data["payload"]
        if not result:
            return {}
        if str(result.pop("resultCode", None)) != "0":
            raise UpdateFailed("hOn rejected command discovery")
        _LOGGER.debug("Received %d hOn command catalogue entries", len(result))
        return result

    async def async_get_context(self, device):

        params = {
            "macAddress": device.mac_address,
            "applianceType": device.appliance_type,
            "category": "CYCLE"
        }
        url = f"{API_URL}/commands/v1/context"
        return await self._read_payload(url, params)

    async def load_statistics(self, device):
        params = {"macAddress": device.mac_address, "applianceType": device.appliance_type}
        return await self._read_payload(f"{API_URL}/commands/v1/statistics", params)

    async def _get_json(self, url, params):
        """Retry an authenticated read once, releasing the first response before login."""
        await self._ensure_session()
        for attempt in range(2):
            generation = self._generation
            async with self._session.get(url, params=params, headers=self._headers) as response:
                if response.status == 200:
                    try:
                        return await response.json()
                    except (ValueError, aiohttp.ContentTypeError) as err:
                        raise UpdateFailed("Invalid hOn response") from err
                if response.status != 401 or attempt:
                    raise UpdateFailed(f"hOn returned HTTP {response.status}")
            await self._ensure_session(rejected_generation=generation)

    async def _read_payload(self, url, params):
        data = await self._get_json(url, params)
        payload = data.get("payload") if isinstance(data, dict) else None
        if not isinstance(payload, dict) or str(payload.get("resultCode", "0")) != "0":
            raise UpdateFailed("hOn returned no usable data")
        return payload

    @property
    def _headers(self):
        return {
            "Content-Type": "application/json",
            "cognito-token": self._cognitoToken,
            "id-token": self._id_token,
        }

    async def async_set(self, mac, typeName, parameters):

        await self._ensure_session()

        timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        command = json.loads("{}")
        command["macAddress"] = mac
        command["commandName"] = "startProgram"
        command["applianceOptions"] = json.loads("{}")
        command["programName"] = "PROGRAMS." + typeName + ".HOME_ASSISTANT"
        command["ancillaryParameters"] = json.loads(
            '{"programFamily":"[standard]", "remoteActionable": "1", "remoteVisible": "1"}'
        )
        command["applianceType"] = typeName
        command["attributes"] = json.loads(
            '{"prStr":"HOME_ASSISTANT", "channel":"googleHome", "origin": "conversationalVoice"}'
        )
        if typeName == "WM":
            command["attributes"] = json.loads(
            '{"prStr":"HOME_ASSISTANT", "channel":"googleHome", "origin": "conversationalVoice", "energyLabel": "0"}'
        )
        command["device"] = json.loads(
            '{"mobileId":"xxxxxxxxxxxxxxxxxxx", "mobileOs": "android", "osVersion": "31", "appVersion": "1.53.4", "deviceModel": "lito"}'
        )
        command["parameters"] = parameters
        command["timestamp"] = timestamp
        command["transactionId"] = mac + "_" + command["timestamp"]

        return await self._post_command(command)

    async def _post_command(self, command):
        """Never retry a command automatically, even on an ambiguous reply."""
        generation = self._generation
        try:
            async with self._session.post(
                f"{API_URL}/commands/v1/send", headers=self._headers, json=command
            ) as resp:
                if resp.status == 401 and generation == self._generation:
                    self._start_time = float("-inf")
                if resp.status != 200:
                    raise HomeAssistantError(f"hOn command returned HTTP {resp.status}")
                data = await resp.json()
        except (ValueError, aiohttp.ClientError, TimeoutError) as err:
            raise HomeAssistantError("Could not confirm hOn command delivery") from err
        payload = data.get("payload") if isinstance(data, dict) else None
        if not isinstance(payload, dict) or "resultCode" not in payload:
            raise HomeAssistantError("Missing hOn command result")
        if str(payload["resultCode"]) != "0":
            raise HomeAssistantError(f"hOn rejected the command (code {payload['resultCode']})")
        return True

    async def send_command(self, device, command, parameters, ancillary_parameters):

        await self._ensure_session()

        now = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        command = {
            "macAddress": device.mac_address,
            "timestamp": now,
            "commandName": command,
            "transactionId": f"{device.mac_address}_{now}",
            "applianceOptions": device.commands_options,
            "device": {
                "mobileId": self._mobile_id,
                "mobileOs": OS,
                "osVersion": OS_VERSION,
                "appVersion": APP_VERSION,
                "deviceModel": DEVICE_MODEL
            },
            "attributes": {
                "channel": "mobileApp",
                "origin": "standardProgram",
                "energyLabel": "0"
            },
            "ancillaryParameters": ancillary_parameters,
            "parameters": parameters,
            "applianceType": device.appliance_type
        }

        program = parameters.get("program") or ancillary_parameters.get("program")

        if command["commandName"] == "startProgram" and program:
            if device.appliance_type in ["WM", "WD"]:
                command["programName"] = (
                    f"PROGRAMS.WM_WD.{program.upper()}"
                )

        return await self._post_command(command)

    def device_for_mac(self, mac):
        coordinator = self._coordinator_dict.get(mac)
        if coordinator and mac not in self.pending:
            return coordinator.device
        return None


def get_hOn_mac(device_id, hass):
    device = dr.async_get(hass).async_get(device_id)
    identifiers = device.identifiers if device else ()
    matches = {item[1] for item in identifiers if len(item) >= 2 and item[0] == DOMAIN}
    if len(matches) != 1:
        raise ServiceValidationError("Select a valid hOn appliance")
    return matches.pop()
