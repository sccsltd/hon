"""Use hOn notifications for verified snapshots and opt-in live countdowns.

MQTT transport adapted from Pedro Lourenço Duarte, gvigroux/hon PR 410
(commit a8639fd, MIT). The periodic coordinator poll remains enabled.
"""

import asyncio
import json
import logging
import secrets
import ssl
from datetime import datetime, timezone
from urllib.parse import quote

from homeassistant.core import callback

from .primary import PrimaryUpdates
from .recording import MessageCapture

_LOGGER = logging.getLogger(__name__)

MQTT_HOST = "a30f6tqw0oh1x0-ats.iot.eu-west-1.amazonaws.com"
MQTT_PORT = 443
MQTT_AUTHORIZER = "candy-iot-authorizer"
KEEPALIVE = 60
CONNECT_TIMEOUT = 30
RETRY_MIN = 30
RETRY_MAX = 600
REFRESH_INTERVAL = 5

STATUS_TOPIC = "appliancestatus"
PRESENCE_TOPIC = "/presence/"


def parse_parameters(payload):
    """Return {name: value} from a status message, or {} when it can't be read."""
    try:
        return {
            item["parName"]: item["parNewVal"]
            for item in json.loads(payload).get("parameters", [])
            if item.get("parNewVal") is not None
        }
    except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
        return {}


class HonRealtime:
    """Keeps one MQTT connection open and hands each message to the right coordinator."""

    def __init__(self, hass, hon):
        self._hass = hass
        self._hon = hon
        self._status = "disconnected"
        self._subscribed = set()
        self._last_message = {}
        self._message_count = {}
        self.captures = {}
        self._connections = 0
        self._connected_at = None
        self._last_request = {}
        self._pending = {}
        self._closed = False
        self._shutdown = asyncio.Event()
        self._finish = None
        self._primary = set()

    def capture_for(self, mac):
        if self._closed or mac not in self.topics().values():
            return None
        if mac not in self.captures:
            self.captures[mac] = MessageCapture(self._hass)
        return self.captures[mac]

    def status(self, mac):
        if mac not in self.topics().values():
            return "unsupported"
        return self._status

    def diagnostics(self, mac):
        """Report counts and timestamps without exposing account topics."""
        expected = {topic for topic, owner in self.topics().items() if owner == mac}
        if not expected:
            return {}
        last = self._last_message.get(mac)
        age = max(0, int((datetime.now(timezone.utc) - last).total_seconds())) if last else None
        return {
            "subscribed_topics": len(expected & self._subscribed),
            "expected_topics": len(expected),
            "last_message": last.isoformat() if last else None,
            "last_message_age_seconds": age,
            "message_count": self._message_count.get(mac, 0),
            "reconnects": max(0, self._connections - 1),
        }

    @callback
    def close(self):
        self._closed = True
        for capture in self.captures.values():
            capture.clear()
        self.captures.clear()
        for primary in self._primary:
            primary.close()
        self._primary.clear()
        self._shutdown.set()
        if self._finish:
            self._finish("disconnected")
        self._status = "disconnected"
        self._subscribed.clear()
        for handle in self._pending.values():
            handle.cancel()
        self._pending.clear()

    async def run(self):
        """Stay connected until cancelled, with a fresh session for every attempt."""
        delay = RETRY_MIN
        while not self._closed:
            self._connected_at = None
            try:
                await self._connect_once()
            except asyncio.CancelledError:
                raise
            except Exception as err:  # the poll covers for it, so never fail the setup
                _LOGGER.debug("hOn real-time channel failed: %s", type(err).__name__)
            if self._closed:
                return
            if (self._connected_at is not None
                    and self._hass.loop.time() - self._connected_at >= KEEPALIVE):
                delay = RETRY_MIN
            _LOGGER.debug("hOn real-time channel closed, next attempt in %s s", delay)
            try:
                async with asyncio.timeout(delay):
                    await self._shutdown.wait()
            except TimeoutError:
                pass
            delay = min(delay * 2, RETRY_MAX)

    def topics(self):
        """Map every topic worth listening to to the appliance it belongs to."""
        result = {}
        for appliance in self._hon.appliances:
            if appliance.get("applianceTypeName") not in ("WM", "WD", "TD"):
                continue
            topics = appliance.get("topics")
            subscriptions = topics.get("subscribe") if isinstance(topics, dict) else None
            if not isinstance(subscriptions, list):
                continue
            for topic in subscriptions:
                if not isinstance(topic, str) or "+" in topic or "#" in topic:
                    continue
                if STATUS_TOPIC in topic or PRESENCE_TOPIC in topic:
                    result[topic] = appliance["macAddress"]
        return result

    async def _connect_once(self):
        self._status = "disconnected"
        signature = await self._hon.async_get_mqtt_signature()
        topics = self.topics()
        if not signature or not topics or self._closed:
            return

        loop = self._hass.loop
        closed = asyncio.Event()
        ready = asyncio.Event()
        pending = {}  # Message IDs are owned by the Paho thread.

        def finish(status):
            if not closed.is_set():
                self._status = "disconnected" if self._closed else status
                self._subscribed.clear()
                closed.set()
                ready.set()
                for primary in self._primary:
                    primary.link(False)

        def acknowledged(topic):
            if self._closed or closed.is_set():
                return
            self._subscribed.add(topic)
            if len(self._subscribed) == len(topics):
                self._status = "connected"
                self._connections += 1
                self._connected_at = loop.time()
                ready.set()
                # Presence alone cannot report a start or a finish.
                for mac in {owner for topic, owner in topics.items() if STATUS_TOPIC in topic}:
                    device = self._hon.device_for_mac(mac)
                    if device is not None and isinstance(device.coordinator.primary, PrimaryUpdates):
                        primary = device.coordinator.primary
                        self._primary.add(primary)
                        primary.link(True)

        def deliver(topic, payload):
            if not closed.is_set() and topic in self._subscribed:
                self.handle_message(topic, topics[topic], payload)

        # Paho callbacks run on its network thread. Only the HA loop changes state.
        def on_connect(client, userdata, flags, reason_code, properties):
            if reason_code.is_failure:
                loop.call_soon_threadsafe(finish, "rejected")
                return
            for topic in topics:
                rc, mid = client.subscribe(topic)
                if rc != 0 or mid is None or mid in pending:
                    loop.call_soon_threadsafe(finish, "subscription_failed")
                    return
                pending[mid] = topic

        def on_subscribe(client, userdata, mid, reason_codes, properties):
            topic = pending.pop(mid, None)
            if topic is None:
                return
            if not reason_codes or len(reason_codes) != 1 or reason_codes[0].is_failure:
                loop.call_soon_threadsafe(finish, "subscription_failed")
                return
            loop.call_soon_threadsafe(acknowledged, topic)

        def on_disconnect(client, userdata, flags, reason_code, properties):
            loop.call_soon_threadsafe(finish, "disconnected")

        def on_message(client, userdata, message):
            if not message.retain and message.topic in topics:
                loop.call_soon_threadsafe(deliver, message.topic, message.payload)

        client = await self._hass.async_add_executor_job(self._create_client, signature)
        client.on_connect = on_connect
        client.on_subscribe = on_subscribe
        client.on_disconnect = on_disconnect
        client.on_message = on_message
        try:
            if self._closed:
                return
            self._finish = finish
            self._status = "subscribing"
            client.connect_async(MQTT_HOST, MQTT_PORT, KEEPALIVE)
            if client.loop_start() != 0:
                return
            try:
                async with asyncio.timeout(CONNECT_TIMEOUT):
                    await ready.wait()
            except TimeoutError:
                finish("timeout")
                return
            await closed.wait()
        finally:
            finish("disconnected")
            self._finish = None
            client.on_message = None
            await self._hass.async_add_executor_job(self._stop_client, client)

    def _create_client(self, signature):
        # Imported here because it is slow and this runs outside the event loop
        import paho.mqtt.client as mqtt

        client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"{self._hon.mobile_id}_{secrets.token_hex(8)}",
            transport="websockets",
            protocol=mqtt.MQTTv5,
            reconnect_on_failure=False,  # the credentials expire, so run() reconnects with new ones
        )
        client.username_pw_set(
            f"?x-amz-customauthorizer-name={MQTT_AUTHORIZER}"
            f"&x-amz-customauthorizer-signature={quote(signature, safe='')}"
            f"&token={self._hon.id_token}"
        )
        client.ws_set_options(path="/mqtt")
        client.tls_set_context(ssl.create_default_context())
        return client

    @staticmethod
    def _stop_client(client):
        try:
            client.disconnect()
        finally:
            client.loop_stop()

    @callback
    def handle_message(self, topic, mac, payload):
        """Verify control and cycle changes over HTTP, even in primary mode."""
        device = self._hon.device_for_mac(mac)
        if self._closed or device is None:
            return
        now = self._last_message[mac] = datetime.now(timezone.utc)
        self._message_count[mac] = self._message_count.get(mac, 0) + 1
        if capture := self.captures.get(mac):
            capture.append(now, PRESENCE_TOPIC in topic, payload)
        primary = device.coordinator.primary
        if PRESENCE_TOPIC not in topic:
            values = parse_parameters(payload)
            watched = {"machMode", "prPhase", "errors", "error", "remoteCtrValid", "onOffStatus", "doorStatus"}
            if isinstance(primary, PrimaryUpdates):
                watched.add("prCode")
            changed = any(str(device.get(key)) != str(values[key]) for key in watched & values.keys())
            if not changed and not (isinstance(primary, PrimaryUpdates) and primary.receive(payload, now)):
                return
        if isinstance(primary, PrimaryUpdates):
            primary.invalidate(follow_up=True)
        loop = self._hass.loop
        due = self._last_request.get(mac, -REFRESH_INTERVAL) + REFRESH_INTERVAL
        if loop.time() < due:
            if mac not in self._pending:
                self._pending[mac] = loop.call_at(due, self._refresh, mac)
            return
        self._refresh(mac)

    @callback
    def _refresh(self, mac):
        if handle := self._pending.pop(mac, None):
            handle.cancel()
        device = self._hon.device_for_mac(mac)
        if self._closed or device is None:
            return
        self._last_request[mac] = self._hass.loop.time()
        self._hass.async_create_task(device.coordinator.async_request_refresh())
