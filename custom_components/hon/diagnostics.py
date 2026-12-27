"""Operational diagnostics without account, network or appliance identifiers."""

from .const import DOMAIN


def connection_state(coordinator):
    if not coordinator.last_update_success:
        return "unreachable"
    if coordinator.data is False:
        return "stale"
    device = coordinator.device
    if (device.get("attributes.lastConnEvent.category") == "DISCONNECTED"
            or (device.appliance_type in ("WM", "TD", "WD") and str(device.get("machMode")) == "0")):
        return "offline"
    return "online"


def listener_state(hon, device):
    if hon.realtime is None:
        return "disabled"
    return hon.realtime.status(device.mac_address)


async def async_get_config_entry_diagnostics(hass, entry):
    """Only allow listed fields through, including when the device is offline."""
    hon = hass.data[DOMAIN][entry.unique_id]
    devices = []
    for coordinator in hon.coordinators:
        device = coordinator.device
        if device is None:
            continue
        devices.append({
            "type": device.appliance_type,
            "connection": connection_state(coordinator),
            "last_success": coordinator.last_success.isoformat() if coordinator.last_success else None,
            "last_response_ms": coordinator.response_ms,
            "consecutive_failures": coordinator.failed_polls,
            "commands": "pending" if device.mac_address in hon.pending else device.command_status,
            "mqtt": listener_state(hon, device),
            "update_source": coordinator.update_source,
            "update_details": coordinator.update_details,
            "poll_seconds": int(coordinator.update_interval.total_seconds()),
            "mqtt_details": hon.realtime.diagnostics(device.mac_address) if hon.realtime else {},
        })
        if hon.realtime and (capture := hon.realtime.captures.get(device.mac_address)):
            if data := capture.export():
                devices[-1]["mqtt_capture"] = data
    return {"appliances": devices}
