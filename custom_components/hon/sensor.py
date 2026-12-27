import logging
from datetime import datetime, timedelta, timezone

from homeassistant.core import callback
from homeassistant.components.sensor import (
    SensorEntity,
    SensorDeviceClass,
    SensorStateClass,
    SensorEntityDescription,
)

from homeassistant.helpers.update_coordinator import CoordinatorEntity
from homeassistant.const import (
    EntityCategory,
    UnitOfTime,
    UnitOfEnergy,
    UnitOfPower,
    UnitOfTemperature,
    UnitOfMass,
    UnitOfVolume,
    UnitOfDensity,
    UnitOfRatio,
    REVOLUTIONS_PER_MINUTE,
    PERCENTAGE,
)

from homeassistant.config_entries import ConfigEntry
from homeassistant.util import dt as dt_util

from .const import DOMAIN, APPLIANCE_TYPE
from .cycles import LAUNDRY
from .diagnostics import connection_state, listener_state
from .base import HonBaseCoordinator, HonBaseSensorEntity


_LOGGER = logging.getLogger(__name__)

async def async_setup_entry(hass, entry: ConfigEntry, async_add_entities) -> None:

    hon = hass.data[DOMAIN][entry.unique_id]

    appliances = []
    for appliance in hon.appliances:

        coordinator = await hon.async_get_coordinator(appliance)
        device = coordinator.device

        appliances.append(HonBaseProgramName(hass, coordinator, entry, appliance))
        if device.appliance_type in LAUNDRY:
            appliances.append(HonLaundrySummary(coordinator, hon))
            appliances.append(HonDiagnosticSensor(coordinator, hon, "update_source", "Update source"))
        for key, name in (("connection", "Connection"), ("last_success", "Last successful update"),
                          ("response_ms", "Cloud response time"), ("mqtt", "MQTT status")):
            if key != "mqtt" or device.appliance_type in LAUNDRY:
                appliances.append(HonDiagnosticSensor(coordinator, hon, key, name))

        if device.has("machMode"):
            appliances.extend([HonBaseMode(hass, coordinator, entry, appliance)])
        
        if device.has("temp"):
            appliances.extend([HonBaseTemperature(hass, coordinator, entry, appliance, "temp",        "Temperature")])
        if device.has("tempEnv"):
            appliances.extend([HonBaseTemperature(hass, coordinator, entry, appliance, "tempEnv",     "Environment temperature")])
        if device.has("tempIndoor"):
            appliances.extend([HonBaseTemperature(hass, coordinator, entry, appliance, "tempIndoor",  "Indoor temperature")])
        if device.has("tempOutdoor"):
            appliances.extend([HonBaseTemperature(hass, coordinator, entry, appliance, "tempOutdoor", "Outdoor temperature")])
        if device.has("tempSel"):
            appliances.extend([HonBaseTemperature(hass, coordinator, entry, appliance, "tempSel",     "Selected temperature")])
        if device.has("tempSelZ1"):
            appliances.extend([HonBaseTemperature(hass, coordinator, entry, appliance, "tempSelZ1",   "Selected temperature zone 1")])
        if device.has("tempSelZ2"):
            appliances.extend([HonBaseTemperature(hass, coordinator, entry, appliance, "tempSelZ2",   "Selected temperature zone 2")])
        if device.has("tempSelZ3"):
            appliances.extend([HonBaseTemperature(hass, coordinator, entry, appliance, "tempSelZ3",   "Selected temperature zone 3")])
        if device.has("tempSelZ4"):
            appliances.extend([HonBaseTemperature(hass, coordinator, entry, appliance, "tempSelZ4",   "Selected temperature zone 4")])
        if device.has("tempZ1"):
            appliances.extend([HonBaseTemperature(hass, coordinator, entry, appliance, "tempZ1",      "Temperature zone 1")])
        if device.has("tempZ2"):
            appliances.extend([HonBaseTemperature(hass, coordinator, entry, appliance, "tempZ2",      "Temperature zone 2")])
        if device.has("tempZ3"):
            appliances.extend([HonBaseTemperature(hass, coordinator, entry, appliance, "tempZ3",      "Temperature zone 3")])
        if device.has("tempZ4"):
            appliances.extend([HonBaseTemperature(hass, coordinator, entry, appliance, "tempZ4",      "Temperature zone 4")])

        # AW Domestic hot water sensors
        if device.has("tempDhw"):
            appliances.extend([HonBaseTemperature(hass, coordinator, entry, appliance, "tempDhw",      "Temperature domestic hot water")])
        if device.has("tempSelDhw"):
            appliances.extend([HonBaseTemperature(hass, coordinator, entry, appliance, "tempSelDhw",   "Selected temperature domestic hot water")])

        if device.has("remainingTimeMM"):
            appliances.extend([HonBaseStart(hass, coordinator, entry, appliance)])
            appliances.extend([HonBaseEnd(hass, coordinator, entry, appliance)])
            appliances.extend([HonBaseRemainingTime(hass, coordinator, entry, appliance)])

        if (device.getInt("humidity") or 0) > 0:
            appliances.extend([HonBaseHumidity(hass, coordinator, entry, appliance, "", "")])
        if (device.getInt("humidityZ1") or 0) > 0:
            appliances.extend([HonBaseHumidity(hass, coordinator, entry, appliance, "Z1", "zone 1")])
        if (device.getInt("humidityZ2") or 0) > 0:
            appliances.extend([HonBaseHumidity(hass, coordinator, entry, appliance, "Z2", "zone 2")])
        if (device.getFloat("humidityIndoor") or 0) > 0:
            appliances.extend([HonBaseHumidity(hass, coordinator, entry, appliance, "Indoor", "indoor")])
        if (device.getFloat("humidityOutdoor") or 0) > 0:
            appliances.extend([HonBaseHumidity(hass, coordinator, entry, appliance, "Outdoor", "outdoor")])
        if (device.getInt("humidityEnv") or 0) > 0:
            appliances.extend([HonBaseHumidity(hass, coordinator, entry, appliance, "Env", "environment")])

        if (device.getFloat("pm2p5ValueIndoor") or 0) > 0:
            appliances.extend([HonBaseIndoorPM2p5(hass, coordinator, entry, appliance)])
        if (device.getFloat("pm10ValueIndoor") or 0) > 0:
            appliances.extend([HonBaseIndoorPM10(hass, coordinator, entry, appliance)])

        if (device.getFloat("vocValueIndoor") or 0) > 0:
            appliances.extend([HonBaseIndoorVOC(hass, coordinator, entry, appliance)])

        if device.has("coLevel"):
            appliances.extend([HonBaseCOlevel(hass, coordinator, entry, appliance)])
        if (device.getFloat("airQuality") or 0) > 0:
            appliances.extend([HonBaseAIRquality(hass, coordinator, entry, appliance)])
        if device.has("mainFilterStatus"):
            appliances.extend([HonBaseMainFilter(hass, coordinator, entry, appliance)])
        if device.has("preFilterStatus"):
            appliances.extend([HonBasePreFilter(hass, coordinator, entry, appliance)])

        if device.has("dryLevel"):
            appliances.extend([HonBaseDryLevel(hass, coordinator, entry, appliance)])
        if device.has("prCode"):
            appliances.extend([HonBaseProgram(hass, coordinator, entry, appliance)])
        if device.has("prPhase"):
            appliances.extend([HonBaseProgramPhase(hass, coordinator, entry, appliance)])
        if device.has("prTime"):
            appliances.extend([HonBaseProgramDuration(hass, coordinator, entry, appliance)])

        if device.has("totalWaterUsed") and device.has("totalWashCycle"):
            appliances.extend([HonBaseMeanWaterConsumption(hass, coordinator, entry, appliance)])
        if (device.getFloat("totalElectricityUsed") or 0) > 0:
            appliances.extend([HonBaseTotalElectricityUsed(hass, coordinator, entry, appliance)])
        if device.has("totalWashCycle"):
            appliances.extend([HonBaseTotalWashCycle(hass, coordinator, entry, appliance)])
        if device.has("totalWaterUsed"):
            appliances.extend([HonBaseTotalWaterUsed(hass, coordinator, entry, appliance)])
        if device.has("actualWeight"):
            appliances.extend([HonBaseWeight(hass, coordinator, entry, appliance)])


        if device.has("currentWaterUsed"):
            appliances.extend([HonBaseCurrentWaterUsed(hass, coordinator, entry, appliance)])
        if device.has("errors"):
            appliances.extend([HonBaseError(hass, coordinator, entry, appliance)])
        elif device.has("error"):
            appliances.extend([HonBaseError(hass, coordinator, entry, appliance, "error")])
        if device.has("currentElectricityUsed"):
            appliances.extend([HonBaseCurrentElectricityUsed(hass, coordinator, entry, appliance)])
        if device.has("spinSpeed"):
            appliances.extend([HonBaseSpinSpeed(hass, coordinator, entry, appliance)])


        # Parameters found for some fridges
        if device.has("quickModeZ1"):
            appliances.extend([HonBaseInt(hass, coordinator, entry, appliance, "quickModeZ1", "Quick mode Zone 1", )])
        if device.has("quickModeZ2"):
            appliances.extend([HonBaseInt(hass, coordinator, entry, appliance, "quickModeZ2", "Quick mode Zone 2", )])
        if device.has("intelligenceMode"):
            appliances.extend([HonBaseInt(hass, coordinator, entry, appliance, "intelligenceMode", "Intelligence mode", )])
        if device.has("holidayMode"):
            appliances.extend([HonBaseInt(hass, coordinator, entry, appliance, "holidayMode", "Holiday mode", )])
        if device.has("sterilizationStatus"):
            appliances.extend([HonBaseInt(hass, coordinator, entry, appliance, "sterilizationStatus", "Sterilization status", )])

        # WH (Water Heater) additional sensors
        if device.has("power"):
            appliances.extend([HonBasePower(hass, coordinator, entry, appliance)])
        if device.has("remainingVolumeHotWater"):
            appliances.extend([HonBaseInt(hass, coordinator, entry, appliance, "remainingVolumeHotWater", "Remaining hot water")])
        if device.has("totalWorkTime"):
            appliances.extend([HonBaseWorkTime(hass, coordinator, entry, appliance)])

        # HW (heat pump water heater) additional sensors
        if device.has("remainingWaterLevel"):
            appliances.extend([HonBaseWaterLevel(hass, coordinator, entry, appliance)])
        for key, name, monthly in (
            ("energyConsumptionYearCp", "Compressor energy this year", False),
            ("energyConsumptionMonthCp", "Compressor energy this month", True),
            ("energyConsumptionYearEc", "Electric heater energy this year", False),
            ("energyConsumptionMonthEc", "Electric heater energy this month", True),
            ("accumulatedHeatYear", "Heat produced this year", False),
            ("accumulatedHeatMonth", "Heat produced this month", True),
        ):
            if device.has(key):
                appliances.extend([HonBaseEnergyList(hass, coordinator, entry, appliance, key, name, monthly)])

        # WM additional sensors
        if device.has("currentWashCycle"):
            appliances.extend([HonBaseCurrentWashCycle(hass, coordinator, entry, appliance)])
        if device.has("remainingRinseIterations"):
            appliances.extend([HonBaseInt(hass, coordinator, entry, appliance, "remainingRinseIterations", "Remaining rinse iterations")])
        if device.has("detergentPercent"):
            appliances.extend([HonBaseDetergentPercent(hass, coordinator, entry, appliance)])
        if device.has("haier_DetergentWeight"):
            appliances.extend([HonBaseDetergentWeight(hass, coordinator, entry, appliance, "haier_DetergentWeight", "Detergent weight")])
        if device.has("haier_SoftenerWeight"):
            appliances.extend([HonBaseDetergentWeight(hass, coordinator, entry, appliance, "haier_SoftenerWeight", "Softener weight")])
        if device.has("weight") and not device.has("actualWeight"):
            appliances.extend([HonBaseWeight(hass, coordinator, entry, appliance)])
        if device.has("dirtyLevel"):
            appliances.extend([HonBaseRawLevel(hass, coordinator, entry, appliance, "dirtyLevel", "Soil level", "mdi:liquid-spot")])
        if device.has("steamLevel"):
            appliances.extend([HonBaseRawLevel(hass, coordinator, entry, appliance, "steamLevel", "Steam level", "mdi:weather-fog")])
        for key, name in (
            ("temp0to30", "Washes up to 30°C"),
            ("temp40", "Washes at 40°C"),
            ("temp60to90", "Washes at 60-90°C"),
        ):
            if device.has(key):
                appliances.extend([HonBaseTemperatureCounter(hass, coordinator, entry, appliance, key, name)])

        # DW additional sensors
        if device.has("waterHard"):
            appliances.extend([HonBaseWaterHardness(hass, coordinator, entry, appliance)])
        if device.has("delayTime"):
            appliances.extend([HonBaseDelayTime(hass, coordinator, entry, appliance)])

        # TV sensors
        if device.has("volume"):
            appliances.extend([HonBaseVolume(hass, coordinator, entry, appliance)])
        if device.has("displayedApp"):
            appliances.extend([HonBaseDisplayedApp(hass, coordinator, entry, appliance)])

        # Statistics sensors
        if device.get("statistics.programsCounter") is not None:
            appliances.extend([HonBaseProgramsCounter(hass, coordinator, entry, appliance)])

        # Hood: current suction (fan) speed, 0 = off .. 5 = max
        if device.appliance_type == "HO" and device.has("windSpeed"):
            appliances.extend([HonBaseInt(hass, coordinator, entry, appliance, "windSpeed", "Wind speed")])

       # Induction Hob (HAISJ64MC) settings
        for i in range(1, 5):
            if device.has(f"powerZ{i}"):
                appliances.extend([HonHobZoneLevel(hass, coordinator, entry, appliance, f"powerZ{i}", f"Zone {i} Level")])
            if device.has(f"remainingTimeHHZ{i}") and device.has(f"remainingTimeMMZ{i}"):
                appliances.extend([HonHobZoneCompositeTimer(hass, coordinator, entry, appliance, i, f"Zone {i} Timer")])



    async_add_entities(appliances)



class HonDiagnosticSensor(CoordinatorEntity, SensorEntity):
    """Keep health information readable during a failed refresh."""

    _attr_entity_category = EntityCategory.DIAGNOSTIC
    _unrecorded_attributes = frozenset({
        "message_count", "last_message_age_seconds", "last_message",
        "cloud_reads", "estimated_polls_saved", "last_usable_status", "last_usable_age_seconds",
        "last_countdown", "last_countdown_age_seconds", "countdown_updates",
        "delayed_count", "rejected_count", "last_outcome",
    })
    _attr_has_entity_name = True

    def __init__(self, coordinator, hon, key, name):
        super().__init__(coordinator)
        self._hon = hon
        self._key = key
        self._attr_device_info = coordinator.device.device_info
        self._attr_unique_id = f"{coordinator.device.mac_address}_hon_{key}"
        self._attr_name = name
        if key == "last_success":
            self._attr_device_class = SensorDeviceClass.TIMESTAMP
        if key == "response_ms":
            self._attr_native_unit_of_measurement = UnitOfTime.MILLISECONDS
            self._attr_device_class = SensorDeviceClass.DURATION

    @property
    def available(self):
        return True

    @property
    def native_value(self):
        if self._key == "connection":
            return connection_state(self.coordinator)
        if self._key == "mqtt":
            return listener_state(self._hon, self.coordinator.device)
        return getattr(self.coordinator, self._key)

    @property
    def extra_state_attributes(self):
        if self._key == "update_source":
            return self.coordinator.update_details
        if self._key == "mqtt" and self._hon.realtime is not None:
            return self._hon.realtime.diagnostics(self.coordinator.device.mac_address)
        return None


class HonLaundrySummary(CoordinatorEntity, SensorEntity):
    """A dashboard-friendly view of the current and recent cycles."""

    _attr_has_entity_name = True
    _attr_name = "Laundry summary"
    _unrecorded_attributes = frozenset({"history", "faults"})
    _modes = {"0": "Disconnected", "1": "Ready", "2": "Running", "3": "Paused",
              "4": "Scheduled", "5": "Scheduled", "6": "Error", "7": "Finished", "9": "Ending"}

    def __init__(self, coordinator, hon):
        super().__init__(coordinator)
        self._hon = hon
        device = coordinator.device
        self._attr_device_info = device.device_info
        self._attr_unique_id = f"{device.mac_address}_hon_laundry_summary"
        self._attr_icon = "mdi:tumble-dryer" if device.appliance_type == "TD" else "mdi:washing-machine"

    @property
    def available(self):
        # Keep the stored history visible during outages.
        return True

    @property
    def native_value(self):
        status = connection_state(self.coordinator)
        if status != "online":
            return status.capitalize()
        return self._modes.get(str(self.coordinator.device.get("machMode")))

    @property
    def extra_state_attributes(self):
        device = self.coordinator.device
        tracker = self.coordinator.cycle_tracker
        record = tracker.record(device) if tracker else {}
        active = self.native_value in ("Running", "Paused", "Ending")
        remaining = device.getInt("remainingTimeMM") if active else None
        duration = device.getInt("prTime")
        progress = None
        progress_source = None
        started = record.get("started")
        if self.native_value == "Finished" and record.get("history"):
            progress = 100
            progress_source = "finished"
        elif remaining is not None and duration and 0 <= remaining <= duration:
            progress = min(99, round(100 * (duration - remaining) / duration))
            progress_source = "programme"
        elif (remaining is not None and remaining > 0 and isinstance(started, (float, int))
              and self.native_value in ("Running", "Ending")):
            elapsed = datetime.now(timezone.utc).timestamp() - started
            if elapsed >= 0:
                progress = min(99, round(100 * elapsed / (elapsed + 60 * remaining)))
                progress_source = "estimated"
        return {
            "hon_laundry": True, "connection": connection_state(self.coordinator),
            "mqtt": listener_state(self._hon, device),
            "programme": record.get("label") or record.get("program"),
            "started": record.get("started"), "remaining_minutes": remaining,
            "start_estimated": record.get("start_estimated", False),
            "final_processing": self.native_value == "Running" and self.coordinator.final_processing,
            "progress": progress, "progress_source": progress_source,
            "update_source": self.coordinator.update_source,
            "door_open": device.get_bool("doorStatus"),
            "reminder_due": (record.get("reminder") or {}).get("due"),
            "history": record.get("history", []), "faults": record.get("faults", []),
            "poll_seconds": int(self.coordinator.update_interval.total_seconds()),
        }


class HonBaseMode(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "machMode", "Mode")
    
        if( self._type_id == APPLIANCE_TYPE.CLIMATE ):
            self.translation_key    = "climate_mode"

        if( self._type_id in (APPLIANCE_TYPE.WASHING_MACHINE, APPLIANCE_TYPE.WASH_DRYER)):
            self.translation_key    = "wash_mode"
            self._attr_icon         = "mdi:washing-machine"

        if( self._type_id == APPLIANCE_TYPE.DISH_WASHER ):
            self.translation_key    = "dishwasher_mode"
    
        if( self._type_id == APPLIANCE_TYPE.TUMBLE_DRYER ):
            self.translation_key    = "tumbledryer_mode"

        if( self._type_id == APPLIANCE_TYPE.PURIFIER ):
            self.translation_key    = "purifier_mode"

        if( self._type_id == APPLIANCE_TYPE.AIR_TO_WATER ):
            self.translation_key    = "air_to_water_mode"
            self._attr_icon         = "mdi:heat-pump-outline"

        if( self._type_id == APPLIANCE_TYPE.WATER_HEATER ):
            self.translation_key    = "water_heater_mode"
            self._attr_icon         = "mdi:water-boiler"

        if( self._type_id == APPLIANCE_TYPE.HW_WATER_HEATER ):
            self.translation_key    = "hw_water_heater_mode"
            self._attr_icon         = "mdi:water-boiler"


    def coordinator_update(self):
        mode = self._device.get("machMode")
        self._attr_native_value = str(mode) if mode is not None else None


class HonBaseProgramName(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "program_name", "Program name")
        
        self.translation_key = "programs_" + self._type_name.lower()
        self._attr_icon = "mdi:playlist-play"

    def coordinator_update(self):
        program_name = self._device.getProgramName()
        _LOGGER.debug(f"[{self._name}] getProgramName() returned: {program_name}")
        
        if program_name:
            self._attr_native_value = program_name
            self._attr_available = True
            _LOGGER.debug(f"[{self._name}] Program name set to: {program_name}")
        else:
            self._attr_native_value = "No program"
            self._attr_available = True
            _LOGGER.debug(f"[{self._name}] Program name set to: No program")


class HonBaseTemperature(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance, key, name) -> None:
        super().__init__(coordinator, appliance, key, name)

        self._attr_state_class = SensorStateClass.MEASUREMENT
        self._attr_device_class = SensorDeviceClass.TEMPERATURE
        self._attr_native_unit_of_measurement = UnitOfTemperature.CELSIUS

    def coordinator_update(self):
        self._attr_native_value = self._device.getFloat(self._key)


class HonBaseHumidity(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance, zone = "Z1", zone_name = "Zone 1") -> None:
        super().__init__(coordinator, appliance, "humidity" + zone, f"Humidity {zone_name}")

        self._attr_state_class = SensorStateClass.MEASUREMENT
        self._attr_device_class = SensorDeviceClass.HUMIDITY
        self._attr_native_unit_of_measurement = PERCENTAGE
        self._attr_icon = "mdi:water-percent"

    def coordinator_update(self):
        self._attr_native_value = self._device.getFloat(self._key)


class HonBaseInt(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance, key, name) -> None:
        super().__init__(coordinator, appliance, key, name)

    def coordinator_update(self):
        self._attr_native_value = self._device.getInt(self._key)


def _laundry_idle(type_id, device):
    mode = str(device.get("machMode"))
    if type_id == APPLIANCE_TYPE.WASHING_MACHINE:
        return mode in ("1", "6", "7")
    return type_id == APPLIANCE_TYPE.TUMBLE_DRYER and mode in ("1", "7")


class HonBaseRemainingTime(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "remainingTimeMM", "Remaining time")

        self._attr_state_class = SensorStateClass.MEASUREMENT
        self._attr_native_unit_of_measurement = UnitOfTime.MINUTES
        self._attr_device_class = SensorDeviceClass.DURATION
        self._attr_icon = "mdi:progress-clock"

    def coordinator_update(self):
        delay           = 0
        remainingTime   = self._device.getInt("remainingTimeMM")
        if self._device.has("delayTime"):
            delay = self._device.getInt("delayTime")

        mach_mode = 0
        if self._device.has("machMode"):
            mach_mode = self._device.getInt("machMode")

        if _laundry_idle(self._type_id, self._device):
            self._attr_native_value = 0
            return

        if remainingTime is None or delay is None:
            self._attr_native_value = None
            return
        if self._type_id == APPLIANCE_TYPE.WASHING_MACHINE:
            self._attr_native_value = remainingTime

        # Logic from WASH_DRYER implementation
        elif( self._type_id == APPLIANCE_TYPE.WASH_DRYER ):
            time = delay
            if mach_mode != 7:
                time = delay + remainingTime
            self._attr_native_value = time

        else:
            self._attr_native_value = delay + remainingTime


class HonBaseIndoorPM2p5(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "pm2p5ValueIndoor", "Indoor PM 2.5")

        self._attr_device_class = SensorDeviceClass.PM25
        self._attr_state_class = SensorStateClass.MEASUREMENT
        self._attr_native_unit_of_measurement = UnitOfDensity.MICROGRAMS_PER_CUBIC_METER
        self._attr_icon = "mdi:blur"

    def coordinator_update(self):
        self._attr_native_value = self._device.getFloat(self._key)


class HonBaseIndoorPM10(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "pm10ValueIndoor", "Indoor PM 10")

        self._attr_device_class = SensorDeviceClass.PM10
        self._attr_state_class = SensorStateClass.MEASUREMENT
        self._attr_native_unit_of_measurement = UnitOfDensity.MICROGRAMS_PER_CUBIC_METER
        self._attr_icon = "mdi:blur"

    def coordinator_update(self):
        self._attr_native_value = self._device.getFloat(self._key)


class HonBaseIndoorVOC(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "vocValueIndoor", "Indoor VOC")

        self._attr_icon         = "mdi:chemical-weapon"
        self.translation_key    = "voc" #APPLIANCE_TYPE.PURIFIER 

    def coordinator_update(self):
        voc = self._device.get("vocValueIndoor")
        self._attr_native_value = str(voc) if voc is not None else None


class HonBaseCOlevel(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "coLevel", "CO level")

        self._attr_device_class = SensorDeviceClass.CO2
        self._attr_state_class = SensorStateClass.MEASUREMENT
        self._attr_native_unit_of_measurement = UnitOfRatio.PARTS_PER_MILLION
        self._attr_icon = "mdi:molecule-co2"

    def coordinator_update(self):
        self._attr_native_value = self._device.getFloat(self._key)


class HonBaseAIRquality(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "airQuality", "Air quality")

        self._attr_device_class = SensorDeviceClass.AQI
        self._attr_state_class = SensorStateClass.MEASUREMENT
        self._attr_icon = "mdi:air-filter"

    def coordinator_update(self):
        self._attr_native_value = self._device.getFloat(self._key)


class HonBasePreFilter(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "preFilterStatus", "Pre filter")

        self._attr_native_unit_of_measurement = PERCENTAGE
        self._attr_state_class = SensorStateClass.MEASUREMENT
        self._attr_icon = "mdi:air-filter"

    def coordinator_update(self):
        lifeperc = 100
        lifepercvaluee = self._device.getFloat("preFilterStatus")
        self._attr_native_value = lifeperc - lifepercvaluee if lifepercvaluee is not None else None


class HonBaseMainFilter(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "mainFilterStatus", "Main filter")

        self._attr_native_unit_of_measurement = PERCENTAGE
        self._attr_state_class = SensorStateClass.MEASUREMENT
        self._attr_icon = "mdi:air-filter"

    def coordinator_update(self):
        lifeperc = 100
        lifepercvaluee = self._device.getFloat("mainFilterStatus")
        self._attr_native_value = lifeperc - lifepercvaluee if lifepercvaluee is not None else None


class HonBaseProgram(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "prCode", "Program code")

        #if( self._type_id == APPLIANCE_TYPE.TUMBLE_DRYER):
        #    self._attr_icon         = "mdi:tumble-dryer"
        #    self.translation_key    = "tumbledryer_program"

        #if( self._type_id == APPLIANCE_TYPE.OVEN):
        #    self.translation_key    = "oven_program"

        #if( self._type_id == APPLIANCE_TYPE.DISH_WASHER):
        #    ##some programs share id but parameters (T, W, time) might be differnet. Task develop parameter adjustment
        #   self.translation_key    = "dishwasher_program"

    def coordinator_update(self):
        program = self._device.get("prCode")
        self._attr_native_value = str(program) if program is not None else None


class HonBaseProgramPhase(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "prPhase", "Program phase")

        if( self._type_id == APPLIANCE_TYPE.TUMBLE_DRYER ):
            self.translation_key    = "tumbledryer_program_phase"
            self._attr_icon         = "mdi:tumble-dryer"

        if( self._type_id in (APPLIANCE_TYPE.WASHING_MACHINE, APPLIANCE_TYPE.WASH_DRYER)):
            self.translation_key    = "wash_program_phase"
            self._attr_icon         = "mdi:washing-machine"

    def coordinator_update(self):
        programPhase = self._device.get("prPhase")
        self._attr_native_value = programPhase


class HonBaseProgramDuration(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "prTime", "Program duration")

        self._attr_native_unit_of_measurement = UnitOfTime.MINUTES
        self._attr_device_class = SensorDeviceClass.DURATION
        self._attr_icon = "mdi:timelapse"

    def coordinator_update(self):
        self._attr_native_value = self._device.getFloat(self._key)


class HonBaseDryLevel(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "dryLevel", "Dry level")

        self._attr_icon         = "mdi:hair-dryer"
        self.translation_key    = "dry_level"

    def coordinator_update(self):
        drylevel = self._device.get("dryLevel")
        self._attr_native_value = str(drylevel) if drylevel is not None else None


class HonBaseRawLevel(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance, key, name, icon) -> None:
        super().__init__(coordinator, appliance, key, name)

        self._attr_icon = icon

    def coordinator_update(self):
        value = self._device.get(self._key)
        self._attr_native_value = str(value) if value is not None else None


class HonBaseStart(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "", "Start time")

        self._attr_device_class = SensorDeviceClass.TIMESTAMP
        self._attr_icon = "mdi:clock-start"

    def coordinator_update(self):

        mode = str(self._device.get("machMode"))
        tracker = self._coordinator.cycle_tracker
        if self._device.appliance_type in LAUNDRY and tracker and mode in ("2", "3", "9"):
            started = tracker.record(self._device).get("started")
            self._attr_native_value = datetime.fromtimestamp(started, timezone.utc) if isinstance(
                started, (int, float)) else None
            return

        if(not hasattr(self, "_on")):
            self._on = False

        previous = self._on
        if self._device.has("onOffStatus"):
            self._on = self._device.get_bool("onOffStatus") is True
        else:
            self._on = self._device.get("attributes.lastConnEvent.category") == "CONNECTED"

        delay = 0
        if self._device.has("delayTime"):
            delay = self._device.getInt("delayTime")

        if delay is None or _laundry_idle(self._type_id, self._device):
            self._on = False
            self._attr_native_value = None
            return
        if delay == 0:
            if self._on is True and previous is False:
                self._attr_native_value = datetime.now(timezone.utc).replace(second=0, microsecond=0)
            elif self._on is False:
                self._attr_native_value = None

        else:
            try:
                self._attr_native_value = datetime.now(timezone.utc).replace(
                    second=0, microsecond=0
                ) + timedelta(minutes=delay)
            except OverflowError:
                self._attr_native_value = None



class HonBaseEnd(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "", "End time")

        self._attr_device_class = SensorDeviceClass.TIMESTAMP
        self._attr_icon = "mdi:clock-end"

    def coordinator_update(self):

        if self._device.appliance_type in LAUNDRY and (
                str(self._device.get("machMode")) == "3" or self.coordinator.final_processing):
            self._attr_native_value = None
            return

        if(not hasattr(self, "_on")):
            self._on = False
            
        if self._device.has("onOffStatus"):
            self._on = self._device.get_bool("onOffStatus") is True
        else:
            self._on = self._device.get("attributes.lastConnEvent.category") == "CONNECTED"


        delay = 0
        if self._device.has("delayTime"):
            delay = self._device.getInt("delayTime")
        remaining = self._device.getInt("remainingTimeMM")

        if not remaining or delay is None or _laundry_idle(self._type_id, self._device):
            self._attr_native_value = None
            return
        if self._on is False:
            self._attr_native_value = None
            return

        self._attr_available = True
        try:
            estimate = datetime.now(timezone.utc).replace(
                second=0, microsecond=0
            ) + timedelta(minutes=delay + remaining)
        except OverflowError:
            self._attr_native_value = None
            return
        # Polls cross the minute boundary before the appliance reports its
        # next tick. Hold a one-minute wobble within the same running cycle.
        running = self._device.appliance_type in LAUNDRY and str(self._device.get("machMode")) == "2"
        tracker = self.coordinator.cycle_tracker
        cycle = tracker.record(self._device).get("cycle_id") if running and tracker else None
        key = (cycle, delay, self._device.get("prPhase"), self._device.get("prCode"))
        previous = getattr(self, "_attr_native_value", None)
        if (running and previous is not None and getattr(self, "_estimate_key", None) == key
                and abs(estimate - previous) <= timedelta(minutes=1)
                and self._estimate_remaining - remaining in (0, 1)):
            estimate = previous
        self._estimate_key = key if running else None
        self._estimate_remaining = remaining
        self._attr_native_value = estimate


##############################################################################

class HonBaseMeanWaterConsumption(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "", "Mean water consumption")

        self._attr_native_unit_of_measurement = UnitOfVolume.LITERS
        self._attr_device_class = SensorDeviceClass.WATER
        self._attr_icon = "mdi:water-sync"

        #TODO: keys totalWashCycle, totalWaterUsed must be in the list

    def coordinator_update(self):
        count = self._device.getInt("totalWashCycle")
        litres = self._device.getFloat("totalWaterUsed")
        self._attr_native_value = (
            round(litres / (count - 1), 2)
            if litres is not None and count is not None and count > 1 else None
        )


class HonBaseTotalElectricityUsed(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "totalElectricityUsed", "Total electricity used")

        self._attr_native_unit_of_measurement = UnitOfEnergy.KILO_WATT_HOUR
        self._attr_device_class = SensorDeviceClass.ENERGY
        self._attr_state_class = SensorStateClass.TOTAL
        self._attr_icon = "mdi:connection"

    def coordinator_update(self):
        self._attr_native_value = self._device.getFloat("totalElectricityUsed")


class HonBaseTotalWashCycle(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "totalWashCycle", "Total wash cycle")

        self._attr_state_class = SensorStateClass.TOTAL_INCREASING
        self._attr_icon = "mdi:counter"

    def coordinator_update(self):
        count = self._device.getInt("totalWashCycle")
        self._attr_native_value = max(0, count - 1) if count is not None else None


class HonBaseTotalWaterUsed(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "totalWaterUsed", "Total water used")

        self._attr_native_unit_of_measurement = UnitOfVolume.LITERS
        self._attr_device_class = SensorDeviceClass.WATER
        self._attr_state_class = SensorStateClass.TOTAL
        self._attr_icon = "mdi:water-pump"

    def coordinator_update(self):
        self._attr_native_value = self._device.getFloat("totalWaterUsed")


class HonBaseWeight(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "actualWeight", "Estimated weight")

        self._attr_native_unit_of_measurement = UnitOfMass.KILOGRAMS
        self._attr_device_class = SensorDeviceClass.WEIGHT
        self._attr_icon = "mdi:weight-kilogram"

    def coordinator_update(self):
        self._attr_native_value = self._device.getFloat("actualWeight")


class HonBaseCurrentWaterUsed(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "currentWaterUsed", "Current water used")

        self._attr_native_unit_of_measurement = UnitOfVolume.LITERS
        self._attr_device_class = SensorDeviceClass.WATER
        self._attr_state_class = SensorStateClass.TOTAL
        self._attr_icon = "mdi:water"

    def coordinator_update(self):
        #self._attr_native_value = self._device.get("currentWaterUsed")
        self._attr_native_value = self._device.getFloat("currentWaterUsed")


class HonBaseError(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance, key="errors") -> None:
        super().__init__(coordinator, appliance, key, "Error")

        self.translation_key    = "error"

        self._attr_icon = "mdi:math-log"
        if( self._type_id == APPLIANCE_TYPE.WASHING_MACHINE ):
            self.translation_key    = "washingmachine_error"

    def coordinator_update(self):
        error = self._device.get(self._key)
        self._attr_native_value = str(error) if error is not None else None


class HonBaseCurrentElectricityUsed(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "currentElectricityUsed", "Current electricity used")

        #self._attr_native_unit_of_measurement = UnitOfPower.KILO_WATT
        #self._attr_device_class = SensorDeviceClass.POWER
        #self._attr_state_class = SensorStateClass.MEASUREMENT
        self._attr_native_unit_of_measurement = UnitOfEnergy.KILO_WATT_HOUR
        self._attr_device_class = SensorDeviceClass.ENERGY
        self._attr_state_class = SensorStateClass.TOTAL
        self._attr_icon = "mdi:lightning-bolt"

    def coordinator_update(self):
        #self._attr_native_value = self._device.get("currentElectricityUsed")
        self._attr_native_value = self._device.getFloat("currentElectricityUsed")


class HonBaseSpinSpeed(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "spinSpeed", "Spin speed")

        self._attr_native_unit_of_measurement = REVOLUTIONS_PER_MINUTE
        self._attr_state_class = SensorStateClass.MEASUREMENT
        self._attr_icon = "mdi:speedometer"

    def coordinator_update(self):
        self._attr_native_value = self._device.getInt("spinSpeed")

        if( self._type_id == APPLIANCE_TYPE.WASHING_MACHINE ):
            if self._device.get("machMode") in ("1","6"):
                self._attr_native_value = 0


class HonBaseVolume(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "volume", "Volume")

        self._attr_state_class = SensorStateClass.MEASUREMENT
        self._attr_icon = "mdi:volume-high"
        self._attr_native_unit_of_measurement = PERCENTAGE

    def coordinator_update(self):
        self._attr_native_value = self._device.getInt("volume")


class HonBaseDisplayedApp(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "displayedApp", "Displayed app")

        self._attr_icon = "mdi:application"

    def coordinator_update(self):
        app = self._device.get("displayedApp")
        self._attr_native_value = str(app) if app is not None else None


class HonBaseProgramsCounter(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "statistics.programsCounter", "Total programs")

        self._attr_state_class = SensorStateClass.TOTAL_INCREASING
        self._attr_icon = "mdi:counter"

    def coordinator_update(self):
        self._attr_native_value = self._device.getInt("statistics.programsCounter")


class HonBaseTemperatureCounter(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance, key, name) -> None:
        super().__init__(coordinator, appliance, key, name)

        self._attr_state_class = SensorStateClass.TOTAL_INCREASING
        self._attr_icon = "mdi:counter"

    def coordinator_update(self):
        self._attr_native_value = self._device.getInt(self._key)


class HonBaseCurrentWashCycle(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "currentWashCycle", "Current wash cycle")

        self._attr_state_class = SensorStateClass.TOTAL_INCREASING
        self._attr_icon = "mdi:counter"

    def coordinator_update(self):
        self._attr_native_value = self._device.getInt("currentWashCycle")


class HonBaseDetergentPercent(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "detergentPercent", "Detergent level")

        self._attr_native_unit_of_measurement = PERCENTAGE
        self._attr_state_class = SensorStateClass.MEASUREMENT
        self._attr_icon = "mdi:bottle-tonic"

    def coordinator_update(self):
        self._attr_native_value = self._device.getInt("detergentPercent")


class HonBaseDetergentWeight(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance, key, name) -> None:
        super().__init__(coordinator, appliance, key, name)

        self._attr_native_unit_of_measurement = UnitOfMass.GRAMS
        self._attr_state_class = SensorStateClass.MEASUREMENT
        self._attr_icon = "mdi:bottle-tonic"

    def coordinator_update(self):
        self._attr_native_value = self._device.getFloat(self._key)


class HonBaseWaterHardness(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "waterHard", "Water hardness")

        self._attr_icon = "mdi:water-opacity"

    def coordinator_update(self):
        self._attr_native_value = self._device.getInt("waterHard")


class HonBaseDelayTime(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "delayTime", "Delay time")

        self._attr_native_unit_of_measurement = UnitOfTime.MINUTES
        self._attr_device_class = SensorDeviceClass.DURATION
        self._attr_icon = "mdi:timer-sand"

    def coordinator_update(self):
        self._attr_native_value = self._device.getInt("delayTime")


class HonBasePower(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "power", "Power")

        self._attr_native_unit_of_measurement = UnitOfPower.WATT
        self._attr_device_class = SensorDeviceClass.POWER
        self._attr_state_class = SensorStateClass.MEASUREMENT
        self._attr_icon = "mdi:lightning-bolt"

    def coordinator_update(self):
        self._attr_native_value = self._device.getInt("power")


class HonBaseWorkTime(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "totalWorkTime", "Total work time")

        self._attr_native_unit_of_measurement = UnitOfTime.MINUTES
        self._attr_device_class = SensorDeviceClass.DURATION
        self._attr_state_class = SensorStateClass.TOTAL_INCREASING
        self._attr_icon = "mdi:timer-cog"

    def coordinator_update(self):
        self._attr_native_value = self._device.getInt("totalWorkTime")


class HonHobZoneLevel(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance, key, name) -> None:
        super().__init__(coordinator, appliance, key, name)
        self._attr_icon = "mdi:stove"
        self._attr_state_class = SensorStateClass.MEASUREMENT

    def coordinator_update(self):
        self._attr_native_value = self._device.getInt(self._key)


class HonHobZoneCompositeTimer(HonBaseSensorEntity):
    def __init__(self, hass, coordinator, entry, appliance, zone_number, name) -> None:
        self._zone_number = zone_number

        super().__init__(coordinator, appliance, f"remainingTimeMMZ{zone_number}", name)
        self._attr_icon = "mdi:timer-outline"
        self._attr_native_unit_of_measurement = "min"
        self._attr_state_class = SensorStateClass.MEASUREMENT

    def coordinator_update(self):
        hours = self._device.getInt(f"remainingTimeHHZ{self._zone_number}")
        minutes = self._device.getInt(f"remainingTimeMMZ{self._zone_number}")
        
        # Adds hours and minutes (HH * 60 + MM)
        self._attr_native_value = None if hours is None or minutes is None else hours * 60 + minutes


class HonBaseWaterLevel(HonBaseSensorEntity):
    """Hot water level in display bars (0-12 on the HP150M8-9), relative to the setpoint."""
    def __init__(self, hass, coordinator, entry, appliance) -> None:
        super().__init__(coordinator, appliance, "remainingWaterLevel", "Hot water level")

        # Named relative to the device, so it does not depend on the appliance nickname.
        self._attr_has_entity_name = True
        self._attr_name = "Hot water level"
        self._attr_state_class = SensorStateClass.MEASUREMENT
        self._attr_icon = "mdi:water-percent"

    def coordinator_update(self):
        self._attr_native_value = self._device.getInt("remainingWaterLevel")


class HonBaseEnergyList(HonBaseSensorEntity):
    """kWh from a semicolon separated list reported by HW water heaters.

    Yearly lists end with the current year. Monthly lists have one entry per
    calendar month (January first).
    """
    def __init__(self, hass, coordinator, entry, appliance, key, name, monthly) -> None:
        self._monthly = monthly
        super().__init__(coordinator, appliance, key, name)

        # Named relative to the device, so it does not depend on the appliance nickname.
        self._attr_has_entity_name = True
        self._attr_name = name
        self._attr_native_unit_of_measurement = UnitOfEnergy.KILO_WATT_HOUR
        self._attr_device_class = SensorDeviceClass.ENERGY
        self._attr_state_class = SensorStateClass.TOTAL_INCREASING

    def coordinator_update(self):
        values = str(self._device.get(self._key) or "").split(";")
        try:
            value = values[dt_util.now().month - 1] if self._monthly else values[-1]
            self._attr_native_value = float(value)
        except (IndexError, ValueError):
            self._attr_native_value = None
