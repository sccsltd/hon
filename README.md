# hOn for Home Assistant

This fork of [gvigroux/hon](https://github.com/gvigroux/hon) adds laundry cycle history, optional MQTT updates and recovery from cloud outages. It uses the same `hon` domain. Only install one copy at a time.

## Installation

Use Home Assistant Core 2026.8.0 or newer and an account with appliances in the hOn mobile app. Back up your current integration before switching versions.

- **Manual installation** — Download the component ZIP from [releases](https://github.com/sccsltd/hon/releases). Extract it into `config/custom_components/hon` with `manifest.json` directly inside that folder.
- **HACS** — Add `https://github.com/sccsltd/hon` as a custom repository of type Integration. Select the exact prerelease version if offered. If only the default branch is shown, use the component ZIP for that beta. Avoid letting two repositories manage the same directory.

Restart Home Assistant. For a new installation, open **Settings → Devices & services → Add integration**, select **hOn** and sign in. If hOn is already configured, check the existing devices before adding another entry.

See the [laundry guide](LAUNDRY.md) for options, diagnostics, offline tests and rollback. MQTT and reminder events are disabled by default. The [hOn icon](https://github.com/home-assistant/brands/blob/master/custom_integrations/hon/icon.png) comes from the Home Assistant brands repository.

## Upstream device guide

The examples and device reports below are from the original project. Starting a programme can operate a real appliance.

## How to run any program?

You can launch any available program by using a dedicated service: `hon.start_program`.
To get all the details about each program, you can go to the device and click on `Get programs details`
![Get programs details](/images/device.jpg)

You will receive one notification per program, you just need to look and click at the notificaiton bell ![Bell](/images/bell.jpg)

Now you you can see all programs and all possible settings value. Have fun!
![Bell](/images/notification.jpg)

## You just want to update one settings?

You can repeat above process with the setting option and the service: `hon.update_settings`.

## Tested devices
This integration has been tested with the following devices.

### Climate
- AS07TS4HRA-M
- AS25XCAHRA and AS35XCAHRA in 3x1 and 1x1 configuration with one/two outdoor units
- AS35TEDHRA(M1) and AS25TEDHRA(M1) in 2x1 configuration with one outdoor unit
- AS35S2SF1FA-WH and AS25S2SF1FA-WH in 2x1 configuration with one outdoor unit
- AS50S2SF2FA-1/1U50S2SJ2FA
- AD50S2SS1FA(H)

### Oven
- Candy Oven - FCT825XL WIFI Model

### Washing Machine
- HW 49AMC/1-80
- HW90-B14959S8U1
- hoover HWPDQ 49AMBC/1-S
- HW80-B14959TU1DE
- HW110-B14979U1

### Wine Cooler
- HWS42GDAU1
- HWS77GDAU1

### Dish Washer
- XIB 6B2D3FB
- HF 5E5D0FW-17

### WashDryer Machine
- HDQ 496AMBS/1-S

### Tumble Dryer
- Hoover H-Dry 350, 9 kg Condenser Tumble Dryer HRE C9TBE-80
- haier HD80-A3959
- HRE H9A2TE-S
- HLEH10A2TCEX-17
- HD90-A3Q979U1-S
- Candy ROE H9A3TCEX-S
- Haier HD90-C367GU1-FR

### Air Purifier
- hoover HHP30C011 (Air Purifier 300)
- hoover HHP50CA011 (Air Purifier 500)

### Heat Pump Water Heater
- Haier HP150M8-9 (water heater entity with current and target temperature, the target is set with a program because `update_settings` does not reach the unit; sensors for hot water level, the mode name, and compressor, electric heater and heat energy for this year and this month)

### Air to Water Heat Pump
- Haier Monobloc GT R290
