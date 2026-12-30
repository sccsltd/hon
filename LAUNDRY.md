# hOn 0.8.8-beta.7

This fork builds on 0.8.7. Existing entity IDs and numeric mode values are retained.

## New in beta.7

### MQTT and backup polling

**0.8.8-beta.8** includes the beta.7 transition and hold fixes. With primary MQTT enabled and subscribed, repeated successful offline readings for an inactive washer or dryer now schedule checks after 60, 120 and then 300 seconds. A presence event, changed mode or fresh changing telemetry requests a cloud check through the existing per-appliance rate limit. Telemetry alone cannot start a cycle. Loss of the broker resets the sequence and requests a check. An active cycle, fault, reminder or pending confirmation keeps its earlier safeguards. The maximum delay to detect a missed wake while apparently offline is five minutes plus network time if the cloud is reachable.

To verify, compare the Laundry summary attributes `poll_seconds`, `connection` and `mqtt`. With the appliance off and MQTT connected, look for 60, 120 and 300 seconds over successive reads. When the appliance starts normally, check that the connection becomes online, the start is confirmed once and the active countdown resumes. Keep the existing notification rules. The option **Prefer MQTT with backup polling** can be disabled to restore the ordinary polling policy.

With **Prefer MQTT with backup polling** enabled, a confirmed one-minute washer hold or ten-minute dryer hold uses two-minute cloud checks. This limits requests from a quiet dryer and checks a washer that keeps sending sensor readings after it finishes. A missed finish during a hold can take up to the next check to detect once the cloud reflects the change. Outages can take longer. The ordinary ten-minute running and thirty-minute idle intervals still apply outside holds when the stream is healthy.

- A fresh start or finish signal requests a cloud reading. If the mode still disagrees, hOn checks again around 15, 30, 60 and 120 seconds after the signal. Confirmation stops those checks. Motor and temperature updates cannot clear them. An accepted Home Assistant start also requests verification. The integration never resends a start as part of verification.
- A phase change, pause, fault or lost appliance connection clears hold tracking. A broker disconnect restores ordinary adaptive polling. Command discovery can bring the next check forward when controls need to be recovered.
- If a cloud reading undoes the most recent one-minute MQTT tick on the same programme and phase, hOn retains that tick for one extra check. The recheck normally occurs about 50 seconds after the tick, allowing at least 15 seconds after the disagreement. A repeated cloud reading wins. Genuine revisions remain possible.

### Cycle history and diagnostics

During the first three minutes after a finish, two identical Running readings with the same countdown and programme no longer create a second cycle. A changing positive countdown can confirm a same-programme restart. A different programme or a transition through Ready can still be detected promptly. Appliances that supply no timer retain the two-reading check. Active progress stays below 100%. A completed cycle in the Laundry summary shows 100% and `progress_source` of `finished`.

**Update source** shows `pending_confirmation` while a start or finish is being checked. **MQTT status** distinguishes the last arrival, last usable status and last applied countdown. The attributes `countdown_updates`, `delayed_count` and `rejected_count` reset on reload. Delayed packets older than 30 seconds are included in the rejected count. A rejected packet cannot directly change the countdown. A change hint can still prompt a cloud check.

Optional recordings now show the outcome of each status message and its delivery delay in milliseconds when available. Delay uses the appliance timestamp and can reflect clock differences. No changes to existing automations are required.

## New in beta.6

### Laundry timing

If a washer or dryer briefly disconnects between Ready or Scheduled and Running, hOn uses the first confirmed Running reading as an estimated start. This requires a verified Ready or Scheduled reading within the previous three minutes in the same Home Assistant session. The Laundry summary and completed cycle record show `start_estimated`. The estimate can understate the cycle duration by up to three minutes. Recovery sends no extra start event. A longer gap or a restart leaves an unobserved start unknown.

When a washer stays at one minute or a dryer stays at ten minutes for at least two minutes, a cloud reading must confirm the hold. The Laundry summary then shows `final_processing: true`. The mode stays Running, the displayed minutes stay as reported and End time becomes unknown until the countdown resumes. Only a verified finish completes a cycle. Combination machines have no assumed hold point.

### Checking MQTT and polling

- **MQTT status** adds the number of non-retained messages received for the appliance and the age of the most recent one in seconds. These include presence messages. The age is a snapshot at the last sensor update or diagnostics download.
- **Update source** shows why polling is in use, for example `stream_silent`, `broker_disconnected` or `cloud_read_failed`. The reason clears when the appliance returns to MQTT.
- `cloud_reads` counts appliance state refresh attempts, including failed and manual checks. `estimated_polls_saved` compares those checks after setup with the normal adaptive schedule for the observed modes. Extra checks can reduce the estimate. Neither counter measures individual HTTP retries, authentication or statistics requests. Counters reset when the integration reloads.

### Recording a sample

With real-time updates enabled, open the appliance in Home Assistant and turn on **Record MQTT diagnostics**. Turn it off to stop, or let it stop after four hours. Download diagnostics from the hOn integration entry to see `mqtt_capture` for each recorded appliance. Starting again replaces the previous sample. **Clear MQTT recording** stops recording and erases the sample from memory. Reloading the integration or restarting Home Assistant also clears it.

Recording is off by default. Each appliance keeps its latest 1,000 messages in memory. The download includes receipt times, message types, selected numeric changes and counts of omitted or overwritten data. Presence payloads, topics, arbitrary text, identifiers and raw packets are excluded. The sample can still reveal appliance usage times. Review the download before sharing it. The recorder sends no commands and requires no automation changes.

## New in beta.5

**Prefer MQTT with backup polling** is experimental and off by default. Existing installations keep their current polling and notification options. To try it, open **Settings → Devices & services → hOn → Configure**. Enable real-time laundry updates, adaptive polling and the new MQTT preference together. To return to the previous behaviour, clear only the preference.

The **Update source** sensor shows `mqtt`, `polling` or `reconnecting` for each laundry appliance. The MQTT status sensor reports the shared broker connection. A running appliance can still use polling while another on the same account receives timely updates.

| Situation | What the integration does |
| --- | --- |
| Connection established or restored | Read full state before accepting timer changes. |
| Running with fresh MQTT readings outside a confirmed hold | Apply matching one-minute countdown ticks immediately. Check the cloud every 10 minutes. |
| Confirmed final processing hold | Verify every two minutes while subscribed, with earlier checks for important changes. |
| Ready or finished, with no pending confirmation or reminder | Verify every 30 minutes while subscribed. |
| No usable running updates for 60 seconds on a washer or 150 seconds on a dryer or combination machine | Request a full reading. Use the two-minute interval during a confirmed hold and ordinary adaptive polling otherwise. |
| MQTT disconnects | Request current state for every affected appliance and resume polling. |
| Mode, phase, fault, programme, power, door or remote permission changes | Request a cloud reading and follow up if needed. Only verified snapshots can complete a cycle or generate an event. |
| Countdown jumps, increases or reaches zero | Check the cloud before accepting it. A zero timer cannot finish the cycle on its own. |
| Paused, ending, offline, awaiting start confirmation or an unload reminder | Keep the shorter adaptive intervals. |

The integration discards retained messages. To change the timer directly, a packet must have a fresh timestamp and match the previous value for a running cycle. The integration still reads the cloud before sending laundry service commands in this mode. An idle machine may be silent for long periods. If the broker misses a start entirely, detection can take up to the next idle check. Leave the preference off if prompt detection matters more than reducing requests.

The Laundry summary uses `progress_source` to distinguish programme duration from estimated progress. When duration is unavailable, the estimate uses elapsed time since an observed start divided by elapsed plus remaining time. It includes previous pauses and can move backwards when the appliance revises its estimate. The end time ignores a one-minute wobble between countdown ticks and reflects phase changes and genuine time revisions.

## New in beta.4

- MQTT reports a connection only after the broker accepts every requested topic. A rejected subscription, missing acknowledgement or network failure triggers a reconnect with a fresh signature. Retries back off from 30 seconds to ten minutes and reset after a minute of stable connectivity.
- An HTTP 401 on a read triggers a shared login and one retry. Repeated rejections are rate limited. Commands are never replayed, even when a login expires during a start.
- Remote starts are blocked during confirmation of a possible new cycle. If a different programme is already active after a gap, it receives a new cycle ID and an unknown start time. No start or finish is invented for the gap. Two uses of the same programme may still be indistinguishable.
- During a cloud outage, adaptive polling waits 60, 60, 120, 240 and then 300 seconds between attempts. The first successful poll restores the usual interval.
- See [installation instructions](README.md#installation) for the component ZIP and HACS.

## New in beta.3

- Laundry start actions reject overlapping starts and block another start on that appliance for ten seconds after the request, including an uncertain delivery. Other appliances can start independently.
- A brief Running reading within three minutes of a finish needs a second reading at least ten seconds later unless the programme code changes. A confirming poll is requested after 15 seconds with adaptive polling enabled. This is a heuristic because some models expose no unique cycle identifier.
- Start time survives restarts when the integration saw the cycle begin. Joining an already running cycle leaves its original start time unknown. Paused cycles keep their minutes remaining and clear the estimated finish until resumed.
- The Laundry summary sensor stores the ten latest completed cycles and ten latest faults per appliance. The elapsed duration includes pauses. Recovered completions use the time observed by Home Assistant, so their timestamps are estimates. A confirmed finish after a disconnect refreshes the counters.
- Adaptive polling defaults to 30 seconds for running and ending, 120 for ready and finished, and 60 for other states. A pending reminder uses 30 seconds. Disable adaptive polling in Configure to keep a fixed 60 seconds.
- Unload reminders are **off by default**. When enabled, an observed finish with a closed door can send one `hon_unload_reminder` event at the first verified poll after 15 minutes. Opening the door, missing door data, a fault, a new cycle, a restart or a failed poll cancels the pending reminder. The integration cannot detect door openings that the appliance never reports. No speaker or phone notification is configured.

## What changed

- A single failed cloud poll keeps the last good state if that snapshot was less than 90 seconds old when the poll failed. A second consecutive failure or an older snapshot marks the appliance unavailable. A valid update restores availability. A device that fails initial discovery is retried separately while working appliances load.
- Washers and tumble dryers in Ready (1) or Finished (7) show zero minutes remaining, with start and end timestamps cleared. Washers do the same in Error (6). Paused and delayed cycles retain their time.
- Programme statistics refresh on a transition from Running, Paused or Ending to Finished, and every 12 hours. Failure of the statistics request preserves the previous counters.
- Actions accept single IDs or lists. Check any automation that previously appeared to do nothing before enabling it. A valid scalar target can now start a real appliance.
- Invalid explicit programme settings fail before dispatch. Enum values accept numeric inputs such as 30 and 400. Cloud rejection or an ambiguous reply raises an error. Check the appliance before retrying an uncertain delivery. Multi-appliance calls validate targets first, but successful sends cannot be rolled back if a later appliance fails.
- Login renewal is shared across appliances on the same account. Failed renewals back off from 30 seconds to ten minutes.
- Unknown or malformed numeric readings now appear as unknown. Binary sensors accept both numeric and text status values. The wash count retains its existing offset and cannot drop below zero.
- Failed command discovery retries on healthy polls after 1, 2, 4, 8, 16 and then 30 minutes. Recovered controls are added without a manual reload. The integration never retries a start command automatically.

## Laundry events

The following Home Assistant events are enabled for washing machines (WM), tumble dryers (TD) and combined washer dryers (WD). They work with polling alone.

| Event | When it fires |
| --- | --- |
| `hon_cycle_started` | An observed change from Ready, Scheduled or Finished to Running. Resuming a paused cycle stays silent. |
| `hon_cycle_finished` | An appliance previously observed running reaches Finished, including after a pause or a short interruption. |
| `hon_fault_detected` | A new nonzero fault appears after initial observation. Repeated readings are suppressed until a different code or a confirmed clear. |

Each event carries `appliance_type`, `config_entry_id`, `cycle_id` and `recovered`. The integration adds `device_id` when the registry has a matching device. Faults add `error_code` and may have a null cycle ID outside a cycle. The locally assigned cycle ID lets consumers match a start with a finish.

Home Assistant stores the last observed mode, programme code, cycle ID, fault and checkpoint time privately for each appliance. Running cycles are saved on changes and on the first valid poll after five minutes without a save. Removing the account deletes its cycle records. Startup events wait until Home Assistant has started.

Only a stored active cycle seen within two hours can produce a recovered finish. A conflicting programme code suppresses a recovered finish when both readings include a code. The first observation of an already finished machine stays silent. A new cycle that starts and finishes entirely during an outage cannot be identified reliably.

## Diagnostics

Each appliance reports connection health, the last successful snapshot time and cloud response time. Laundry appliances also report MQTT status. When the listener is enabled, its attributes show acknowledged and expected topic counts, the last non-retained message time for the appliance and successful account reconnects since setup. A quiet appliance can stay connected without sending any messages. The values update with coordinator refreshes. Health is `online`, `offline` for an explicitly disconnected appliance, `stale` after a single bridged failure or `unreachable` after a failed refresh. Downloadable integration diagnostics include command discovery status and consecutive failures. They omit identifiers, login details and raw cloud payloads.

## Optional real-time laundry updates

In Home Assistant, open **Settings → Devices & services → hOn → Configure** and enable **Enable real-time laundry updates**. Leave it off for ordinary polling. The option uses the hOn cloud's read-only event channel and does not require a local MQTT broker.

The listener requests a fresh snapshot when it sees a relevant change in mode, phase, fault, remote control, power, door status or presence. It ignores retained messages and limits message-triggered requests to one per appliance every five seconds. A burst queues one final refresh at the end of that interval. With the experimental preference off, messages only request fresh snapshots. If notifications are missing or delayed, updates continue through polling.

This feature adapts the transport from [upstream PR 410](https://github.com/gvigroux/hon/pull/410). Availability of topics and delivery speed depend on the appliance and account. The listener and commands have been tested offline with simulated responses.

## Manual installation and rollback

1. Back up the existing `config/custom_components/hon` directory outside `custom_components`.
2. Extract the package contents into `config/custom_components/hon`. The file `manifest.json` should sit directly in that directory. Restart Home Assistant.
3. Check the integration loads, verify the washer and dryer states against the appliances and observe the next normal cycle. A direct mode change from 2 to 7 should give one finish event. A longer outage can still hide a finish, as a return from unavailable is deliberately excluded by a direct-transition rule.
4. To revert, restore the original directory from the backup and restart Home Assistant. A HACS update from the upstream repository can also overwrite local changes.

## Offline tests

Run the following in an isolated Linux environment. This build was tested with Python 3.14.4 and Home Assistant Core 2026.8.0 and 2026.12.3.

```sh
python -m pip install -r tests/requirements.txt "homeassistant==2026.12.3"
python -m pytest -q
python scripts/package.py
```

The local tests use simulated cloud replies, local Home Assistant storage and a mocked MQTT connection. No live account or appliance is required.
