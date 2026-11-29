# Tuning TODO

Deferred tuning and follow-up work that needs real operating data.

---

## End of winter 2026/27: replace the crude COP floor with a seasonal fit

**Target date:** around 2027-04-01, once the heating season has produced
cold-weather data. Do this before the next heating season.

There is a one-shot HA automation for this: `wpms3_end_of_winter_refit` in
`ha/homeassistant_alerts.yaml`. It fires at 09:00 on or after 2027-04-01,
sends both a mobile push and a persistent notification, and then disables
itself.

### Why

The current alert `wpms3_cop_floor` in `ha/homeassistant_alerts.yaml` is a
crude guard: daily heating COP below 4.0 on a day with a 24 h mean outdoor
temperature above 5 °C. It is deliberately conservative and will not catch
gradual degradation.

A proper "COP below expectation" alert needs a model of how COP depends on
outdoor temperature for this installation.

### Current preliminary fit (NOT good enough for alerts)

Fitted on 2026-11-17 from the InfluxDB `heatpump` bucket:

```
COP_expected = 3.20 + 0.544 * T_outdoor
```

- 30 usable days (days with at least 1 kWh heating electricity)
- outdoor range only **0.9 … 12.8 °C**
- R² = 0.56, residual standard deviation = 1.22
- Warm shoulder days (COP 10–14) are low-load artifacts and distort the fit
- Only two days below 1 °C, so real winter is not represented

Do not use this line for alerts yet. It is recorded here so the work is not
forgotten and so the improvement over this baseline can be measured.

### Data source

InfluxDB at `http://192.168.99.11:8086`, org `home`, bucket `heatpump`.
Relevant fields (written by telegraf from the `wpms3/info` MQTT topic):

- `waermeertrag_heiz_tag_kwh`
- `el_aufnahmeleistung_heiz_tag_kwh`
- `aussentemperatur`
- `vorlaufisttemperatur`
- `ruecklaufisttemperatur`
- `pufferisttemperatur`
- `radiator_vorlauf_ist_hk_2` is **not** a field; use `isttemperatur_hk_2`
  (the MQTT JSON key is `isttemperatur_hk_2`)

The daily TAG counters reset at local midnight, so aggregate with `max` per
day, not `last`. Filter out days with `el < 1 kWh`.

Sketch (Flux):

```flux
heat = from(bucket:"heatpump") |> range(start: 2026-10-01T00:00:00Z)
  |> filter(fn:(r) => r._field == "waermeertrag_heiz_tag_kwh")
  |> aggregateWindow(every: 1d, fn: max, createEmpty: false)
  |> rename(columns: {_value: "heat"})
  |> keep(columns: ["_time", "heat"])

el = from(bucket:"heatpump") |> range(start: 2026-10-01T00:00:00Z)
  |> filter(fn:(r) => r._field == "el_aufnahmeleistung_heiz_tag_kwh")
  |> aggregateWindow(every: 1d, fn: max, createEmpty: false)
  |> rename(columns: {_value: "el"})
  |> keep(columns: ["_time", "el"])

tout = from(bucket:"heatpump") |> range(start: 2026-10-01T00:00:00Z)
  |> filter(fn:(r) => r._field == "aussentemperatur")
  |> aggregateWindow(every: 1d, fn: mean, createEmpty: false)
  |> rename(columns: {_value: "tout"})
  |> keep(columns: ["_time", "tout"])

j1 = join(tables: {h: heat, e: el}, on: ["_time"])
join(tables: {a: j1, b: tout}, on: ["_time"])
  |> keep(columns: ["_time", "heat", "el", "tout"])
```

Use a read token supplied via the environment; do not commit tokens to the
repository.

### What to do

1. Refit `COP_expected` against daily mean outdoor temperature using a full
   heating season (exclude days with `el < 1 kWh` and low-load shoulder days
   with COP > 10).
2. Consider a two-term model using `(flow temperature - outdoor temperature)`
   instead of just outdoor temperature; the condensing temperature is the
   physically meaningful driver.
3. Add template sensors in `ha/homeassistant.yaml`:
   - `sensor.wpms3_cop_heizen_erwartet`
   - `sensor.wpms3_cop_heizen_residual` = actual daily COP − expected
4. Replace `wpms3_cop_floor` with an alert on the residual, e.g. residual
   below −1.0 for two consecutive days. Keep the old floor as a backstop.
5. Add the residual to the Effizienz view and a 30-day residual history.

---

## Revisit after the first full season

- **Flow elevation (Überhöhung).** The heat pump produces water ~5 K
  hotter than the radiators receive (median, heating season 2026/27 so
  far). Parts: HK1/buffer setpoint margin +1.9 K, charging overshoot
  +2.4 K, HK2 regulation offset +0.5 K. Plan: lower the HK1 comfort
  temperature from 19.5 °C toward ~19.0 °C (HK2 is 18.5 °C) and watch
  the average cycle length — the overshoot is also what yields the long
  50–120 min cycles. Data source: `sensor.wpms3_ueberhoehung_...` and
  its 7-day mean on the dashboard.
- **DHW charging.** Charges heat the whole Kombispeicher and pause the
  radiators (KOMBISPEICHER) for 65–145 min; 10 of 16 charges started
  between 19:00 and 09:00 at 1–10 °C outside. Options: set a WPM DHW
  time program for the early afternoon, lower the setpoint from 52 °C
  toward 48–50 °C, and check `WW LEISTUNG WP` for charge speed. Large
  draws (bath) trigger whole-tank recharges — that is normal for a
  Kombispeicher, not a fault; the radiators pause 1.5–3 h afterwards.
- **Deferred alert work** (agreed 2026-11-29, not implemented):
  - HK2 undersupply alert (heating + mixer pump on + HK2 deviation
    < −3 K for 60 min) — untested in cold weather, worst observed
    60-min sustained deviation −1.5 K.
  - Überhöhung regression alert — threshold discussion: 7 K would
    false-trigger (highest daily mean so far 6.7 K); use 8 K or 7 K
    on two consecutive days.
  - An "Alarme" dashboard view showing each alert's exact input
    metric with its threshold line (needs per-alert input sensors
    with the same gating; the COP floor threshold depends on outdoor
    temperature, so plot COP − 4 only on qualifying days).
  - Optional room-overheating alert — needs the BLU sensor-ID → room
    mapping first.
- Short-cycling threshold: currently average cycle < 15 min with > 10
  starts/day. Re-evaluate against a full season of cycle lengths
  (2026/27 so far: 3–8 starts/day, 48–120 min cycles — no short
  cycling).
- Defrost threshold: currently > 8 defrosts/day. Re-evaluate against
  the coldest weeks (max so far 5/day at ~0.8 °C).
- **Cold-weather validation:** all alert and tuning conclusions are
  based on −2.8 °C minimum outdoor. Re-validate once data below −5 °C
  exists: HK2 undersupply, defrost spike, COP floor, and the
  heating-curve / Überhöhung relationship.
- If the mobile app/phone changes, update the notify service name in
  `ha/homeassistant_alerts.yaml` (`notify.mobile_app_...`).
