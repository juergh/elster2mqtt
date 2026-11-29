# elster2mqtt

`elster2mqtt` is a lightweight bridge service that queries Stiebel-Eltron / Elster heating and heat pump controllers over a SocketCAN interface and publishes telemetry metrics to an MQTT broker.

It supports periodic batch publishing (formatted JSON topic), single register polling, and offline simulation for local development.

A complete, empirically verified register and protocol reference for the
WPM 3 / WPL 15 AS combination — including the relay-tested `180.01d2`
bit map, split 32-bit energy counters, and live process data registers —
is available in [docs/WPM3_REGISTERS.md](docs/WPM3_REGISTERS.md).

---

## Features

- **SocketCAN Integration:** Reads and decodes standard 11-bit CAN bus frames using the Elster/Kromschröder protocol at 20 kbit/s.
- **Multi-Node Architecture:** Queries master managers (WPM at `180`), circuit controllers (`601`/`602`), and outdoor inverter boards (`500`).
- **Resilient Polling:** Per-register timeout guards ensure that an unavailable or uninstalled sensor does not abort batch publishing.
- **Safe MQTT Delivery:** Waits for publication acknowledgment before tearing down network threads, avoiding dropped packets on one-shot timer runs.
- **Systemd Integration:** Includes systemd service and timer units for automated 5-minute telemetry intervals.
- **Simulation Mode:** Test CAN parsing and MQTT publishing offline without active CAN hardware.

---

## Hardware & CAN Bus Setup

### Physical Connection
Stiebel-Eltron controllers (such as the WPM 3, WPMsystem, and WPL inverter units) communicate using standard 11-bit CAN identifiers at **20 kbit/s**.

Connect a SocketCAN-compatible adapter (e.g. Raspberry Pi with PiCAN hat, CANable, or USB2CAN) to the CAN bus terminals:
- `CAN_H` -> Controller CAN High
- `CAN_L` -> Controller CAN Low
- `GND` -> Controller Ground / Shield

Ensure the bus is terminated with a 120 Ω resistor at both physical ends of the line.

### SocketCAN Configuration (`systemd-networkd`)
Copy `etc/80-can.network` to `/etc/systemd/network/80-can.network`:

```ini
[Match]
Name=can0

[CAN]
BitRate=20K
RestartSec=100ms
```

Restart systemd-networkd to initialize the interface:
```bash
sudo systemctl restart systemd-networkd
```

---

## CAN Bus Addressing & Schema Topology

On Stiebel-Eltron systems, metrics are distributed across distinct nodes:

| CAN Node | Typical Role | Typical Metrics |
| :--- | :--- | :--- |
| **`180`** | **WPM Master Controller** | Outdoor temp, buffer temp, DHW temp, flow setpoints, pump status bitmask (`180.01d2`) |
| **`500`** | **IWS (Outdoor Inverter Board)** | Compressor frequency (`500.063b`), hot gas temp (`500.0265`), defrost cycles (`500.0806`), compressor run hours, heat yield & electrical intake |
| **`601`** | **Heating Circuit 1 (HK 1)** | Heating curve slope HK 1 (`601.010e`) |
| **`602`** | **Heating Circuit 2 (HK 2)** | Heating curve slope HK 2 (`602.010e`) |

---

## Configuration (`/etc/elster2mqtt.yaml`)

Configuration is declared in YAML:

```yaml
mqtt:
  server: 192.168.1.100
  port: 1883
  topic_prefix: wpms3/

can:
  interface: can0
  sender: 680
  timeout: 5

data:
  # Temperatures
  - name: AUSSENTEMPERATUR
    index: 180.000c
    format: dec_val
  - name: ISTTEMPERATUR_HK_1
    index: 180.02ca
    format: dec_val
  - name: SOLLTEMPERATUR_HK_1
    index: 180.01d7
    format: dec_val
  - name: ISTTEMPERATUR_HK_2
    index: 180.000f
    format: dec_val
  - name: SOLLTEMPERATUR_HK_2
    index: 180.0004
    format: dec_val
  - name: VORLAUFISTTEMPERATUR
    index: 180.01d6
    format: dec_val
  - name: RUECKLAUFISTTEMPERATUR
    index: 180.0016
    format: dec_val
  - name: PUFFERISTTEMPERATUR
    index: 180.0078
    format: dec_val
  - name: PUFFERSOLLTEMPERATUR
    index: 180.01d5
    format: dec_val
  - name: ANLAGENFROST
    index: 180.0a00
    format: dec_val

  # Domestic Hot Water (DHW)
  - name: WARMWASSER_ISTTEMPERATUR
    index: 180.000e
    format: dec_val
  - name: WARMWASSER_SOLLTEMPERATUR
    index: 180.0003
    format: dec_val

  # Misc
  - name: PUMPENSTATUS
    index: 180.01d2

  # Heating Curves & Setpoints
  - name: HEIZKURVE_HK_1
    index: 601.010e
    format: cent_val
  - name: HEIZKURVE_HK_2
    index: 602.010e
    format: cent_val
  - name: KOMFORT_TEMPERATUR_HK_1
    index: 601.0005
    format: dec_val
  - name: KOMFORT_TEMPERATUR_HK_2
    index: 602.0005
    format: dec_val
  - name: INTEGRAL_REGELABWEICHUNG
    index: 500.0917
    format: dec_val

  # Status & Inverter Diagnostics (WPL 15 AS)
  - name: ABTAUUNGAKTIV
    index: 500.0061
  - name: ISTDREHZAHL_VERDICHTER
    index: 500.063b
  - name: SOLLDREHZAHL_VERDICHTER
    index: 500.063d
  - name: HEISSGAS_TEMP
    index: 500.0265
    format: dec_val
  - name: STARTS_ABTAUUNG
    index: 500.0806
  - name: VERDICHTER_STARTS_LOW
    index: 514.071d
  - name: VERDICHTER_STARTS_HIGH
    index: 514.071c
  - name: LAUFZEIT_VERDICHTER_WW
    index: 500.0802
  - name: DRUCK_HOCHDRUCK
    index: 500.07a6
    format: cent_val
  - name: DRUCK_NIEDERDRUCK
    index: 500.07a7
    format: cent_val
  - name: WP_WASSERVOLUMENSTROM
    index: 500.02e2
    format: dec_val
  - name: SPANNUNG_INVERTER
    index: 500.06b1
    format: dec_val
  - name: STROM_INVERTER
    index: 500.06b2
    format: dec_val
  - name: VERDAMPFER_TEMP
    index: 500.07a9
    format: dec_val
  - name: SAUGGAS_TEMP
    index: 500.063f
    format: dec_val
  - name: DRUCK_MITTELDRUCK
    index: 500.0832
    format: cent_val
  - name: FORTLUFT_TEMP
    index: 500.0a38
    format: dec_val
  - name: WP_RUECKLAUF_WPL
    index: 500.0016
    format: dec_val

  # Energy & Intake (for COP / JAZ calculation)
  - name: WAERMEERTRAG_HEIZ_TAG_WH
    index: 500.092e
  - name: WAERMEERTRAG_HEIZ_TAG_KWH
    index: 500.092f
  - name: EL_AUFNAHMELEISTUNG_HEIZ_TAG_WH
    index: 500.091e
  - name: EL_AUFNAHMELEISTUNG_HEIZ_TAG_KWH
    index: 500.091f
  - name: WAERMEERTRAG_WW_TAG_WH
    index: 500.092a
  - name: WAERMEERTRAG_WW_TAG_KWH
    index: 500.092b
  - name: EL_AUFNAHMELEISTUNG_WW_TAG_WH
    index: 500.091a
  - name: EL_AUFNAHMELEISTUNG_WW_TAG_KWH
    index: 500.091b
  - name: WAERMEERTRAG_2WE_HEIZ_TAG_KWH
    index: 500.0927
  - name: WAERMEERTRAG_HEIZ_SUM_MWH
    index: 500.0931
  - name: WAERMEERTRAG_HEIZ_SUM_KWH
    index: 500.0930
  - name: EL_AUFNAHMELEISTUNG_HEIZ_SUM_MWH
    index: 500.0921
  - name: EL_AUFNAHMELEISTUNG_HEIZ_SUM_KWH
    index: 500.0920
  - name: WAERMEERTRAG_WW_SUM_MWH
    index: 500.092d
  - name: WAERMEERTRAG_WW_SUM_KWH
    index: 500.092c
  - name: EL_AUFNAHMELEISTUNG_WW_SUM_MWH
    index: 500.091d
  - name: EL_AUFNAHMELEISTUNG_WW_SUM_KWH
    index: 500.091c
```

### Supported Formatters

| Formatter | Operation | Typical Use Case |
| :--- | :--- | :--- |
| `dec_val` | Value divided by `10.0` (with two's complement) | Temperatures in °C (e.g. `215` -> `21.5 °C`) |
| `cent_val` | Value divided by `100.0` (with two's complement) | Heating curve slopes (e.g. `105` -> `1.05`) |
| `mil_val` | Value divided by `1000.0` (with two's complement) | High-resolution meters |
| `little_endian` | Byte-swapped 16-bit unsigned integer | Status bitmasks (`PUMPENSTATUS`) |
| *(omitted)* | Raw integer | Counters, frequency in Hz, status codes |

---

## Usage

### Command Line Interface

```bash
# Full batch poll (reads all configured parameters, synthesizes state, and publishes to <topic_prefix>info and <topic_prefix>status)
elster2mqtt /etc/elster2mqtt.yaml

# Poll with custom read timeout (in seconds, overriding config)
elster2mqtt /etc/elster2mqtt.yaml --timeout 10

# Poll single named register from config
elster2mqtt /etc/elster2mqtt.yaml --name AUSSENTEMPERATUR

# Poll arbitrary CAN node and register (hex format: <node>.<register>)
elster2mqtt /etc/elster2mqtt.yaml --index 500.063b

# Simulate operations offline
elster2mqtt /etc/elster2mqtt.yaml --simulate-can --simulate-mqtt
```

### Systemd Automated Execution

`elster2mqtt` installs a systemd timer that executes the oneshot service every 5 minutes:

```bash
# Enable and start the timer
sudo systemctl enable --now elster2mqtt.timer

# Check timer status
systemctl list-timers elster2mqtt.timer

# View execution logs
journalctl -u elster2mqtt.service -e
```

---

## Heat Pump Performance, Efficiency & Tuning Guide

### 1. Key Formulas & Calculations

`elster2mqtt` automatically computes the following efficiency and energy metrics on every poll:

#### A. Daily Heating Coefficient of Performance (cop_daily_heating)
```
cop_daily_heating = waermeertrag_heiz_tag_kwh / el_aufnahmeleistung_heiz_tag_kwh
```

#### B. Daily Domestic Hot Water COP (cop_daily_ww)
```
cop_daily_ww = waermeertrag_ww_tag_kwh / el_aufnahmeleistung_ww_tag_kwh
```
The DHW daily registers (`500.092a`/`500.092b`, `500.091a`/`500.091b`) work exactly like the heating daily registers on firmware 390-08: they accumulate with Wh resolution during the day and are reset by the controller at local midnight (verified over multiple weeks of 5-minute captures, including a DST transition). Two behaviors worth knowing:

- On days with **no DHW consumption at all** the pair reads `0` on every poll — which looks like a dead register but is simply the correct zero value.
- A charge running across midnight is **cut off at the reset**: the day-end value only contains energy up to the last hour boundary before midnight (verified: day-end 17.349 kWh while the all-time SUM registers added 21 kWh that night). Days affected by this read slightly low.
- The **SUM** registers (`500.092c/092d`, `500.091c/091d`) must **not** be used for daily values: they are day-start snapshots — frozen all day and jumping once at local midnight by the finished day's amount. A `utility_meter` over them loses that single delta to its own midnight reset and stays at 0 forever.

*(Note: like all daily COP fields, the value becomes valid once today's electrical consumption reaches at least 1 kWh to guard against division by zero early in the morning.)*

#### C. All-Time Seasonal Performance Factor (JAZ / SCOP)
Stiebel-Eltron controllers store cumulative lifetime energy across two registers: MWh (megawatt-hours) and remaining kWh (0–999). `elster2mqtt` combines them into monotonic total kWh values:

```
waermeertrag_total_kwh = (waermeertrag_heiz_sum_mwh * 1000 + waermeertrag_heiz_sum_kwh) +
                         (waermeertrag_ww_sum_mwh * 1000 + waermeertrag_ww_sum_kwh)

el_aufnahmeleistung_total_kwh = (el_aufnahmeleistung_heiz_sum_mwh * 1000 + el_aufnahmeleistung_heiz_sum_kwh) +
                                (el_aufnahmeleistung_ww_sum_mwh * 1000 + el_aufnahmeleistung_ww_sum_kwh)

jaz_total = waermeertrag_total_kwh / el_aufnahmeleistung_total_kwh
```

#### D. Flow Elevation (Überhöhung) — the main efficiency lever
In hydraulic schemas with a combi/buffer tank and heating circuit mixing valve (e.g. Schema AM 11212), HK1 is the direct buffer/primary circuit and HK2 is the only emitter (radiator) circuit. HK2 branches off the heat-pump flow at the S1 T-junction, so while the compressor runs the radiators draw heat-pump flow directly. The flow elevation is:

```
ueberhoehung = vorlaufisttemperatur - isttemperatur_hk_2   (compressor running)
```

*Each 1 K excess temperature generated by the heat pump and mixed down by the 3-way valve incurs roughly a 2.5% compressor efficiency penalty.* Target 1–2 K; observed ~5 K (median) in the 2026 heating season. The elevation has three parts (medians, measured): HK1/buffer setpoint above HK2 setpoint +1.9 K, buffer charging overshoot above its setpoint +2.4 K, HK2 flow −0.5 K below its setpoint. HK1's setpoint must stay at or above HK2's because the mixer can only reduce temperature; the observed setpoint margin is stable at 1.6–2.4 K and has never gone to zero.

Sensor reality on this installation (AM 11212 / ST-AM 11212/4, as-built):

- `pufferisttemperatur` (`180.0078`) is **2b**, the lower tank pocket sensor — and `180.0016` reads the *same physical sensor* (2b is wired to the WPMS R2 return-sensor input, Blatt 16). Neither is the heat-pump return.
- `vorlaufisttemperatur` (`180.01d6`) is the **heat-pump flow** (the WPL's internal sensor relayed over CAN; the WPMS flow-sensor input R1 is unwired). The real heat-pump return is `500.0016` (`wp_ruecklauf_wpl`).
- The buffer top/middle pockets (`180.0076`/`180.0077`) return `0x8000`; they are not wired. The middle gauge on the tank is a local thermometer only.
- `2d` is the **DHW top** (`180.000E`, `warmwasser_isttemperatur`), not a buffer top.

#### E. Heat Pump Spread and Live COP (computed in Home Assistant)
The WPL 15 AS compressor is fed single-phase (unit schematic DOC-00073262; compressor on X3), so its electrical intake is simply `U × I` from the inverter registers. Combining that with the matched heat pump sensor pair (Vorlauf `01d6` and the WPL-internal Rücklauf `500.0016`) yields a live efficiency estimate. These are derived as template sensors in `ha/homeassistant.yaml` (bridge = decoding, HA = derived metrics):

```
wp_spreizung = vorlaufisttemperatur - wp_ruecklauf_wpl
Q_th = wp_wasservolumenstrom / 60 * 4.18 * wp_spreizung   [kW]
P_el = spannung_inverter * strom_inverter / 1000          [kW]
cop_live = Q_th / P_el
```

`cop_live` is only valid while the compressor runs with non-zero flow and current; the template renders `unavailable` at standby. Both are **estimates**: the spread is ~2.7 K median measured across two sensors (±0.3 K offset = ±11%), and `U × I` covers the compressor only (pump, fan and auxiliaries excluded). The daily aggregate (`COP Live 24h`, mean Q / mean El over 24 h) agrees with the WPM daily counter COP at ~±10% on heating days — use it for trends, not absolute truth.

---

### 2. Operational States & Component Decoding

`elster2mqtt` decodes the 16-bit status word (`PUMPENSTATUS` on `180.01d2`) and the active defrost status into human-readable states published to `<topic_prefix>status` and included in the `<topic_prefix>info` JSON payload:

| Operating State (`betriebszustand`) | Meaning |
| :--- | :--- |
| **`warmwasser`** | Domestic hot water heating active (charging the Kombispeicher; KOMBISPEICHER switches the heating-circuit pumps off) |
| **`heizen`** | Compressor running, space heating active |
| **`standby`** | Compressor idle, no active heating demand (circulation pumps may still run) |

There is no `abtauen` (defrost) state: `500.0061` reads 512 whenever the
compressor runs and never flags an actual defrost (47 defrosts in five
months, none visible in `0061`), so no defrost flag is published. Use
`starts_abtauung` (defrost start counter) for defrost activity.

The bit map below was verified empirically on a WPM 3 with firmware
390-08 by activating every relay individually via RELAISTEST ANLAGE
while sampling the status word (see
[docs/WPM3_REGISTERS.md](docs/WPM3_REGISTERS.md) for the full
reference, including the `500.4E5E`/`500.4E7E` relay command bitmaps):

| Bit | Hex Mask | Component / Meaning |
| :--- | :--- | :--- |
| **Bit 0** | `0x0001` | Pufferladepumpe 1 (buffer charging pump 1) |
| **Bit 1** | `0x0002` | Pufferladepumpe 2 |
| **Bit 2** | `0x0004` | Quellenpumpe |
| **Bit 3** | `0x0008` | Solarpumpe |
| **Bit 4** | `0x0010` | Heizkreispumpe |
| **Bit 5** | `0x0020` | Mischerpumpe |
| **Bit 6** | `0x0040` | Warmwasserladepumpe (DHW loading pump) |
| **Bit 7** | `0x0080` | Mischer AUF (mixer driving open) |
| **Bit 8** | `0x0100` | Mischer ZU (mixer driving closed) |
| **Bit 9** | `0x0200` | Zirkulationspumpe (DHW circulation) |
| **Bit 10** | `0x0400` | 2. Wärmeerzeuger (electric booster heater) |

The status word carries no compressor and no utility-lock bit. The
compressor is detected from its live speed (`500.063b`); bit 0 (buffer
charging pump 1) is only the fallback when the speed is unavailable. On
this installation only bits 0 (pump 3a), 5 (pump 3d) and 7/8 (mixer
actuator) drive wired hardware; bits 4, 6 and 9 are virtual outputs
marking the operating mode (see docs/WPM3_REGISTERS.md, section 6). The
utility lock has its own registers (`0x0074`/`0x01D3`/`0xFDAC`).

Firmware caveats (390-08):
- The live compressor speed is reported by `500.063b` (Ist) and
  `500.063d` (Soll) in integer Hz; `500.063e`/`500.063c` stay at 0.
- `LAUFZEIT_VERDICHTER_HEIZEN` (`500.07fc`) saturates at 9999; the hot water hours counter (`500.0802`) appears valid.
- Heating circuit registers on the virtual circuit nodes answer on a slow internal cycle and can take several seconds.

---

### 3. Efficiency Optimization Rules

1. **Lower the Heating Curve (Thermischer Abgleich):**
   - Open thermostatic radiator valves completely in main living rooms.
   - Gradually lower curve slope (`HEIZKURVE_HK_1` / `HEIZKURVE_HK_2`) until living spaces maintain the desired temperature.
   - Every 1 K lower flow temperature increases COP by 2.5% to 3%.
2. **Minimize Flow Elevation (*Überhöhung*):**
   - Keep the flow elevation (`vorlaufisttemperatur` − `isttemperatur_hk_2` while the compressor runs) at 1–2 K. On this installation it is ~5 K: the HK1/buffer setpoint margin (~1.9 K), the buffer charging overshoot (~2.4 K) and a small HK2 regulation offset. Lower the HK1 comfort temperature toward HK2's while watching cycle length (see `docs/TUNING_TODO.md`).
3. **Restrict the Electrical Booster Heater (DHC):**
   - Ensure the bivalence point in the WPM menu (*Bivalenzpunkt*) is set low (e.g. -7 °C to -10 °C). Electric immersion elements operate at COP = 1.0 and should only assist in extreme weather.
4. **Optimize Hot Water Charging:**
   - Keep DHW target temperatures at 48–50 °C rather than 55–60 °C.
   - Schedule DHW production during early afternoon hours when ambient air temperature is highest, maximizing air-source COP.
5. **Prevent Short-Cycling (Takten):**
   - Inverter heat pumps should run continuous modulation cycles lasting 45–90+ minutes. Monitor compressor cycles via the operating state (`betriebszustand`), the live compressor speed (`ISTDREHZAHL_VERDICHTER`) and hot gas temperature (`HEISSGAS_TEMP`).

---

## Home Assistant Integration

Add the following to your Home Assistant `configuration.yaml` to ingest the operational status, temperatures, and total energy entities:

```yaml
mqtt:
  sensor:
    # Operational State
    - name: "Heat Pump Operating State"
      state_topic: "wpms3/status"
      icon: "mdi:heat-pump-outline"

    # Temperatures
    - name: "Heat Pump Outside Temperature"
      state_topic: "wpms3/info"
      value_template: "{{ value_json.aussentemperatur }}"
      unit_of_measurement: "°C"
      device_class: temperature
      state_class: measurement

    - name: "Radiator Flow Temperature (HK 2)"
      state_topic: "wpms3/info"
      value_template: "{{ value_json.isttemperatur_hk_2 }}"
      unit_of_measurement: "°C"
      device_class: temperature
      state_class: measurement

    - name: "Buffer Temperature"
      state_topic: "wpms3/info"
      value_template: "{{ value_json.pufferisttemperatur }}"
      unit_of_measurement: "°C"
      device_class: temperature
      state_class: measurement

    # Energy Dashboard Entity (Cumulative Electricity Consumption)
    - name: "Heat Pump Total Electrical Intake"
      state_topic: "wpms3/info"
      value_template: "{{ value_json.el_aufnahmeleistung_total_kwh }}"
      unit_of_measurement: "kWh"
      device_class: energy
      state_class: total_increasing

    # Energy Dashboard Entity (Cumulative Heat Output)
    - name: "Heat Pump Total Heat Output"
      state_topic: "wpms3/info"
      value_template: "{{ value_json.waermeertrag_total_kwh }}"
      unit_of_measurement: "kWh"
      device_class: energy
      state_class: total_increasing

    # Seasonal Performance Factor
    - name: "Heat Pump JAZ Total"
      state_topic: "wpms3/info"
      value_template: "{{ value_json.jaz_total }}"
      icon: "mdi:gauge"

    # Daily Efficiency (COP)
    - name: "Heat Pump Daily Heating COP"
      state_topic: "wpms3/info"
      value_template: "{{ value_json.cop_daily_heating | default('unavailable') }}"
      icon: "mdi:chart-line"

    # Daily DHW energy and COP come from the controller's own daily
    # registers (500.092a/092b, 500.091a/091b), synthesized by the bridge.
    - name: "Heat Pump Daily DHW Heat Output"
      state_topic: "wpms3/info"
      value_template: "{{ value_json.waermeertrag_ww_tag_kwh }}"
      unit_of_measurement: "kWh"
      device_class: energy

    - name: "Heat Pump Daily DHW Electrical Intake"
      state_topic: "wpms3/info"
      value_template: "{{ value_json.el_aufnahmeleistung_ww_tag_kwh }}"
      unit_of_measurement: "kWh"
      device_class: energy

    - name: "Heat Pump Daily DHW COP"
      state_topic: "wpms3/info"
      value_template: "{{ value_json.cop_daily_ww | default('unavailable') }}"
      icon: "mdi:chart-line"

  binary_sensor:
    - name: "Heat Pump Compressor Active"
      state_topic: "wpms3/info"
      value_template: "{{ 'on' if value_json.verdichter_laeuft else 'off' }}"
      payload_on: "on"
      payload_off: "off"
      device_class: running

    - name: "Heat Pump Booster Active"
      state_topic: "wpms3/info"
      value_template: "{{ 'on' if value_json.zusatzheizung_aktiv else 'off' }}"
      payload_on: "on"
      payload_off: "off"
      device_class: heat
```

### Daily COP History & Rolling Averages

`cop_daily_heating` and `cop_daily_ww` evolve throughout the day and reset at midnight. For seasonal performance trends without clock or timezone fragility, `ha/homeassistant.yaml` provides event-driven trigger-based template sensors that capture the previous day's final converged COP on the controller's daily counter rollover (reset to 0) — for both heating and DHW — plus a 7-day rolling average over them.

To install:
1. Merge the `utility_meter:`, `template:` and `sensor:` blocks from `ha/homeassistant.yaml` and the `script:`/`automation:` blocks from `ha/homeassistant_alerts.yaml` into your `configuration.yaml` as top-level sections (not under `mqtt:`).
2. Go to **Developer Tools** -> **YAML** -> reload **Template entities**, **Scripts**, and **Automations**.
3. Restart Home Assistant to initialize the `statistics` sensors.
4. *(Optional)* To change the averaging window from 7 to 30 days, change `days: 7` to `days: 30` in the two statistics sensor blocks.

### Efficiency Metrics (Cycling & Live COP)

`ha/homeassistant.yaml` additionally provides:

- `sensor.wpms3_cop_live` and its 24-hour rolling mean — live efficiency while the compressor runs (see formula E above).
- Compressor cycling metrics: exact daily starts from the heat pump's internal start counter (`500.071c`/`071d`, combined as `verdichter_starts`), daily runtime via `history_stats`, and the average cycle length computed from both.

**Caveat:** the bridge polls every 5 minutes, so the *runtime* is approximate (±a few minutes per day); the *start count* is exact because it comes from the device's own counter. The metrics reveal short-cycling as a trend (aim for average cycle lengths well above 15 minutes). Merge and reload as described above; the dashboard's *Effizienz* view visualises them.

### Hydraulic Diagnostics & Alerts

`ha/homeassistant.yaml` provides the hydraulic diagnostics for the HK1/HK2 split:

- `sensor.wpms3_hk2_regelabweichung` — HK2 flow actual minus setpoint. Negative means the radiator circuit is under-supplied. Unavailable while the mixer pump (3d) is off, because KOMBISPEICHER switches it off during DHW charging and the flow sensor then reads a stagnant pipe.
- `sensor.wpms3_ueberhoehung_wp_vorlauf_radiatorvorlauf` — heat-pump flow minus HK2 flow while the compressor heats (see section D): how much hotter the heat pump produces water than the radiators receive. The main efficiency lever; target 1–2 K, observed ~5 K.
- `sensor.wpms3_aussentemperatur_24h_mittel` — 24 h outdoor mean, used for the provisional COP floor.

The buffer top/middle sensors (`180.0076`/`180.0077`) are not wired on this installation. `2b` (`180.0078`, lower tank pocket) and `180.0016` read the same physical sensor; `2d` is the DHW top (`180.000E`), not a buffer top. See section D above and [docs/WPM3_REGISTERS.md](docs/WPM3_REGISTERS.md) for the full sensor/output wiring.

The dashboard's **Übersicht** view has a *Hydraulik* card and a 7-day graph; the **Effizienz** view has the flow-elevation trend, a 30-day COP-vs-outdoor graph, and a 7-day flow-vs-outdoor graph for heating-curve tuning.

`ha/homeassistant_alerts.yaml` adds alerts for a stale bridge, the electric booster, the BGC DHW booster, short cycling, defrost spikes, and the provisional daily COP floor. Each alert goes to **both** the mobile app and the persistent notification feed. The mobile service name (`notify.mobile_app_motorola_edge_30_neo`) is installation-specific and must be updated if the phone changes.

The provisional COP floor is intentionally crude. The plan for replacing it with a seasonal COP-vs-outdoor fit is tracked in [`docs/TUNING_TODO.md`](docs/TUNING_TODO.md) — do not forget to revisit it at the end of winter.

### Dashboard Setup

A ready-to-use Lovelace dashboard configuration is provided in `ha/homeassistant-dashboard.yaml`. To import it:
1. In Home Assistant, go to **Settings** -> **Dashboards** -> **Add Dashboard** -> select **New dashboard from scratch**.
2. Open the new dashboard, click the three dots (`...`) top-right -> **Edit Dashboard**.
3. Click the three dots (`...`) again -> **Raw configuration editor**.
4. Paste the content of `ha/homeassistant-dashboard.yaml` and click **Save**.

---

## Development & Building

### Running Tests
```bash
pytest -v
```

### Linting
```bash
ruff check .
```

### Building Debian Package
```bash
dpkg-buildpackage -us -uc -b
```

---

## License & Credits

Distributed under the terms of the **GNU General Public License v2.0** (`LICENSE`).

Reverse-engineering information and Elster CAN mapping credits:
- [fknipp/canpicker](https://github.com/fknipp/canpicker)
- [hanno2003/stiebel-eltron-can-bus-to-mqtt-reader](https://github.com/hanno2003/stiebel-eltron-can-bus-to-mqtt-reader)
- [Jürg Müller (juerg5524.ch)](https://juerg5524.ch)
