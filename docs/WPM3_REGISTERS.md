# WPM 3 / WPL 15 AS — Elster CAN Bus Register Reference

Empirically derived register and protocol reference for the Stiebel-Eltron
**WPM 3** heat pump manager (firmware 390-08) driving a **WPL 15 AS**
inverter air-to-water heat pump.

Everything below was established on live hardware through three methods:

1. **RELAISTEST ANLAGE / WÄRMEPUMPE** — activating each output relay
   individually from the service menu while sampling `180.01d2` every
   1–2 s via `cansend`, and passively capturing the WPM's own relay
   command writes.
2. **Display-navigation correlation** — navigating `INFO`/`DIAGNOSE`
   menus on the WPM display while recording the bus; the display polls
   exactly the registers behind each screen item, in screen order.
3. **Natural-cycle observation** — long `candump` captures across
   compressor start/stop, DHW charging and defrost events, correlated
   with `elster2mqtt` telemetry logs.

Confidence is marked per item: **verified** (direct experiment),
**observed** (consistent across captures, semantics inferred),
**tentative** (single observation, interpretation uncertain).

---

## 1. Protocol Essentials

- Physical layer: 20 kbit/s, standard 11-bit CAN identifiers,
  7-byte data payload, big-endian 16-bit register values.

### 1.1 Command byte derivation

The first data byte encodes both the command type *and* the node
address it refers to:

- **Request:**  `cmd = ((receiver >> 3) & 0xF0) | 0x01`
- **Response:** `cmd = ((requester >> 3) & 0xF0) | 0x02`
- **Write:**    `cmd = ((receiver >> 3) & 0xF0) | 0x00`

| Example frame | Explanation |
|---|---|
| `680#3100FA01D2` | 680 requests register `01D2` from node `0x180` (`0x30|1 = 0x31`) |
| `180#D200FA01D20230` | 180 answers to requester `0x680` (`0xD0|2 = 0xD2`), value `0230` |
| `480#A100FA01990000` | 480 requests register `0199` from node `0x500` (`0xA0|1 = 0xA1`) |
| `500#9200FA01990093` | 500 answers to requester `0x480` (`0x90|2 = 0x92`), value `0x93` |
| `100#A114FA0A370000` | 100 requests register `0A37` from node `0x514` (`byte1 = 0x514 & 0x7F = 0x14`) |
| `514#2200FA0A370137` | 514 answers to requester `0x100` (`0x20|2 = 0x22`) |

### 1.2 Frame layout

Extended indices (>= 0x100):

    [cmd] [receiver & 0x7F] [0xFA] [reg_hi] [reg_lo] [val_hi] [val_lo]

Short indices (< 0x100):

    [cmd] [receiver & 0x7F] [reg]   [val_hi] [val_lo] [0x00]  [0x00]

**Common pitfall:** the command byte and byte 1 *select the target
node*. `31 00 FA 063E` queries node **180** (which answers `0x8000 =
not available` for heat pump registers); node 500 must be addressed
with `A1 00 FA ...`.

### 1.3 Value sentinel

`0x8000` (32768, interpreted signed: −32768) means *"not available on
this node/firmware"*. Registers reporting it are dead on this
configuration, not necessarily on other models.

### 1.4 Other frame types observed

| Command byte pattern | Meaning |
|---|---|
| `20 00 FA <reg> <val>` | Write command (e.g. relay commands, parameter changes) |
| `70/71 00 FA <reg> <val>` | Node-500 self-announcement of changed values (seen during compressor ramp) |
| `90/91/30/31` pairs | Bus synchronisation / FE handshake bursts (~every 3 min, normal) |
| `66/76/A6/C6/26/97 xx FE 01` | FE synchronisation sequence |

---

## 2. Bus Node Map

| CAN ID | Role |
|---|---|
| `0x100` | Bedienteil / display and ambient source; broadcasts outdoor temperature (`067A`, `000C`), polls the `PROZESSDATEN` screen block when the display shows it |
| `0x180` | WPM system node: heating circuits, buffer, DHW, system status `01d2` |
| `0x480` | WPM manager: bus master; cyclic 10 s polling (`0199`, `02CA`, `0917`, `07A8`, `0A36`, `01D6`, `0016`); writes relay command bitmaps |
| `0x500` | WPL 15 AS heat pump controller: refrigerant circuit, inverter, energy counters |
| `0x514` | Auxiliary inverter/IWS controller; mirrors most `500` process-data registers; writes `500.4E7A`; polled by the display for the INFO → WÄRMEPUMPE screen |
| `0x601` | Heating circuit 1 (direct/buffer circuit): `010e` heating curve, `0005` Komforttemperatur (curve offset), `0008` reduced/eco setpoint |
| `0x602` | Heating circuit 2 (mixer circuit): `010e` heating curve, `0005` Komforttemperatur, `000f`/`0004` flow Ist/Soll |
| `0x680` | Free sender ID used by diagnostic tools (`elster2mqtt`, `cansend`) |

---

## 3. System Status `180.01d2` (`PUMPENSTATUS` / STATUS ANLAGE)

**Verified bit map** (each bit individually activated via RELAISTEST
ANLAGE and observed in `01d2` responses):

| Bit | Mask | Component |
|---|---|---|
| 0 | `0x0001` | Pufferladepumpe 1 (buffer charging pump 1) |
| 1 | `0x0002` | Pufferladepumpe 2 |
| 2 | `0x0004` | Quellenpumpe (source pump / brine) |
| 3 | `0x0008` | Solarpumpe |
| 4 | `0x0010` | Heizkreispumpe (heating circuit pump) |
| 5 | `0x0020` | Mischerpumpe (mixer circuit pump) |
| 6 | `0x0040` | Warmwasserladepumpe (DHW loading pump) |
| 7 | `0x0080` | Mischer AUF (mixer driving open) |
| 8 | `0x0100` | Mischer ZU (mixer driving closed) |
| 9 | `0x0200` | Zirkulationspumpe (DHW circulation) |
| 10 | `0x0400` | 2. Wärmeerzeuger (electric booster heater / NHZ) |

Notes:

- There is **no compressor bit and no EVU-lock bit** in `01d2`.
  Earlier community interpretations (bit 0 = compressor, bits 1/2 =
  booster stages, bit 8 = EVU lock) are wrong for the WPM 3; they
  originate from the ISG Modbus register 2501 spec and the older
  `BETRIEBS_STATUS` (`0x0176`) used on other models.
- Bit 0 (Pufferladepumpe 1) runs whenever the heat pump delivers heat,
  so it is a good *proxy* for compressor activity — which is why the
  mistake persisted.
- EVU lock has its own registers: `0x0074` (`EVU_SPERRE_AKTIV`),
  `0x01D3` (`EVU`), `0xFDAC` (`WP_EVU`).

Commonly observed composite values on this installation:

| Value | Hex | Bits | Situation |
|---|---|---|---|
| 560 | `0x0230` | 4, 5, 9 | Idle circulation (mixer pump 3d + virtual outputs 4/9) |
| 513 | `0x0201` | 0, 9 | Transition: buffer pump 3a + circulation (heat pump starting) |
| 561 | `0x0231` | 0, 4, 5, 9 | Space heating (3a + 3d) |
| 577 | `0x0241` | 0, 6, 9 | DHW charging (3a; 3d off per KOMBISPEICHER) |
| 688 | `0x02B0` | 4, 5, 7, 9 | Circulation while mixer opens |
| 816 | `0x0330` | 4, 5, 8, 9 | Circulation while mixer closes |

On this installation (AM 11212) bits 4, 6 and 9 have **no pump
connected** (see section 6, output wiring); they are virtual outputs
marking the operating mode. Only bit 0 (3a), bit 5 (3d) and bits 7/8
(mixer actuator) correspond to wired hardware.

---

## 4. Relay Command Bitmaps (written by 480 to 500)

The manager continuously mirrors its output relay state onto the heat
pump controller. Refresh burst every ~60 s plus immediate writes on
change. **Not present in any public community table** (discovered via
bus sniffing + relay test).

### `500.4E5E` — system relay command bitmask

| Mask | Relay |
|---|---|
| `0x0001` | Heizkreispumpe |
| `0x0002` | Mischerpumpe |
| `0x0004` | Mischer AUF |
| `0x0008` | Mischer ZU |
| `0x0040` | Quellenpumpe |
| `0x0100` | Warmwasserladepumpe |
| `0x0400` | 2. Wärmeerzeuger |
| `0x0800` | Zirkulationspumpe |
| `0x1000` | Solarpumpe |

Normal idle/heating value on this installation: `0x0803` (Zirkulation +
Heizkreispumpe + Mischerpumpe), `0x080B` while the mixer closes.

### `500.4E7E` — buffer pump command bitmask

`0x0001` = Pufferladepumpe 1, `0x0002` = Pufferladepumpe 2.

### Other periodic writes observed from 480

| Register | Observed values | Interpretation |
|---|---|---|
| `500.4E6A` | `0x0000`, `0x0240` | Output group bitmap (semantics open) |
| `500.0692` | `0x0000`, `0x0001` | Output group bitmap (semantics open) |
| `500.4E30` | polled, value `0` | Output group (semantics open) |
| `500.4E7A` | written by **514**: `0x040A`/`0x022A` running, `0x000A`/`0x002A` idle | Bit `0x0200` correlated with compressor running (tentative) |
| `500.0126` | +`0x100` per minute (`0x2D00`, `0x2E00`, ...) | Minute accumulator (`MINUTE` in community table) |

---

## 5. Energy Counters — Split 32-Bit Architecture

All energy counters are stored as two consecutive 16-bit registers
forming a 32-bit value:

- **Daily counters (`TAG`):** low word = **Wh** (even address),
  high word = **kWh** (odd address)
  → `tag_kwh = kWh + Wh / 1000`
- **All-time counters (`SUMME`):** low word = **kWh** (even address),
  high word = **MWh** (odd address)
  → `sum_kwh = MWh * 1000 + kWh`

Empirical proof: immediately after a DHW cycle started,
`500.092A = 85`, `500.092B = 0` → 0.085 kWh charged so far; the display
shows the same value with three decimals (e.g. `3.866 kWh`).

**Firmware 390-08 caveat — the DHW daily pairs DO work, with two
quirks.** An earlier assessment (based on Oct 21–22 captures) called
them dead; multi-week 5-minute data (Oct 16 – Nov 7, including the
Oct 25 DST transition) shows the opposite — the registers accumulate
with Wh resolution during the day and reset at local midnight, exactly
like the heating daily pair. The Oct 21–22 zeros were genuine
no-DHW-consumption days. Verified timeline (local time):

- Oct 20: `092A/092B` rose to 3.0 kWh by 03:00 (night-tariff charge),
  reset to 0 at 00:00.
- Oct 23: 0 → 3.037 (11:40) → 3.266 (21:00) → 10.496 (22:00) →
  17.349 (23:00), reset at 00:00.
- Oct 24: 0 → 6.865 (10:00) → 13.686 (11:00) → 17.044 (12:00),
  reset at 00:00.
- Oct 25 – Nov 7: 0.0 on every poll (DHW heating disabled).

Quirk 1 — **zero-consumption days look like dead registers** (the pair
reads `0` all day), which is what triggered the earlier misdiagnosis.

Quirk 2 — **a charge running across midnight is cut off at the reset:**
the day-end value only holds energy up to the last hour boundary before
midnight. Verified Oct 23→24: the TAG pair ended the day at 17.349 kWh
while the WW SUM pair added 21 kWh at the same midnight — ~3.6 kWh of
the 22:00–00:00 charge are missing from the day total. The WW TAG pair
also updates only about once per hour during charging (vs the heating
TAG pair, which updates at every poll).

**Firmware 390-08 caveat 2 — the WW SUM pairs are day-start snapshots.**
The all-time DHW SUM registers do **not** increment during the day: each
pair is frozen from the first post-midnight poll until the next local
midnight, then jumps once by the finished day's amount (verified across
the full 23-day window: `092C`/`092D` = 4/411 frozen Oct 16–20 → 4/414
on Oct 21 → 4/422 on Oct 23 → 4/443 on Oct 24 → 4/460 on Oct 25;
`091C`/`091D` likewise 1/44 → 1/45 → 1/47 → 1/51 → 1/55, all changes at
00:00–00:05 local, unchanged across the Oct 25 DST transition). The
heating SUM pairs behave differently — they increment during the day,
so the frozen-snapshot behaviour is specific to the DHW SUM pairs.

Consequence: daily DHW values must come from the TAG registers (live,
Wh resolution), never from the WW SUM registers — a Home Assistant
`utility_meter` over the frozen SUM totals loses the single midnight
delta to its own daily reset and stays at 0 forever.

| Display item (INFO → WÄRMEPUMPE) | Wh reg | kWh reg | MWh reg |
|---|---|---|---|
| WÄRMEMENGE VD HEIZEN TAG | `500.092E` | `500.092F` | — |
| WÄRMEMENGE VD HEIZEN SUMME | — | `500.0930` | `500.0931` |
| WÄRMEMENGE VD WW TAG | `500.092A` | `500.092B` | — | works on 390-08, see caveats above |
| WÄRMEMENGE VD WW SUMME | — | `500.092C` | `500.092D` |
| WÄRMEMENGE NHZ HEIZEN TAG | `500.0926` | `500.0927` | — |
| WÄRMEMENGE NHZ HEIZEN SUMME | — | `500.0928` | `500.0929` |
| WÄRMEMENGE NHZ WW TAG | `500.0922` | `500.0923` | — |
| WÄRMEMENGE NHZ WW SUMME | — | `500.0924` | `500.0925` |
| LEISTUNGSAUFNAHME VD HEIZEN TAG | `500.091E` | `500.091F` | — |
| LEISTUNGSAUFNAHME VD HEIZEN SUMME | — | `500.0920` | `500.0921` |
| LEISTUNGSAUFNAHME VD WW TAG | `500.091A` | `500.091B` | — |
| LEISTUNGSAUFNAHME VD WW SUMME | — | `500.091C` | `500.091D` |

Important caveat from the WPM 3 manual (section 5.1.2):
*LEISTUNGSAUFNAHME is calculated from refrigerant circuit pressures —
it is not suitable for billing, only for approximate energy balancing
together with WÄRMEMENGE.*

Derived efficiency metrics:

    cop_daily_heating = waermeertrag_heiz_tag   / el_aufnahmeleistung_heiz_tag
    cop_daily_ww      = waermeertrag_ww_tag     / el_aufnahmeleistung_ww_tag
    jaz_heizung       = waermeertrag_heiz_summe / el_aufnahmeleistung_heiz_summe
    jaz_ww            = waermeertrag_ww_summe   / el_aufnahmeleistung_ww_summe

Reference values on this installation: JAZ heating 3.90, DHW 4.22,
total 3.92 (device-internal estimates).

---

## 6. Live Process Data (INFO → WÄRMEPUMPE → PROZESSDATEN)

The display polls the whole screen **on node `0x514`** (which mirrors
node `500`'s process-data registers; the config therefore reads the
`500` originals). The poll sequence runs in screen order and repeats
in rolling windows of the visible items. The mapping below is
display-verified with labelled on-screen values during a
compressor-running capture (38 Hz min load); values from that capture
are given in brackets.

| # | Display item | Register | Format | Observed |
|---|---|---|---|---|
| 1 | RÜCKLAUFTEMPERATUR | `500.0016` | dec_val °C | WPL-internal return, 33.8 → 34.4 °C; sits ~1 K below the buffer-loop return `180.0016` |
| 2 | VORLAUFTEMPERATUR | `500.01D6` | dec_val °C | 36.1 → 36.6 °C |
| 3 | FROSTSCHUTZTEMPERATUR | `500.0A36` | dec_val °C | 34.9 → 35.5 °C; tracks `180.0016` (buffer-loop return) value-for-value |
| 4 | AUSSENTEMPERATUR | `500.0662` | dec_val °C | 8.5 °C — the WPL's own outdoor sensor (`180.000C`, the Bedienteil's sensor, read 8.1 °C at the same time) |
| 5 | FORTLUFTTEMPERATUR | `500.0A38` | dec_val °C | 2.5 °C |
| 6 | VERDAMPFERTEMPERATUR | `500.07A9` | dec_val °C | 7.4 °C (earlier capture: 2.8 → 1.5 °C) |
| 7 | SAUGGASTEMPERATUR | `500.06D9` (= `500.063F`) | dec_val °C | 10.8 °C; ~3.4 K superheat over the evaporator ✓ |
| 8 | ZWISCHENEINSPRITZUNGSTEMP | `500.05D7` | dec_val °C | 32.7 → 32.9 °C |
| 9 | HEISSGASTEMPERATUR | `500.0265` | dec_val °C | 68.2 → 69.0 °C running; ~26 °C idle |
| 10 | VERFLÜSSIGERTEMPERATUR | `500.0A37` | dec_val °C | 34.4 °C |
| 11 | ÖLSUMPFTEMPERATUR | `500.0A39` | dec_val °C | 29.3 → 29.4 °C |
| 12 | DRUCK NIEDERDRUCK | `500.07A7` | cent_val bar | 8.21 bar running; 10.52 idle |
| 13 | DRUCK MITTELDRUCK | `500.0832` | cent_val bar | 12.17 bar |
| 14 | DRUCK HOCHDRUCK | `500.07A6` | cent_val bar | 22.23 → 22.50 bar running; 20.87 idle |
| 15 | WP WASSERVOLUMENSTROM | `500.02E2` | dec_val l/min | 28.9 → 29.1 l/min |
| 16 | STROM INVERTER | `500.06B2` | dec_val A | 3.0 → 3.1 A |
| 17 | SPANNUNG INVERTER | `500.06B1` | dec_val V | 236.3 → 236.6 V |
| 18 | ISTDREHZAHL VERDICHTER | `500.063B` | integer Hz | 38 Hz steady at min load; ramps 38 → 71 Hz on start |
| 19 | SOLLDREHZAHL VERDICHTER | `500.063D` | integer Hz | 38 Hz; `06EB`/`06EC` on node 514 mirror this pair |
| 20 | LUEFTERLEISTUNG REL | `500.0833` | integer % | 47 % |

Compressor start sequence captured end-to-end (natural DHW start):

1. `500.0917` (heating integral, see section 8) snaps from `1000` to
   `0` — start permission granted.
2. Relay commands: buffer pump on (`4E7E 0x0001`), heating circuit
   valves close; `01d2` walks `560 → 513 → 577`.
3. Compressor ignites at 38 Hz and ramps in ~4 Hz steps every ~2 s to
   71 Hz (`063B`).
4. Once at full speed, `500.07A8` changes `0x0008 → 0x0218`.
5. Output estimate from the confirmed registers:
   - `Q_th = flow[l/min]/60 * 4.18 * (T_vorlauf - T_ruecklauf)`, using
     the matched WPL-internal pair `01D6`/`0016`
   - `P_el = U × I` — the WPL 15 AS compressor is fed **single-phase**
     (the WPL 15 AS unit schematic, DOC-00073262, shows compressor,
     fan, injection valves and DHC booster all wired single-phase
     230 V; the compressor is on terminals X3, fused 16 A — X4 is the
     control/DHC supply at 13 A, fused per ST-AM 11212/4 Blatt 11).
     So `06B1 × 06B2` is the full compressor electrical intake — no
     √3 or 3× factor. At 38 Hz min load this yields ~0.73 kW against
     ~4.4 kW thermal, i.e. COP ≈ 6, consistent with the daily counter
     COP. Note: U × I covers the compressor only — pump, fan and
     auxiliaries are excluded, so the estimated live COP reads
     slightly high against a whole-system meter.

(The registers previously listed here as unlabeled candidates —
`063F`/`06D9`, `05D7`, `0832`, `06EB`/`06EC`, `0A36`, `0A38` — are all
identified by the display-verified table above.)

### Sensor wiring (ST-AM 11212/4, Blatt 16 — as built)

| WPMS input | Sensor | Register(s) | Role |
|---|---|---|---|
| R1 WP-Vorlauffühler | **not wired** | — | `180.01D6` is therefore the WPL's internal flow sensor relayed over CAN (the display-verified `500.01D6`) |
| R2 WP-Rücklauffühler | **2b** (lower tank pocket) | `180.0016` and `180.0078` | identical values in 98.4% of 43,232 five-minute samples — one physical sensor, two registers |
| R3 Warmwasser-Speicherfühler | **2d** (upper tank, DHW zone) | `180.000E` | `warmwasser_isttemperatur` |
| R5 Aussenfühler | **2a** | `180.000C` | outdoor |
| R7 Mischervorlauffühler HK II | **2e I** | `180.000F` | HK2 mixer flow |

Consequences:

- `180.0016` is **not** the heat-pump return; the WPL's real return is
  `500.0016` (display-verified, sits ~1 K below 2b). The bridge's
  `WP Spreizung` must use the `01D6` / `500.0016` pair.
- 2b is a *tank* sensor, not a return-pipe sensor. During DHW charging
  it climbs to ~50 °C (median 3.4 K below the HP flow) because the
  whole Kombispeicher is heated; during heating it sits close to the
  WPL return. It is the lower tank temperature, no more.
- The buffer top/middle pockets (`180.0076`/`180.0077`) return
  `0x8000`; they are not wired. The middle gauge on the tank is a
  local thermometer.
- `180.0017`/`180.0019` are not used on this configuration.

### Pump / output wiring (ST-AM 11212/4, Blatt 17 — as built)

| WPMS output | `01d2` bit | Connected to |
|---|---|---|
| M2 Pufferladepumpe 1 | 0 | **3a**, the only heat-pump circuit pump |
| M3 Pufferladepumpe 2 | 1 | nothing |
| M4 Ladepumpe Warmwasser | 6 | nothing — bit 6 marks DHW *mode* only |
| M5 Heizkreispumpe HK I | 4 | nothing |
| M1 Zirkulationspumpe | 9 | nothing |
| M7 Mischerkreispumpe HK II | 5 | **3d I**, the real HK2 radiator pump |
| M6 Mischer auf/zu | 7 / 8 | **14**, the mixer actuator |
| E1 Betrieb 2. Wärmeerzeuger | 10 | indicator lamp **17H8** only |

The WPL 15 AS itself has **no internal water pump** (unit schematic,
DOC-00073262 pp. 32–33: compressor, fan, valves, booster and sensors
only; no pump, and the controller's X29 connector has no pump output).
Bits 4, 6 and 9 therefore drive no pump anywhere on this installation,
but the bits still switch and carry the operating mode (bit 6 is the
only DHW-charging signal; the KOMBISPEICHER parameter switches bits
4/5 off during DHW charging — in 357 of 358 DHW samples).

HK1 is the direct buffer/primary circuit on this schema; HK2 is the only
emitter circuit.

---

## 7. Runtime & Defrost Counters

| Register | Meaning | Observed | Confidence |
|---|---|---|---|
| `514.071C` + `514.071D` | Compressor start counter (×1000 split: `071C` = thousands, `071D` = remainder) | 12 + 252 → 12252, verified against the displayed start count; polled by the display via the 514 mirror. Node 500 does **not** serve these indices (0 answers in every capture — reads return an unrelated value) | verified |
| `500.0802` | Compressor runtime DHW [h] | 781, increments | verified |
| `500.07FC` | Compressor runtime heating [h] | saturated at 9999 | verified dead |
| `500.0805` | NHZ 1/2 runtime [h] | 124 | observed (live!) |
| `500.0259` | NHZ 1 runtime [h] | 15 | observed |
| `500.025A` | NHZ 2 runtime [h] | 16 | observed |
| `500.0806` | Defrost start counter | 3048 → 3049 | verified |
| `500.0807` | Duration of last defrost [min] | 2 | verified |
| `500.0808` | Defrost compressor runtime VD1 [s] | 181 | verified |
| `500.0061` | Compressor-running flag | Reads 512 in every one of 3,684 compressor-running samples (five months of 5-min data) and is never 1; the defrost counter `0806` incremented 47 times in the same window with `0061` staying at 512. It is **not** a defrost flag. `elster2mqtt` no longer derives a defrost state from it. | verified |
| `500.07FD`–`0801` | Further compressor runtime registers | 0 | observed |

---

## 8. Regulation & Diagnostics

| Register | Meaning | Observed behaviour | Confidence |
|---|---|---|---|
| `500.0917` | `INTEGRAL_REGELABWEICHUNG_RELATIV` — heating control integral (community name; matches behaviour) | Signed 16-bit in 0.1 K·min; live captures oscillate through zero (roughly −100 … +60 K·min); earlier observation: holds `1000` while idle-with-demand and snaps to `0` at the instant the WPM commands a start; WPM polls it every 10 s | observed (strong) |
| `500.07A8` | `VERDICHTER` — compressor state word | `0x0008` idle; `0x0218` while compressor at full speed; `0x0408` seen for exactly 20 min once (unresolved) | observed |
| `500.0199` | `SOFTWARE_NUMMER` | constant `0x0093` (147) | verified |
| `500.019A` | `SOFTWARE_VERSION` | constant `6` | verified |
| `500.0359` | `HARDWARE_NUMMER` | `0x8000` sentinel | observed |
| `500.0961` | unknown | constant `0x4F` (79) | observed |
| `500.06FF` | `TEST_OBJEKT_190` | constant `0x1FD1` (8145) | observed |
| `500.0639` | `K_OS_RMX_RESERVE_INFO3` | constant `8` | observed |
| `180.0001` | `FEHLERMELDUNG` | constant `69`, not a live fault code | observed |
| `180.0074` | `EVU_SPERRE_AKTIV` (community) | not yet observed live on this bus | tentative |
| `180.01D3` | `EVU` | not yet observed | tentative |

The control integral is signed: decode `500.0917` with two's complement and
a scale of 0.1 (`dec_val`), so raw `65059` is `-47.7 K·min`, not `+65059`.
The `1000` observation above corresponds to `100.0 K·min`.

---

## 9. Pressure Sensor Calibration (node 500 self-broadcast)

Broadcast periodically by node 500 (`90 00 FA ...`):

| Register | Name | Value |
|---|---|---|
| `500.079F` | `STUETZSTELLE_ND1` | 100 |
| `500.07A0` | `STUETZSTELLE_ND2` | 1700 |
| `500.07A1` | `STUETZSTELLE_HD1` | 100 |
| `500.07A2` | `STUETZSTELLE_HD2` | 4300 |

---

## 10. Dead / Unavailable Registers (firmware 390-08, WPL 15 AS)

These answer `0x8000`, constant 0, or saturated values on this
configuration. Listed so nobody re-probes them blindly:

| Register | Community name | Observed |
|---|---|---|
| `500.092A`–`092B` / `500.091A`–`091B` | VD WW daily energy tags | `092A` only nonzero during an active DHW charge (resets to 0 right after; full-day captures), the other three always `0` — daily DHW energy only via SUM deltas |
| `500.063E` / `500.063C` | `IST/SOLLDREHZAHL_VERDICHTER_1` (old mapping) | 0 — the live speed pair is `063B`/`063D` |
| `180.063E` | ISTDREHZAHL on system node | `0x8000` sentinel |
| `500.0014` | `VERDAMPFERTEMP` (old mapping) | `0x8000` — live evaporator temp is `07A9` |
| `180.01DA` / `500.01DA` | `VOLUMENSTROM` (old mapping) | 0 / `0x8000` — live flow is `02E2` |
| `500.05A8` / `500.05A9` | `LAUFZEIT_NHZ_WW/HEIZEN` | `0x8000` — live NHZ runtime is `0805` |
| `500.090A` | `STROMAUFNAHME_WE1_STUFE_1` (old mapping for inverter current) | `0x8000` — live current is `06B2` |
| `500.0929` / `500.0925` | NHZ 2WE sums (MWh word) | 0 unless the booster has run |
| `500.C24C/C24D/C252/C255/C2C0/C2C1` | unknown block | 70/70/7/3/`0x8000`/`0x8000` |
| `500.1388` / `500.138A` | unknown | 0 |

---

## 11. Open Questions

- `063D` (Soll-Drehzahl) broadcast `0` during the compressor ramp while
  `063B` tracked 38 → 71 Hz; IST/SOLL assignment needs one more
  observation at partial load (values differ).
- `500.07A8` semantics: `0x0008` idle, `0x0218` running, one unexplained
  20-minute `0x0408` window.
- `500.0061` (`ABTAUUNGAKTIV`) reported `512` both during a DHW cycle
  and during a heating run — likely a generic compressor-activity bit
  rather than a defrost flag; needs a capture during an actual defrost.
- Location of the live EVU-lock state on this bus (`0074`/`01D3`/`FDAC`
  are candidates, none observed active yet).

---

## 12. Community Cross-Reference

Register naming follows the community `ElsterTable` (juerg5524.ch,
fknipp/canpicker, hanno2003/stiebel-eltron-can-bus-to-mqtt-reader).
Corrections established by the experiments above:

- `01d2` is the *system relay status* (STATUS ANLAGE), not the ISG
  operating-state bitfield; see section 3.
- `063B`/`063D`, not `063E`/`063C`, carry the live compressor speed on
  this firmware.
- Flow, inverter voltage/current live at `02E2`/`06B1`/`06B2`, not at
  `01DA`/`090A`.
- The DHW daily energy pairs (`092A`/`092B`, `091A`/`091B`) do not
  function as daily counters on this firmware; only their SUM pairs
  (`092C`/`092D`, `091C`/`091D`) carry usable numbers (see section 5).
- `4E5E`/`4E7E` relay command bitmaps are not in any public table.
- `0917` is the heating control integral — it explains "standby despite
  demand" periods (start permission is granted by the integral, not by
  a simple Ist/Soll comparison).
- The WÄRMEPUMPE process screen is fully mapped by display capture
  (section 6): `0A37`/`0A39` are Verflüssiger/Ölsumpf respectively
  (community tables swap them), `0832` is DRUCK MITTELDRUCK,
  `06D9`/`063F` is SAUGGASTEMPERATUR, `06EB`/`06EC` on node 514 mirror
  the `063B`/`063D` compressor-speed pair, `0A36` is
  FROSTSCHUTZTEMPERATUR (tracks the buffer-loop return `180.0016`),
  `0662` is the WPL's own outdoor sensor (distinct from the
  Bedienteil's `180.000C`), and `500.0016` is the WPL-internal return
  (≠ `180.0016`).
- The display polls the WÄRMEPUMPE screen on node `0x514`, using the
  `A1 14 …` addressing form (byte 1 carries the low node bits; section
  1.1).
- The compressor start counter lives on the 514 aux node
  (`514.071C`/`514.071D`), with the same ×1000 decimal split as the
  energy counters; node 500 does not serve these indices. `07A6` is
  not starts (it increments far faster).
- Per-circuit Komforttemperatur (heating-curve offset) is `0005` on the
  circuit node, writable via the `C0` command: captured a live write
  `C0 01 05 00 F2` (601, `0005` = 24.2) with readback 19.5 → 24.2;
  the slope is `010E` on the same node. `180.0005` (community
  `RAUMSOLLTEMP_I`) is the unverified inherited alias of `601.0005` —
  they coincided once, but only `601.0005` is proven (write captured).
  `0008` on each circuit node is the reduced/eco setpoint.
- Electrical power is `U × I` with no three-phase factor: although the
  installation is supplied `3x400/230V`, the schematic ST-AM 11212/4
  (Blatt 11) wires only L1+N to the heat pump's power terminals
  (*einpolig*, 13 A fuse); L2/L3 feed the DHC booster elements. The
  √3 reading is wrong on this unit despite its seemingly plausible
  result.
