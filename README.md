![Smart Energy Planner](./logo.svg)

# Smart Energy Planner

Smart Energy Planner is a Home Assistant custom integration for:

- dynamic energy prices from a Nord Pool sensor
- Solar forecast device or Solcast forecast for today
- optional home battery capacity and charge/discharge limits

The integration exposes planner sensors that can be used in automations to shift loads to cheaper and greener moments.
Create one household configuration and add battery, price-window and consumption-forecast planners as Home Assistant config subentries. Existing standalone planners continue to work until you explicitly adopt them.

## Features

- Installable through HACS as a custom repository
- Full UI configuration through a config flow
- Reads hourly Nord Pool price blocks from an existing sensor
- Supports Nord Pool quarter-hour price blocks from `raw_today` and `raw_tomorrow`
- Uses learned local solar production windows or Solcast forecast data
- Adds optional battery-aware strategy recommendations

## Configuration

The planner only publishes a strategy; your own Home Assistant automation
controls the battery. An executable strategy requires the 10 kWh Growatt APX
profile with a 20% minimum; other values give a forecast only. Existing installations with both legacy DC
limits positive retain control with their original power-based time limits.
With this profile the planner publishes the current run until its
planned end, a reported SOC limit (reserve or 100%), or expiry of the plan
(at most 16 minutes without refresh). An unchanged SOC is not a failed start.
The inverter regulates power and must enforce its own limits. Verify the
20% discharge and 100% charge cutoffs on the hardware. A planning reserve
above 20% is not a physical guarantee when SOC updates are delayed or lost.

Add the integration from the Home Assistant UI and create a household, for example `Energieplanner Thuis`. Configure the total home energy meter there. Add the electricity prices device; the planners use its import and export price automatically. Select the solar forecast and optional external consumption forecast per battery. The total home meter must measure cumulative energy in kWh, not instantaneous power in W.

From this household, add one or more config subentries:

- `Battery planner`: battery identity, capacity, SOC, power and cycle/profit policy.
- `Price window planner`: cheapest or most expensive windows, duration and peak policy. All price-window planners in the household appear together under one shared subentry, while each retains its own settings and schedule. Use the group's reconfigure action to edit, add or remove an individual planner; adding another price-window planner from the normal subentry menu also adds it to this group.
- `Consumption forecast`: select the energy meters. The planner learns each device's behaviour from history, including meters added later.

Shared sources are inherited and do not appear again in the child forms. Changing household sources reloads its planners. An unavailable child does not prevent healthy siblings from starting. The forecast does not switch physical appliances or change automations.

### Savings

With an electricity prices device and a configured Home Assistant energy
dashboard, the solar and battery devices show what they saved today and in
total. The household shows today's costs, what shifting consumption to cheaper
quarters saved compared with the average price of that day, and the sum:
average price times consumption minus actual costs. Totals stay unavailable until a starting amount is
entered (0 is allowed).

### Automatic appliance behaviour

No device schedule is required. Old manual start times, weekdays, offsets and
price fractions are ignored; selected meters are retained. The planner learns
clock-time and weekday profiles. It tests whether the household's cheap or
expensive windows improve the forecast for each meter. If the historical test
fails or the price signals are missing, the learned profile stays in use.

On the full card, measured consumption and generation use the same smooth
curve as the forecast, joined at Now when measurements are available. Missing
intervals remain gaps and measured zero stays visible. Selecting a clock hour
shows actual and predicted kWh separately, not values sampled from the curve.

### Shared household sources and contract

Choose the energy contract price interval (hourly or quarter-hourly) once in
household settings. All household planners use it. If old planners used different
intervals, verify the household setting after updating. A unanimous saved interval
is preserved.

Add **Solar forecast** as a separate device alongside the battery and price
window planners. Set a daily or lifetime generation meter (Wh or kWh, not grid
export), optional inverter limit and 1–8 roof planes. For each plane enter the
panel count, Wp per panel, tilt (0° flat, 90° vertical) and compass direction
(0° north, 90° east, 180° south, 270° west). Open-Meteo receives the Home
Assistant location rounded to two decimals. The forecast is the median of up to
eight weather models and moves gradually with every hourly update. It learns one
overall factor and one each for sun strength, cloud cover, clarity, sun height
and sun direction from measured production; **Leerfactor** shows them as
attributes. A lifetime meter is learned once from up to 240 days of long-term
statistics and archived forecasts. An explicit card-level `solar_entity` overrides the meter.

In each battery, choose **Solar production forecast** next to the demand
forecast: the named device or today's Solcast sensor (tomorrow optional).
The solar device itself needs no external forecast sensors. A lifetime meter
is preferred for both learning and charts. With only a daily meter, learning
uses live readings; midnight resets do not count as production. The historical
power chart requires a lifetime meter.

For lifetime meters that report in steps, the planner can recover missing
production hours from up to seven days of local Recorder history. It checks
five-minute statistics against the meter's state changes. Missing bins, resets,
reported outages and unconfirmed silence are not treated as production or zero.
Only completed hours with a forecast saved before the hour began are eligible.
Existing measurements are not replaced. Keep both history and statistics enabled
for the gross production meter.

**Leeruren** counts training hours (raw forecast at least 0.05 kWh): the rolling
120-day live history plus the 240-day archive. Mean absolute error uses hours where the raw forecast
or production exceeds 0.02 kWh. With no such hours the error is unknown. The
quality score reflects both error and sample count and can still be zero even
when learning has started.
If the selected device is removed, select a new source before planning resumes.
Existing household solar settings migrate automatically.

To show the learned forecast as a dashed line in Home Assistant's **Energy**
dashboard, edit your existing solar production source in the Energy settings.
Keep the actual production meter. Select the **Smart Energy Planner** household
(by its configured title) in the forecast list and save. No battery is required.
Select only one forecast for the same panels: Home Assistant adds forecasts
together. If several meters cover one installation, select the household only
once. The dashboard uses the same corrected forecast as the solar device;
missing or expired forecasts are omitted rather than reported as zero.

Use the household weather entity for outdoor measurements and hourly forecasts
(`weather.get_forecasts`). There is no separate temperature sensor setting.
The planner combines Recorder observations and fresh weather updates, keeping
up to 28 days of complete hourly measurements locally per household and weather
entity, including across reloads. Temperatures in Fahrenheit are converted to °C.
The current reading can supply the current hour, not a missing past hour.
Forecasts never enter the measurement history. Without enough observations
the consumption forecast continues without a weather correction.

Historical completed-day component consumption is compared with same-day outdoor
temperature. A bounded heating-degree correction is enabled **per component**
only after at least 14 earlier complete training days, seven chronological
held-out predictions, positive heating sensitivity, and held-out MAE reduced by
more than 10% and 0.05 kWh against the historical baseline. The model bounds
predicted energy, not the fitted intercept: heating may start below 18 °C.
This does not multiply
all appliances by a household-wide temperature factor: a temperature-independent
dishwasher keeps its own learned forecast. Only a validated component's
daily energy changes, by at most 50%.
Days with missing temperature coverage (including incomplete future forecasts)
use the existing component forecast, never zero demand. DST transition days are
excluded from the 24-hour daily fit rather than compressed or duplicated.

An inconsistent historical day is excluded without discarding today's valid
common hours. When learning a remainder, an inconsistent reading today excludes
today's remainder from adjustment; missing device hours are not assumed zero.
A separate intraday adjustment uses at least three **completed** observed hours,
with at least 0.3 kWh of expected consumption. It adjusts only future hours today,
by at most 20%, only for the aggregate/unassigned learned household component;
it does not rescale individual appliance profiles. Recorder energy and
temperature caches refresh on each completed-hour boundary.

When the same household has one unambiguous cheap and/or peak window sensor,
`demand_accuracy` reports `price_response` for each configured appliance meter
and for `remaining_home` when available. New meters are checked automatically,
even without a household total.

For each meter the model learns a clock profile, the extra or missing energy in
each of the six hours after a cheap window opens, and the share of its normal use
that is left during a peak window. This follows a dishwasher that starts with the window as well as hot
water that heats two hours later. It uses up to 28 recent days with recorded
switches (at least seven), weights recent days more and shrinks weakly supported
effects towards zero. Only future quarters change, and only on days with a
published window; the predicted energy level of the day is kept. Check `status`,
`training_days`, `after_cheap_start_kwh` and `share_left_in_expensive_window`.
DST transition days are skipped.

The demand sensor exposes `demand_weather_sources` and per-component
`demand_accuracy`: source availability, training/validation counts, baseline and
candidate MAE, signed bias, WAPE, activation/fallback reason, and intraday factor.
`temperature_model_status=validated` means the historical gate passed, not that
every forecast day was corrected. `temperature_days` reports each day's actual
activation or fallback; overall `temperature_status` is `active`,
`partially_active`, or `missing_forecast_coverage` after validation, and
`forecast_days_corrected` counts the days actually scaled. Configured optional
source failures appear in normal `source_status` / `source_errors` as
`ready_with_warnings`; the underlying consumption forecast remains usable.
`baseline_history` remains available without weather when energy history permits.
The validation uses only earlier days to predict each later day. Temperature
validation uses **historical observed temperatures**, not archived weather
forecasts: it measures a component relationship, not end-to-end forecast-provider
accuracy. The intraday adjustment is bounded but is not included in these daily
validation scores. No accuracy improvement on your installation is claimed until
its own sufficiently covered history passes these gates. See the
[offline captured-data validation](docs/weather-demand-validation.md) for measured
component errors and the limits of those results.


Existing price-window subentries within the same household are consolidated during setup, preserving planner identities, entity IDs, device links, individual schedules and stored runtime. Standalone entries are not silently adopted. Removing a planner in the group asks for confirmation and only cleans up that planner's entities/devices on reload; other members and historical runtime remain. Home Assistant's delete action for the entire shared subentry deletes the whole group. See [household architecture and verification](docs/household-configuration-verification.md) for migration/retry details and offline-test limitations.

### Adopt an existing planner without losing its identity

Existing standalone configurations remain supported; they are not silently merged. Create a household with matching shared sources, add a subentry of the desired type, select the existing planner, and confirm adoption. Conflicting sources abort adoption rather than silently changing the old planner. Entity IDs and persisted battery/forecast/window identities are retained. The old entry is left as an inert archive after successful adoption, so interrupted adoption can resume without two controllers. Repeat for each existing planner.

Manage shared sources through the household options and planner-specific settings through the subentry reconfigure action. Devices are grouped in the integration configuration; this does not create a physical Home Assistant device hierarchy.

Thermostat control has been removed. Before updating, move any active heating or
cooling control to another controller. Existing thermostat entries no longer load;
remove them from Home Assistant. Existing switches are not changed by this update.

The UI filters entity choices for compatible price, Solcast and energy sensors. Battery planners derive estimated demand from total-home history unless an external demand forecast is configured. Household planners coalesce matching historical reads and invalidate cached inputs on source updates; each planner keeps its own results and policy.

## Exposed entities

Price Window Start includes `next_price_window_start` and `next_price_window_end`
for the block after the selected block; these are empty when no following block
is known. Battery Strategy contains the battery and planning details, including
the hourly consumption forecast. The former Planner Score, Battery Profit
Total and Estimated Home Demand Today sensors and the plan buttons are removed on setup.

The price window planner's expensive-price mode finds successive local price
peaks. For each peak it locks the most expensive contiguous block of the configured
maximum duration around that peak. After the peak, it ends the block early at the
first known price at or below the higher surrounding valley floor plus the
configured prominence percentage of that day's price spread. The start stays
locked; the minimum off time runs from the actual earlier end. The threshold is
stored as `normal_price_threshold`, and the average price and duration describe
the shortened block. A shortened block is never extended on refresh or restart.
Equal consecutive peak prices count as one peak; lower known prices must confirm
both sides. **Minimum peak prominence (% of price spread)** filters small ripples:
the summit must rise above its surrounding valley floors by at least this
percentage of its local day's highest minus lowest known price. The default is
10%; 0 disables the filter. There is no rolling average or two-peaks-per-day limit.
When new blocks compete for the required off time, the more prominent peak wins.
A small early summit therefore cannot displace the larger evening peak. Existing
locked blocks retain their start times; this priority applies to newly found blocks.
Only complete blocks covered by known prices are selected. Peaks that cannot fit
are skipped. The cheapest-window mode keeps its existing daily selection.

**Minimum off time between price peak blocks (hours)** is separate from the block
duration: default 1 hour, configurable from 0.25 to 48 hours in quarter-hour steps.
Blocks never overlap or touch. The binary sensor turns off at the locked end time,
without waiting for another planner update. At startup, future blocks are selected
again from all available prices, then locked. This waits for complete daily prices;
until then restored blocks survive temporary price-sensor outages. Active blocks
and the actual last end remain protected so a restart cannot bypass the minimum
pause. The list is exposed as `planned_price_peak_windows`.
Small peak blocks that have not started are always removed, including
previously locked future blocks that no longer contain a sufficiently prominent
peak. The former cleanup switch has been removed; saved disabled settings are
ignored. Rechecking requires complete daily prices; missing data never cancels a
block. Active and future blocks can also end early;
an active block whose normal-price boundary has already passed stops now, without
backdating its end. Missing tariffs cannot trigger an early end. Lowering the maximum
duration can shorten blocks as before; increasing it never extends a locked block.

- `sensor.smart_energy_planner_recommendation`
- `sensor.smart_energy_planner_battery_strategy`

The strategy sensor exposes the plan, its reason and the names of its source sensors. Forecast series stay in the solar and consumption forecast sensors.

For Solcast, the planner works best with the sensor that exposes today's forecast total plus `detailedHourly`.
Battery strategy values:

- `accu_uit`
- `ontladen`
- `laden_met_zonne_energie`
- `laden_van_net`

## Battery dispatch v3

Stored energy above the configured reserve can cover expensive household
consumption even if there is no profitable refill. The minimum profit is
applied once to new energy, per kWh eventually delivered to the home. For
grid charging, compare the avoided tariff with the purchase tariff divided
by 0.90 (round-trip efficiency), allowing for command start costs. Solar uses
foregone export revenue instead of the purchase tariff. A forecast refill
does not lower the discharge floor. Forecast windows are not authorizations:
only the bounded schedule controls the battery.

The following v2 cycle and reserve rules are historical, not dispatch v3.

## Battery planner v2 (historical)

All battery planners (hourly and quarter-hourly) use v2 automatically. Existing
configurations and stored battery state are kept; the old optimizer options
are no longer used. V2 evaluates solar and grid charging, home discharge and
eligible export using the battery's existing reserve and profitability rules.
It preserves validated ongoing charge commitments and does not admit new
partial grid purchases. Candidates are scored under both the original and a
lower-sun forecast, taking mode changes into account. If the time budget is
reached, the best validated plan found so far is kept. With no valid plan,
the planner issues no new charge or discharge command. The card and Battery
Strategy attributes show the outcome.

## Battery reserve

Grid charging requires forecast home consumption at a known later tariff
at least `battery_min_profit_per_kwh` above the purchase tariff, beyond what
existing usable energy can supply. Once justified,
the cycle aims to refill the battery to 100%, using solar and eligible cheap
grid slots, including slots before a small solar window. This prioritizes a
full recharge: energy retained as reserve does not yet have a proven profitable
discharge. Equal-price grid slots nearest the cheapest block avoid idle gaps.
Charging durations account for power limits and remaining battery capacity.
A running grid refill keeps its full-charge target across updates, while still
checking known future tariffs against the minimum margin. Energy already bought
in that cycle must not cancel the remaining charge halfway through.

Both sources compete on effective price within each charge cycle. The configured
pricing model values stored solar at the export revenue it forgoes. Without a
separate export sensor (or when selecting the same sensor for both), export is
derived from import minus **Export price tax deduction (EUR/kWh)**, default 0.11.
Enter 0.11 for 11 cents, or 0 to disable the deduction. The import sensor should
include the taxes you want to subtract. A distinct export sensor is used as-is.
This is a user-configured fixed amount, not an automatically maintained tax rate
or a percentage VAT calculation. Grid charging
uses the full import tariff. Cheaper grid energy can therefore displace later,
more expensive solar, even with abundant solar forecast. At a known negative
import tariff, the requested strategy is grid charging, including when solar
surplus is present. A slot uses one charging mode and respects inverter power.
Positive effective costs require a known later tariff with the minimum margin;
unknown later prices do not justify a profitable cycle. Equal-price slots nearest
the cheapest block are preferred. Partially filled
cycles carry their remaining capacity into the next cycle's calculation.
Once discharging starts, solar and grid refills wait until the selected cycle
boundary is reached. A cheaper opportunity can be skipped while discharge is
incomplete. Charging may pause across gaps but does not reverse before the full
target is reached. A simulated endpoint is not measured completion.

An added battery always participates in planning. The planner uses forecast
solar and consumption as supplied, without extra safety margins or trimming the
solar charging window. Price profitability and SOC reserves still apply.

New charging must meet the configured minimum tariff margin against executable
later demand or export. Existing stored energy is scheduled at the most valuable
remaining known hours regardless of historical acquisition cost or realized margin
debt. Without a profitable new charging block, discharge stops at the configured
higher reserve. Historical cost records are retained, not reset to unlock discharge.
A started fill retains its direction until full; reaching the discharge boundary
only makes a new fill eligible and never exempts it from profitability admission.
Conversion losses and battery wear are not separately modeled.

A saved higher reserve is a fallback, not an immutable discharge boundary.
If a realizable, profitable **full new refill** is selected later (including
tomorrow), the planner can upgrade a partial discharge to the normal minimum
before that refill. Existing stock is ranked at the highest remaining known
home/export opportunities without historical-cost or debt gating. A partial,
unprofitable or physically insufficient refill does not release the reserve;
raw unselected solar surplus does not count. A started fill still must reach
its full target before downstream discharge. The normal minimum, maximum,
known-tariff/export permissions and minimum-profit admission for new energy
remain in force; accounting lots and realized losses are preserved. Existing
profitable complete-cycle permissions are unchanged; without a qualifying new
refill, a saved fallback is not upgraded.

Battery options include **Minimum battery state of charge without a charging
opportunity (%)**. This additional reserve applies when the remaining planning
horizon contains no selected replenishment window. It limits both home discharge and grid export;
the normal minimum state of charge always remains the absolute lower limit.
For example, with a normal minimum of 20% and this setting at 40%, the battery
stops discharging at 40% when no replenishment is forecast. A future charge
opportunity releases the extra reserve. Existing installations default to their
normal minimum until this option is changed.

The strategy sensor exposes `battery_no_charge_min_soc_percent`,
`battery_no_charge_reserve_active`, and `battery_reserved_energy_kwh` for checking
the reserve. The planner supplies a strategy; the inverter or your automation
must follow it to stop actual discharge.

## Lovelace card

When tomorrow's prices are missing, the card shows a **provisional** battery plan
through tomorrow midnight. Missing tariffs use the duration-weighted average of
the latest known 24-hour period (available observations if incomplete). These
prices retain `price_known: false`. The provisional schedule is separate from
the executable plan: it does not change today's command, cycle state or reserve.
It is recalculated and replaced when actual prices arrive. A flat estimate cannot
identify tomorrow's cheapest hour or prove profitable grid arbitrage by itself.

In `planned_battery_mode_windows` only the part of a window before
`execute_until` is a command; the card marks the rest as a forecast.
Automations should keep using the strategy state.

The integration includes a custom Lovelace card that shows the upcoming energy
price as a stepped graph, the expected home demand as a dotted line, and the
planned battery mode as background colors.

Add this JavaScript module as a Lovelace resource:

```yaml
url: /smart_energy_planner/smart-energy-planner-card.js
type: module
```

Then add the card:

In either visual card editor, choose your home under **Smart Energy Planner**.
The card finds its battery planner. You do not need to select the Battery Strategy sensor
or individual forecast sensors. Configure those sources in the battery planner.
Battery Strategy exposes the price series, the plan, `status` and
`source_entities`. Download the integration diagnostics when sharing a planning
problem; they contain the inputs and the resulting plan.

```yaml
type: custom:smart-energy-planner-card
title: Energieprijs planning
planner_entry: YOUR_SMART_ENERGY_PLANNER_ENTRY_ID
```

The cards find the Battery Strategy sensor of `planner_entry` using Home
Assistant's registries. Existing cards using `planner_device` (the battery
planner device) or `planner_entity` still work
without changes. Old separate price/forecast selections are ignored. The card reads
`planned_battery_mode_windows` from that
planner entity, and prices and both forecasts from the sensors in its
`source_entities`. The planner only publishes what those sensors lack, such as
expected prices after the last known one. By default
the graph opens three hours before now and continues to the last
known energy price. Scroll left for earlier prices from today. The rolling mini
card also shows yesterday's prices.
`max_hours_to_show` caps the horizon from the default starting point, not the
scrollback. Adjacent slots with the same battery mode form one selectable block;
previews remain separate from confirmed actions. The integration registers the Lovelace resource automatically in
storage mode as `/smart_energy_planner/smart-energy-planner-card.js`. YAML-mode
dashboards still need a manual resource entry.

Both cards highlight hours overlapping the windows published by Smart Energy
Planner's cheapest and most-expensive PriceWindow binary sensors. Those bars
keep their usual color; other price bars are muted. The sensors are discovered
automatically. If you have separate sets of PriceWindow sensors, you can add
`price_window_entities` to the card YAML as a list of the binary sensor entity
IDs to use. If no valid windows are published, the usual palette is retained.

## HACS

1. Open HACS.
2. Add this repository as a custom repository.
3. Choose category `Integration`.
4. Install `Smart Energy Planner`.
5. Restart Home Assistant.
6. Add the integration from **Settings -> Devices & services**.

The integration includes its icon and logo in
`custom_components/smart_energy_planner/brand/`. Home Assistant 2026.3 or newer
loads these local brand images automatically. After updating, restart Home
Assistant and refresh the browser or reopen the app if an old placeholder remains.

## Compacte kaart voor NSPanel Pro

Kies **Smart Energy Planner Mini** bij het toevoegen van een dashboardkaart.
In de visuele configuratie kies je alleen je **Smart Energy Planner**. De kaart gebruikt voor de geschiedenis de gekoppelde verbruiksmeter
(zo nodig via de verbruiksplanner) en de ingestelde accupercentagesensor. Een
zonneprognose geldt niet als meting: zonder meter blijft de historische zonnelijn
leeg. Bestaande YAML met `planner_device`, `planner_entity`, `consumption_entity`, `solar_entity`
of `soc_entity` blijft werken. Bij een nieuwe keuze vervangt de editor
die losse entiteitsinstellingen; desgewenst kun je een meter zoals `solar_entity`
via YAML blijven opgeven.

```yaml
type: custom:smart-energy-planner-mini-card
planner_entry: YOUR_SMART_ENERGY_PLANNER_ENTRY_ID
```

De grafiek is 150 px hoog en toont de lokale kalenderdag van 00:00 tot 23:59.
Met **Horizontaal scrollen** opent de grafiek 3 uur vóór nu en kun je door de hele
dag en alle bekende prijzen scrollen. Zonder scrollen: zet in de kaartbewerker **Rollend venster van 24 uur** aan en kies bij
**Uren geschiedenis** hoeveel uur vóór nu begint (0–24, standaard 6).
De rest van het venster toont de beschikbare prognose. In YAML gebruik je
`rolling_window: true` en bijvoorbeeld `history_hours: 6`.
Prijs staat in afgeronde kolommen met tijdgewogen uurgemiddelden en dezelfde
groen/geel/rode prijsindeling als de gewone kaart. Verbruik is een paarse
stippellijn en zon een gele lijn. Verbruik en zon gebruiken uurgemiddelden met
vloeiende lijnen. De linker schalen zijn weggelaten; eenheden en waarden staan
in het detailvenster. Toekomstige waarden behouden dezelfde kleuren, maar zijn
licht vervaagd. Tik op een kolom om de prijs (€/kWh), verbruik en zon (gemiddeld kW)
te zien. De achtergrond toont de batterijmodus: blauw voor netladen, geel voor
zonneladen, groen voor ontladen en paars voor export. Ontbrekende meetgegevens
blijven leeg. De kaart en meetgeschiedenis verversen maximaal eens per vijf minuten,
en pauzeren als het dashboard verborgen is. Nu en gegevens kunnen daardoor vijf
minuten achterlopen; selectie reageert direct. De kaartachtergrond is transparant.
Als het detailvenster open is, sluit een tik ergens op de kaart het venster.
Kies bij **Accupercentage (%)** de SOC-sensor met Recorder-geschiedenis.
Historische details tonen de geregistreerde accustand aan het begin van het uur;
ontbrekende historie wordt als een streepje weergegeven.
Wh/kWh-tellers worden via hun stijging en meetduur omgerekend naar gemiddeld kW;
het laatste interval verschijnt zodra de volgende tellerstand beschikbaar is.
# Independent consumption forecast

Add another Smart Energy Planner integration entry and select **Consumption
forecast**. This entry needs no battery or solar sensors. Select cumulative
Wh/kWh meters (`total` or `total_increasing`), not W/kW power sensors.

- Select an optional household total and the individual appliance meters. The
  household total must include those appliances. The planner learns the
  remainder after subtracting their measured consumption; it never adds the
  full household total on top of the appliances. Without a household meter,
  the forecast covers only the selected appliances.
- Device timing and price response are learned automatically (see above).
- Energy and the shape/duration of the active profile come from Recorder. At
  least two complete usable days are needed for every component, including
  the remainder. The previous 28 days are read once an hour; a repeated weekday
  uses up to four matching days, otherwise up to fourteen recent days are used.
  With at least 21 complete days, the planner also tries adding the last seven
  complete profiles to that sample, per component. A recent matching weekday
  counts in both groups. The blend must cut mean absolute daily energy error
  by more than 10% on the last seven complete days, using only earlier days
  for each prediction. Otherwise the original pattern stays in use.
  Multiple cycles, changing heating demand and hourly source resolution limit
  the accuracy; quarter-hour output does not imply quarter-hour measurements.
- If future prices are unknown, the affected appliance keeps its historical
  clock-time forecast and reports this fallback in the source diagnostics.

The **Consumption Forecast** sensor reports today's expected kWh and publishes
three days of quarter-hour intervals plus the component forecasts as live
attributes. These large arrays are excluded from Recorder.

In the battery planner options, select this sensor as **Consumption forecast**.
It takes precedence over the old household meter calculation. Appliance timing
is retained without a battery-specific consumption margin.
An unavailable, malformed, incomplete or more than two-hour-old forecast puts
the battery planner into a waiting state instead of assuming zero consumption.
Existing battery entries keep their current internal forecast until an external
forecast sensor is selected. Installation and testing in a live Home Assistant
instance are still required.
