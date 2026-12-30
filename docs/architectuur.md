# Architectuur (stand 0.2.74)

## Levend pad van de accu
1. `coordinator._async_update_data` start elke verversing.
2. `_async_refresh_plan` leest prijzen, zon, verbruik en SOC. Ontbreekt zon, verbruik of SOC, dan volgt een leeg plan.
3. `_build_plan_for_horizon` maakt kwartierslots met prijs, verbruik en zon.
4. `battery_dispatch.dispatch()` rekent het goedkoopste plan uit met dynamisch programmeren: 96 voorraadstappen, 90% rendement heen en terug, €0,01 per start (netladen €0,05). `_join_charges` voegt daarna naburige laadblokken samen tot gemiddeld €0,015 per kWh prijsverschil.
5. `_extend_discharge`, daarna `_standby_start` en `_standby_dispatch`, bepalen tot wanneer de opdracht geldt (`execute_until`).
6. `sensor.BatteryStrategySensor` publiceert de modus, stopt op de SOC-grens en vraagt op tijd een herberekening aan. Na een herstart houdt `command_resume.py` de laatste opdracht vast tot het eerste echte plan.
7. Buiten deze repository voert de omvormer de gepubliceerde modus uit.

## Modi
`accu_uit`, `ontladen` (huis), `laden_van_net`, `laden_met_zonne_energie`, `ontladen_naar_net` (optioneel).

## Modules
| Onderdeel | Bestanden |
|---|---|
| Accuplanner | `battery_dispatch.py`, `coordinator.py`, `battery_window_receipts.py`, `command_resume.py` |
| Hulpfuncties accu | `battery_optimizer.py`, `battery_planner.py`, `battery_margin.py`, `battery_forecast.py` |
| Verbruik | `demand_*.py` |
| Zon (mediaan van 8 weermodellen, leerfactor per variabele) | `solar_source.py`, `local_solar.py` |
| Prijzen (`prices.py` haalt op en berekent inkoop en teruglevering) | `prices.py`, `price_*.py` |
| Besparingen per kwartier (alleen meten, geen invloed op de planning) | `savings.py` |
| Huis en instellingen | `household.py`, `config_flow.py`, `const.py` |
| Weergave | `sensor.py`, `smart_overview.py`, `frontend_resource.py`, kaart in JavaScript |

## Reserve
De reserve is `battery_no_charge_min_soc_percent`. Sinds 0.2.48 mag de planner er tijdelijk onder, maar alleen als bijladen al rendabel gepland is. De vrijgave staat in `reserve_refill`.
