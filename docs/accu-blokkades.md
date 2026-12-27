# Wat houdt de accu uit? (stand 0.2.51)

De kolom APX geldt bij `battery_apx_control: true`, 10 kWh en minimum-SOC 20%.

| Blokkade | Plaats | Effect | Oordeel |
|---|---|---|---|
| Geen prijs of verbruik voor een kwartier | `battery_dispatch._intervals` | plan stopt bij het eerste gat | terecht |
| Zonneprognose ouder dan 3 uur | `solar_source.current`, `_async_refresh_plan` | hele accu uit, ook 's nachts | te streng |
| Verbruiksprognose ontbreekt | `_async_refresh_plan` | hele accu uit | na een herstart kort; langdurig te streng |
| SOC ontbreekt | `standby_soc` | APX: laatste bekende stand blijft bruikbaar | goed |
| SOC ouder dan 30 minuten | `dispatch()` | APX: wordt daarna alsnog vrijgegeven | dubbel werk |
| Energiebudget op vol vermogen | `dispatch()`, `_extend_discharge`, `_standby_dispatch` | APX: uitkomst wordt overschreven | overbodig bij APX |
| Vijf minuten pauze bij omkeren | `_standby_start` | opdracht wacht | terecht |
| `_invalid_energy` | `_settle_dispatch`, `_restore_dispatch_guard` | uit tot de SOC verandert | fout, zie onder |
| Capaciteit niet exact 10 of minimum niet exact 20 | `const.battery_control_limits` | alleen vooruitblik, nooit een opdracht | stille valkuil |
| Onverwachte fout | `planner_runtime_error` | leeg plan | terecht, moet zichtbaar zijn |

## Aangetoonde vastloper
`_invalid_energy` gaat aan als de bewaarde tijd in de toekomst ligt, bijvoorbeeld door een klok die na een herstart terugspringt, of bij een ongeldig bewaard logboek. Alleen een veranderde SOC zet hem uit, terwijl een stilstaande accu nauwelijks verandert. De vlag wordt ook bewaard over herstarts. Offline nagebootst: 5 seconden terug gaf een uur later nog `accu_uit`; na een SOC-wijziging ontlaadde de accu weer. In de opgenomen historie is dit niet als oorzaak vastgesteld.

## Eerst dit controleren bij "hij doet niets"
1. `status` en `source_errors`: ontbreekt een bron?
2. `battery_plan_rejection_reasons`: `battery_preview_only` wijst op capaciteit, minimum-SOC of de APX-schakelaar.
3. SOC gelijk aan `battery_no_charge_min_soc_percent`: de accu staat op de reserve en er is geen rendabel bijladen gepland. Dit is geen storing.
4. Is Home Assistant net herstart?
