# Eerste plan versus Volgend plan: gelijke vooruitblik bij deelinkoop

Offline onderzoek op `d8cbec7`. Dit is een **synthetisch tegenvoorbeeld**, niet de onbekende historische tweede keuze. Invoer en instellingen staan in `OptimizerIntegrationTest.test_partial_refill_outlook_tie_prefers_cheaper_executable_commands`. De replay gebruikt `_build_plan`, `optimize_battery_plan` en `evaluate_battery_plan`. De regressietest bevriest alleen de zoekklok, niet de kandidatenlimiet; een aparte replay met de gewone klok gaf dezelfde opdrachten.

## Vergelijking

Horizon 25 november 09:00–24:00 CET, 10 kWh nominale capaciteit, ondergrens 20% SOC, begin 80% SOC (6 kWh bruikbaar), reserve 60% SOC, minimumwinst €0,08/kWh. Niet-gepubliceerde prognoseopdrachten voeren we niet uit. De netto energiekosten over de gehele horizon zijn de huishoudrekening zonder accu plus de door de planner berekende mutatie van de gepubliceerde opdrachten. Er is geen waardering van de eindvoorraad en geen vaste toeslag voor schakelen in die rekening.

| Gepubliceerde opdrachten | Normale zon | 25% minder zon | Eindvoorraad, beide scenario’s |
|---|---:|---:|---:|
| Referentie zonder accuopdrachten | €5,8325 | €6,1494 | 6,0 kWh bruikbaar |
| A: ontladen 09:00–11:30, netladen 16:00–17:00 | €5,5325 | €5,8494 | 7,0 kWh bruikbaar |
| B: ontladen 09:00–10:00 en 17:00–18:00, netladen 18:00–19:00 | €5,3625 | €5,6794 | 7,0 kWh bruikbaar |

Vóór de fix was A automatisch eerste en B de eerstvolgende handmatige keuze. B gebruikt een kWh in het uur van €0,65 in plaats van €0,48; beide laden 3 kWh à €0,22. **€0,17 minder** in beide scenario’s, zonder voorraad in te leveren. Na de fix publiceert de automatische ronde B. De knop blijft een andere geldige opdracht kiezen, niet noodzakelijk het economisch op één na beste plan.

De normale zoekronde testte beide varianten al. Over de volledige vooruitblik hadden ze voor beide weerscenario’s dezelfde kostenmutatie (−€2,08), eindvoorraad (4 kWh bruikbaar) en zeven schakelingen. De oude vergelijking keek uitsluitend naar die vooruitblik met een exacte `<` op kommagetallen. Bij materieel gelijke vooruitblik besliste daardoor de volgorde of een afrondingsverschil, niet de uitvoerbare opdrachten. De fix gebruikt alleen dan de bestaande vergelijking van uitvoerbare opdrachten: geen slechter scenario en geen lagere eindvoorraad, met behoud van de bestaande schakelkosten en verbeterdrempel. Toelating, zoeklimieten, commitment en voorrang voor gevalideerde goedkeuring/handkeuze zijn niet veranderd.

**Negatieve controle:** alleen het importtarief van 17:00–18:00 verlaagd van €0,65 naar €0,33. Vóór en na blijft A automatisch eerste. Zijn kostenmutatie is −€0,30 en die van de handmatige tweede keuze +€0,03, beide bij 7 kWh eindvoorraad in beide scenario’s. De volgende automatische ronde respecteert deze geldige handkeuze. Expliciete goedkeuring van A in het oorspronkelijke tegenvoorbeeld houdt ook A vast ondanks de €0,17 meerkosten.

## Verificatie

```sh
PYTHONPATH=tests python -m unittest -q test_battery_optimizer_v2.OptimizerIntegrationTest.test_partial_refill_outlook_tie_prefers_cheaper_executable_commands
PYTHONPATH=tests python -m unittest -q test_battery_partial_cycle_economics test_battery_plan_continuity test_battery_approved_bundling test_battery_optimizer_v2 test_battery_complete_cycle_policy
git diff --check
```

Gerichte regressie eerst rood op −€0,30 in plaats van −€0,47, daarna groen. De bredere run was niet geheel groen: 144/152 geslaagd. Zes falende tests reproduceerden met dezelfde assertions op een schone `git archive d8cbec7`: de drie tests voor gerealiseerde deelcyclusmarge, de gezamenlijke net/zon/huis/exporttest en twee volledige-cyclustests (`initial_below_reserve…`, `unprofitable_home_above_reserve…`). De twee overige deelinkooptests met echte zoekdeadline slaagden bij afzonderlijke herhaling met de fix; met alleen de zoekklok vastgezet slaagden beide op zowel basis als fix. Bij dit eerste deelexperiment is de volledige suite niet gedraaid.

Eindcontrole op de gecombineerde fix: 859 tests, 81 falende controles, geen testfouten. Alle 81 komen met dezelfde testnaam en assertionmelding voor op de schone basis (838 tests, 84 falende controles en vier testfouten). Alle 17 gerichte tests voor gedeeltelijk zonneladen slagen. De replay van 12:38 kiest bij één kandidaat zonneladen tot 15:00 en ontladen voor huisverbruik vanaf 16:30; geschat voordeel inclusief eindvoorraad €0,41, of €0,20 bij 25% minder zon. Dit zijn offline resultaten, geen gemeten opbrengsten of installatie in Home Assistant.
