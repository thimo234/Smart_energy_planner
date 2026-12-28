# Smart Energy Planner

Home Assistant-integratie die per kwartier bepaalt of de thuisaccu laadt, ontlaadt of uit staat. Antwoord in het Nederlands.

## Regels
- `AGENTS.md` geldt ook hier. Lees vóór werk aan de accuplanner het bovenste deel van `docs/accuplanner-eisen.md`: nieuwste eisen staan bovenaan, alles onder "Historisch" is vervallen.
- Commit, push of installeer alleen als de gebruiker daarom vraagt. Dit gaat vóór de pushregel in `AGENTS.md`. Een push geeft nooit toestemming om Home Assistant bij te werken of te herstarten.
- Sinds 0.2.61 loopt een accuopdracht door tijdens een herstart (`command_resume.py`). Meet dit na elke wijziging aan de strategiesensor en controleer of alle sensoren terugkomen.
- `PROJECT_OVERZICHT.md` en `EISEN_EN_FOUTEN.md` zijn verouderd; gebruik ze niet als bron.

## Waar staat wat
- `docs/architectuur.md`: levend pad en modules
- `docs/accu-blokkades.md`: alles wat de accu uit kan houden, met oordeel
- `docs/opruimplan.md`: dode code en volgorde van opruimen

## Testen
- `scripts/run_tests.sh . 6`: hele suite parallel (ongeveer 30 s, 554 tests bij 0.2.68). Alleen de Python-standaardbibliotheek is nodig.
- Eén bestand: `PYTHONPATH=tests:. python3 -m unittest test_battery_dispatch`
- `python3 scripts/dode_code.py .`: onbereikbare functies. Met `--verwijder` past het bestanden aan.
- De tests bootsen Home Assistant na. `scripts/controleer_in_ha.sh .` laadt alle modules in een wegwerpcontainer met de echte versie en zoekt ontbrekende namen. Draai dit vóór elke installatie.

## Valkuilen
- Dashboard "Zon accu" leest `current_price`, `next_charge_window_start`, `next_discharge_window_start` en `battery_reserved_energy_kwh` uit de strategiesensor. Zoek vóór het weghalen van een attribuut in alle `.storage/lovelace*`.
- De planner is `dispatch()` in `battery_dispatch.py`. `battery_optimizer.py` bevat alleen nog gedeelde namen.
- Een gepland venster is pas een opdracht als `execute_until` later is dan `start`.
- `accu_uit` met reden `forecast_cost` of `scheduled_standby` is een keuze van de planner, geen storing.
