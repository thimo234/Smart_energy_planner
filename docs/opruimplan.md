# Opruimplan

## Klaar: stap 1, dode functies (0.2.51.1)
Verwijderd: 108 onbereikbare functies, twee lege modules, losse imports en constanten, en 39 tests die alleen die functies testten. De Python-code ging van 17.917 naar ongeveer 11.300 regels. Het gedrag is gelijk: elke overgebleven functie is identiek aan 0.2.51 en 150 willekeurige scenario's gaven dezelfde plannen.

`scripts/replay_battery_learning.py` en `scripts/preview_*_cycles.py` horen bij het oude beleid. De eerste werkt niet meer, omdat hij `optimize_battery_plan` nodig heeft; de andere twee zijn niet gecontroleerd. Beslis of ze weg mogen.

## Volgorde, elke stap apart
1. Dode functies weg: klaar.
2. **Instelling zonder werking weg**: `battery_reserve_day_premium_percent` staat in het scherm, maar geen enkele berekening gebruikt hem.
3. **Losse resten weg**: ongebruikte parameters van `_build_plan_for_horizon` (`cycle_from`, `incumbent_recipe`, `published_plan`, `background_proposal`, `start_background_search`, `retained_replay`).
4. **Vastloper en zonnecheck herstellen**: zie `accu-blokkades.md`. Dit verandert gedrag en vraagt akkoord en nieuwe tests.
5. **Bewaking vereenvoudigen**: bij APX-aansturing kan `_extend_discharge` worden overgeslagen; met die wijziging bleven alle 563 tests van 0.2.51 groen. Beslis eerst of installaties zonder APX ondersteund blijven.
6. **`coordinator.py` splitsen**: bronnen lezen, plan bouwen en bewaking in aparte bestanden.
7. **Documenten opschonen**: vervallen eisen uit `accuplanner-eisen.md` (ruim 200 kB) naar een archief.
