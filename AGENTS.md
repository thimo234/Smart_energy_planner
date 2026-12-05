# Werkinstructies voor deze repository

Lees bij iedere taak aan de accuplanner eerst `docs/accuplanner-eisen.md`.
Dit document bevat de door de gebruiker afgesproken werking, eerdere fouten en
de verplichte controle vóór publicatie. Pas bestaande eisen niet stilzwijgend
aan om een nieuwe wijziging of test te laten passen.

Werk het document bij wanneer de gebruiker een eis toevoegt of wijzigt. Maak
onderscheid tussen gewenste werking, geïmplementeerde werking en nog te testen
punten. Een nieuw expliciet gebruikersverzoek gaat voor op het document.

Een berekende grafiek en afzonderlijke grafiekgoedkeuring zijn niet verplicht
vóór committen of pushen. Maak alleen een grafiek op verzoek of wanneer dat nodig
is om een concrete afwijking te onderzoeken. Commit en push afgeronde, goed
geteste wijzigingen naar `main` binnen de goedgekeurde scope, tenzij de gebruiker
anders vraagt. Neem geen ongerelateerde wijzigingen mee.

Werk na één bugmelding zelfstandig door binnen de afgesproken scope: onderzoek
 de oorzaak, maak een fix en draai de vereiste regressiecontroles. Als een
controle faalt, onderzoek die fout, pas de fix aan en controleer opnieuw zonder
 op een nieuw verzoek om door te gaan te wachten. Sla geen verplichte controles
 over om te kunnen publiceren.

Commit en push na geslaagde controles zonder aparte pushvraag naar `main`.
Verifieer daarna dat `origin/main` de fixcommit bevat: lees de remote tip terug
 en vergelijk de commit, of haal de tip op en controleer of de fixcommit een
 voorouder is. Een lokale commit of een geslaagde pushmelding alleen is niet
 genoeg. Stop eerder alleen bij een concrete blokkade die je niet binnen de
 scope kunt oplossen, zoals ontbrekende rechten, branchbeveiliging, een
 noodzakelijke scopewijziging of een afgesproken limiet. Meld dan wat blokkeert,
 wat al is gecontroleerd en of er iets is gecommit of gepusht. Publicatie geeft
 geen toestemming om Home Assistant bij te werken of opnieuw te starten.

Houd controles compact (gebruikersverzoek 9 oktober): draai eerst alleen de
regressies voor het gewijzigde gedrag. Draai de volledige suite alleen bij brede
plannerwijzigingen of concrete twijfel over neveneffecten, niet opnieuw vóór
een push als de gecontroleerde code gelijk is gebleven. Bewaar uitgebreide logs
in een bestand en toon alleen aantallen en fouten. Hergebruik
`scripts/visualize_battery.py` en de vaste template; schrijf geen nieuwe grafiek
per meting. Herhaal frontend-/browser-/mobiele controles alleen als de kaart,
template of grafiekgenerator verandert, of als er een concrete weergavefout is.
