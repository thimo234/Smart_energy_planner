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

Bij feedback van de gebruiker op een planning:

1. Leg de feedback vast bij de betreffende planversie en raadpleeg relevante
   eerdere feedback. Speel de gemelde planning offline na op de gebruikte
   revisie, met waar mogelijk de oorspronkelijke invoer, instellingen, SOC,
   opgeslagen cyclus- en boekhoudstaat en gepubliceerde opdrachten. Noteer of
   de fout reproduceert. Benoem ontbrekende gegevens; een synthetische proef
   of replay met nieuwere invoer is geen exacte reproductie.
2. Vergelijk op dezelfde invoer en tijdshorizon de gepubliceerde uitvoerbare
   opdrachten met alternatieven volgens de geldende planningsdoelen. Tel de
   vooruitblik niet mee als uitvoering. Laat elk alternatief door de normale
   fysieke, reserve- en winstcontroles gaan. Onderzoek waarom de planner een
   beter geldig alternatief niet kiest: is het niet gegenereerd, afgewezen,
   niet meer getest binnen het zoekbudget, lager gerangschikt of niet
   gepubliceerd? Een time-out bewijst niet dat er geen beter plan bestaat.
3. Meld vóór het wijzigen van code aan de gebruiker wat wel en niet
   reproduceert, of een beter uitvoerbaar plan is gevonden, waar het proces
   op stukloopt en hoe je dat gericht repareert. Wacht niet op een nieuw
   verzoek om door te gaan als de fix binnen de afgesproken scope valt.
4. Repareer de aangetoonde fout en draai de replay en relevante regressies
   opnieuw. Controleer dat de normale automatische planning het bedoelde
   geldige plan publiceert, zonder handmatige opdracht of versoepelde
   controles. Commit, push naar `main` en verifieer de remote zoals hierboven
   beschreven. Als bewijs ontbreekt of geen aantoonbare fout of betere geldige
   planning is gevonden, meld dat concreet in plaats van een fix te forceren.
   Een offline replay wijzigt niets in Home Assistant.

Houd controles compact (gebruikersverzoek 9 oktober): draai eerst alleen de
regressies voor het gewijzigde gedrag. Draai de volledige suite alleen bij brede
plannerwijzigingen of concrete twijfel over neveneffecten, niet opnieuw vóór
een push als de gecontroleerde code gelijk is gebleven. Bewaar uitgebreide logs
in een bestand en toon alleen aantallen en fouten. Hergebruik
`scripts/visualize_battery.py` en de vaste template; schrijf geen nieuwe grafiek
per meting. Herhaal frontend-/browser-/mobiele controles alleen als de kaart,
template of grafiekgenerator verandert, of als er een concrete weergavefout is.
