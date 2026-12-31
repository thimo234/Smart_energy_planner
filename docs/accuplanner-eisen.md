# Eisen aan de accuplanner

## Nieuwe start wacht op verse cijfers (31 december 2026, 0.2.78)

Op 31 december koos de planner om 09:30 en 12:15 zonneladen en 15 seconden later weer uit. De omvormer begon daardoor twee keer voor niets op te starten.

Oorzaak: het plan van het hele kwartier wordt berekend vóórdat de nieuwe prijs (na 0,4 s) en de nieuwe verbruiksverwachting binnen zijn. Pas het plan van ongeveer 15 seconden later rekent met die cijfers.

Staat de accu uit, dan houdt de strategiesensor een nieuwe start vast tot er een plan is van minstens 5 seconden na het kwartier, met hooguit 30 seconden wachten. Stoppen, wisselen tussen opdrachten, starten midden in een kwartier en doorlopen na een herstart veranderen niet.

## Zonnelijn niet naar 0 net na het hele uur (31 december 2026, 0.2.77)

Melding van de gebruiker: in de kleine kaart zakte de zonnelijn bij nu weer naar 0, terwijl de zon ruim 2 kW leverde.

Oorzaak: de meetgeschiedenis wordt elke vijf minuten opgehaald. Begon er in die tijd een nieuw uur, dan had dat uur nog geen metingen en rekende `solarLinePower` met 0. Nu telt alleen het opgehaalde deel van het uur; is er nog niets, dan geldt het gemiddelde van de laatste vijf minuten ervoor. Energiecijfers in kWh veranderen niet.

## Kaartinstellingen met standaardvelden (30 december 2026, 0.2.76)

Eisen van de gebruiker: geen urenkeuze bij een scrollbare kleine kaart, grotere velden zoals bij standaardkaarten, en de Smart Energy Planner (het huis) kiezen in plaats van de accu.

Beide kaartbewerkers gebruiken nu `ha-form` van Home Assistant. De kaart wordt gekoppeld aan de integratie (`planner_entry`) en zoekt daar zelf de accuplanning bij. Bestaande kaarten met `planner_device` of `planner_entity` blijven werken en tonen in de bewerker het bijbehorende huis. Met scrollen aan geldt altijd 3 uur; een opgeslagen `history_hours` telt dan niet mee.

## Grote kaart echt 3 uur voor nu, terug na 20 seconden (30 december 2026, 0.2.75)

Meldingen van de gebruiker: de grote kaart begon nog te ver in het verleden, en beide kaarten moeten na 20 seconden zonder aanraking terugspringen.

Oorzaak: de schaal links schoof mee uit beeld, maar de beginpositie rekende die 88 pixels als bezet. Op een telefoon was daardoor ruim 6 uur geschiedenis zichtbaar in plaats van 3.

Eis erbij: de schaal moet zichtbaar blijven en mag compacter. De prijs- en kW-schaal staat nu vast naast de grafiek en is 32 pixels breed: per lijn de prijs met het vermogen op die hoogte eronder. De linkerrand van de grafiek is precies 3 uur vóór nu. De terugkeertijd ging van 60 naar 20 seconden (`SCROLL_RETURN`).

## Kaarten beginnen 3 uur voor nu (30 december 2026, 0.2.74)

Melding van de gebruiker: na 0.2.73 begonnen beide kaarten nog steeds bij 0 uur. Eis: open 3 uur vóór nu, zodat ook het recente verleden zichtbaar is.

Echte oorzaak, nagebootst in een losse Home Assistant met de echte dashboardopbouw: `ha-card` toont zijn inhoud pas na zijn eigen eerste tekening. Direct na `innerHTML` is de grafiek daardoor 0 breed, en de positie werd daarna niet meer hersteld. `confirmScroll` plaatst een nog niet geplaatste grafiek nu bij het eerstvolgende beeld. Eerdere tests gebruikten geen echt `ha-card`; de browsertest nu wel.

De grote kaart gebruikt altijd 3 uur (`LOOKBACK_HOURS`), de scrollbare kleine kaart 3 uur zolang er geen ander aantal is gekozen. Vóór 3 uur 's nachts begint de grafiek daarvoor op de vorige dag. Zonder scrollen verandert de kleine kaart niet.

## Kaarten: openen bij nu, kleine kaart scrollen (30 december 2026, 0.2.73)

Meldingen van de gebruiker: de grote kaart opent nog steeds niet bij nu, de kleine kaart moet ook kunnen scrollen, en verticaal scrollen over de kleine kaart opent ongewild het infovak.

Oorzaak van de eerste: op een breed scherm paste de hele dag in beeld. Er viel niets te scrollen en de grafiek begon bij 0 uur. De uren worden nu zo breed dat nu links past, met hooguit 120 pixels per uur. Laat op de avond zonder prijzen voor morgen blijft er daardoor op een breed scherm nog wat geschiedenis in beeld.

De kleine kaart heeft de optie `scrollable`: 24 uur tegelijk in beeld, scrollen over de hele dag en alle bekende prijzen, openen bij nu met de gekozen uren geschiedenis ervoor, en na een minuut zonder aanraking terug. Zonder de optie verandert er niets.

Het infovak reageert op een tik in plaats van op het aanraken zelf. Gemeten in Chromium met nagebootste aanrakingen.

## Zonnelijn zonder val naar nul (29 december 2026, 0.2.72)

Melding van de gebruiker: de zonnelijn werd 0 op het huidige moment. Oorzaak: de zonnemeter telt per 0,1 kWh; bij weinig zon duurt een stap bijna een uur en de kaart las "geen stap" als 0 kW. Beide kaarten verdelen nu elke stap over de tijd sinds de vorige (hooguit twee uur, anders het laatste uur). Na de laatste stap loopt de lijn langzaam af; verwacht de zonneprognose niets, dan is hij 0. De kWh-cijfers blijven exacte tellerstanden.

De grote kaart stond nog vaak in de geschiedenis. Een kleine verschuiving bij een tik of veeg hield de kaart daar vast zolang hij open stond. Nu gaat hij na een minuut zonder aanraking terug naar 'Nu', en controleert hij kort na het tekenen of de positie klopt. Alleen getest met een nagebootste browser.

De uitlegtekst "Accu staat uit volgens plan…" is uit de grote kaart gehaald. Meldingen bij storingen of ontbrekende gegevens blijven.

## Eén besparing door verschuiven (28 december 2026, 0.2.71)

Eis van de gebruiker: haal het apparaat Slim aansturen (0.2.69) helemaal weg en houd niet per apparaat bij. In plaats daarvan één besparing bij Energieoverzicht: gemiddelde dagprijs × verbruik van vandaag, min de kosten van vandaag.

Geïmplementeerd: die formule is precies "Bespaard met alles", want accu en zonnepanelen verlagen de werkelijke kosten ook. "Bespaard door verschuiven" is het deel dat daarna overblijft: verbruik × (gemiddelde dagprijs − prijs van dat kwartier). Zo telt niets dubbel. De gemiddelde prijs geldt voor de hele dag, dus overdag kan de stand nog dalen; op dagen met veel verbruik op dure uren is hij negatief. Telt vanaf nul, zonder beginbedrag.

## Doorlopen na een herstart, ook vlak boven de reserve (28 december 2026, 0.2.70)

Gemeten na de herstart van 22:00: bij 62% (reserve 60%) koos het eerste plan een pauze tot 22:30. Oorzaak: een verversing zonder accustand verbruikt de vrijgegeven vensters, waarna het eerste echte plan rekende alsof de accu uit stond. Dan telt een nieuwe start mee en wordt de reserve niet vrijgegeven. Naspelen met de echte prijzen gaf exact dezelfde pauze. Nu geldt de bewaarde opdracht (`command_resume.py`) ook als beginstand van dat eerste plan, zolang hij nog geldig is en de accu boven de toen geldende grens zit.

Opslaan van instellingen gaf fouten in het log: een lopende verversing vond zijn verwijderde opslag niet meer, en een al gebruikte startluisteraar werd nogmaals afgemeld. Beide zijn opgelost.

Eis van de gebruiker: prijssensoren horen bij Stroomprijzen. Goedkoopste en duurste uur, laagste, hoogste en gemiddelde prijs vandaag en het gemiddelde over zeven dagen staan nu op dat apparaat. Entiteitnamen en geschiedenis blijven gelijk. Zonder apparaat Stroomprijzen blijven ze bij Energieoverzicht. De dubbele sensoren "Geschatte zonneopbrengst vandaag" en "Geschat huisverbruik vandaag" zijn vervallen; Zonneprognose en de verbruiksvoorspelling tonen dezelfde waarden.

## Energieoverzicht en besparingen (28 december 2026, 0.2.69)

Eisen van de gebruiker: houd bij wat de accu, de zonnepanelen en slim aansturen besparen, elk op het eigen apparaat, plus een totaal. Maak een beginbedrag per apparaat mogelijk. Slim aansturen = gemiddelde dagprijs × kWh, min de werkelijke kosten.

Geïmplementeerd in `savings.py`; de planning van de accu gebruikt het niet:
- Elk voltooid kwartier telt precies één keer, ook na herladen of herstarten. De standen staan in `.storage/smart_energy_planner.savings.<entry>`. De meters komen uit het energiedashboard van Home Assistant, de prijzen uit het apparaat Stroomprijzen. Zonder dat apparaat zijn er geen besparingssensoren.
- Uitgangspunt is de netmeter. Eerst wordt de accu weggedacht, daarna de panelen; de delen tellen dus precies op. Laden kost de accu geld, ontladen levert op: een dag met een volle accu aan het eind kan negatief zijn.
- Tot en met 2026 is een teruggeleverde kWh evenveel waard als een ingekochte (saldering), vanaf 2027 de terugleverprijs (`NETTING_ENDS`).
- De accumeters meten aan de gelijkstroomkant. Met de AC-teller van de omvormer telt het verlies bij ontladen mee; laden van het net heeft geen meter en rekent met 5% verlies.
- Een totaalsensor blijft leeg tot het beginbedrag is ingevuld (0 mag). Anders zou de langetermijnstatistiek dat bedrag als besparing van één dag tonen.

Het apparaat Energievoorspelling heet nu Energieoverzicht; entiteitnamen blijven gelijk. De verbruiksvoorspelling leert van de afzonderlijke meters uit het energiedashboard, omdat de samengestelde huismeter tot 25 december netladen als huisverbruik telde (28 dagen: ongeveer 6% te hoog).

## Grote kaart opent altijd bij 'Nu' (28 december 2026, 0.2.68)

Melding van de gebruiker: de grote kaart begon nog vaak bij 0 uur. Oorzaken: een app op de achtergrond opent dezelfde pagina zonder de kaart opnieuw te maken, waardoor een tijdstip van gisteren bleef hangen; een tik maakte elke latere sprong tot een keuze; en een kaart die even breed terugkwam werd niet opnieuw geplaatst. Nu begint de kaart bij elk openen of terugkeren bij 'Nu'. Alleen scrollen dat direct op een gebaar volgt telt als keuze; elke andere verplaatsing wordt meteen hersteld. Dit scherpt 0.2.62 aan.

## Instelling zonder werking weg (28 december 2026, 0.2.68)

De gebruiker laat "Minimale stijging dagprijs boven vorige week voor reservevrijgave" vervallen: geen enkele berekening gebruikte de waarde. De planning verandert niet.

## APX-instellingen weg en altijd eigen prijzen (28 december 2026, 0.2.67)

Eisen van de gebruiker: haal de APX-instellingen bij de accu weg, gebruik altijd de eigen inkoop- en terugleverprijs, en laat de aansturing van de accu altijd buiten de planner, in een automatisering.

Geïmplementeerd: de planner geeft alleen een strategie door via `sensor.battery_strategy`. De keuze "alleen plannen" is weg: het formulier slaat `battery_apx_control: true` op. Zonder die waarde krijgt een installatie nooit een uitvoerbare strategie. De voorwaarde van 10 kWh en minimum 20% blijft, want alleen daarvoor is de zelfstandige stop van de accu bevestigd. De optie om boven de reserve naar het net te ontladen (0.2.49) is vervallen, inclusief de rekencode; de gebruiker had hem uit staan.

Met een apparaat Stroomprijzen zet `use_own_prices` beide prijssensoren bij elke start en na hernoemen goed. Huis en bronnen toont geen prijsvelden meer; zonder dat apparaat blijft een eerder gekozen prijssensor werken. `via_device` is vervangen door `via_device_id`, omdat Home Assistant een hernoemde sensor anders weigert.

## Apparaat Stroomprijzen (28 december 2026, 0.2.65)

Eisen van de gebruiker: haal de prijzen uit de planner-sensor, maar maak de kaarten niet afhankelijk van de Nordpool-integratie. Maak één apparaat met twee prijzen, voor inkoop en voor teruglevering, volgens de Nederlandse belastingregels.

Geïmplementeerd: `prices.py` haalt de kwartierprijzen zelf op bij Nord Pool en bewaart gisteren, vandaag en morgen op schijf, zodat ze na een herstart meteen terug zijn. Inkoop = marktprijs × 1,21 + energiebelasting + inkoopvergoeding. Teruglevering = marktprijs + verkoopvergoeding, zonder btw en energiebelasting, want de saldering stopt op 1 januari 2027. De energiebelasting volgt de leverdatum: € 0,09161 (2026) en € 0,08802 (2027) exclusief btw, in `ENERGY_TAX`. **Vul deze tabel elk jaar in december aan**; zonder nieuw jaar blijft het laatste tarief gelden. Alleen volledige dagen worden geaccepteerd; ontbrekende dagen worden elke vijf minuten opnieuw geprobeerd en er wordt nooit een oude prijs gebruikt.

Beide sensoren hebben de opbouw van een Nordpool-sensor. Vanaf 0.2.67 zijn ze automatisch de prijsbron. De kaarten lezen de prijssensor. `upcoming_energy_price_windows` bevat alleen nog wat daar ontbreekt of afwijkt, zoals verwachte prijzen na de laatste bekende, en is anders afwezig. Een planvenster heeft alleen nog begin, einde, modus en `execute_until`. De bronstatus is vervallen. Huidige prijs, volgende laad- en ontlaadstart en gereserveerde energie blijven, want een dashboard toont ze (in 0.2.65 ontbraken ze, hersteld in 0.2.66). Dit vervangt de passage over de prijzen bij 0.2.64.

Eis van de gebruiker: verberg de toevoegknop van een apparaat dat maar één keer kan bestaan. Accuplanner (0.2.66), Zonneprognose en Stroomprijzen verdwijnen uit de lijst zodra ze er zijn, en Huishouden via `single_config_entry`. Home Assistant gebruikt dezelfde lijst voor het tandwiel van een apparaat; bewerken gaat daarom via het tandwiel van de integratie, met een keuzemenu.

Niet verwerkt: een leverancier mag vanaf 2027 de energiebelasting corrigeren over netstroom die via de accu wordt teruggeleverd. Dat is geen verplichting en speelt alleen bij ontladen naar het net.

## Geen dubbele gegevens in de planner-sensor (28 december 2026, 0.2.64)

Eis van de gebruiker: haal zo veel mogelijk dubbele en overbodige gegevens uit de planner-sensor; de kaarten kunnen zon en verbruik bij de prognosesensoren halen.

Geïmplementeerd: van de ruim 55 attributen blijven er veertien over: status en reden, bronnen en hun fouten, huidige prijs, prijsresolutie, volgende laad- en ontlaadstart, gereserveerde energie, het plan en de prijzen. De kaarten lezen zon en verbruik uit de sensoren in `source_entities` en leiden de opdrachten af uit `planned_battery_mode_windows`. Alleen zonder eigen prognosesensor publiceert de planner die reeks nog zelf. De prijzen blijven, want de prijssensor bewaart gisteren niet en kent geen horizon na de laatste prijs. De meeste weggelaten waarden staan nog in de diagnosedownload.

## Knoppen, winstsensor en dubbele verbruikssensor weg (28 december 2026, 0.2.63)

Eis van de gebruiker: de accuknoppen Planning goedkeuren, Volgend plan en Restlading vrijgeven mogen weg, net als de sensoren Estimated Home Demand Today en Battery Profit Total van de accu.

Geïmplementeerd: de entiteiten en de code erachter zijn verwijderd en verdwijnen bij het opstarten uit Home Assistant. De planning verandert niet; een goedkeuring had daar geen invloed op. De verbruiksprognose zelf, met de sensoren van het huis, blijft bestaan. De winst was onbetrouwbaar: over 21 tot en met 28 december telde de sensor €0,69, tegen ongeveer €2,10 volgens de tellers van de omvormer. De planner is niet de plek voor een winstsensor. Oudere eisen over deze onderdelen zijn vervallen.

## Grote kaart blijft bij ‘Nu’ (28 december 2026, 0.2.62)

Eis van de gebruiker: de grote kaart mag niet uit zichzelf terugspringen naar het begin van de dag.

Oorzaak: een verborgen kaart heeft geen breedte en meldt scrollpositie 0. Een verversing op dat moment gold als handmatig naar het begin scrollen. Geïmplementeerd: alleen een gebaar van de gebruiker (vegen, slepen, scrollwiel, toets) verlaat ‘Nu’. Zodra de kaart weer zichtbaar is, wordt de positie hersteld. Een zelfgekozen tijdstip blijft staan tot de pagina opnieuw opent; terugscrollen naar ‘Nu’ laat de kaart weer meelopen.

Beide kaarten tekenden tijdens ontladen elke 30 seconden opnieuw, omdat de planner dan tellers bijwerkt, en bij elke verversing twee keer. Nu gebeurt dat alleen bij een zichtbare wijziging (modus, plan, prijsvenster, melding, heel procent accustand, nieuw kwartier) en verder eens per vijf minuten.

## Veilig herstarten (28 december 2026, 0.2.61)

Eis van de gebruiker: Home Assistant moet altijd veilig kunnen herstarten, ook tijdens laden of ontladen.

Oorzaak: na een herstart ontbraken zon, verbruik en accustand enkele tientallen seconden. De planner publiceerde dan `accu_uit`, waarna de omvormer echt uitschakelde en pas na minuten weer aan mocht.

Geïmplementeerd: de laatste opdracht wordt bewaard met eindtijd en SOC-grens. Na een herstart, crash of herladen blijft die gelden tot het eerste echte plan, met status `resuming_after_restart`. Dit stopt uiterlijk na vijf minuten, bij het einde van het venster (hoogstens vijftien minuten na het verlopen van de opdracht) of zodra de gemeten accustand de grens bereikt. Dan volgt `accu_uit`. Een bewaarde `accu_uit` start niets. Uitval van bronnen buiten een herstart werkt als voorheen. Dit vervangt de oudere regel dat de eerste publicatie na een herstart Accu uit is, met nieuwe uitschakelbevestiging en wachttijd.

## Geen dip rond het hele uur (28 december 2026, 0.2.59)

Eis van de gebruiker: de verbruikslijn mag bij ‘Nu’ geen vreemde dip hebben.

Oorzaak: net na het hele uur telt het lopende uur maar enkele minuten. Een teller die in stappen van 0,1 kWh loopt en soms 0,01 kWh terugvalt, gaf dan een negatief of veel te hoog vermogen. Geïmplementeerd op beide kaarten: het laatste gemeten punt van de lijnen is een gemiddelde over minstens dertig minuten en komt nooit onder nul. De getoonde kWh per uur blijven de exacte metingen; meetgaten blijven gaten.

## Vaste gewoontes rond de prijsvensters (28 december 2026, 0.2.58)

Eis van de gebruiker: koken gebeurt rond dezelfde tijd en de vaatwasser draait meestal op het goedkoopste moment; verwerk dat in de verbruiksprognose. De automatiseringen starten de vaatwasser bij het begin van de goedkoopste vijf uur, verhogen twee uur later het warme water en zetten de thermostaten uit in het dure venster.

Geïmplementeerd: per meter één model met een uurpatroon, een effect voor elk van de zes uur na het begin van het goedkope venster en het deel van het normale verbruik dat in het dure venster overblijft. De gebruiker meldt dat de warmtepomp in dure uren nooit aan staat; gemeten was dat in 11 van de 12 vensters hoogstens 0,08 kWh. Minstens zeven dagen met geregistreerde vensters zijn nodig; de planner bewaart die zelf tot 28 dagen, omdat de Recorder er maar ongeveer acht volledig heeft. Voorbije kwartieren en dagen zonder gepubliceerd venster veranderen niet. Is een apparaat al geweest, dan schuift het verbruik niet door naar de rest van de dag. Dit vervangt de vensterverschuiving, de programmaherkenning en de chronologische poort uit 0.2.42 en 0.2.43: met tien dagen Recorder-historie lieten die het patroon zelden toe.

Nagerekend met nagebootste vensters uit marktprijzen: van 16 november tot en met 27 december daalt de uurfout met ongeveer 10%, de fout in het dure venster met ongeveer 22% en die in het goedkope venster met ongeveer 14%. In oktober tot half november werd de fout in het dure venster groter (0,87 naar 1,01 kWh), bij een iets kleinere uurfout.

## Verbruiksprognose volgt de buitentemperatuur (28 december 2026, 0.2.57)

Eis van de gebruiker: kijk of de verbruiksprognose beter kan.

Oorzaak: de bestaande temperatuurkoppeling werd nooit actief. Eén gemist uur keurt een hele dag af, zodat het minimum van 21 dagen binnen het venster van 28 dagen niet haalbaar was. Geïmplementeerd: het weer van het zonneapparaat vult dagelijks de ontbrekende buitentemperaturen van de laatste 28 dagen aan. Eigen metingen gaan voor en de aanvulling komt niet in de opslag. Zonder zonneapparaat verandert er niets. De controle die bepaalt of temperatuur per meter mag meedoen, blijft gelijk.

Nagerekend over 319 dagen: in november tot en met maart daalt de dagfout van 5,3 naar 3,9 kWh; in de overige maanden blijft die 4,8 kWh. Zelfs met een perfecte warmtepompprognose blijft ongeveer 3,7 kWh over, door wisselend gebruik in huis. Een nieuw model gaf in de winter geen winst en is daarom niet toegevoegd.

## Stabielere en zelflerende zonneprognose (28 december 2026, 0.2.56)

Eisen van de gebruiker: de zonneprognose moet beter en stabieler, zodat de planning niet steeds verandert. Neem bewolking, zonkracht, helderheid en de hoek van de zon mee, met een zelflerende factor op al die punten.

Geïmplementeerd: de prognose is de mediaan van acht weermodellen in plaats van één wisselend model; er zijn minstens drie nodig. Elke uurverversing schuift 40% op naar de nieuwe verwachting. Naast een algemene factor leert de prognose een factor voor zonkracht, bewolking, helderheid, zonhoogte en zonrichting; de sensor Leerfactor toont ze als attributen. De laatste twee gemeten uren sturen de rest van de dag bij, afnemend over zes uur. Met een totaalteller leert hij eenmalig van maximaal 240 dagen tellerhistorie en gearchiveerde verwachtingen; mislukt dat, dan blijft de prognose werken en volgt de volgende dag een nieuwe poging. Naar buiten gaan dezelfde gegevens als voorheen, plus de opgevraagde periode.

## Beide kaarten gelijk (28 december 2026, 0.2.55)

Eisen van de gebruiker: de grote kaart begint bij ‘Nu’ als de pagina opent; meting en voorspelling hebben op beide kaarten een klein kleurverschil; de zonnelijn van de minikaart sluit aan; piek en dal krijgen ook daar een nieuwe markering; een geselecteerd blok uit de historie ziet er hetzelfde uit als een komend blok.

Geïmplementeerd: opnieuw openen geldt niet als handmatig scrollen. De lijnkleur loopt vanaf ‘Nu’ in een half uur over naar de voorspellingskleur. De minikaart gebruikt dezelfde tellermeting als de grote kaart, zodat een stilstaande teller geen gat geeft; echte uitval blijft een gat. Piek en dal staan op beide kaarten als haakje met prijs; de staafkleur zegt alleen iets over de prijs. Dit vervangt de aparte markering van geselecteerde historie uit 0.2.50.

## Vooruitblik op de reserve en rustigere kaart (28 december 2026, 0.2.53)

Eis van de gebruiker: laat zien dat de planner de reserve onder 60% (deels) vrijgeeft, laat de lijnen van zon en verbruik netjes in elkaar overlopen en maak de selectie van een blok mooier.

Geïmplementeerd: het plan toont de verwachte reservevrijgave al vóór het eerstvolgende ontlaadvenster. De vrijgave zelf valt nog steeds pas tijdens dat venster, volgens E16-B6-R3; opdrachten en grenzen veranderen niet. Vanaf 0.2.54 geldt dit ook bij een stilstaande accu met een oude accustand. De getekende lijn loopt vanaf ‘Nu’ in ongeveer anderhalf uur over naar de prognose; gemeten waarden en geselecteerde getallen blijven exact. Een geselecteerd blok dimt de overige prijsstaven in plaats van elke staaf te omranden. Op de grote kaart staat boven iedere goedkope en dure periode één haakje met ‘Dal’ of ‘Piek’ en de laagste of hoogste prijs; dit vervangt daar de felle en gedempte staafkleuren.

## Laadblokken aan elkaar (28 december 2026, 0.2.52)

Eis van de gebruiker: zet laadblokken zo veel mogelijk achter elkaar. Is het prijsverschil niet te groot, bijvoorbeeld 1,5 cent, maak er dan één blok van.

Geïmplementeerd: naburige laadblokken zonder ontlading ertussen worden één blok als de verschoven energie gemiddeld hoogstens 1,5 ct/kWh duurder wordt. De totale lading blijft gelijk. Een lopende lading wordt niet onderbroken en het aanvullen van een vrijgegeven reserve schuift nooit naar later. Een los netlaadblok moet minstens 5 cent opleveren (was 1 cent), zodat bijladen van enkele minuten vervalt. Dit laatste is een keuze bij de uitwerking. Zonneladen houdt de oude startdrempel. Nog te controleren op de eigen installatie.

## Effen strategiehistorie op de grote kaart (0.2.50)

Deze weergave vervangt de arcering uit 0.2.45. Toon de geregistreerde
plannermodus in de normale effen kleur, ook bij selectie. ‘Uit’ blijft grijs.
Laat ontbrekende of onbeschikbare historie leeg en stop bij het einde van de
Recorder-gegevens. Alleen een vooruitblik houdt de stippelrand. De blokken
geven de strategie weer, niet het gemeten accuvermogen. De aansturing en
reservevrijgave veranderen niet.

## Ruimte maken voor zonnestroom (0.2.49, vervallen in 0.2.67)

Extra netontlading is een aparte keuze, standaard uit. Vereist APX-aansturing, een geconfigureerde terugleverprijs en een installatie die `ontladen_naar_net` daadwerkelijk ondersteunt. De planner kan die fysieke werking niet bevestigen. Test de keten en de onafhankelijke stop vóór ingebruikname.

De planner vergelijkt per herberekening maximaal één extra verkoopvenster met het gewone plan. Tot het eerste aaneengesloten zonoverschot (binnen 18 uur) moet alle voorspelde huisvraag al gedekt zijn uit de accu. Verkoop mag alleen uit het restant boven de ingestelde reserve, nooit uit een vrijgave voor huisverbruik. De extra ontlading moet in datzelfde zonneblok bovenop de bestaande lading weer worden aangevuld tot dezelfde volle accu, zonder netinkoop. Trek de omschakelpauze van vijf minuten na de laatste ontlading (ook voor het huis) af van de beschikbare laadtijd. Houd bij het berekenen van het verkoopbare restant rekening met meetonnauwkeurigheid en reeds verbruikte energie sinds de meting. Kies het beste positieve verschil na gemiste teruglevering, omzettingsverlies, minimumwinst en extra starts. Geen garantie op een globaal optimum of op de voorspelde zon.

Alleen het actuele verkoopvenster kan worden vrijgegeven, binnen de bestaande grenzen voor meetleeftijd, meetonnauwkeurigheid, vermogen, verbruik sinds de meting en uitlooptijd. Daarna is een nieuwe beoordeling nodig. De economische reserve (bijvoorbeeld 60%) blijft voor eigen verbruik onder de bestaande voorwaarden tijdelijk vrij te geven en is dus geen gegarandeerde noodstroomgrens.

## Doorlopende meetlijn en automatisch leren (26 december 2026, 0.2.47)

Deze eisen vervangen de eerdere handmatige apparaatschema’s en de aparte temperatuursensor uit 0.2.46. De grote kaart tekent meetwaarden en prognose met dezelfde vloeiende lijn. Het laatste meetpunt sluit bij ‘Nu’ aan op de prognose, ook bij normale vertraging binnen één verversingsinterval. Alleen de tekening sluit aan: de gemeten kWh worden niet aangevuld. Echte gaten blijven open en nul blijft zichtbaar. De uurselectie houdt meting en prognose gescheiden.

Voor elk apparaat volstaat de energiemeter. Oude handmatige starttijden, weekdagen en prijsregels hebben geen invloed meer. De integratie leert tijd- en weekpatronen en toetst per meter of de goedkope en dure uren van het huishouden de voorspelling verbeteren. Bij onvoldoende bewijs blijft het aangeleerde basisprofiel behouden. Dit stuurt geen fysieke apparaten aan.

De gedeelde weerentiteit levert temperatuurmetingen en uurverwachtingen. Bewaar per huishouden en weerbron maximaal 28 dagen afgesloten meeturen, ook na herladen. Vul gaten nooit met een verwachting of de actuele temperatuur. De bestaande validatiedrempel voor temperatuurinvloed blijft gelden. Controle op de eigen installatie en het opbouwen van de historie volgen pas na installatie; de accustrategie wijzigt niet.

## Gemeten historie en temperatuur (26 december 2026, 0.2.46)

De grote kaart toont tot ‘Nu’ gemeten huisverbruik en zonneopbrengst als gemiddeld vermogen per klokuur (kW), voor het lopende uur alleen over het gemeten deel. Een echte nul blijft zichtbaar; ontbrekende metingen blijven gaten. Vanaf ‘Nu’ verschijnt de prognose. Bij selectie blijven de gemeten kWh en de prognose voor het hele klokuur afzonderlijk beschikbaar.

In Huishouden kan een optionele buitentemperatuursensor met langetermijnstatistieken ontbrekende historische weergegevens aanvullen. Alleen afgesloten uurgemiddelden (Recorder, °C, maximaal 28 dagen) tellen mee. De weerentiteit blijft leidend voor overlappende metingen en levert de verwachting. Bij ontbrekende statistieken blijft de bestaande berekening beschikbaar. De temperatuurcorrectie blijft afhankelijk van aantoonbare verbetering bij historische toetsing; de prijsregeling en handmatige schema’s wijzigen niet.

## Klokuur op de grote en kleine kaart (25 december 2026, 0.2.45)

Selecteer een uur om voor huisverbruik en zon afzonderlijk de prognose en de
meting in kWh te zien. Dit vervangt de eerdere puntwaarde in kW bij selectie.
De vermogenslijnen blijven in kW. De prognose telt alle intervallen van het
klokuur op; het lopende uur toont daarnaast de meting tot de laatste
historieopvraag. Toekomstige uren tonen alleen de prognose.

Gebruik voor een energieteller de standen op de uurgrenzen, zonder een latere
stap over eerdere uren uit te smeren. Integreer een vermogenssensor over de
verstreken tijd. Ontbrekende dekking wordt geen nul. Een korte onderbreking
van maximaal een minuut tussen twee gelijke tellerstanden verandert het totaal niet.

De grote kaart opent bij Nu en behoudt handmatig terugscrollen. Gearceerde
blokken vanaf middernacht zijn geregistreerde laad- en ontlaadstrategieën uit
Recorder, geen bewijs van fysiek accuvermogen. De toekomstige blokken blijven
het plan. Er verandert niets aan de aansturing.

## Leren van trapsgewijze zonneproductie (25 december 2026, 0.2.44)

Eis: laat de zonneprognose ook leren als de bruto productieteller niet ieder
kwartier een nieuwe stand meldt. Toon het aantal gebruikte leeruren.

Geïmplementeerd: behoud geldige live metingen. Vul bij een totaalteller alleen
afgesloten uren met vooraf opgeslagen prognose aan, maximaal zeven dagen terug.
Controleer de vijfminutenstatistieken en tellerhistorie op gaten, uitval, resets
en onmogelijke opbrengst. Sla een uur over bij een onduidelijke tellerstap op
de grens met een live meting. Leid nul niet af uit langdurige stilte. Geen herstel
met een dagteller. Leeruren telt trainingsuren, niet alle gemeten uren.

Controle: test trage meters, storingen, herstart, dubbele wintertijduren en
ontbrekende prognoses. Controleer na installatie de koppeling met Recorder en
de ontwikkeling van Leeruren en de uurfout bij voldoende nieuwe voorspellingen.

## Prijsrespons per apparaat (24 december 2026, 0.2.43)

Eis: toets elk bestaand en nieuw apparaat automatisch op meeschakelen met de
prijsvensters van de planner, ook zonder totaalmeter. Houd rekening met een
kort programma dat bij het begin van een goedkoop blok start, zoals een vaatwas.

Implementatie: toets per apparaat naast het restverbruik uit 0.2.42. Maak in
de diagnose onderscheid tussen gemeten samenhang en voorspelwinst. Gebruik
bij geleerde apparaten een sterkere venstercorrectie (1,5×) of een herhaald
startpatroon rond het beoogde tijdstip. Vereis in de chronologische toets een
lagere gemiddelde absolute uurfout over het geheel en per getoetst signaal.
Behoud expliciete schema’s, verstreken kwartieren en de voorspelde dagenergie.

Nog te toetsen na ingebruikname: de werkelijk vooraf afgegeven prognoses op
nieuwe dagen. Historische vergelijkingen tonen geen gegarandeerde besparing.

## Verbruiksprognose en zonnelijn (24 december 2026, 0.2.42)

Eis: volg de goedkope en dure schakelvensters waarop de gebruiker zelf stuurt.
Toon bij nul opwek een zichtbare zonnelijn op nul, ook op de minikaart.

Implementatie: leer alleen uit het resterende huisverbruik na aftrek van de
apart gemodelleerde apparaten. Gebruik de geregistreerde schakelmomenten van
hetzelfde huishouden en de gepubliceerde kwartieren, geen vaste tariefdrempel.
Verplaats alleen toekomstig verbruik binnen dezelfde lokale dag. Laat het
basisprofiel staan bij onduidelijke signalen, onvoldoende bewijs of geen winst
in de chronologische vergelijking. Behoud meetgaten bij bekende uitval; de
visuele verlenging van een stilstaande PV-teller telt niet mee als meting.

Nog te toetsen na ingebruikname: de voorspelfout op de eigen meetgegevens.
De vergelijking met historische schakelmomenten is geen besparingsclaim.

## Accu – ontladen volgens het gekozen venster (20 december 2026, R4)

Vanaf 0.2.41 geldt bij expliciet ingeschakelde APX-sturing ook voor het
actuele aaneengesloten ontlaadvenster de afspraak uit R3. Vervang de eerdere
tijdsgrens op basis van maximaal vermogen, verstreken tijd en naloop door het
geplande einde. Stop eerder zodra de gemelde SOC de gekozen reserve bereikt
of onderschrijdt, of een nieuw plan geen ontlading meer kiest. Zonder nieuw
plan vervalt de opdracht nog steeds na uiterlijk 960 seconden. De omkeerpauze,
boekhouding, economische selectie en grenzen voor oudere DC-sturing blijven.

De omvormer verzorgt regeling en beveiliging volgens de gebruiker. De
planreserve (bijvoorbeeld 60%) is geen gegarandeerde fysieke ondergrens bij
vertraagde of ontbrekende metingen. Controle op de installatie staat nog open.
Offline regressie met voorbeeldprijzen en 417 W vraag: bij 74% om 19:25:05 en
herplanning om 19:30 blijft de strategiesensor om 19:33:05 op ontladen tot
19:45, tenzij de reserve eerder is bereikt. Geen volledige historische replay.

## Accu – de omvormer begrenst het laden (20 december 2026, R3)

De gebruiker bevestigt voor zijn Growatt APX de autonome stop bij 100% voor
zowel zonneladen als netladen. HA publiceert het plan; de omvormer regelt de
uitvoering en beveiligingen. Dit is een installatieafspraak, geen hardwaretest.

Vanaf 0.2.40 vervangt dit voor expliciet ingeschakelde APX-sturing de eerdere
laadruimtemarge voor naloop. Geef het actuele aaneengesloten laadvenster door,
ook bij 94% zonder nieuwe melding, tot het geplande einde of uiterlijk 960 s
zonder herplanning. Een gemeten 100% beëindigt de laadopdracht. Een weggevallen
SOC-bron mag voor de planning terugvallen op de laatste geldige stand van
dezelfde bron, zonder die als nieuwe meting te boeken. Geen stand verzinnen en
geen ongeldige of herstelde waarde als meting accepteren. De ontlaadreserve,
omkeerpauze en economische selectie blijven gelden. Niet-gemeten lading geeft
geen extra ontlaadbudget. Test de strategiesensor en eindtijd, niet alleen de
grafiek. Controle op de echte installatie volgt na afzonderlijke installatie.

## Accu – gelijke uitvoering bij starten en doorlopen (20 december 2026, R2)

Deze eis vervangt de eerdere startbeveiliging, inclusief de proefduur,
startregistratie en uitzonderingen voor herstart in de onderstaande historie.
Bij gelijk plan en energiebudget gelden voor laden en ontladen dezelfde
opdracht en eindtijd, ook na een gemiste start of herladen van de integratie.
Een gelijkblijvend percentage of een oude startmarkering is geen startverbod.

De planner rekent per richting met de maximaal mogelijke energie van al
vrijgegeven opdrachten, inclusief naloop. Zonder nieuwe betrouwbare accustand
levert stilstand of een ontbrekende bevestiging geen extra energie of laadruimte
op. De energiereserve, vermogensgrenzen, omkeerpauze, geldigheid van opdrachten
en economische afweging blijven gelden. Een prognose is geen uitvoeropdracht.

## Huisverbruik – aanpassing per verbruikscomponent (20 december 2026)

Gewenst: voorkom een structureel te hoge schatting zonder vaste korting. Laat een veranderend verbruik ook omhoog kunnen bijstellen, behoud vaste weekpatronen en tel apparaten niet dubbel. De accuregels wijzigen niet.

Implementatie 0.2.38: bij minimaal 21 complete dagen tellen de laatste zeven complete dagen extra mee als dat per component de gemiddelde absolute dagfout met meer dan 10% verlaagt over zeven opeenvolgende toetsmomenten met alleen eerdere meetdagen. Bij de temperatuurcorrectie wordt de voorspelde energie begrensd, niet het snijpunt van de regressielijn. Alleen een aantoonbaar betere temperatuurcorrectie mag worden gebruikt. Een afgekeurde historische dag mag geldige, afgesloten meeturen van vandaag niet blokkeren; een afgekeurde dag van vandaag levert geen restverbruik voor bijstelling.

Controle: toets zowel stijgend als dalend verbruik, vaste weekpatronen, de grenzen bij zacht en koud weer en de scheiding tussen trainingsdagen en lopende uren. Nog te toetsen na afzonderlijk goedgekeurde installatie: voorspellingen per vooruitkijktermijn met werkelijk beschikbare weersverwachtingen tegenover latere meterstanden.

## E16-B6-R13 – Herstel van oude startregistraties (18 december 2026)

Bij een oude registratie zonder versie kan een gemeten ontlading hetzelfde lijken als een verbruikte startpoging. Alleen als de historie van de eigen strategie en de accustand de daling tijdens normale thuisontlading en de daaropvolgende stop bevestigt, mag de bestaande startbeveiliging die ontlading als gemeten behandelen. De oorspronkelijke meettijd en de verstreken ontlaadtijd blijven gelden. Een korte onderbreking bij herladen mag één extra controle van de historie geven, geen extra start.

Bij ontbrekend of tegenstrijdig bewijs blijft de blokkade gelden. Na vrijgave geldt maximaal 15 minuten zonder nieuwe feedback. Een herstart of herhaalde gelijke accustand levert geen nieuwe poging op. Reserve, prijsmarge, stopmarges en omvormerinstellingen wijzigen niet.

## E16-B6-R12 — hervatten na een korte gemeten ontlading (18 december 2026)

Behoud het prijsplan van R11. Een normale APX-ontlading op een gemeten
procentwijziging is geen onbevestigde proefstart. Na een geregistreerde stop
en minstens 300 s wachttijd mag de planner voor dezelfde stand nog één
begrensde HOME-proef starten, ook na herladen. Dat vereist een herkenbare
normale vrijgave, dezelfde sensor, stand en oorspronkelijke meettijd, zonder
open opdracht bij herstel. Leid dit niet af uit alleen een oude richting,
0 W of een nieuwe tijdstempel. Onduidelijke oude vrijgaven blijven geblokkeerd.

Reken bij de bestaande startmarges ook de hele tijd van de meting tot de
laatste stop als verbruik op maximaal vermogen, inclusief tussenpauzes.
Behoud de ouderdomsgrens van 24 uur en beide nalopen. Geef bij twijfel geen
proef vrij. Een onderbroken of verlopen proef mag zonder gewijzigde stand
niet opnieuw starten. Dit verandert geen netlaadregel, reserve of ESP-script.

Toets 95→94%, 69 s ontladen, uit, herladen en 94% met een nieuw tijdstempel.
Vergelijk de opdracht met het prijsplan. Toets ook een eerder afgebroken
proef, een te korte pauze, onvoldoende resterende energie, ontbrekende oude
gegevens, herladen tijdens de proef en uitblijvende meetwijziging na 900 s.

## E16-B6-R11 — bestaande voorraad en minimumwinst (18 december 2026)

Gebruik de voorraad boven de ingestelde reserve voor dure eigen vraag, ook
zonder rendabel laadvenster. Bij 60% reserve is 60% de ondergrens, geen
opdracht om leeg te raken. De eindvoorraad houdt haar vervangingswaarde.

Reken de minimumwinst één keer bij nieuwe energie, per later geleverde kWh,
niet bij het ontladen. Bij netinkoop is de vergelijking vóór startkosten:
vermeden inkoop − laadprijs / 0,90. Bij zon telt de gemiste teruglevering als
laadprijs. Bij 35 en 23,6 ct/kWh voldoet netladen niet aan 10 ct/kWh. Wacht
op een betere kans, ook over meerdere dagen. Verlaag de reserve niet.

Toets na herladen zowel ontbrekende als complete vraag, bij 94% en 60%, met
2 en 10 ct/kWh. Controleer apart de vooruitblik, de begrensde opdracht en een
latere rendabele lading voor vraag die nog niet uit voorraad gedekt is.
De fysieke vrijgave en stopmarges blijven van kracht.

## E16-B6-R1 — reserve, gebruikersbesluit 18 december 2026 (gewenste werking)

Behoud de ingestelde 60% bij weinig winterzon. Gebruik de ruimte daarboven
voor prijspieken en plan het bijladen op het goedkoopste geschikte moment.
Bij vrijwel zelfvoorzienend zomergebruik mag de accu voor het huishouden tot
20% ontladen. Dit is toestemming, geen opdracht om de accu leeg te maken.
Toets vanaf vol respectievelijk 4 en 8 kWh vóór verliezen; bij 98% in de
winter 3,8 kWh. Geen ontlading op of onder de toepasselijke grens.

## E16-B6-R3 — evenredige reservevrijgave (vanaf 0.2.48)

Deze regel vervangt de vaste seizoensgrens voor eigen verbruik. Geef tijdens
het huidige dure blok alleen het deel van de reserve vrij dat de planner in
een volgend laadblok extra kan aanvullen. Plan beide acties samen. Een lage
prijs of zonverwachting alleen is niet voldoende. Reeds benutte laadruimte
telt niet mee. Bij 10 kWh, 60% reserve en 2 kWh extra aanvulling in de accu is
de grens 40%; bij 4 kWh is dat de fysieke ondergrens van 20%. Dat is geen
leegloopdoel en geeft geen toestemming voor extra teruglevering.

Vanaf 0.2.51 hoeft de prijs niet elk kwartier gelijk te zijn. Volg de
ononderbroken huisvraag vanaf nu, ook als het eerste kwartier maar deels
resteert en de normale reserve pas later wordt bereikt. Toets elk kwartier
tegen hetzelfde concrete laadblok. Stop bij ontbrekende gegevens, een
onderbreking of een kwartier dat de marge na verliezen niet haalt. Tel geen
latere piek over zo'n gat heen mee. Gebruik voor de hercontrole van de
startkosten het laagste betrokken piektarief, ook bij de eerste vrijgave.
Als een laatste kwartier daardoor de startkosten niet meer dekt, behoud dan
het langste aaneengesloten deel vanaf nu dat de toets wel doorstaat.

Vergelijk bij gelijke eindvoorraad de vermeden inkoop met extra netinkoop of
gemiste teruglevering bij echt zonne-overschot. Verwerk verliezen en extra
startkosten één keer. De nettobesparing per geleverde kWh moet ten minste de
bestaande minimumwinst halen. Hercontroleer bij elke herplanning accustand,
tarief en beschikbare laadruimte; vul alleen het gemeten tekort aan. Zonder
uitvoerbaar laadblok blijft de normale reserve voor verdere ontlading gelden.

De ingestelde 60% verhindert op zichzelf geen beveiligde start voor netladen
bij de 10 kWh APX met fysieke grens 20%. Alle overige startvoorwaarden blijven
vereist. Dit is geen vrijgave voor ontladen op een oude accustand. De volledige
kaart vermeldt de blokkade. Verifieer start vanuit stilstand afzonderlijk;
de reserve verlagen is geen oplossing voor ontbrekende starttoestemming.

## E16-B6-R10 — vooruitblik zonder afhankelijkheid van omvormerstatus

Verwijder foutcodesensor inclusief opgeslagen herstelblokkade, status, beide
modusvelden en handmatige DC-invoer. Bestaande waarden uit oude snapshots of
instellingen zijn geen meetbewijs of veto. APX-aansturing expliciet via
battery_apx_control; neem bij migratie de bestaande keuze over (beide oude
vermogens positief = aan, anders alleen vooruitblik). De planner negeert dus
ook een werkelijke foutcode; fysieke beveiliging berust bij omvormer en BMS.

Toon op beide kaarten ook het niet vrijgegeven deel van een gepland venster
als vooruitblik, exact vanaf execute_until tot het einde. Een opdracht heeft
voorrang. Een vooruitblik is nooit de actieve modus of een opdracht aan de ESP.

## E16-B6-R4 — plannen en starten met gelijkblijvende SOC

De laatst beschikbare geldige stand is invoer voor het prijsplan. Een slapende
omvormer hoeft niet eerst een nieuw percentage te melden. R3 blijft gelden
voor het reservebeleid; onderstaande uitzondering betreft alleen de start.

Voor het APX-profiel (10 kWh, minimum 20%, plangrens 60% of 20%, rekenmodel
6 kW) kan de eerste geplande ontlading ook zonder recente verandering starten.
Ga voor dit profiel uit van autonome hardwarestops 20% HOME en 100% GRID en SUN;
deze worden niet afgeleid uit een modusveld. Eis een geldige stand van maximaal
24 uur oud en voldoende ruimte boven de reserve. Een ingestelde isolatiesensor
volgt de strengere eigen route, zonder terugval op deze schatting.

Reken minimaal één meetstap en één extra procentpunt voor stilstand, plus
maximaal verbruik vóór stilstand, tijdens de start (maximaal 900 s) en bij
naloop (300 s). Het extra procentpunt is een aanname, geen gemeten verlies.
Een modusterugmelding bewijst geen fysieke isolatie. Controleer in de praktijk
deze aanname, de vermogensgrenzen, zelfstandige stop en werkelijke naloop.

Een gelijkblijvend percentage vernieuwt geen budget. Stop zonder terugmelding
van een gewijzigde SOC uiterlijk op de oorspronkelijke eindtijd. Een reeds
vrijgegeven proefstart mag bij veroudering, onderbreking of herladen van de
integratie geen tweede start op dezelfde stand opleveren. Herstelde HA-waarden
en de omkeerpauze blijven blokkerend. Vergelijk bij dezelfde
prijspiek koude start, 98→98 en 99→98, en controleer de feitelijke opdracht en
het stopmoment naast de prognose. Geen aanpassing aan het ESP-script.

## E16-B6 — actuele opdracht voor main (Git, geen live-installatie)

De bestaande integratie gebruikt één planner. Vervang de tests voor het oude
optimalisatiemodel (gebonden cycli, deelcycli, bijladen en oude prijsregels).
Behoud de tests voor metingen, kosten, opslag, sensoren en fysieke grenzen.
Controleer zowel vrijgegeven opdrachten als geweigerde starts, niet alleen
het vooruitzicht. Onderstaande oudere planningsregels zijn historisch.

Na een herstart tellen eerder vrijgegeven intervallen mee voor de omkeerpauze
van 300 s, ook bij tussentijds uitzetten of verlopen opdrachten. Herstel geen
starttoestemming. Een onderbroken ontlaadproef vereist opnieuw bewijs van
isolatie na de stop. Een start die de omkeerpauze tegenhoudt verbruikt geen
startpoging: test in beide richtingen dat een toegestane start daarna lukt.
Een uitgevoerde proefstart verbruikt de meting ook voor de andere richting.
(Vervallen in 0.2.60: de eerste publicatie na een herstart is niet langer Accu uit.)

Een succesvolle simulatie bewijst geen tijdige fysieke stop. Controleer vóór
praktijkgebruik de werkelijke vermogensgrenzen, terugmelding, SOC en stopvertraging.
De publicatie op main wijzigt het ESP-script niet.

## E16-B — opdracht 16 december, aanvulling 17 december 2026 (historisch waar ingehaald door R10)

De nieuwe planning vervangt de vorige in de bestaande integratie, niet als
parallelle regelaar. Oudere optimalisatievoorkeuren zijn niet bindend. Toets
veiligheidsgrenzen en bestaande interfaces nog wel. Dit is geen vrijgave.

De omvormer start automatisch. Tijdens stilstand kan de SOC onveranderd oud
blijven. Test een volledige cyclus met dezelfde meettijd, inschakelvertraging,
terugmelding, werkelijke uitschakelvertraging en herstart. Een zichtbaar plan
is geen uitgevoerde opdracht; een herhaald HA-bericht bewijst geen verse SOC.
Een eventuele start bij oude SOC mag geen herhaalde puls of onbegrensde
ontlading veroorzaken. Zonder aangetoonde veilige start blijft dit punt open.

Lokale proef, niet geactiveerd: alleen een eerder waargenomen numerieke wijziging
in dezelfde sessie, met metingen in tijdvolgorde, kan een eenmalige start
onderbouwen. Vereist tevens aantoonbare fysieke isolatie sinds kort na de meting
(melding maximaal 60 s oud), maximale stilstandsverliezen en harde DC-grenzen.
Nul watt, een gewenste modus en een opnieuw gemelde stand zijn geen bewijs.
De proef geeft alleen een opdracht voor eigen verbruik, maximaal zes minuten;
zonder nieuwe stand publiceert de strategiesensor uit, ook zonder herberekening.
Reserveer lokaal 300 s op het opgegeven maximale accuvermogen voor stoppen,
ook bij een onderbroken start. De vroegere 150 s liet in een stresstest bij
6 kW en 180 s uitloop een daling tot 19,5% toe. Bij 240 s marge en 300 s naloop
kwam de simulatie uit op 19%. De 300 s is het bereik van
de proef, geen bewezen hardwaregarantie of vervanging van de omvormergrens.
Nog open: apparaatgrenzen, gekwalificeerde bron en werkelijke afschakeling.

Optionele foutcodesensor per accu (numeriek, 0 = geen fout). Niet-nul, ontbrekend,
hersteld uit opslag of ongeldig blokkeert uitvoering, ook tijdens een wekproef.
Na herstel moet de SOC-waarneming nieuwer zijn dan de overgang naar nul.
Een gelijkblijvende nul is geen bewijs van communicatie of fysieke afschakeling.
Zonder geconfigureerde sensor ontbreekt deze extra blokkade. Geen ESP-wijziging.

Accu: 10 kWh nominaal, 20% ondergrens (2 kWh), 8 kWh bruikbaar vóór
omzettingsverliezen. Geen tweede aftrek van 20%. Testprofielen volgens
E16-B6-R1: fysiek minimum altijd 20%; planningsgrens 60% bij weinig winterzon
of 20% bij vrijwel zelfvoorzienend zomergebruik. ESP-script blijft ongewijzigd.

Max discharge is een vermogensinstelling van 0–100% van 6 kW (50% = 3 kW),
geen ontlaaddiepte of stop-SOC. De grens van 20% resterende lading staat hier
los van. Gebruiker bevestigt: GridFirstDischarePower = 255 betekent geen
extra vermogensbegrenzing door dit register, niet 255%, niet 100% en geen
ontheffing van de grens van 20% resterende capaciteit. Leid hieruit geen
laadvermogen, werkelijk ontlaadvermogen of harde DC-limiet af. De planner
leest geen raw ESP-register; 255 hoort niet in een kW-instelling. Gebruik
voor de prognose de afzonderlijke kW-instelling. Bij 0 kW ontlaadvermogen
mag de planner wel laden maar niet ontladen. Nul op een harde DC-grens
blijft iets anders: zonder aantoonbare maxima geen enkele opdracht.

Scheid de vermogensverwachting van de harde maxima aan accuzijde. De app
moet bij ontbrekende of nulgrenzen het voorstel en de opdracht scheiden:
alleen planning, ook bij herberekening. Verifieer daarnaast dat een ingevuld
profiel echt kan ontladen en dat de energiemarge rekening houdt met meetouderdom,
resolutie en vertraagd stoppen. Meetpieken zijn geen gegarandeerde maxima.

Growatt MOD XH 6000 BP met APX, aangestuurd via ESPHome: onderscheid
opdracht, gemeten vermogen, gewijzigde SOC en bevestiging van uitschakeling.
Speel ook vertraagde SOC (429,7 en 500,2 s) en ontladen zonder procentwijziging
na. Na afbreken of verlopen van een startproef geen tegenopdracht op basis van
alleen SOC. Wacht binnen dezelfde sessie op de stopmarge én een recent gemelde
isolatie die niet vóór de stop begon. Een oude melding na een herverbinding
is geen bewijs. Herstart tijdens de stopfase en de ESP-koppeling blijven
apart te toetsen; dit is geen garantie over de fysieke toestand.

### 17 december 2026 — begrensde verlenging bij laag verbruik (experimenteel)

Alleen een lopende, nog geldige eigenverbruiksopdracht kan op aanvullende meetgegevens langer doorlopen. Geen start op basis van een schatting. Gebruik de ontlaadvermogenssensor (W), cumulatieve bruto ontlaadteller (kWh), bedrijfsstatus en foutcode. De SOC-tijd blijft die van de echte wijziging. Alleen status 1, foutcode 0 en overeenstemmende metingen tellen mee. De extra tijd is maximaal 90 s vooruit per berekening en nooit langer dan een uur na de SOC-wijziging. Valt de terugkoppeling uit, dan levert die geen nieuwe tijd op. Dit is geen fysieke uitschakelbeveiliging.

E16-B2, 17 december (lokale proef). Het vermogen moet hoogstens 25 s oud zijn, de reeks mag geen gat van meer dan 55 s hebben. Een tellerbericht van hoogstens een uur oud kan als beginstand dienen. Na een gat van meer dan 60 s levert een herhaalde gelijke waarde geen nieuwe bevestiging op. Pas een echte stijging kan verstreken verbruik bevestigen. Reken de onbevestigde tijd én 60 s vertraging tegen maximaal vermogen. Een stap bij het verlopen van de opdracht is geen nieuwe starttoestemming.

Voorwaarde voor gebruik: valideer bruto tellerresolutie (hoogstens 0,1 kWh), vertraging (hoogstens 60 s), werkelijke rapportage bij gelijkblijvende waarde en zelfstandige 20%-stop bij eigen verbruik zonder HA. De gesimuleerde 200 W vanaf 50% met alleen wijzigingen en 30 s herberekening gaf bij 50 verschillende tellerstartpunten 24–256 minuten, in 16 gevallen zonder verlenging. Dit is onvoldoende voorspelbaar. Houd de echte SOC-tijd aan, toets ook de gepubliceerde stop na uitval. Geen live vrijgave op basis van simulatie.

### E16-B3 — stoppen is niet uitschakelen (17 december 2026, lokaal)

De gebruiker bevestigt dat de Growatt bij ‘alleen ontladen’ zelfstandig op
20% stopt, ook zonder Home Assistant. Dat voorkomt geen stand-by. Publiceer
bij ontladen voor huis of net op de eerste SOC-melding op of onder de
ingestelde grens expliciet `accu_uit`. Voor dit profiel is dat 20%. Wacht
niet op herplanning, een kwartiergrens of het aflopen van de opdracht. Trek
ook de resterende ontlaadtoestemming van dat plan in. Een oude timer of een
terugverende meting mag niet opnieuw inschakelen. Blokkeer geen nieuw, geldig
laadplan. Bij ongeldige SOC is ontladen evenmin toegestaan.

Alleen bij een expliciet ingestelde modus-terugmelding ‘alleen ontladen’
en het bevestigde profiel (10 kWh, grens 2 kWh, ontlaadlimiet 6 kW) mag
een lopende opdracht met ononderbroken terugkoppeling de zelfstandige stop
benutten bij verlenging. Niet voor export, geen startrecht en geen vervanging
van actuele vermogens-, status- en foutcontrole. De proef uit E16-B2 blijft
de vergelijking zonder deze bevestiging.

Controleer bij ingebruikname de hele keten: SOC → `sensor.battery_strategy`
→ `automation.accu_test_2` → `select.zonnepanelen_mode` op ‘Accu uit’ →
werkelijke uitschakeling. Bij uitval van HA is deze uit-opdracht niet
gegarandeerd. Een gesimuleerde 20%-beveiliging, een uit-opdracht of 0 W is
geen bewijs van fysieke uitschakeling. Geen wijziging aan het ESP-script.

### E16-B4 — plannen vanaf de beschikbare stand (17 december 2026, lokaal)

Gebruik voor de prognose het beschikbare geldige percentage, ook bij een
slapende omvormer. Vraag bij een numerieke wijziging een nieuwe berekening
aan, ook bij een sprong omlaag. Dezelfde stand in een andere schrijfwijze
is geen wijziging. Oud is niet hetzelfde als defect, ontbrekend of uit opslag
hersteld. Gebruik een herhaling niet als nieuwe energie om te ontladen.

De gebruiker bevestigt voor de APX dat ‘Accu laden net’ vanuit uit bij 20%
start en dat de omvormer zelfstandig stopt bij 100%. Alleen bij expliciet
geconfigureerde `battery_grid_cutoff_mode`, passende accugrenzen en ‘Accu uit’
sinds minstens 300 s mag de planner op de beschikbare stand een geplande
netlading starten zonder eerst een percentagewijziging af te wachten. Dit is
geen toestemming om te ontladen. Blijf een geconfigureerde foutmelding toetsen.

Vereis minstens zes minuten aaneengesloten gepland netladen. Tel aansluitende
kwartieren mee, nooit een gat of andere modus. Zonder gewijzigde SOC loopt de
opdracht hoogstens tien minuten vanaf de eerste start en nooit voorbij dit
laadblok. Een herberekening mag de eindtijd niet opschuiven. Hervat een
verlopen proef niet na een herstart op dezelfde stand. Bij 100% of ongeldige
SOC trekt de strategiesensor de laadopdracht in, ook vóór het nieuwe plan.
Controleer apart of de automatisering de opdracht uitvoert en de omvormer
werkelijk stopt. Deze lokale optie staat niet automatisch aan.

## Historische afspraken — 15 december 2026 (ondergeschikt aan E16-B)

Dit is het eisenbestand, geen verklaring over de geïnstalleerde versie. Een
nieuw expliciet besluit van de gebruiker gaat voor. Werk dan óók de eerdere
passages en acceptatievoorbeelden bij en vermeld afwijkingen in code en tests.
Historische paragrafen, werkstatus en oude testuitslagen zijn geen eisen.

- **Tijd:** geen minimumduur voor een actief blok. De wachttijd van 30 minuten
  geldt alleen na werkelijk uitschakelen. Zie ‘Actieve blokken en echte stops’.
- **Prijs:** de ingestelde minimumwinst voor nieuwe energie (bijvoorbeeld
  2 ct/kWh, gelijkheid voldoet) is iets anders dan de prijsband voor bundelen,
  de voorkeur voor eerder huisverbruik of de drempel om van plan te wisselen.
- **Restlading:** automatisch alleen het bewezen restant van de gekoppelde
  lading na het oorspronkelijke huisvenster vrijstellen. Geen algemene vrijgave
  bij een hoge SOC, een lege planning of het einde van het laden.
- **Bijladen:** eerst leegmaken is geen voorwaarde. Toets de nieuwe energie
  afzonderlijk in de werkelijke vrije ruimte. Onderscheid een rendabele
  deellading van de volledige aanvulling die de extra reserve kan vrijgeven.
- **Plankeuze:** vergelijk vandaag ontladen, vannacht bijladen en morgen weer
  ontladen met bewaren tot morgen, over dezelfde horizon. Kies de betere
  geldige reeks volgens de v2-regels voor kosten, eindvoorraad en schakelen.
  Vergelijk uitvoerbare opdrachten, niet alleen de vooruitblik. Benut zo nodig
  de ruimte tot de ingestelde reserve (bijvoorbeeld 60%); dat percentage is
  geen verplicht einddoel ongeacht prijs, vraag, vermogen of voorraadbewijs.

### Bekende verschillen bij controle van bf1e36f (geen live controle)

- `battery_optimizer.py` gebruikt `MIN_BATTERY_BLOCK` nog voor actieve duur,
  ook bij het zoeken naar kandidaten. Dat is niet `MIN_BATTERY_PAUSE`.
  `test_battery_block_timing` en `test_battery_home_remainder` bevatten nog
  verwachtingen die een kort nieuw blok afwijzen.
- `battery_planner.py` gebruikt `PRICE_CONTINUITY_BAND` van 0,015 voor twee
  verschillende beslissingen. Controleer bij aanpassing ook de verwachtingen
  in `test_battery_approved_bundling`. Alleen de bundelgrens verandert.
- Een kort blok toelaten levert op zichzelf geen bewijs van vrijgegeven kWh.
  Toets het voorraadbewijs en de duur apart voordat een lege planning aan één
  van beide wordt toegeschreven.

## Handmatige feedback op een planning

- Per accuplanner zijn er twee knoppen voor planfeedback: `Planning goedkeuren` en `Volgend plan`.
  De laatste hergebruikt de entiteit-ID van de vroegere afkeurknop. Hij doorloopt
  unieke, opnieuw gevalideerde uitvoerbare plannen en begint na het laatste bij
  het eerste. Er wordt geen afwijzing opgeslagen. Zonder ander geldig plan
  blijft een gevalideerd huidig plan actief; accu uit is geen keuze in de reeks.
  Een lopende laadverplichting en alle uitvoeringsregels blijven van toepassing.
- Goedkeuren wijzigt de huidige opdrachten niet, maar geeft de laatst
  goedgekeurde planning voorrang zolang dezelfde resterende accuopdrachten
  opnieuw gevalideerd worden. Een handmatig gekozen alternatief blijft actief
  bij automatische verversing zolang het opnieuw gevalideerd kan worden.
- De beoordeling, het tijdstip en een momentopname van het beoordeelde plan
  met tarieven en prognoses worden lokaal in Home Assistant bewaard, maximaal
  50 beoordelingen per planner. Historische feedback helpt bij het rangschikken
  van vergelijkbare geldige opties; zij wijzigt geen reserve-, winst- of
  cyclusregels. Er gaat geen feedback naar buiten.
- Lokaal getest met HA-doubles voor losse en huishoudplanners. De knoppen zijn
  na installatie nog in Home Assistant te controleren.

## Verversing per kwartier

- V2 gebruikt per accuplanner de normale coordinatorverversing van
  15 minuten. Gewone updates van tarieven, prognoses en metingen starten
  geen extra berekening; de volgende verversing leest de nieuwste waarden.
- Bronuitval en herstel, het bereiken van de ingestelde ondergrens of reserve
  bij ontladen en het bereiken van 100% bij laden mogen direct verversen.
  Opstart en de bestaande snelle bronherstelcontrole blijven beschikbaar.
  Geplande schakeltijden en het verversingsgedrag van andere planners wijzigen
  niet. Offline getest in `test_household_flows`.

## Accuplanner v2

De automatische zoekstap voor huisontlading → aaneengesloten netlading →
huisontlading gebruikt `battery_horizon.optimize_refills`. Voor mogelijke
laadvensters bepaalt hij de hoeveelheid bij de knikpunten van de cumulatieve
vraag voor en na het venster, de beschikbare voorraad en de laadruimte. Geen
vaste percentages of vast avonduur. Dit is een begrensde zoekmethode: de
voorselectie waardeert huishoudelijk gebruik zonder alle schakelbeperkingen.
Alleen de bestaande simulatie van opdrachten en vooruitblik mag een voorstel
goedkeuren. De afzonderlijke routes voor onder meer zon, volledig laden,
handmatige doelen en actieve sessies blijven bestaan. Geen garantie op een
wereldwijd optimum of een tweede al uitgegeven cyclus.

Bij een volledig herleidbare beginvoorraad boven de fysieke reserve telt vóór
die netlading de hoogste geboekte kostprijs plus marge voor huisverbruik,
niet daarbovenop ook een oude sessieprijs. Dit verleent geen vrijstelling van
de winsteis bij onbekende voorraad, teruglevering of nieuw ingekochte energie.

- Alle accuconfiguraties gebruiken v2, zowel met uur- als kwartierprijzen. De
  voormalige moduskeuzes zijn verwijderd. Bestaande opties en opgeslagen
  accustatus hoeven niet te worden gewist of gemigreerd.
- V2 beoordeelt uitvoerbare varianten voor zonneladen, netladen, huisverbruik
  en toegestane teruglevering. Elke variant vertrekt vanuit dezelfde gemeten
  cyclusstatus. De gedeelde regels voor SOC, reserve, overgangsmarge,
  winstgevendheid en een lopende laadverplichting blijven van toepassing.
- Gedeeltelijk netladen wordt over de hele horizon met bekende tarieven
  gezocht, zonder onderscheid tussen dag en nacht. De reserve-, winst- en
  uitvoeringsvoorwaarden hieronder gelden op elk tijdstip.
  Ook een zelfstandig rendabel gedeeltelijk zonneblok mag meedoen.
  Vergelijk kandidaten op de gepubliceerde opdrachten, kosten en
  eindvoorraad bij de gewone én 25% lagere zonneprognose, geplande piek-SOC
  en schakelgedrag. Zonder verplicht laaddoel is een hogere tussentijdse SOC
  geen reden om een goedkoper uitvoerbaar plan af te wijzen. Bij automatische
  selectie mogen kosten en eindvoorraad in geen van beide zonprognoses slechter
  zijn, behalve bij de hieronder begrensde voorraadverrekeningen. De besparing
  moet na schakelkosten de toepasselijke keuzedrempel overschrijden.
  Laadverplichtingen en een opnieuw geldig bevonden handkeuze blijven gelden.
  De lagere prognose is geen garantie bij live weer.
- Uitzondering voor twee zuivere huisontladingen uit aantoonbaar gemeten
  netinkoop: minder eindvoorraad mag als de besparing dat rechtvaardigt.
  De planner telt per zonprognose de FIFO-inkoopwaarde van het werkelijk
  gesimuleerde verbruik bij de netkosten. Geen van beide uitkomsten mag
  verslechteren. Gemiddeld moet na € 0,01 per extra schakeling meer dan
  € 0,01 voordeel overblijven. Bij onvoldoende verschil blijft de bestaande
  keuze staan. Dit geldt ook voor herbeoordeling door de achtergrondzoeker.
  De ingestelde winstmarge, reserve, beschermde begin- en eindpartijen en
  handkeuze blijven gelden. Lokaal getoetst; live werking nog te bevestigen.
- Bij een al gepubliceerd, nog niet gestart automatisch laadblok vergelijkt
  de achtergrondzoeker ook volledig bijladen vanaf de gemeten voorraad,
  zonder voorafgaand ontladen. Bij publicatie wordt het voorstel opnieuw
  getoetst aan de actuele laadruimte, tijden en tarieven. Een geldige
  handkeuze of goedkeuring en een lopende laadverplichting blijven gelden.
  Uitzondering op de vergelijking van eindvoorraden tussen laadplannen:
  als de volledige lading minder ongebruikte nieuwe netinkoop overlaat, mag
  alleen dat verschil worden verrekend, tegen de hoogste bekende
  inkoopprijs (minimaal nul). De behouden beginvoorraad mag niet afnemen.
  Na verrekening gelden de kosten- en besparingseisen in beide zonprognoses.
  De vergelijking met wachten zonder netinkoop verandert niet.
  Als door afronding tijdens het laden maximaal 1% van de bruikbare
  capaciteit minder past, kort de planner het blok in. Is de kostprijs
  van de gemeten voorraad onbekend, dan mag hij bij deze correctie
  die voorraad apart beschermen en alleen de
  resterende inkoop tegen de ongewijzigde winsteis inplannen.
- V2 kan huisontlading op de lopende dag combineren met één aaneengesloten
  netlaadblok in de volgende nacht. De laadduur volgt uit de resterende voorraad
  na de uitvoerbare ontlaadcommando's. Netladen wordt pas toegelaten als het
  blok de accu volledig vult, of aan de voorwaarden voor deelinkoop hieronder voldoet.
  In beide gevallen moet het daaropvolgende prijs- en verbruiksprofiel
  de inkoop volgens de toepasselijke winst- en voorraadregels rechtvaardigen.
  De volgende ontlaadfase blijft een vooruitblik tot de nieuwe cyclus begint.
- Vergelijk wachten met vandaag ontladen, 's nachts bijladen en morgen
  opnieuw ontladen. Bereken de laadruimte na de uitvoerbare ontlading.
  Een duurdere partij die pas morgen rendabel is mag blijven staan terwijl
  een aantoonbaar gemeten, rendabele partij vandaag het huis voedt. Toets
  ook kortere laadblokken als de volledige navulling niet past. De ingestelde
  reserve (bijvoorbeeld 60%) is een ondergrens, geen verplicht doel.
- Zonder uitvoerbare, rendabele volledige herlading geldt in beginsel de
  ingestelde ontlaadreserve (nu 60%). Respecteer een al toegekende volledige
  ontlaadcyclus en de specifieke uitzonderingen voor huisverbruik (zie § 4).
  Een aaneengesloten netlaadblok mag gedeeltelijk bijladen, ook als de gemeten SOC
  onder de reserve ligt. Alleen het netdeel dat de reserve daadwerkelijk aanvult
  is vrijgesteld van de winsttoets. Boven de reserve mag maximaal 0,5 kWh
  netinkoop ongebruikt overblijven, zowel in de normale prognose als met 25%
  minder zon. De kosten van die rest tellen volledig mee. Het gebruikte deel
  moet de ingestelde marge halen; zonder rendabel deel komt er geen blok.
  Bij aanvulling vanuit een SOC onder de reserve toetst de planner naast het
  vraaggestuurde voorstel ook een aaneengesloten verlenging langs bekende
  tariefgrenzen, zonder vast einduur.
  Zonder de kosten van reserveaanvulling moet
  de variant goedkoper zijn dan wachten zonder netinkoop en minstens dezelfde
  eindvoorraad behouden, ook met 25% minder zon. Het werkelijke vergelijkingsbedrag
  tussen goedgekeurde laadblokken bevat de kosten van reserveaanvulling wel.
  Uitzondering bij een gedeeltelijke nachtlading na huisverbruik van
  aantoonbaar ingekochte energie: eindigen onder de voorraad bij wachten mag als de volledige
  verbruikte beginvoorraad tegen FIFO-inkoopprijs wordt meegerekend. Ongebruikte
  netinkoop compenseert geen verbruikte beginvoorraad. Alleen huisontlading
  en netladen komen hiervoor in aanmerking. Beide zonprognoses moeten goedkoper
  zijn dan wachten en niet duurder dan het concurrerende plan. De gemiddelde
  besparing na schakelkosten moet meer dan één cent bedragen. De fysieke
  reserve, marge per kWh en bescherming van onbekende voorraad blijven gelden.
  De planner toetst ook een laadduur op basis
  van de verwachte voorraad ná de uitvoerbare ontlading vóór het laadblok.
  Van die voorraad telt alleen het vrij beschikbare deel eerst mee bij de
  toets op rendabel gebruik en de maximale ongebruikte rest. Voorraad die
  de planner boven de fysieke reserve moet laten staan om de eindvoorraad
  van het plan zonder netinkoop te behouden, dekt niet óók de vraag voor
  de nieuwe lading. Alleen het aanvullen van de fysieke reserve mag buiten
  de winsttoets blijven. Dit geldt ook zonder voorafgaande ontlading.
  De planner toetst daarnaast
  combinaties van verschillende niveaus van avondontlading en nachtinkoop.
  Die voorstellen hebben geen aparte grens op 90%: de gewone maximale
  acculading, reserve en winsttoets blijven gelden.
  In de vooruitblik wordt huisontlading vóór het eerste nachtelijke netlaadblok
  alleen ingepland als het vermeden kwartiertarief hoger is dan het gewogen
  gemiddelde inkooptarief van dat blok en de ingestelde marge haalt. De dure
  afname ná het laden is geen reden om goedkoop huisverbruik ervóór uit de accu
  te voeden. Een volledige navulling kan dan vanuit een hogere voorraad korter duren.
  Een gepland blok wordt bij iedere verversing opnieuw getoetst. Verstreken
  tijd telt niet mee en bestaande geldige opdrachten worden niet overgeslagen.
  Zo nodig probeert de planner minder vroeg te
  ontladen om de extra voorraad van het wachtplan te behouden. Buiten de
  expliciete FIFO-uitzonderingen krijgt extra voorraad geen geldwaarde in de
  vergelijking. Deelinkoop geeft de reserve niet vrij. Bij herberekening wordt de
  resterende inkoop opnieuw getoetst; een afgekeurd restant wordt niet uitgevoerd.
- Voor nachtelijk netladen gevolgd door zonneladen probeert v2 eerst een kort,
  aaneengesloten netlaadblok dat alleen het verwachte tekort aanvult. Het plan
  moet aantoonbaar vol raken vóór ontladen en de bestaande reserve- en winsttoets
  halen. Als de rekentijd opraakt zonder geldig actief plan, mag v2 nog één
  zonnevariant zonder netinkoop proberen. Ook die variant moet alle gewone
  uitvoeringscontroles doorstaan.
- Per zoekronde probeert v2 normaal maximaal 12 kandidaten met een budget van
  250 ms. Bij `Volgend plan` of het opnieuw zoeken naar een geselecteerd of
  goedgekeurd plan geldt maximaal 24 kandidaten en 500 ms per zoekronde.
  Bij `Volgend plan` wordt de laatst gepubliceerde bronvariant eerst opnieuw
  doorgerekend buiten dit zoekbudget. Bij een time-out zonder geldig alternatief
  blijft die alleen staan als de huidige fase de variant toelaat, alle controles
  slagen en de uitvoerbare commando's vanaf nu gelijk zijn. Oude tijdvensters
  worden niet opnieuw gepubliceerd.
  Een kandidaat die al in behandeling is, mag worden afgemaakt. Het budget
  geldt niet voor de volledige update; de totale duur wordt op debugniveau
  gelogd. De verversingsfrequentie en publicatievoorwaarden veranderen niet.
- Bij overschrijding van het rekenbudget behoudt v2 het beste plan dat al
  gevalideerd is. Zonder geldig plan volgen geen nieuwe laad- of
  ontlaadopdrachten. De kaart en Battery Strategy-attributen tonen de reden.
  Een terugvalplan met alleen `Accu uit` zonder eerder geldig actief plan is
  geen gevalideerd achtergrondvoorstel en vraagt geen extra verversing aan.
- Zou een time-out een lopend ontlaadblok voor het huis onderbreken, dan mag v2
  één keer het restant tot de oorspronkelijke eindtijd opnieuw toetsen. Behoud
  het alleen als het vanaf nu ononderbroken uitvoerbaar is met actuele tarieven
  en de geldende reserve. Start, verleng of hervat hiermee geen ander blok.
- De automatische herberekening zoekt op de achtergrond met een budget van
  60 seconden, gecontroleerd tussen kandidaten. De uitvoering wacht niet op
  die zoekslag. Het nog niet verstreken deel van de laatst gepubliceerde
  opdrachten is het uitgangspunt, ook als het bronrecept die
  opdrachten niet meer kan genereren. Toets de oorspronkelijke eindtijden en
  modi opnieuw met actuele SOC, vermogen, tarieven, reserve en blokpauzes.
  Een achtergrondvoorstel mag een geldig restant alleen vervangen als de
  uitvoerbare opdrachten in beide zonprognoses aan dezelfde v2-vergelijking
  voldoen, inclusief de begrensde uitzonderingen voor verbruikte beginvoorraad.
  Niet-gepubliceerde prognoseblokken tellen niet mee bij die vergelijking.
  Zonneladen vereist opnieuw bewijs van rendabiliteit uit de bronvariant;
  alleen voldoende zonneoverschot is geen bewijs. Een voltooiingsuitzondering
  voor teruglevering blijft beperkt tot de bestaande regels voor een gebonden
  cyclus. Bij een timeout mag een al bewezen verbetering alsnog ter actuele
  herbeoordeling worden voorgesteld; anders blijft het geldige plan staan.
  Bij ontbrekende SOC of verbruiksprognose vervalt de achtergrondzoekslag.

## Actieve blokken en echte stops

- Besluit 13 december: geen minimale actieve blokduur voor laden of ontladen,
  ook niet voor een nieuw blok, een ingekort restant of een voortzetting.
  Weer korte blokken niet indirect via een minimumaantal tariefvakken, een
  uit tijd berekende kWh-grens, de zoekruimte, validatie of publicatie.
  De opdracht moet wel positieve, fysiek uitvoerbare energie hebben en aan
  de toepasselijke prijs-, reserve-, voorraad- en vermogensregels voldoen.
- Laden en ontladen mogen direct op elkaar aansluiten, in beide richtingen.
  Een tariefgrens, herberekening of aansluitende wissel is geen stop. Na een
  echte overgang naar uit moet de accu minstens 30 minuten uit blijven.
  Meet vanaf de werkelijke stop, niet opnieuw vanaf elke herberekening.
- Acceptatie bij uur- én kwartierprijzen: een verder geldig nieuw blok van
  1,2 kWh bij 3 kW van 14:45 tot 15:09 blijft staan (24 minuten). Test ook
  een kort restant, beide directe wissels en een echte stop: na 29 minuten
  nog niet starten, na 30 wel als de overige eisen kloppen. Controleer de
  gepubliceerde opdrachten op de grens, bij de volgende verversing en na
  herstart. Een wissel is geen reden om tussen richtingen te gaan pendelen.

## Restlading na het oorspronkelijke venster voor huisontlading

- Automatische vrijgave begint pas bij het einde van het oorspronkelijke,
  aan deze lading gekoppelde huisvenster. Bij laden tot 05:00 en een venster
  17:00–20:00 dus vanaf 20:00, ook als de planner het later inkort of schrapt.
  Geef bij een bekend positief tarief liefst aansluitend aan het huis af.
  Alleen voor het bewezen restant vervalt de winsttoets; geen vrijstelling
  voor export, nieuwe inkoop of vrijgave van de reserve.
- Alleen het aantoonbaar resterende deel van de gemeten lading komt vrij. Neem
  bij aanvang de bovengrens van de SOC-meting, bij latere metingen de ondergrens,
  in kWh volgens capaciteit en meetstap. Bij een accu van 10 kWh en hele procenten
  bewijst 80→81% op zichzelf geen bruikbare toename. Tel opeenvolgende kleine
  stappen over hetzelfde laadblok samen, maar tel een eerder bereikt peil niet
  opnieuw. Gebruik uitsluitend een expliciet door de bron opgegeven meetstap
  (`step` in procentpunten). Decimalen en weergaveprecisie zijn geen meetstap:
  80,5→81,5% op 10 kWh met een opgegeven stap van 0,5 procentpunt bewijst
  slechts 0,05 kWh. Ontbreekt de stap of een betrouwbaar tijdstip, dan geen
  vrijgave. Bewaar bij meetuitval de oorspronkelijke koppeling en het eerder
  bewezen saldo apart van de laatste publicatietijd, ook bij een korte herstart.
  Hervat pas met een nieuw betrouwbaar rapport. Boek wel verbruik maar geen
  nieuwe winstvrijstelling over het meetgat. Bij één doorlopend laadcommando
  blijft eerder bewezen voorraad behouden, verminderd met gemeten afname en
  begrensd door de hoogste reserve tijdens de onderbreking. Het eerder bereikte
  laadniveau blijft meetellen, ongebruikte laadruimte niet. Zonder betrouwbare beginmeting
  begint de opbouw pas bij de eerste geldige meting binnen hetzelfde laadblok.
  Herstelde sensorwaarden en oude ontvangstbewijzen zonder deze
  garanties tellen niet mee. Een opdracht of prognose is geen meetbewijs.
- Het aanvullen van de geldende reserve levert geen vrij te geven kWh op. Breng
  verbruik en een verhoging van de reserve in mindering. Latere ongebonden lading
  of verlaging van de reserve herstelt geen eerder verbruikte of gereserveerde kWh.
- Een meting op of na het oorspronkelijke einde is vereist. Een herberekening of
  herstart met hetzelfde sensorrapport mag geen verstreken ontlaadopdracht opnieuw
  uitgeven. Reken bij een nieuw rapport ook het verstreken deel van de uitgegeven
  vrijgave af; een ongewijzigd afgerond percentage is geen nieuw budget.
- Begrens de totale **opdrachtduur** tot de kleinste van de resterende vrijgave
  en de aantoonbare ruimte boven de geldende reserve, gedeeld door het ingestelde
  maximale ontlaadvermogen. Tel alle deelvensters en al verstreken opdrachten mee,
  ook na herplanning of herstart. Bij 0,5 kWh en 3 kW is dat in totaal tien minuten,
  ook als de verwachte huislast 1 kW is. De strategiesensor publiceert de overgang
  naar uit op de venstergrens, zonder op de volgende herberekening te wachten.
  Een korte verlenging en een kort nieuw blok zijn beide toegestaan. De grens
  op basis van het vrijgegeven saldo geldt niet voor zelfstandig rendabele
  ontlading uit andere daarvoor beschikbare energie.
- Een onafhankelijk, opnieuw rendabel bevonden laadblok hoeft niet op uitputting
  van die rest te wachten. Een toekomstige lading in de opdrachten of de
  vooruitblik mag eerdere vrijgave voor huisverbruik niet wissen. Bij de start
  van het laden vervalt de vrijstelling in die simulatie: de nieuwe inkoop moet
  zelfstandig de winstdrempel halen. Gebruik de vrijstelling niet om stroom
  daarna tegen een gelijk of hoger gemiddeld tarief terug te kopen in het
  eerste netlaadblok. Onderbreek een nog actief blok niet om
  afwisselend te laden en te ontladen. Offline gecontroleerd met `test_battery_window_bounds`;
  geen livecontrole in Home Assistant.

## Losse restlading en onafhankelijk bijladen

- Zonder gekoppeld huisvenster vervalt de winsttoets niet automatisch. Met
  ‘Restlading vrijgeven voor huisverbruik’ kan de gebruiker één herkenbare,
  gemeten partij boven de reserve bij stilstand vrijgeven. Weiger bij een
  open venster, onduidelijke herkomst of verouderde meting. Een conservatieve
  boekprijs bewijst de herkomst niet, ook niet na bijladen en een herstart.
  Oudere momentopnamen zonder herkomstversie onderscheiden een geschatte prijs
  niet van een gemeten aankoop. Die oude partijen blijven daarom uitgesloten
  van handmatige vrijgave. Rendabel bijladen blijft mogelijk; nieuwe gemeten
  aankopen worden afzonderlijk bijgehouden.
- De vrijgave geldt alleen voor huisverbruik uit die partij. Zij wijzigt geen
  boekprijs, exportmarge of reserve en gaat niet over op latere aankopen.
  Een verstreken ontlaadopdracht mag niet opnieuw worden vrijgegeven op grond
  van dezelfde toestemming.
- Toets rendabel bijladen ook zonder vrijgave of voorafgaande ontlading. Houd
  de oude voorraad dan apart, ook als zij uit meerdere partijen bestaat. Toets
  huisverbruik uit de nieuwe inkoop aan de eigen prijs plus minimumwinst, ook
  bij herplanning tijdens het laden. Voorbeeld: bij € 0,32 inkoop en € 0,02
  minimumwinst voldoet € 0,35 voor het huis, ook met 0,1 kWh van € 0,40 eronder.
- Regressieproef: herhaal de controle vóór de start met dezelfde invoer en
  daarna elke vijf minuten tot na het laden. Dit is geen voorgeschreven
  verversingsinterval. Boek geplande inkoop niet als gemeten voorraad.
  Toets bij doorladen alleen de meeropbrengst van de resterende inkoop, zonder
  de opbrengst van een al geladen restje mee te tellen. Pas bij afgeronde
  metingen zo nodig de latere huisontlading aan de beschikbare energie aan.
  Vervalt de marge, dan mag ook een eerder gekozen aankoop niet doorgaan.
- Na het netladen kan tijdens het wachten of ontladen de vraag toenemen.
  Past het enige resterende huisblok van deze bijlading niet meer boven de
  beschermde voorraad, toets dan hetzelfde blok tot het berekende moment
  van uitputting. Behoud begintijd, oude voorraad, inkoopbasis en reserve.
  Controleer opnieuw tarieven, winst en eventuele rust na een echte stop,
  zonder minimale actieve duur. Dit is geen vrijstelling voor export, stand-by of een
  reeks blokken die van een nieuwe lading afhangen.
- Offline gecontroleerd met `test_battery_home_remainder` en
  `test_household_flows`. Nog niet live gecontroleerd in Home Assistant.

## Ontladen na een afgelopen netlaadblok

- Na afloop van een daadwerkelijk gestart netlaadblok mag v2 de energie boven
  de geldende reserve gebruiken voor ontlading, zonder aparte SOC-ondergrens.
  Dit beëindigt geen nog lopend blok. Het volle laaddoel blijft 100%.
- Vergelijk ontladen zonder verdere inkoop met een aaneengesloten verlenging
  tot vol. Een gedeeltelijke cyclus geeft geen toestemming om de accureserve
  te gebruiken. De minimumwinst en de regels voor nieuwe laadblokken blijven
  gelden. Offline afgedekt in `test_battery_bound_cycle_integration` met
  uur- en kwartierprijzen; nog niet live gecontroleerd.
- Onthoud het einde van een gestarte netlaadcyclus ook als de herberekening
  geen geldig actief blok heeft en ‘accu uit’ publiceert. Ontbreekt de oude
  eindtijd, gebruik dan het moment van het nieuwe uit-commando en tel daar
  30 minuten rust vanaf. Bewaar eindtijd en rust over een herstart heen, zodat
  de planner aanwezige energie ook na een herstart kan toetsen op ontladen.
- Bereken de eindtijd van een lopende, onbegrensde netlading vanaf 80% opnieuw
  bij een bruikbare SOC-stijging over een aaneengesloten laadinterval. Gebruik
  dan het waargenomen gemiddelde laadvermogen (nooit boven het ingestelde
  maximum). Combineer bij frequente herberekeningen aansluitende metingen
  tot minstens vijf minuten; neem geen eerdere meting over na onderbreking.
  Een eenmaal gestopt blok wordt niet achteraf als doorlopend gezien.
- Vergelijk bij vrije ruimte boven de reserve ook volledig bijladen vanaf de
  gemeten accustand zonder eerst te ontladen. Vergelijk met wachten en kortere
  blokken op financieel resultaat bij behoud van de eindvoorraad. Het bereiken
  van 100% geeft geen toestemming om beschermde beginvoorraad te verhandelen.
  De reserve, minimale winst en overige uitvoeringsregels blijven gelden.
- Als een lopend, gedeeltelijk nachtelijk netlaadblok achterblijft en het oude
  plan niet meer valideert, bereken de ontlading opnieuw vanuit gemeten SOC.
  Toets ook aansluitende verlengingen binnen het nachtvenster. Verleng alleen
  met bekende tarieven en voldoende rendabel eigen verbruik boven de reserve,
  onder dezelfde fysieke limieten en winsttoetsen als het oorspronkelijke blok.
  Een passend deelblok mag doorlopen; 100% is geen verplicht eindpunt als de
  extra lading niet verantwoord kan worden benut.
- Als de zoeklimiet al verstreken is, mag één voortzettingskandidaat voor het
  lopende blok nog aan de normale uitvoerbaarheids- en tariefcontroles worden
  getoetst. Neem geen oud commando blind over en start hiermee geen nieuw blok.

## Huisontlading tussen reserve en minimum vóór een volledige zonnelaadfase

- Tussen de ingestelde hogere reserve (nu 60%) en het fysieke planningsminimum
  (nu 20%) mag ontlading voor het huis zonder de ingestelde extra minimumwinst.
  Bij bekende inkoopkosten moet de vermeden netprijs minstens die kosten dekken.
  Boven de hogere reserve, voor netexport en voor nieuwe netinkoop geldt deze
  uitzondering niet.
- Kies deze uitzondering alleen als de uitvoeringsprognose eerst het minimum
  bereikt en de accu daarna uitsluitend op zon tot 100% kan laden. Herbereken
  daarvoor de onverkorte zonnevensters. Bewijs dit opnieuw bij
  een nieuwe prognose of na herstel; gedeeltelijke zonlading op zichzelf is geen
  toestemming om de hogere reserve los te laten. Als de prijsselectie slechts
  een deel kiest, toets ook aaneengesloten volledige zonneblokken met dezelfde
  uitvoeringssimulatie; combineer geen blokken over een onderbreking.
- Voer de vaste regressies zonder Home Assistant uit met
  `PYTHONPATH=tests python -m unittest test_battery_complete_cycle_policy -q`.
  Hergebruik de fixture `solar_reserve_cycle` voor wijzigingen aan tarieven,
  voorspeld overschot en gemeten SOC. De gedeelde uitvoerder
  toetst de energie uit de geplande opdrachten, niet alleen de gekozen modus.

## Hoofdsetup en onbewerkte accuprognoses

- Een toegevoegde accu doet altijd mee; de vroegere aan/uit-instelling telt
  niet meer mee. Gebruik de zonne- en verbruiksprognoses zonder extra
  veiligheidsmarges en kort zonnevensters niet meer in. Negeer opgeslagen
  waarden van deze drie instellingen. SOC-reserves, fysieke limieten en
  winstvoorwaarden blijven van toepassing.
- Stel het contractinterval (uur of kwartier) één keer in bij de hoofdsetup.
  Gebruik de gekozen weerentiteit voor buitentemperatuur. Zonneprognose is een
  apart apparaat, net als de accu en het prijsblok. Geen zonnevelden of
  bronkeuze in de huishoudconfiguratie. Migreer bestaande instellingen met
  behoud van sensoridentiteiten, leerhistorie en de eerder gekozen bron.
  - Kies op het apparaat 1–8 dakvlakken. Vul per vlak het aantal panelen en Wp
    per paneel in. Leg bij de velden uit: helling vanaf horizontaal (0° plat,
    90° verticaal) en kijkrichting (0° noord, 90° oost, 180° zuid, 270° west).
    Geef zo nodig de gezamenlijke omvormergrens in W op (0 = geen grens).
    Kies één doorlopende productieteller van alle vlakken in Wh of kWh met
    `state_class` `total` of `total_increasing`. De naam of het entiteits-ID
    moet zonneproductie herkenbaar maken (bijvoorbeeld PV of zonneopbrengst).
    Sluit onder meer dagtellers, netteruglevering en verbruik uit. Gebruik de
    toename per uur voor de correctie en dezelfde teller voor de grafiek.
    Een bestaande configuratie met alleen een dagteller blijft werken totdat
    de gebruiker een totaalteller kiest. Bij beide heeft de totaalteller voorrang.
  - Vraag totaal zelf gebruikte energie één keer in de hoofdinstellingen.
    Gebruik deze meter voor zowel de verbruiksprognose als de planners.
    Sla naam en opties tegelijk op en herlaad alleen de integratie.
  - Het apparaat vraagt per vlak instraling, temperatuur en bewolking op bij
    [Open-Meteo](https://open-meteo.com/). Alleen de HA-coördinaten afgerond op
    twee decimalen, helling en richting en de opvraagparameters gaan naar buiten.
    De berekening levert W nu en kwartieren in kWh voor vandaag, morgen en
    overmorgen plus het resterende deel van vandaag. Dagtotaal is een actuele
    prognose voor de hele dag, niet de gemeten productie.
  - Kies per accu naast de verbruiksprognose het zonneapparaat op naam of de
    Solcast-sensor van vandaag. De sensor voor morgen is optioneel en
    moet na een eerdere keuze gewist kunnen worden. Bij een verdwenen gekozen apparaat wacht de
    accu op een expliciete nieuwe keuze. Een geldig Solcast-
    dagtotaal (`estimate`) kan de planner zoals voorheen over de dag verdelen.
    Een eerder gekoppeld en nu
    verweesd accuarchief zonder zonnebron blijft na bevestiging herstelbaar.
    Stel de bron in bij de eerstvolgende configuratiewijziging.
    Bij ontbrekende of te oude weerdata (3 uur) wacht de accu;
    nooit optellen, stilzwijgend overschakelen of ontbrekende productie nul maken.
    De economische regels en reserves veranderen niet.
  - Leren start na inschakelen met factor 1, zonder terugwerkende reconstructie.
    Vergelijk de vooraf vastgelegde verwachting van het volgende uur met de
    meterstandverschillen. Recente metingen, bewolking, lokaal uur en maand
    tellen mee. De laatste afwijking werkt tijdelijk door op dezelfde dag.
    Begrens het basisvermogen eerst op de omvormergrens, pas daarop de
    geleerde factor toe en begrens de uitkomst opnieuw.
    De lokale historie hoort bij de installatie en meetbron. Verwijder gegevens
    ouder dan 120 dagen vóór de voorspelling, ook na herstel en bij weeruitval.
    Het kwaliteitssignaal is een indicatie, geen kans of planningsmarge.
  - Geef de toevoegknop een eigen tekst en toon op het zonneapparaat
    geen externe vergelijkingssensoren of vergelijkingsattributen meer.
    Behoud de eigen gemiddelde absolute fout (MAE, kWh; lager is beter).
    Vanaf :45 wordt het volgende uur vastgelegd, vanaf 23:45 ook morgen.
    Bij de controle om :00:15 mag de tijdstempel van de meterstand maximaal
    60 seconden afwijken van het hele uur (:00:00). Gebruik geen standen
    zonder tijdstempel, onderbrekingen of tellerresets.
    De berekening en bronkeuze zijn lokaal getest. Nauwkeurigheid op een echte
    installatie en werking in een draaiende HA vereisen praktijkcontrole.

- De verbruiksprognose en overzichtssensoren staan op Smart Energy Planner,
  ook zonder accu. Een accu wordt apart toegevoegd en behoudt een eigen
  apparaat, sensoren en bediening. De prognosemeter overschrijft de accumeter
  niet. Bij één Smart Energy Planner zonder bestaande hoofdprognose kan de
  eerste passende losse verbruiksplanner verhuizen met behoud van entiteits-ID
  en leerhistorie. Andere losse verbruiksplanners blijven intact.

## Historisch: instelbare tijdsmarge bij zonne-overschot (vervallen)

- Kort elke aaneengesloten voorspelde periode met netto zonne-overschot aan
  beide kanten met dezelfde instelbare tijd in. Standaard is 0 minuten; bij
  30 minuten wordt 10:00–15:00 bijvoorbeeld 10:30–14:30. Als het venster te
  kort is voor beide marges, blijft er geen zonnelaadvenster over.
- Gebruik uitsluitend het resterende venster voor zonne-only laden en de
  bijbehorende voltoets. Een net- of gemengde laadopdracht binnen de marge
  blijft mogelijk als die daadwerkelijk netto stroom inkoopt en aan de
  bestaande regels voor winst en volledig laden voldoet. De onderliggende
  zonne- en huisprognose blijven ongewijzigd. Ontbrekende verstreken
  huisprognoses gelden niet als bewijs van eerder overschot.
- Aan de achterrand mag de accu op een werkelijk huistekort reageren als
  voorraad, reserve, lopende laadverplichtingen en bestaande winstregels dat
  toelaten. Deze stand-by heeft een apart reservebudget, loopt niet steeds
  verder door bij een verversing met gelijke SOC en telt in de prognose niet
  als ontlading, winst of nieuwe fase. Deze instelling geeft geen extra recht
  op netexport en wijzigt de minimumwinst niet. Offline getest; niet op Home
  Assistant geïnstalleerd.

## Actuele uitzondering: rendabel gedeeltelijk of volledig zonneladen boven reserve

De gebruiker staat een nieuwe **uitsluitend zonne-laadfase** toe terwijl de
ontlaadfase nog niet klaar is en de gemeten bruikbare energie boven de bestaande
vastgelegde reserve ligt. Dit vervangt alleen het eerdere absolute verbod op
zonneherladen in deze situatie. Voor netladen gelden de eigen v2-voorwaarden.

- De begrensde optimizer moet een rendabele uitsluitend-zonkandidaat vroeg
  toetsen, ook in een ontlaadcyclus vlak boven reserve. Een latere time-out
  mag dit uitvoerbare plan niet vervangen door inactiviteit. Toets de werkelijk
  gepubliceerde opdrachten: voorspelde afzet of een laadvoorstel alleen is geen
  bewijs. Forceer geen ontlading om ruimte te creëren; wijzig de rangschikking
  van geldige alternatieven hiervoor niet.
- Lokale reconstructie 11 december (`tests/test_battery_dec11_partial_pv.py`;
  geen opname van de live kwartierprijzen): accu 10 kWh, SOC 61%, reserve 60%,
  3,9 kWh ruimte, 3,1 kWh overschot van 12:00–14:00 en vóór 15:00 geen tekort.
  Normaal én met deadline na de eerste simulatie: alleen zonneladen tot 92%,
  stilstand tot 15:00, daarna 3,2 kWh voor het huis tot 16:36 en terug naar
  60%. Bij €0,060/kWh teruglevering en €0,450/kWh vermeden inkoop: €0,186
  gemiste teruglevering, €1,440 vermeden inkoop, €1,254 voordeel t.o.v. niets
  doen. Daarvan komt €1,209 van nieuwe zon; €0,045 van bestaande voorraad.
  Bij €0,080/kWh vereiste marge is €0,139 afzet onvoldoende en €0,140 genoeg.
  Geconcentreerd in één uur reproduceert dezelfde 3,1 kWh op `d8cbec7` met
  één zoekproef `no_battery_action_timeout`: alleen `accu_uit` en €0,000 voordeel.
  Met de vroege kandidaat accepteert de 3 kW omvormer 3,0 kWh; 3,1 kWh naar
  de woning vanaf 15:00 tot 16:33. €1,395 vermeden inkoop min €0,180 gemiste
  teruglevering = €1,215, waarvan €1,170 uit nieuwe zon.
  Zonder overschot, bekende rendabele afzet of afzet boven de bestaande vrije
  voorraad blijft de gedeeltelijke zonneopdracht uit.
  Bij wisselende teruglevertarieven tellen alleen de werkelijk laadbare kWh
  per tarief mee: twee gelijke hoeveelheden à €0,01 en €0,19 geven €0,10/kWh
  kostprijs. Huis en export moeten elk de vereiste marge halen; onbekende
  tarieven bewijzen geen marge. Bij een verversing tijdens het laden wordt het
  resterende zonnevenster opnieuw getoetst met de gemeten SOC. Na de zonnelading
  gelden de oorspronkelijke reserve en de historische zonnekostprijs ook voor
  een ander ontlaadvenster of recept, na stilstand en na een herstart. Een andere
  eindtijd bewijst geen marge. Deze kosten horen niet in de netinkooplots.
  Bij intrekken/vervangen van opdrachten (ook bij ontbrekende SOC of vraag)
  wordt het oude zonnevenster direct op de publicatietijd afgekapt en duurzaam
  opgeslagen. Alleen verstreken tijdvakken zijn bewijs, gesplitst op werkelijke
  tariefgrenzen. Zonder tussenmeting is de opbrengstverdeling onbekend: waardeer
  de hele gemeten toename tegen het hoogste mogelijke verstreken tarief, ook als
  de toename de prognose overschrijdt. Alleen afzonderlijk gemeten hoeveelheden
  mogen worden gemiddeld. Bij €0,19/€0,01 en 1,55 kWh zonder tussenmeting is
  €0,20 huisafzet onvoldoende; €0,27 is precies genoeg. Reserve blijft 60%.
  Zonder uitvoerbare, rendabele afzet geen behoud bij de deadline.
  Deze gerichte replays zijn lokaal geslaagd; de brede regressiesuite is niet
  groen en dit is geen vrijgave voor installatie.
- De gekozen zonnevensters mogen de resterende ruimte gedeeltelijk vullen,
  begrensd door voorspeld overschot, vensterduur en laadvermogen. Vol worden is
  geen voorwaarde voor zelfstandig rendabele NIEUWE zonne-energie. Deze actuele
  afspraak vervangt oudere eisen en regressies die volledig zonneladen eisten;
  gedeeltelijk netladen moet afzonderlijk aan de v2-voorwaarden voldoen.
- Nieuwe zonne-energie moet zelfstandig de minimumwinst boven de gemiste
  terugleveropbrengst halen. Latere rendabele huisvraag en toegestane export
  worden eerst aan bestaande vrij inzetbare voorraad toegerekend: dezelfde
  afzet of hetzelfde ontlaadvermogen mag niet beide financieren. De toets gebruikt
  bekende tarieven, uitvoerbare afzet, gedeeld ontlaadvermogen en de vastgelegde
  reserve; een geïsoleerde dure piek is onvoldoende. Export telt alleen mee waar
  uitvoering die toestaat, niet vlak vóór een andere laadfase. Een later fragment van
  dezelfde zonneperiode sluit de avondvraag niet voortijdig uit.
- Historische inkooplots, broninformatie en gerealiseerde margeschuld blijven
  ongewijzigd. De bestaande aanschafprijs-plus-minimumwinsttoets voor huisvraag
  en alle export-/reservebeperkingen blijven gelden. De uitzondering geeft geen
  toestemming om goedkope vroege huisvraag voor dure avondvraag te laten gaan
  wanneer de aangeboden zonneaanvulling niet uitvoerbaar is.
- Na gedeeltelijk zonneladen mag rendabel ontladen doorgaan zonder eerst 100%
  te bereiken, ook bij wegvallende prognose, gemeten gedeeltelijke lading, een
  rustperiode, herberekening en herstel uit werkelijke JSON. Leg de laadbron vast
  zodat dit geen strikte netlaadfase vrijgeeft. Een ontbrekende bron is geen
  bewijs van uitsluitend zonneladen.
- Vrijgeven van de zonnerichting is geen bewijs van een volle cyclusgrens:
  behoud de oorspronkelijke vastgelegde reserve en gemeten boekhouding. Geen
  fictieve volle grens, reservevrijgave, wissen van lots of kwijtschelden van
  margeschuld. Minimumwinst voor huisvraag blijft gelden voor gedeeltelijke
  zonneaanvulling; zie de afzonderlijke uitzondering hierboven. Ook als de accu
  aanvankelijk onder de hogere reserve staat, mag gedeeltelijk zonneladen geen
  ontlaadruimte onder die reserve creëren. Een volledige laadfase van morgen
  mag de reserve vandaag niet verlagen: alleen werkelijk vol in gemeten SOC,
  of fysiek geïntegreerde volledige lading binnen de voorspelde uitvoering,
  kan de bijbehorende lagere volle-cyclusgrens toestaan.

Offline regressies: `tests/test_battery_full_solar_refill.py` en
`tests/test_battery_partial_solar_refill.py`. De vastgelegde
forecastreproductie in `analysis/check_solar_admission.py` gebruikt een verkorte
historische ledger en is dus geen exacte live replay. Geen deployment of herstart.

## Laadbron en bescherming tegen foutieve kostenadministratie

De gebruiker bevestigt dat de betrokken lading uit zon kwam en dat het verschil
met de netinkoopprijs daarbij EUR 0,12/kWh was. Waardeer bewezen zonnelading
tegen de toepasselijke terugleverprijs; trek niet standaard EUR 0,12 van alle
voorraad af. Een verkeerde bron- of uitvoeringsboeking mag de accu niet blijvend
blokkeren. Behoud echte inkoopkosten en gerealiseerde verliezen.

Geïmplementeerd en offline getest: waargenomen voorraadadministratie boekt
uitvoering alleen binnen de gemeten SOC-verandering. Tussentijdse onveranderde
SOC bewaart begrensde uitvoeringsintervallen met historische tarieven en bronmix,
ook bij herplanning en herstart. Een onbekende voorraadafname is geen bewezen
verkoop tegen nul euro en creëert geen nieuwe fictieve margeschuld. Bestaande
gerealiseerde schuld blijft behouden.

De gebruiker bevestigt dat de accu uitsluitend op planneropdracht laadt.
Bij uitsluitend geregistreerde zonne-laadopdrachten mag de bronherkenning daarom
niet begrensd worden door de voorspelde zonneproductie: extra gemeten SOC-winst
blijft zonnelading, ook bij een nulprognose. Bij gemengde net-/zonopdrachten of
ontbrekend bronbewijs blijft een onverklaard overschot conservatief gewaardeerd.
De extra broncorrectie behoudt bestaande netlots en margeschuld; zij herwaardeert
geen historische voorraad. De volledige suite slaagt met 460 tests.

Nog open: betrouwbare bronherkenning bij lading buiten het geregistreerde plan,
herwaardering van de betreffende historische zonnelading en bewijs van herstel
van het ontbrekende live ontlaadvenster. Deze correctie reconstrueert die historie
niet en wist het bestaande saldo niet. Geen live installatie of herstart verricht.

## Hoofdconfiguratie met gedeelde bronnen

Nieuw gebruikersverzoek: één hoofdconfiguratie voor prijs-, hoofdverbruik- en
zonnebronnen, met meerdere subplanners die deze gebruiken. Dubbele configuratie,
platformregistratie en identieke historische bronopvragingen centraliseren.
Planner-specifieke instellingen en de bestaande accu-/prijsvensterlogica blijven
behouden. Bestaande configuraties blijven werken; overname onder de hoofdconfiguratie
vereist expliciete bevestiging en mag sensor-ID's of opgeslagen status niet wissen.
Een mislukte overname mag een bestaande actieve planner niet stoppen. Een onbereikbare
subplanner mag gezonde subplanners niet blokkeren en moet na bronherstel kunnen herstellen.
Dit verzoek omvat lokale software, tests en publicatie; geen live migratie,
installatie of Home Assistant-herstart. Zie `docs/household-configuration-verification.md`
voor de implementatiegrenzen en de werkelijk uitgevoerde controles.

## Actueel beleid: exportwinst boven reserve en uitvoerbaar bundelen

Deze aanvulling vervangt eerdere uitspraken dat historische kosten iedere
teruglevering ongemoeid laten. **Export van bestaande voorraad boven de hogere
reserve** (standaard 60% SOC) moet de ingestelde minimumwinst boven de bekende
acquisitiekosten halen. Bij EUR 0,268/kWh inkoop, EUR 0,283/kWh netto export en
EUR 0,10/kWh minimumwinst is export dus niet toegestaan. Exportprijzen zijn al
belastinggecorrigeerd; trek die correctie niet opnieuw af. Huishoudelijk verbruik
(vermeden inkoop) blijft op de duurste uitvoerbare uren toegestaan zonder deze
exportblokkade. Historische lots, broninformatie en gerealiseerde schuld blijven
ongewijzigd; een winstblokkade is geen reden om boekingen te wissen.

Alleen een **al toegekende volledige ontlaadcyclus** mag onder de hogere reserve
verlieslatend naar de normale minimum-SOC exporteren. Een reservecyclus wordt
daardoor geen volledige cyclus. Richting, grens en herstel na herstart blijven
behouden. Voor nieuwe netlading gelden minimumwinst en de uitvoerbaarheidstoets
van de gekozen v2-variant. Een deelinkoop verleent geen volledige cyclus.

Bundelen verandert de werkelijke energieverdeling en opdrachten, niet alleen
de grafiek. Bundel dezelfde modus over aaneengesloten geschikte slots als de
hoogste min de laagste prijs over de **hele groep maximaal € 0,020/kWh** is,
inclusief tussenliggende slots. € 0,400 en € 0,420 passen dus wel; € 0,400 /
€ 0,411 / € 0,422 niet als één groep. Dit geldt ook bij een gepland gat van
15 minuten of langer. Los daarvan mag een uitvoerbaar gepland gat van strikt
minder dan 15 minuten worden gesloten. Geen van beide regels maakt een reeds
ingegane wachttijd na werkelijk uitschakelen ongedaan.

Herdistributie behoudt het energiebudget en respecteert laad-/ontlaadvermogen,
SOC-grenzen, huishoudvraag, bron, bekende prijzen, exporttoestemming en
winsttoetsen. Onbekende of onrendabele tussenliggende uren, tegengestelde
laadrichting, onvoldoende energie of een conflict met de toepasselijke
v2-voorwaarden zijn harde grenzen. Laat dan het gat staan. Voeg geen energie
toe om continuïteit te tekenen.

Ook bij een al lopende netlaadcyclus (met of zonder exportplanning) wordt de
marge na herverdeling opnieuw getoetst. Daalt die onder de ingestelde grens,
dan blijft de oorspronkelijke toegelaten laadverdeling behouden. Onder de
reserve bewaart de verliesvoltooiing van een toegekende volledige cyclus de
gebundelde huishoud- en exportverdeling zolang die bij de werkelijke resterende
voorraad past; een noodzakelijk nieuw budget wordt opnieuw gebundeld. Export
wordt daarbij per slot begrensd op het fysieke ontlaadvermogen na gepland
huisverbruik en totaal op de aanwezige energie boven de vaste cyclusvloer.
Opnieuw rangschikken mag een eerder uitvoerbaar kort gat niet ongemerkt
terugbrengen. Regressies dekken verliesexport met 10-minutenslots
(EUR 0,40/0,20/0,50), refresh/JSON-herstel, huisverbruik, precies 15 minuten,
onbekende prijzen en niet-transitieve prijsbanden.

De lokale exporttoets beschermt conservatief de duurste resterende bekende lot
en de historische netinkoopprijs; zij optimaliseert geen aparte verkoop van
alleen goedkope deel-lots. Dit kan export uitstellen maar geen te kleine marge
toelaten. Omzettingsverlies/slijtage worden nog niet apart gemodelleerd.

## Aanvullend rangschikkings- en cyclusbeleid

Zonder vervangend laadblok blijft de normale winsttoets voor gemeten voorraad
gelden. Een positief tarief of een ontbrekend vervolgplan is geen vrijstelling.
Volg voor automatische en handmatige vrijgave uitsluitend ‘Restlading na het
oorspronkelijke venster voor huisontlading’. Gebruik geschikte uren boven de
geldende reserve; verplicht geen afname om een bepaald percentage te bereiken.
Vergelijk vermeden netinkoop en toegestane teruglevering binnen één energiebudget;
onbekende terugleverprijzen zijn geen toestemming voor export.

Toets nieuw laden en export boven de reserve aan de toepasselijke winstregels.
Het bereiken van de reserve is geen voorwaarde voor bijladen en bewijst geen
uitvoering. Bescherm de richting van een werkelijk begonnen, nog geldige
laadopdracht tot haar doel; een toekomstige opdracht is geen waarneming.
Historische kosten, echte verliezen en broninformatie
blijven bewaard en worden niet gereset om ontladen mogelijk te maken.

De opgeslagen hogere reserve is een terugvalgrens, geen onveranderlijke keuze.
Bij een aantoonbaar haalbaar en rendabel **volledig nieuw laadblok** later in de
horizon (ook morgen) mag een lopende gedeeltelijke ontlading alsnog tot de normale
minimum-SOC gaan, vóór dat laadblok. De resterende voorraad gaat naar de duurste
bekende uitvoerbare uren volgens de toepasselijke huis- en exportregels.
Toestemming om de reserve te gebruiken is geen algemene winstvrijstelling.
Voor een nieuwe toekenning volstaat geen gedeeltelijke, onrendabele of
fysiek te kleine laadkans. Bescherm een nog geldige lopende laadopdracht
tot haar doel. De minimumwinst op nieuw laden, fysieke grenzen,
bronadministratie en bekende-tarief-/exporttoestemmingen blijven ongewijzigd.
Dit vervangt hieronder ook de historische onveranderlijkheid van een gekozen
reserve en de migratieregel die een gedeeltelijk begonnen ontlading vastzette.

De toestemming om tot de normale minimum-SOC te ontladen hoort alleen bij de
huidige ontlaadcyclus. Een al toegekende volledige cyclus blijft geldig bij
herplanning en herstart, ook als het toekomstige laadblok wegvalt. Zodra de
volgende laadfase haar werkelijke doel bereikt, wordt voor de nieuwe
ontlaadcyclus opnieuw gekeken naar haar **volgende** uitvoerbare, rendabele
volledige laadblok. De zojuist afgeronde lading en de oude grens zijn geen
bewijs. Zonder nieuwe toekenning geldt weer de hogere reserve.
Dit geldt ook voor de vooruitblik en voor een horizonovergang midden in laden.

Een laadvoorstel dat door onvoldoende vrije ruimte niet kan starten, mag de
prijsvergelijking niet afkappen: duurdere uitvoerbare uren na dat afgewezen
laadvoorstel blijven meedingen naar dezelfde resterende voorraad.

De keuze tussen een rendabele volledige cyclus en de hogere reserve blijft bestaan.
Voor historische passages over exportwinst en bundelen geldt de actuele aanvulling
bovenaan. De fysieke grenzen en nieuwe-laadtoets blijven gelden.

Historische teststatus (geen actuele vrijgave): 473 geslaagde Python-tests en een
frontendcontrole. Onafhankelijke review vond een nieuwe-laadbypass na reserve-
voltooiing; die is met falende/passerende regressies gerepareerd. Publicatie volgt
binnen de goedgekeurde scope; installatie en live venstercontrole zijn niet verricht.
De huidige planner modelleert tariefmarges; omzettingsverlies en slijtage worden
nog niet afzonderlijk gemodelleerd, dus dit is geen bewezen nettowinst na die kosten.

## Bijna volle zonnecyclus na verlopen laadvenster

Deze voltooiingsroute geldt voor een werkelijk gebonden volledige laadfase,
niet voor de zelfstandig rendabele gedeeltelijke PV-variant van v2.

Een werkelijk begonnen zonne-laadfase die door minder zon bijvoorbeeld op 97%
blijft steken, mag ook na het verlopen van haar oude laadvenster economisch
worden afgemaakt met een kleine netaanvulling. De oude eindtijd en de normale
95%-grens voor optioneel bijladen zijn geen bewijs van voltooiing. De aanvulling
moet nog steeds fysiek tot vol kunnen leiden vóór uitvoerbare nuttige afname.
Als de goedkoopste aanvulling ná de avondpiek valt, moet de planner ook een
vroegere, iets duurdere maar rendabele volledige aanvulling onderzoeken.
Zolang het oorspronkelijke zonne-laadvenster nog werkelijk actief is, blijft
zijn bestaande selectie van resterende zonnelading behouden; deze reparatie
verruimt de retry alleen voor verlopen of na herstart ontbrekende fasevensters.

Nieuw ingekochte energie moet zelfstandig de ingestelde gewogen tariefmarge
halen met voldoende uitvoerbare afname; goedkope zonnelading, bestaande voorraad
en de laadstatus zijn geen fictieve winst of vrijstelling voor nieuwe netinkoop.
Onbekende inkooptarieven geven geen uitvoerbare kooptoestemming. De reserve en
fysieke grenzen blijven gelden. Een ongewijzigde gemeten SOC, een verstreken
venster of een gesimuleerde 100% wist de echte laadstatus niet, ook niet na
herplanning of JSON-herstart. Normaal geeft pas gemeten voltooiing de
volgende ontlaadfase van deze gebonden route vrij. Uitzondering: na het
laatste rendabele laadvenster van de dag mag bij tegenvallende zon de
avondontlading beginnen (zie § 3), binnen de geldende reserve- en winstregels.
Dit is geen algemeen verbod op ontladen na een geldige deellading.

Offline regressies combineren een bestaande verminderde-zon-capture met
expliciet synthetische 97%-plateau-/tariefscenario's. Zij zijn geen bewijs van
de actuele live-installatie. Geen installatie of Home Assistant-herstart.

## Historisch beleid: vaste cyclusgrens vóór de cyclus kiezen

Deze eerdere afspraak verving het hieronder bewaarde gedeeltelijke-cyclusbeleid;
voor historische ontlaadwinstblokkades gaat het actuele besluit hierboven voor.
Voorkeur: een **volledige, haalbare en rendabele cyclus** van het ingestelde
maximum naar de normale minimum-SOC. Is dat economisch niet haalbaar, kies dan
maximum → **ingestelde hogere reserve**; die reserve is niet hardcoded 50%.

- Kies de ondergrens vóór de cyclus en bewaar die bij pauzes, nieuwe prognoses
  en herstarts. Een lopende volledige cyclus wordt niet ineens een reservecyclus,
  en een gekozen reservecyclus wordt niet alsnog een volledige ontlading.
- Een begonnen laadfase moet tot het ingestelde maximum blijven laden/wachten;
  ook tussen losse laadvensters mag geen tussentijdse ontlading plaatsvinden.
- Ontladen blijft actief tot de gekozen ondergrens werkelijk is bereikt. Eerder
  herladen uit zon of net is niet toegestaan, ook niet bij een goedkope aanbieding.
- Boven de ingestelde hogere reserve (nu 60%) blijven minimumwinst en
  exportbescherming gelden, ook in een gekozen volledige cyclus. Een
  reservecyclus mag daar dus niet met verlies naartoe ontladen.
- Alleen een gekozen volledige ontlaadcyclus mag op/onder die reserve met
  verlies verder tot de normale minimum-SOC, inclusief teruglevering bij
  negatieve bekende exporttarieven. Eerst huisverbruik benutten, daarna
  noodzakelijke export tegen de beste beschikbare bekende tarieven. Dit
  voorkomt blokkeren van het laatste deel van een volledige ontlading.
- Volledige ontlading blijft de eerste keuze; de winsttoets vóór het kiezen
  van een nieuwe cyclus mag deze voltooiingsuitzondering niet als winst tellen.
  Nieuwe netinkoop moet vooraf volledig kunnen laden met de geselecteerde zon-
  en netenergie, waarna daadwerkelijk uitvoerbare afname de ingestelde minimale
  gemiddelde winst onderbouwt. Geen losse netlading die vóór volladen toch niet
  ontladen kan worden; een negatieve importprijs omzeilt die toets niet.
  Een volledig door zon gedekte netlaadopdracht is geen netinkoop. Bruikbare
  zon blijft mogelijk als een netaanvulling wordt afgewezen, zonder voortijdige
  omkering van de laadfase. Een werkelijk lopende netlading blijft apart behandeld.
- Inkooplots en gerealiseerde verliezen blijven bewaard. Verlies is geen
  fictief margekrediet. Een gesimuleerde voltooiing wijzigt nooit de live fase.
- SOC-grafieken integreren de daadwerkelijk berekende opdrachten onafhankelijk,
  zonder cosmetische begrenzing. Uitvoerbare planning en vooruitblik sluiten
  fysiek aan, maar vooruitblik is niet uitvoerbaar en geen waargenomen toestand.

**Status:** de eerdere vaste-cyclusversie is gepubliceerd als `37debc8`.
De gebruiker heeft publicatie van de verliesuitzondering goedgekeurd en de
verplichte grafiek vóór commit/push laten vervallen. Grafieken zijn optioneel;
inhoudelijke regressietests blijven verplicht. Installatie of een Home Assistant-
herstart is niet uitgevoerd en valt buiten deze goedkeuring. Zie
`docs/bound-cycle-policy-verification.md` voor werkelijk uitgevoerde tests en
classificatie van vervallen verwachtingen. Nieuwe berekende standalone preview:
`previews/bound-cycles/index.html`; oudere previews blijven ongewijzigd.

## Historisch beleid (vervallen): gedeeltelijke laad- en ontlaadcycli

Deze expliciete gebruikerswijziging vervangt de eerdere eis om vóór iedere
omkering volledig te laden of tot het minimum te ontladen. Bij tegenstrijdigheid
heeft deze sectie voorrang op alle oudere volledige-cyclusregels hieronder.
De oude afspraken blijven als geschiedenis bewaard, niet als actueel verbod.

- Een economisch zinvolle **gedeeltelijke** solar- of netlading mag worden
  ontladen zonder eerst 100% te bereiken. Na een gedeeltelijke ontlading mag
  opnieuw zinvol worden geladen zonder eerst de fysieke ondergrens te bereiken.
- Ontladen stopt bij de ingestelde reservegrens; de fysieke minimum-SOC blijft
  een absolute ondergrens. Gebruik de eerder goedgekeurde hogere ingestelde
  reserve-zonder-laadmogelijkheid. Een klein geselecteerd solarvenster mag die
  reserve niet fictief vrijgeven.
- Beschikbare bruikbare zon mag niet uitsluitend wegens een onvolledige cyclus
  of een oude laad-/ontlaadlatch worden verworpen voor duurder later netladen.
  Dit is **geen** onvoorwaardelijke solarprioriteit: aantoonbaar goedkopere
  netenergie mag duurdere zonne-energie vervangen.
- Inkoopkosten, exportbescherming en de ingestelde minimale gemiddelde winst
  voor nieuwe netinkoop blijven gelden. Zon en opgeslagen reserve zijn geen
  fictieve winstbron waarmee een onrendabele netaanvulling wordt toegestaan.
  Achterblijvende voorraad wordt tegen kostprijs gewaardeerd, niet als winst.
- Iedere nieuwe planning, herhaalde update en herstart moet werkelijke SOC,
  ruimte, vermogen, tarieven en vraag gebruiken. Oude volledige-laad- of
  ontlaadlatches zijn geen zelfstandig verbod op een nieuwe richting.
- Grafieken moeten de berekende opdrachten onafhankelijk integreren, zonder
  de uitkomst cosmetisch binnen de grenzen te begrenzen. Een veilige specifieke
  fixture bewijst niet dat alle scenario's veilig zijn.

### Status lokale kandidaat en preview-gate

De gebruiker heeft de getoonde gedeeltelijke-cycliversie goedgekeurd voor
publicatie naar main. De volledige offline unittest-suite slaagt: **352 tests,
nul failures/errors**. Vóór publicatie slagen opnieuw **65 gerichte tests**.
Fysieke integratie, reserve, bronprijsvolgorde, export-inkoopkosten, minimale
netwinst en herhaalde updates/herstarts blijven gecontroleerd. Alleen verouderde
volledige-cyclusverwachtingen zijn vervangen door inhoudelijke gedeeltelijke-
cycluscontroles; economische en fysieke grenzen zijn niet weggewuifd.
Zie `docs/partial-cycle-policy-verification.md` en de daadwerkelijk berekende
lokale standalone preview `previews/partial-cycles/index.html`. De preview-gate
is daarmee voldaan; gegenereerde previews en logs worden niet meegepubliceerd.
Deployment en herstart zijn niet uitgevoerd en vallen buiten deze toestemming.
Dit is geen uitspraak over de live Home Assistant-installatie.

## Historische cyclusregel (vervallen): volledig laden, daarna ontladen

Deze regel heeft voorrang op historische uitzonderingen verderop die een
gedeeltelijke laadfase of een herlading boven de geldende ondergrens toestonden.

- De gebruiker wil eerst volledig laden tot het ingestelde maximum en daarna
  ontladen tot de geldende minimumgrens. Een pauze tussen laadvensters of het
  einde van de zichtbare planning maakt een gedeeltelijke laadfase niet af.
- Een lopende laadfase blijft daarom vergrendeld totdat de accu daadwerkelijk
  (of in de simulatie) vol is. Daarna mag de rendabele ontlaadfase beginnen.
- Herladen tijdens een onvoltooide ontlaadfase mag niet boven de reserve.
  Hetzelfde geldt voor een voorgesteld laadvenster dat nu begint of al loopt;
  een voorstel mag de opgeslagen cyclusstatus niet zonder controle overschrijven.
- Zonder rendabel ontlaadmoment wordt niet onrendabel teruggeleverd. Huisverbruik
  mag tot de ingestelde reserve, ook als er later een laadmogelijkheid bestaat.
  Eén rendabel uur geeft de reserve niet vrij voor andere, onrendabele uren.
- Expliciet door de gebruiker bevestigd: gebruik voor deze terugval de hogere
  ingestelde reserve-zonder-laadmogelijkheid, niet de normale minimum-SOC.
  Alleen huisverbruik is toegestaan, zonder onrendabele teruglevering.
- In de bestaande exportcyclus-uitzondering mag een herlading op/onder die reserve
  alleen doorgaan als de aangeboden laadfase ook daadwerkelijk volledig kan vullen.
  Capaciteit, laadvermogen, historische inkoopkosten en minimumwinst blijven gelden.
- Dit staat een onderbroken cyclus toe om op een latere geschikte gelegenheid te
  wachten; het dwingt geen verliesgevende handeling af om een cyclus af te maken.

## 1. Prijs bepaalt het laden

- Vergelijk netladen en zonneladen op hun effectieve prijs. Zonneoverschot krijgt
  niet automatisch voorrang en is geen voorwaarde om een laadcyclus te plannen.
- Verduidelijking 26 september: `laden_van_net` gebruikt ook het zonneoverschot;
  het net vult alleen aan tot het totale laadvermogen. Reken de zonnebijdrage
  tegen de terugleverprijs en uitsluitend de aanvulling tegen het importtarief.
  Op hetzelfde tijdstip blijft zon doorgaans goedkoper. Goedkope netaanvulling
  mag duurdere latere zonnelading vervangen; goedkopere latere zon gaat voor.
  De importaanvulling moet zelfstandig aan de minimumwinst voldoen.
- Gebruik het door de gebruiker opgegeven voordeel van **€0,11/kWh** voor zon:
  standaard belastingaftrek = €0,11/kWh, nu instelbaar in EUR/kWh.
  Zonder aparte terugleversensor (of met dezelfde sensor) is de terugleverprijs
  importtarief min deze aftrek. Een aparte terugleversensor blijft ongewijzigd.
  De effectieve zonneprijs is deze terugleverprijs; trek de belasting niet dubbel
  af. 0 schakelt de aftrek uit. Dit is geen automatisch bijgewerkte fiscale regel.
- Bij een bekende negatieve importprijs wil de gebruiker **netladen**, ook
  als er tegelijkertijd zonneoverschot is. Respecteer capaciteit, vermogen en
  de geldende cyclusvergrendeling.
- Kies ook voor zonneladen de goedkoopste geschikte uren. De gebruiker vindt
  het goed dat eerdere, duurdere zonne-energie daardoor niet wordt opgeslagen.
- Op een dag zonder zon moet zelfstandig een rendabele netlaadcyclus kunnen
  worden gepland. Een klein beetje zon mag benodigd netladen niet blokkeren.
- Vermijd onnodige onderbrekingen bij gelijke prijzen. Een pauze vanwege een
  werkelijk duurder tarief kan wel logisch zijn en moet zichtbaar zijn.
- Gebruik voor laden en ontladen de bundelregel hierboven, ook in toekomstige
  vensters. Geef binnen die band voorrang aan minder schakelingen en langere
  aaneengesloten uitperiodes. Behoud hoeveelheid, bron en uitvoerbaarheid.
- Een gekozen laadvenster mag niet bij iedere herberekening vooruit schuiven
  doordat het lopende kwartier wordt overgeslagen. Veranderende SOC, tarieven
  of prognoses mogen de benodigde resterende laadtijd wel veranderen.

## 2. Rendement van volledige en gedeeltelijke cycli

- Toets gemeten voorraad bij herplanning volgens de normale regels, met alleen
  de expliciet beschreven uitzonderingen. Bewaar bij lagere vraag het
  oorspronkelijke einde van het gekoppelde huisvenster. Zie ‘Restlading na het
  oorspronkelijke venster voor huisontlading’ voor bewijs en begrenzing.
- Kies voor vrijgegeven restlading boven de reserve het hoogste bekende
  positieve huistarief. Bij **minder dan 1,5 ct/kWh** verschil krijgt het
  vroegere moment voorrang, liefst aansluitend. Bij precies 1,5 ct vervalt
  die voorkeur. Dit is niet de prijsband voor het bundelen van opdrachten.
- Houd rekening met de instelbare minimumwinst per kWh en bekende latere
  tarieven. Toon ook het bijbehorende latere ontladen; een laadplan zonder
  onderbouwing aan de afnamekant is onvoldoende.
- Onderzoek meerdere rendabele cycli per dag, inclusief volledige lading als
  de afname dit rechtvaardigt. Vergelijk ook toegestane deelvarianten van v2.
  Reken met verwachte ontlading, zonnebijdrage, actuele ruimte en vermogen.
- Alleen een route die werkelijk alle bruikbare energie wil afgeven heeft
  daarvoor de bijbehorende ontlaadtijd en afname nodig. Die tijd is geen
  verplichte tussenpauze of voorwaarde voor een volgende bijlading.
- Toets eigen verbruik tegen het importtarief en verkoop tegen de terugleverprijs.
  Deel het ontlaadvermogen tussen beide, tel energie niet dubbel en gebruik voor
  de extra cyclus uitsluitend bekende tarieven. Een losse hoge prijspiek is
  onvoldoende om een volledige laadcyclus economisch te onderbouwen.
- Sla een niet onderbouwde volledige extra cyclus over, maar onderzoek wel
  zelfstandig rendabele deelladingen. Oude energie hoeft niet eerst op te zijn.
- De bestaande uitzondering bij tegenvallende zon na het laatste rendabele
  laadvenster blijft gelden. Veilige SOC en bescherming tegen pendelen blijven.
- Stop een gestarte netlaadcyclus niet halverwege doordat de zojuist geladen
  energie bij een herberekening als al aanwezige voorraad wordt afgetrokken.
- Ga niet bij ieder toekomstig laadvenster opnieuw uit van een lege accu:
  simuleer resterende energie en respecteer de werkelijke beschikbare ruimte.
- De eis van 8 oktober om kleine bijlaadcycli uit te sluiten is vervallen.
  Een kleine hoeveelheid rendabele afname rechtvaardigt geen volle aankoop.
- Een werkelijk lopende netlaadcyclus mag nog worden afgemaakt; reeds geladen
  energie mag de eigen laadbeslissing niet bij iedere update terugdraaien.
  De opbrengst blijft een prognose, geen garantie voor iedere geladen kWh.
- Toets de ingestelde minimumwinst als energiegewogen gemiddeld voordeel op
  het naar verwachting gebruikte of verkochte deel van de netaanvulling
  (kostentoerekening van 25 oktober hieronder). Een
  individueel inkoop- of afnamekwartier hoeft die marge niet afzonderlijk te
  halen. Gebruik de werkelijk gekozen importhoeveelheden en hun tarieven,
  niet het duurste laadkwartier als prijs voor de hele aanvulling.
  Ken beschikbare latere afname toe op waarde, trek bestaande voorraad af
  en tel iedere kWh slechts eenmaal. Eigen verbruik gebruikt importtarieven;
  export behoudt de bestaande afzonderlijke winstbescherming en deelt het
  ontlaadvermogen met eigen verbruik. Gelijktijdige zon telt niet als netinkoop
  en mag de netwinst niet subsidiëren. Geschatte latere tarieven mogen de
  prognose ondersteunen. De extra arbitragecyclus houdt de bestaande strengere
  toets op volledige afname binnen het volgende venster met bekende prijzen.
- De volledige-cycluseis van 10 oktober geldt niet voor de toegestane
  deelvarianten van v2. Toets een gedeeltelijke net- of zonneaanvulling op
  haar eigen voorwaarden. Zoek na afwijzing verder. Een deelvariant geeft
  op zichzelf de extra reserve niet vrij.
  Bestaande afspraken voor werkelijk lopende lading, tegenvallende zon en
  negatieve netprijzen blijven gelden. Ontlading rekent met werkelijk gemeten
  en gesimuleerde energie; neem 100% niet aan zonder bijbehorende lading.
- Het huidige rekenmodel gebruikt tariefverschillen. Omzettingsverliezen en
  slijtage zijn niet daarin verwerkt; verander die definitie niet ongemerkt.
- Vervallen uit de afspraken van 22 oktober: alle kosten van achterblijvende
  reserve direct terugverdienen en verplicht eerst leegmaken en volladen.
  Beoordeel vooraf ontladen, goedkoop bijladen en latere afname samen,
  zonder besparing of verkoop aan ongebruikte voorraad toe te kennen.

- Gewijzigd en expliciet bevestigd op 25 oktober: toets de minimumwinst op
  de netenergie die naar verwachting werkelijk wordt gebruikt of verkocht.
  Deel de werkelijke gewogen netinkoopkosten naar hoeveelheid toe: verbruikte
  energie krijgt haar aandeel als kosten; achterblijvende reserve blijft voorraad
  tegen diezelfde inkoopprijs. Voorraad krijgt geen fictieve verkoopopbrengst
  of winst. Dit vervangt het direct afboeken van de volledige aankoop tegenover
  uitsluitend de ontlaadbare energie uit de afspraken van 8, 10 en 22 oktober.
- Aanvulling 25 oktober: aanwezige voorraad op 60% mag een volgend rendabel
  laadblok niet blokkeren. De oude voorraad die als reserve blijft staan mag
  de rendabele afname voor nieuwe netlading niet verbruiken in de winsttoets.
  Geef de extra reserve voor deze route alleen vrij bij een geselecteerde,
  uitvoerbare, rendabele volledige aanvulling. Gebruik alleen de werkelijk
  vrije ruimte voor bijladen en forceer geen export.
- Eigen verbruik blijft besparing tegen het importtarief, verkoop gebruikt het
  teruglevertarief en behoudt de historische inkoopprijsbescherming. Resterende
  voorraad is geen garantie op latere winst. Respecteer de veilige ondergrens
  en de geldende reserve. Alleen reservering mag kosten uitstellen;
  ontbrekende afname of een losse kleine piek is geen
  nieuwe reden om de rest van een volle lading als reserve aan te merken.
  Extra volledige arbitragecycli behouden hun bestaande afnametoets.

- Verduidelijking 28 oktober: wijs een gemengde zon/netlaadcyclus niet af
  uitsluitend doordat een goedkoper laat laadkwartier de voltooiing voorbij
  de rendabele afname schuift. Onderzoek eerst een eerdere volledige aanvulling
  binnen dezelfde laadmogelijkheid. Minimumwinst, afzonderlijke netkostentoets,
  cyclusvergrendeling, reserve en fysieke accugrenzen blijven ongewijzigd.

- Verduidelijking 2 november: de zoektocht naar een rendabele eerdere voltooiing
  moet ook bij volledig netladen werken, zonder afhankelijkheid van zonneoverschot.
- Een klein vroeg laaddeel mag een ontlaadcyclus niet onnodig vóór een duurder
  afnamemoment afbreken en zo vroeg verkopen afdwingen. Vergelijk behoud van
  de voorraad met een uitvoerbare eerdere volledige of gedeeltelijke aanvulling.
  Bescherm lopende lading en de minimumwinst voor export.

## 3. Niet pendelen tussen laden en ontladen

- Laat een kleine wijziging in SOC, prijs of prognose een nog geldig lopend
  blok niet steeds afbreken en omkeren. Behoud een geldige handkeuze en
  een lopende laadverplichting. Toets wel de resterende hoeveelheid en marge.
- Een geplande overgang op de blokgrens is geen pendelen. Een nieuw,
  onafhankelijk rendabel laadblok mag direct na het ontlaadblok starten,
  ook met een restant. Andersom kan een geldige deellading gevolgd worden
  door rendabele ontlading zonder eerst 100% te bereiken.
- Behoud de cyclusstatus bij echte rust, herberekening en herstart. Een
  uit-opdracht is geen bewijs dat de voorraad op is of de reserve vervalt.
  Gebruik alleen werkelijk vrije laadruimte; forceer geen afname of export.
- Voor export geldt de minimumwinst ten opzichte van de oude inkoopprijs
  (besluit van 2 oktober). Een goedkopere volgende lading verandert dat niet.
  Alleen onder de hogere reserve mag een al toegekende volledige ontlaadcyclus
  tot de normale minimum-SOC zonder die marge exporteren (zie ‘Actueel beleid:
  exportwinst boven reserve en uitvoerbaar bundelen’).
- Een ontbrekende SOC tijdens opstarten betekent niet dat de accu leeg is.
  Initialiseer of wijzig geen cyclus totdat een geldige SOC beschikbaar is;
  overschrijf daarbij ook geen opgeslagen status of tijdstempel. Herstel de
  inkoopprijs voor exportbescherming samen met de cyclusstatus.
- Na een kort exportdeel direct doorgaan met normaal ontladen als daarvoor
  huisverbruik en energie zijn ingepland. Verkort zo nodig het exportdeel om
  de rest van het kwartier uit de accu te blijven leveren; voeg geen energie
  toe aan het budget. Zonder afname of bij de reservegrens blijft uit toegestaan.
- Voorkom tegelijk dat een verouderde cyclusstatus de accu eindeloos blokkeert.
  **Expliciet akkoord van de gebruiker:** na het laatste rendabele laadvenster
  van die dag mag de avondontlading beginnen, ook als tegenvallende zon een
  volledige lading onmogelijk heeft gemaakt.

## 4. Veilige ondergrens en extra reserve

- Zonder uitvoerbare volledige herlading mag de planner op uitzonderlijk dure
  dagen toch extra reserve inzetten, uitsluitend voor eigen verbruik en nooit
  onder de ingestelde veilige ondergrens. De gemiddelde afnameprijs van de
  volledige lokale dag moet minstens de ingestelde stijging (standaard 50%)
  boven het tijdgewogen gemiddelde van de zeven voorafgaande lokale dagen liggen.
  Vandaag telt niet mee in de referentie. Als Recorder geen tarieftabellen
  bewaart, mogen kwartierstanden van dezelfde prijsbron meetellen als de actuele
  stand overeenkomt met de tarieftabel. Gebruik per kwartier de laatste stand
  binnen tien seconden van de grens. Bij onvolledige dekking of een
  niet-positief weekgemiddelde geldt de uitzondering niet.
- Alleen aaneengesloten bekende tarieven boven de mediaan van de bekende
  planningstarieven plus minimumwinst komen in aanmerking. Respecteer rust na
  een echte stop, actuele energie, kostprijs en vermogenslimieten.
  Toets bij een herberekening ook de resterende kwartieren van een lopend
  reserveblok opnieuw aan de actuele drempel.
  De uitzondering onderbreekt geen lopende laadopdracht, vervangt geen
  terugleveropdracht en loopt nooit door na middernacht zonder een nieuwe dagtoets.
  Een ongebruikte nachtlaadmogelijkheid mag de piek van vandaag niet bij
  voorbaat blokkeren. Reken in de automatische modus drie opties door: het
  bestaande plan, alleen de reservepiek, en reservepiek gevolgd door netladen
  tot 100% in de nacht en ontladen voor eigen verbruik tot de gewone reserve
  in dure kwartieren van de volgende dag. Gebruik voor het nachtvenster
  22:00–07:00 en alleen bekende, aaneengesloten tarieven. Een piek na 22:00
  kan nog vóór middernacht en vóór een latere nachtlaadbeurt vallen; laat
  een eerder laadblok niet voor die piek onderbreken. Baseer de laadduur
  op de forecast-SOC ná de piek en bij herberekening op gemeten SOC.
  Publiceer de combinatie alleen als de aanvulling vol én afzonderlijk
  rendabel is en het geheel meer bespaart dan het bestaande plan, bij normale
  én lagere zonneopbrengst. Bij herberekening vervangt het vervolg alleen
  laad- en ontlaadblokken van dezelfde cyclus, geen andere uitvoerbare opdrachten.
  Bewaar de leveringsdatum van het vervolg ook als het laden vóór middernacht
  klaar is. Vergelijk een nieuw berekend ontlaadblok op die dag, inclusief een
  eventuele daarvan afhankelijke netlading, met het eerder gepubliceerde
  vervolg onder beide zonneprognoses voordat het tijdstip wijzigt.
  Toets bij voortzetting van het laden ook de bekende inkoopprijs van de
  aanwezige voorraad. Ontlaad voor de voorspelde netto huisvraag, begrensd door
  het ontlaadvermogen en de gewone reserve, binnen aaneengesloten rendabele
  kwartieren van de hele lokale leveringsdag (ook na 22:00). Het vervolg geeft
  voorrang aan een rendabel blok dat de gewone reserve bij beide
  zonneprognoses bereikt, boven een korter blok dat erboven stopt.
  Het vervolg geeft geen nieuwe reservevrijgave na middernacht.
  Als alleen de piek rendabel is, mag een ongebruikte
  gedeeltelijke netlaadcyclus vervallen. Voeg geen derde uitvoerbare cyclus
  toe en herbereken de vooruitblik vanaf de nieuwe plangrens.

- De normale minimum-SOC is de absolute veilige ondergrens. In de aangeleverde
  voorbeelden is dit **20%** bij een accu van **10 kWh**. Dit zijn voorbeeldwaarden,
  geen universele vaste instellingen.
- Voor reguliere vrijgave van de extra reserve is een geselecteerde,
  uitvoerbare en rendabele volledige herlading nodig. Benut dan de bruikbare
  energie vóór dat venster tot de veilige ondergrens waar vermogen, afname en
  rendement dat toelaten. Dwing geen onrendabele export af om leeg te raken.
- Zonder zo'n toekenning geldt de instelbare extra reserve (bijvoorbeeld 60%).
  Vervalt een louter verwachte aanvulling, reken daar dan niet meer op.
  Een al toegekende volledige ontlaadcyclus behoudt daarentegen haar grens,
  ook na herplanning of herstart. Dit vervangt de terugzetregel van 8 oktober.
  Beoordeel de volgende cyclus opnieuw. De aparte uitzonderingen blijven gelden.
- Alleen aanwezig zonlicht is bij de nieuwste prijsgerichte eis onvoldoende:
  een daadwerkelijk geselecteerd geschikt laadvenster moet de aanvulling dragen.
- De extra reserve voorkomt verdere ontlading; zij verplicht niet tot duur
  bijladen als de accu al onder dat percentage zit.

## 5. Onzekerheid in zon en verbruik

- Nieuw verzoek 18 oktober: leer het weekritme (bijvoorbeeld dinsdag rond
  12:00 handdoeken wassen) en houd daarnaast rekening met huishoudelijk werk
  dat naar goedkope uren verschuift. Een vast weekpatroon mag niet zonder
  onderscheid als volledig verschuifbaar verbruik worden behandeld.
- De gebruiker bevestigt dat de aangeleverde totaalteller het volledige
  huisverbruik omvat, inclusief zon/accu en exclusief acculaden.
- Nieuw architectuurverzoek 18 oktober: trek de verbruiksvoorspelling los van
  de accuplanner. Een afzonderlijke verbruiksplanner krijgt energiemeters per
  apparaat als invoer en publiceert een gezamenlijke voorspelling als entiteit.
  Deze voorspellingsentiteit moet selecteerbaar zijn in de accuplanner.
  Geïmplementeerd en voor publicatie goedgekeurd: een zelfstandige configuratie en entiteit
  met een tijdreeks voor de planningshorizon, naast het verwachte dagtotaal.
  De accuplanner gebruikt die tijdreeks voor laden/ontladen en mag de al
  ingeplande apparaatvraag niet nogmaals naar andere uren verschuiven.
  Bij gebruik van een totaalmeter plus apparaatmeters telt alleen het
  restverbruik naast de apparaten mee; geen optelling die dubbel telt.
  De bestaande prognosemarge blijft een accuplannerinstelling en wordt één
  keer toegepast. Ontbrekende of onbruikbare voorspellingen moeten herkenbaar
  zijn; een ontbrekende meetreeks mag niet als nulverbruik worden behandeld.
- Aanvulling 18 oktober, na publicatie van het weekritme: de gebruiker mist
  herkenbare pieken bij koken en bij het inschakelen van de warmtepomp op het
  goedkope moment. Gewenst: deze vaste en geplande belasting herkenbaar
  verwerken, zonder extra energie te verzinnen of dubbel te tellen.
  Verduidelijkt door de gebruiker: de warmtepomp start twee uur na het begin
  van de goedkoopste aaneengesloten vijf uur. Daarvoor draait de vaatwasser.
  Koken gebeurt meestal rond 17:30. De vaatwasser bij de start van het goedkope
  blok plaatsen is vooralsnog een implementatieaanname, geen afzonderlijk
  bevestigd exact starttijdstip.
  Lokaal configureerbaar in de zelfstandige verbruiksplanner: deze apparaatvolgorde
  via prijsblokoffsets 0 en 2 uur en een vaste kookstart 17:30. Hoeveelheid en
  profielduur worden uit de geselecteerde apparaatmeters geleerd. Zonder aparte
  apparaatmetingen kan totale huisenergie niet als gemeten apparaatenergie
  worden gepresenteerd. Dagenergie mag niet door de nieuwe pieken toenemen.

- Houd rekening met werkelijk gemeten verbruik en actuele SOC. Herbereken
  wanneer verbruik of prognoses veranderen.
- Bij onverwacht hoger verbruik moet rendabel aanvullend netladen kunnen
  worden gezocht in de goedkoopste nog beschikbare geschikte uren.
- De gebruiker vraagt een veiligheidsmarge waardoor laden en ontladen iets
  eerder kunnen beginnen. Voorbeeld: de zon valt rond 18:00 tegen en het verbruik
  is hoog; voorkom dat star wachten op een gepland schakelmoment onnodig tot
  dure netafname leidt.
- Uitwerking: een instelbare zonneprognosemarge verlaagt de zon in de gehele
  accuplanning (standaard 20% minder). De bestaande verbruiksmarge rekent
  standaard met 20% meer vraag. Een expliciet opgeslagen 0% blijft uit. Dit is
  geen vaste tijdverschuiving of nieuwe regeling op onmiddellijk gemeten vermogen.
- Garandeer niet dat iedere onverwachte verbruikspiek kan worden opgevangen:
  vermogen, capaciteit, beschikbare sensoren en verstreken goedkope uren tellen mee.

## 6. Controle en werkwijze

- Gebruik op verzoek van 27 september een herbruikbaar visualisatiescript:
  `scripts/visualize_battery.py`, met een vaste template. Nieuwe metingen en
  berekende vergelijkingsplannen worden als data ingelezen, niet telkens als
  nieuw geschreven grafiek. Dit script toont plannen; het berekent ze niet.
- Reproduceer fouten met de aangeleverde sensorinformatie; bewaar geschikte,
  noodzakelijke regressiedata in `tests/fixtures`.
- Test opeenvolgende herberekeningen met veranderende SOC en bewaarde
  cyclusstatus. Alleen een goed ogende eenmalige planning is onvoldoende.
- Controleer onafhankelijk de energie-inhoud uit opdrachten, duur en vermogen:
  niet onder de veilige grens, niet boven vol, geen overlappende laadopdrachten.
- Test onder andere geen zon, veel zon, weinig zon, negatieve prijzen,
  veranderend verbruik, tariefwijzigingen, dagovergangen en hervatten na herstart.
- Werkwijze gewijzigd op 9 oktober: behoud deze regressiedekking, maar voer
  per wijziging eerst alleen de relevante tests uit. De volledige suite is
  nodig bij brede plannerwijzigingen of concrete twijfel over neveneffecten.
  Herhaal geslaagde controles niet voor een push zonder relevante codewijziging.
- Beperk tokengebruik: sla uitgebreide testuitvoer op en lees alleen de
  samenvatting en eventuele fouten. Lees bronbestanden gericht. Gebruik het
  bestaande visualisatiescript en de vaste template voor iedere controlegrafiek;
  een standaard door code gegenereerde grafiek is voldoende. Geen nieuwe
  grafiekcode of herhaalde browser-/mobiele controle per sensorreplay zolang de
  weergavecode gelijk blijft en er geen concrete weergavefout is.
- Een grafiek en afzonderlijke grafiekgoedkeuring zijn niet verplicht vóór
  commit/push. Maak alleen een grafiek op verzoek of bij een concrete diagnose.
  Gebruik dan echte prognoses of duidelijk gelabelde synthetische scenario's.
- Commit en push afgeronde, geteste wijzigingen binnen de goedgekeurde scope naar
  `main`; inhoudelijke regressiecontroles blijven vereist.
- Vermeld of alleen lokaal/simulatie is getest of ook in Home Assistant.
  Gepusht betekent niet dat de draaiende integratie al is bijgewerkt.

## 7. Voorlopige planning bij ontbrekende prijzen

- Op verzoek van 25 september 2026: toon alvast morgen wanneer Nord Pool nog
  geen prijzen heeft gepubliceerd, met het gemiddelde van de laatst bekende dag.
- Gebruik het tijdgewogen gemiddelde van de laatste bekende 24 uur; bij een
  onvolledige reeks alleen de beschikbare waarnemingen. Behoud negatieve prijzen.
- Markeer tarieven en planning duidelijk als schatting. Gewijzigd op 8 oktober:
  het daggemiddelde mag ontbrekende latere tarieven vervangen in de verwachte
  rendementsberekening. Daarmee berekende winst blijft een schatting.
  Een laadopdracht met uitsluitend geschatte inkoopprijzen blijft vooruitblik
  en mag op zichzelf geen reserve vrijgeven.
- Bereken de schatting vanuit de energie die de echte planning overlaat, met
  dezelfde cyclusvergrendeling, veilige ondergrens en minimumwinst.
- Nieuwste afspraak van 25 september: plan **twee opeenvolgende cycli** als
  uitvoerbare planning (laden en daarna ontladen, of omgekeerd). De lopende
  cyclus telt mee. Pauzes en wisselingen tussen zonne- en netladen tellen niet
  als nieuwe cyclus. De grens mag over middernacht lopen.
- Alles na die twee cycli is een afzonderlijke, speculatieve vooruitblik, ook
  bij bekende prijzen. Dit vervangt het tussentijds besproken kalenderdagmodel.
- De vooruitblik mag de uitvoerbare opdrachten, reserve, cyclusvergrendeling
  of opgeslagen status niet wijzigen. Bekende latere tarieven blijven nodig
  als economische onderbouwing voor de minimumwinst van het uitvoerbare laden.
- Begin de vooruitblik met de energie en cyclusstatus die de uitvoerbare twee
  cycli naar verwachting overlaten. Herbereken de uitvoerbare planning steeds
  met de werkelijke SOC; neem de vooruitblik niet over als vastgezette opdracht.
- Markeer de planning als vooruitblik en maak afzonderlijk duidelijk of de
  prijzen bekend zijn of met het daggemiddelde zijn geschat.

## 8. Bekende fouten die niet mogen terugkomen

- Het huidige kwartier bij iedere update blokkeren met een oude laadstatus,
  waardoor ontladen steeds naar het volgende kwartier verschuift.
- Een laadstart door afronding steeds milliseconden na `nu` plaatsen, zodat de
  werkelijke strategie permanent uit blijft.
- Netladen alleen toestaan binnen een klein zonnevenster, of geheel blokkeren
  terwijl de accu vóór een later goedkoop venster wel leeg kan zijn.
- Een geplande zonnebijdrage als gegarandeerd beschouwen en benodigd netladen
  daardoor overslaan, of dezelfde tijd dubbel als zon- en netladen gebruiken.
- De extra reserve vasthouden ondanks een toegekende volledige ontlaadcyclus.
- Bij herberekenen al verstreken kwartierminuten opnieuw als toekomstig
  verbruik meetellen.
- Een latere zonnecyclus plannen alsof er altijd ruimte is voor een volledig
  lege accu, terwijl er nog energie van de vorige cyclus over is.
- Bij het bereiken van 100% SOC de volgende rendabele laadcyclus verliezen:
  sluit eerst de lopende laadcyclus af en plan ontladen gevolgd door laden.
  Laat de simulatie aantonen hoeveel ruimte bij de volgende laadstart vrij is;
  de ontlaadcyclus hoeft niet eerst de ondergrens te bereiken. Neem uitvoerbare,
  rendabele export mee als huisverbruik onvoldoende is.
- Laadvensters die wegens een volle accu worden overgeslagen mogen niet
  worden geteld alsof er inmiddels een nieuwe lege accu is ontstaan.

## 9. Recorder en actuele kaartgegevens

- Uitgebreide prijs-, verbruiks-, zonne- en planningsreeksen moeten actueel
  beschikbaar blijven voor de Lovelace-card en automatiseringen.
- Sla deze reeksen niet bij iedere update opnieuw op in Recorder; behoud de
  sensorstanden en compacte attributen in de geschiedenis.
- Lokaal geïmplementeerd via `_unrecorded_attributes` op de gedeelde
  accuplannersensor. Dit geldt ook voor de strategie- en verbruikssensor.
- Lokaal gecontroleerd met prognosedata boven de 16384-bytegrens: de actuele
  reeksen blijven intact en de gefilterde attributen passen onder de grens.
  Live controle na installatie/herstart staat nog open.

## Historisch werklog — geen actuele eisen

Vanaf hier volgen momentopnamen. Uitspraken over minimumduur, prijsbanden,
cyclusverplichtingen en teststatus beschrijven de toenmalige versie. Gebruik
voor nieuwe wijzigingen de afspraken hierboven.

### Werkstatus bij toenmalige bijwerking

### Goedgekeurde wijziging: reservevoorraad tegen inkoopprijs — 25 oktober

- Gewenst en bevestigd: winst toetsen op de verwachte gebruikte/verkochte
  netenergie; overblijvende reserve tegen de gewogen inkoopprijs bewaren.
  Een bestaande 60%-voorraad mag een rendabele aanvulling niet blokkeren.
- Lokaal geïmplementeerd: verdeel netinkoopkosten over ontlaadbaar en behouden
  deel. Trek alleen de ontlaadbare bestaande voorraad van latere afname af.
  De winsttoets werkt ook na het bundelen van laadkwartieren. Eigen verbruik
  gebruikt importprijzen; export houdt zijn afzonderlijke prijsbescherming.
- Reserve kan vóór een geselecteerde rendabele lading worden vrijgegeven.
  De fysieke simulatie begrenst een aanvulling met onvermijdelijk restant tot
  de werkelijk vrije capaciteit. Geen nieuwe kleine cycli of reserveverlaging.
  Historische inkoopprijsbescherming blijft opgeslagen en wordt bij herstart
  hersteld; er is geen nieuwe euro-boekhouding in de sensor toegevoegd.
- Replay van de aangeleverde meting 25 oktober 17:49: 60% SOC, 10 kWh,
  veilige grens 20%, reserve 60%, minimumwinst 10 cent, laden 2,5 kW,
  ontladen 3 kW, aangeleverde exportprijzen (12 cent aftrek) en prognoses
  zonder extra marges. Historische inkoopprijs ontbreekt in de meting.
  Ontladen tot circa 21:02, nachtladen in vier blokken van 23:15 tot 04:15;
  daarna huisontlading in ochtend/avond tot circa 60%. Het deel vanaf 04:15
  is vooruitblik. Er wordt geen export of extra middagcyclus geselecteerd.
- Deze wijziging vervangt de reservekostentoerekening; de volgorde waarin
  kandidaatvensters worden gezocht blijft behouden. De eerder besproken
  volledige nacht/ochtend/middag/avondreeks volgt niet uit deze replay.
- Controle: nieuwe regressies voor gewogen voorraadkosten, onderscheid tussen
  huisbesparing en export, geen winst uit alleen voorraad, bestaande reserve,
  werkelijk beperkte aanvulling en herstart tijdens 48 kwartierupdates.
  De vaste grafiekgenerator controleert onafhankelijk circa 20–100% SOC.
- Aanvullend hersteld bij koude start: als de eerste berekening de ontlaadrichting
  vaststelt, reken direct eenmaal opnieuw met die richting. Zo wordt de benodigde
  aanvulling na voorafgaande ontlading volledig gepland in plaats van alleen de
  vrije ruimte bij de oorspronkelijke SOC. Ontbrekende SOC wijzigt geen status.
- Controle afgerond: alle 308 huidige Python-tests geslaagd over de brede en
  gerichte rondes; laatste gerichte ronde 24 tests geslaagd na de koude-startfix.
  Acht oude regressieverwachtingen zijn aangepast aan de expliciete nieuwe
  kostentoerekening, zonder hun bronmetingen te wijzigen. De onrendabele
  hoge-winstgrensscenario's en exportprijsbescherming blijven getest.
- Windows blokkeert de lokale socket waarmee de standaard async-testrunner
  start. De betrokken testlichamen zijn met hun direct voltooide async mocks
  uitgevoerd zonder netwerk-eventloop; een werkelijk wachtende coroutine zou
  daarbij expliciet falen. De opslagtest schreef/herlas een bestand binnen de
  repository. Dit vervangt geen live controle met Home Assistants eventloop.
  Weergavecode/template zijn ongewijzigd; geen herhaalde browsercontrole.
- De gebruiker heeft op 25 oktober de concrete wijziging en grafiek goedgekeurd
  en opdracht gegeven naar `main` te committen en pushen.
  Nog open: installatie en live verificatie.

### Goedgekeurde kaartwijziging: energie bij selectie van een venster — 19 oktober

- Gebruiker wil totalen in de bestaande velden, geen extra velden. Bij een
  geselecteerd modusvenster tonen Verbruik en Zon voortaan kWh over dat venster.
  Bij selectie van een tijdstip blijven beide kW; de curve-as blijft altijd kW.
  Dit vervangt de gemiddelde vermogens in de venstersamenvatting.
- Geïmplementeerd: integreer vermogen over de werkelijke overlappende slotduur,
  inclusief gedeeltelijke kwartieren/uren. Onvolledige dekking geeft onbekend,
  geen volledig totaal op basis van slechts een deel van het venster.
- Met de aangeleverde planning van 19 oktober 14:26: venster morgen 11:00 tot
  14:44 toont 5,83 kWh verbruik en 13,93 kWh zon. Plannerberekening ongewijzigd.
- Frontendregressies en browsercontrole op desktop/mobiel geslaagd, inclusief
  terugschakelen naar kW bij selectie van een tijdstip. Preview period-energy
  gebruikt de echte plannerreeksen; gemeten historie is niet meegeleverd.
- De gebruiker heeft deze concrete kaartpreview op 19 oktober goedgekeurd en
  opdracht gegeven te pushen. Nog open: installatie en live controle.

### Goedgekeurde wijziging: alleen relevante apparaatinstellingen — 19 oktober

- Nieuw verzoek: starttijd en weekdagen uitsluitend bij vaste start; uren na
  het begin uitsluitend bij relatieve start. Geen extra velden bij leren.
- Geïmplementeerd voor toevoegen en opties: eerst de startwijze kiezen.
  Leren slaat direct op; vaste start opent starttijd en weekdagen; relatieve
  start opent alleen de offset. Bestaande relevante waarden blijven defaults.
  Alleen velden van de gekozen startwijze worden opgeslagen, zodat verborgen
  oude weekdagen of offsets niet blijven doorwerken. Relatieve start geldt
  na opslaan dagelijks; dit vervangt de eerdere weekdagkeuze voor prijsregels.
- Acht gerichte configuratietests geslaagd, inclusief meerdere apparaten,
  wisselen van startwijze en ontbreken van een benodigde prijsbron.
- De gebruiker heeft deze concrete formulierwerking op 19 oktober goedgekeurd
  en opdracht gegeven te pushen. Nog open: live Home Assistant-controle.

### Goedgekeurde kaartcorrectie: gelijke vermogenseenheden — 19 oktober

- Gebruiker meldt verschillende grafieken. De aangeleverde Battery Strategy
  bevestigt 0,651 kWh per kwartier van 13:00 tot 14:00, oftewel 2,604 kW.
  De grote kaart toonde kwartierenergie naast zonvermogen; de minikaart rekende
  verbruik al om naar kW. Gewenst: vergelijkbare eenheden voor beide curves.
- Lokaal aangepast: grote kaart rekent energie met de werkelijke slotduur om
  naar kW en vermeldt kW bij verbruik, zon en de as. Periodewaarden zijn
  tijdgewogen vermogens. Zonvermogen wordt direct gebruikt indien beschikbaar;
  zonne-energie wordt anders eveneens met de slotduur omgerekend.
- Regressie met de echte sensoruitvoer: beide kaarten geven voor 13:00–14:00
  2,604 kW verbruik, 2,79056 kW zon en accu_uit. Geen plannerwijziging.
  Tijdshorizon en resolutie blijven verschillend; de minikaart kan bovendien
  gemeten historie tonen, terwijl de grote kaart prognoses weergeeft.
- Frontendregressies en browsercontrole op desktop- en telefoonbreedte geslaagd.
  De bestaande kaartpreview toont beide kaarten met dezelfde aangeleverde
  plannerreeksen. Gemeten historie is niet aangeleverd en ontbreekt in de preview.
- De gebruiker heeft de preview op 19 oktober goedgekeurd voor push, na uitleg
  over de ontbrekende avondontlading. De nieuwe meting herkent de piek om 18:45
  (EUR 0,477/kWh), maar houdt bij 61% SOC de reserve van 60% vast zonder
  geselecteerde laadmogelijkheid. Slechts 0,10 kWh blijft vrij. De bestaande
  startvoorwaarde voor ontladen blokkeert bovendien een nieuwe cyclus bij deze
  stand zonder lopende cyclus of volgende laadfase. Die voorwaarde is in deze
  kaartcorrectie niet aangepast. De sensoruitvoer specificeert niet waarom
  alle laadmogelijkheden zijn afgewezen.
- Nog open: live kaartcontrole en eventueel nader onderzoek naar laadselectie
  en de ontlaadstartvoorwaarde.

### Goedgekeurde correctie: afwijkende apparaatmetingen blokkeren niet alles — 19 oktober

- Live fout: appliance_energy_exceeds_total; de accuplanner wacht daardoor op
  de forecast en publiceerde ook geen beschikbare prijzen, zon of SOC meer.
  De status bewijst een overschrijding in minimaal één historisch uur, niet of
  die door overlap, meetvertraging, een tellerwijziging of een verkeerde bron komt.
- Goedgekeurd en geïmplementeerd: dagen met apparaatoverschrijding groter
  dan de bestaande tolerantie van 0,05 kWh uitsluiten voor alle componenten samen.
  Bij minimaal twee volledige consistente dagen leert de apparaatprognose daaruit.
  Dit vervangt het blokkeren op één afwijkend uur in de gehele historie.
- Als te weinig consistente dagen overblijven, gebruik alleen de door de gebruiker
  als volledig huisverbruik bevestigde totaalmeter. Voeg geen apparaten toe en
  pas geen apparaatregels toe. Geef ready_with_warnings met household_total_only,
  aantallen afwijkende uren/dagen, maximale overschrijding en tijdstip. Deze
  terugval verliest tijdelijk apparaatpieken maar verzint geen extra energie.
  De totaalmeter moet nog steeds voldoende bruikbare historie hebben; ontbrekende
  data blijven onbekend. Geen automatische terugval naar nulverbruik.
- Bij een wachtende forecast leest de accuplanner de andere bronnen wel uit.
  Prijzen, zonprognoses, SOC en berekende accu-inhoud blijven als diagnostiek
  beschikbaar, met lege opdrachten en accu_uit. Geen wijziging van cyclusstatus
  en geen interne verbruiksleeractie tijdens deze wachttoestand.
- 34 gerichte tests geslaagd: losse historische afwijking, structurele afwijking,
  onvoldoende totaalmeterhistorie, bronbehoud tijdens wachten en regressies.
  Controlegrafiek demand-total-fallback gebruikt synthetisch verdubbelde
  apparaatmetingen, ongewijzigde totaalmeter, 10 kWh accu, 60% SOC, 3 kW,
  20% vraagmarge en geen zon. Geen exacte reconstructie van de live historie.
- De gebruiker heeft op 19 oktober deze terugval en grafiek goedgekeurd en
  opdracht gegeven de correctie naar main te pushen.
- Nog open: installatie, live controle en onderzoek naar de werkelijk afwijkende
  meters/meeturen.

### Goedgekeurde correctie: uurstatistieken en centrale debuguitvoer — 19 oktober

- Gebruiker bevestigt: de grote kaarteditor werkte na herladen. De extra lokale
  vervanging door native velden is vervallen en wordt niet gepubliceerd.
- Laatste gebruikersverzoek vervangt de nog lokale aparte kaartkeuze voor zon
  morgen: gebruik Battery Strategy als centrale uitvoer met de gebruikte prijs-,
  zon- en verbruiksvoorspelling. De kaart hoeft alleen planner_entity te krijgen.
  De aparte verbruiksplanner blijft onafhankelijk rekenen; de accuplanner neemt
  de gekozen voorspelling over en past zijn marge eenmaal toe. Zon vandaag en
  morgen worden in de accuplanner ingesteld en in één tijdreeks gepubliceerd.
- Bestaande reeksen in Battery Strategy behouden en getest op volledige gelijkheid
  aan de planneruitvoer. Toegevoegd: status, source_entities en compacte
  demand_forecast_source met status, generatietijd en onderliggende bronfouten.
  Daarmee kan de gebruiker ook een wachtende forecast via Battery Strategy delen.
  Grote tijdreeksen blijven live beschikbaar en uitgesloten van Recorder.
- Aanvullend verzoek: verwijder overbodige velden uit beide kaarteditors.
  Geïmplementeerd: alleen Battery Strategy voor prijzen/voorspellingen; aparte
  price_entity, demand_entity en solar_forecast_entity vervallen. Oude waarden
  worden bij laden genegeerd en bij opslaan verwijderd. De minikaart behoudt
  consumption_entity, solar_entity en soc_entity voor werkelijk gemeten historie.
  Frontendregressies en browsercontrole van beide editors/kaarten geslaagd.
- Live bronstatus: alle energiemeters ok, maar vaatwasser insufficient_history.
  Gebruiker bevestigt voldoende historie. Vastgesteld in code/regressie: losse
  tellerupdates met meer dan 75 minuten tussentijd leveren geen volledige dagen,
  ook als er wel volledige Recorder-uurstatistieken beschikbaar zijn.
- Geïmplementeerd: haal ook 28 dagen uurstatistieken op, expliciet omgerekend naar
  kWh. Verschillen van opeenvolgende sum-waarden geven het uurverbruik, inclusief
  opgeslagen nulverbruik en de door Recorder verwerkte tellerresets. Statistieken
  gaan per uur voor op ruwe tellerdelta's; ze worden nooit dubbel opgeteld.
  Gaten, ongeldige waarden, negatieve correcties en onvoltooide uren worden niet
  naar nul of verzonnen verbruik vertaald. De foutmelding noemt nu aantallen
  volledige dagen en uurwaarden wanneer nog onvoldoende gegevens bestaan.
- Lokaal: 31 gerichte Python-tests geslaagd. De kaart gebruikt nu uitsluitend de
  plannerbron; de eerdere lokale morgenkeuze is vervallen. De sparse historie
  geeft met uurstatistieken exact dezelfde prognose als de volledige testhistorie.
  Controlegrafiek opnieuw met bestaande generator en synthetische apparaatdata.
- De gebruiker heeft op 19 oktober de historiecorrectie, centrale debuguitvoer
  en vereenvoudigde kaartconfiguratie goedgekeurd en opdracht gegeven te pushen.
- Nog open: installatie en live verificatie met de daadwerkelijke
  Recorderstatistieken; die zijn niet opgenomen in de aangeleverde statusgegevens.

### Goedgekeurde kaartcorrectie: bronselectie via de UI — 19 oktober

- Gebruiker meldt een defecte dashboardkaart en vraagt UI-selectie van power
  forecast (verbruiksvoorspelling), Battery Strategy en solar forecast.
- Vastgesteld: grote kaarteditor riep een ontbrekende escape-functie aan en
  verwijderde demand_entity/price_entity bij opslaan. Bovendien kreeg de interne
  prognose voorrang op een apart geselecteerde verbruiksvoorspelling.
- Beide editors bieden nu planner_entity, demand_entity en solar_forecast_entity;
  bewaar selecties en gemonteerde velden bij hass-updates. Expliciete bronnen gaan
  voor; zonder aparte keuze blijft de bestaande plannerbron gelden. Onbeschikbare
  geselecteerde voorspellingen krijgen een zichtbare melding. De echte zonmeter
  van de minikaart blijft afzonderlijk solar_entity.
- Ondersteunde zonreeksen: plannerattributen, Solcast detailedForecast en
  detailedHourly met pv_estimate in kW en period_start.
- Lokaal geslaagd: frontendregressies en browsercontrole van beide editors,
  bronselectie en bewaren, grote kaart op 1100/360 px en minikaart op 480/320 px.
  Preview gebruikt bestaande tarieffixture en synthetisch verbruik/zon; geen
  live HA-controle. Plannerberekening ongewijzigd; bestaande synthetische
  demand-diagnostics/planning.html blijft de berekende controlegrafiek.
- De gebruiker heeft op 19 oktober de kaartcorrectie, forecastdiagnostiek en
  meterfiltering met de getoonde preview goedgekeurd voor commit en push naar main.
- Nog open: installatie en live controle.

### Goedgekeurde diagnosecorrectie: onzichtbare forecastfout — 19 oktober

- Live gemeld: Home Consumption Forecast is unavailable en toont geen bronstatus
  of foutdetails. Het aangeleverde log bevat geen specifieke forecastfout.
- Oorzaak van ontbrekende details vastgesteld: Home Assistant publiceert extra
  attributen alleen voor beschikbare entiteiten. Lokaal aangepast: bij een geldig
  wacht-/foutresultaat geeft de forecast unknown (geen getal) met status en fouten.
  Oude prognosereeksen worden daarbij niet aangeboden. Bij coordinatoruitval blijft
  de entiteit unavailable. De accuplanner weigert unknown als voorspelling.
- Gewijzigde bronfouten worden eenmaal per verandering gelogd, inclusief entry-ID.
- Aanvullend verzoek: alleen bruikbare entiteiten selecteerbaar maken. De
  aangeleverde oven- en warmtepompmeter hebben kWh en total_increasing en zijn
  ondersteund. Hun huidige standen bewijzen geen voldoende bruikbare historie.
- Geïmplementeerd: gesloten keuzelijsten voor totaal- en apparaatmeters, uitsluitend
  numerieke, eindige Wh/kWh-tellers met total of total_increasing. Geen terugval
  op alle sensoren bij een lege lijst. Ook setup en opties valideren opgeslagen
  of handmatig aangeleverde keuzes. Genoeg Recorderhistorie blijft apart vereist.
- 28 gerichte tests geslaagd. De prognoseberekening is niet veranderd.
  De bestaande synthetische controlegrafiek is opnieuw gegenereerd met de vaste
  generator. Geen nieuwe live apparaatgeschiedenis beschikbaar.
- Nog open: brongegevens/historie om de reden van de ontbrekende voorspelling
  vast te stellen; dit is nog geen bewezen herstel
  van de live voorspelling. Publicatie op 19 oktober goedgekeurd samen met de
  kaartcorrectie; installatie en live controle blijven nodig.

### Goedgekeurde wijziging: kleine geplande pieken altijd opruimen — 19 oktober

- Nieuw verzoek: verwijder de instelling waarmee kleine pieken bewaard kunnen
  blijven; ruim ze standaard op, ook wanneer ze eerder zijn ingepland.
  Dit vervangt de optionele opschoning uit de afspraak van 16 oktober.
- Geïmplementeerd: toekomstige blokken zonder voldoende hoge piek worden altijd
  verwijderd bij volledige dagprijzen. Ook een oude opgeslagen uitgeschakelde
  optie wordt genegeerd. De schakelaar en vertalingen zijn verwijderd;
  het sensorattribuut meldt altijd dat opschoning actief is.
- De bestaande instelbare piekhoogtedrempel blijft gelden. Actieve blokken houden
  de bestaande vervroegde stop bij terugkeer naar de normale prijs; ontbrekende
  tarieven worden niet als bewijs voor een kleine piek gebruikt.
- Aanvullend gebruikersverzoek: bij opstarten alle beschikbare tarieven bekijken,
  opnieuw pieken bepalen en daarna vastzetten. Geïmplementeerd: herselecteer de
  toekomstige blokken één keer per start zodra de betreffende dagprijzen volledig
  zijn. Wacht bij ontbrekende prijzen met herselecteren en behoud de oude planning.
  De actieve start en het werkelijke laatste einde blijven beschermd. Dit vervangt
  de eerdere afspraak om toekomstige starttijden ook na herstart vast te houden.
- Lokaal: 42 gerichte regressies geslaagd, inclusief oude uitgeschakelde optie,
  herstart, ontbrekende/onvolledige prijzen, eenmalige herselectie en pauze.
  Vergelijkingsgrafiek met tarieven 18 oktober: oud opgeslagen klein blok
  15:45–16:00 vervalt voor 17:15–22:15. Aangenomen laatste einde 10:00,
  herstart 13:00, maximum 5 uur, pauze 5 uur, piekdrempel 10%.
  Dit is een scenario met echte tarieven, geen reconstructie van live opslag.
- De gebruiker heeft op 19 oktober deze wijziging en vergelijkingsgrafiek
  goedgekeurd en opdracht gegeven naar main te pushen.
- Nog open: installatie en live controle in Home Assistant.

### Goedgekeurde wijziging: zelfstandige verbruiksplanner — 18 oktober

- Nieuw plannertype `demand`, zonder accu- of Solcastvereiste. Selecteer een
  optionele totaalmeter en meerdere apparaatmeters. Elke apparaatmeter heeft
  een eigen configuratiestap met kloktijd/weekritme leren, vaste starttijd of
  offset ten opzichte van het goedkoopste aaneengesloten blok, plus weekdagen
  voor expliciet ingeplande apparaten. Blokduur en hele-uurstart zijn instelbaar.
- Eén sensor publiceert het dagtotaal, drie dagen kwartierwaarden en dezelfde
  tijdreeks per component. Reeksen blijven live beschikbaar, niet in Recorder.
- Historie: Wh/kWh, total en total_increasing, tot 28 dagen uit Recorder met
  uurcache. Minimaal twee volledig gedekte dagen per component nodig. Kleine
  getekende total-correcties blijven meetellen; reset bij total_increasing is
  afzonderlijk behandeld. Dubbele tijdstempels gebruiken de laatste stand.
  Gaten boven 75 minuten en ongeldige metingen leveren ontbrekende dekking op.
  Dagen met zomer-/wintertijdwisseling worden niet als normale leerdag gebruikt.
- Weekdagprofiel: maximaal vier gelijke weekdagen indien minstens twee aanwezig,
  anders maximaal veertien recente dagen. Geplande apparaten houden hun gemeten
  basislast en verschuiven het gemiddelde actieve profiel vanaf het eerste
  actieve historische uur. Geen verzonnen apparaatvermogen of vaste cyclusduur.
  Uurmetingen, meerdere dagelijkse cycli en veranderende verwarmingsvraag
  begrenzen de nauwkeurigheid; kwartieruitvoer is geen kwartiermeetresolutie.
- Restverbruik is historische totaalmeter minus de gekozen apparaten op dezelfde
  gedekte uren. Dubbele bronnen en apparaten boven het totaal worden afgewezen.
  Zonder totaalmeter worden uitsluitend de geselecteerde apparaten voorspeld.
- Bij onbekende toekomstige prijzen gebruikt dat apparaat expliciet zijn
  historische kloktijdprofiel; bronstatus vermeldt deze terugval. Geen willekeurige
  'goedkoopste' start uit geschatte vlakke prijzen. Er worden geen apparaten bediend.
- Accuplanner: optionele selectie `demand_forecast_sensor` vervangt het interne
  vraagmodel en de prijsverschuiving. Bestaande entries zonder selectie behouden
  hun oude werking. De accuplanner past alleen zijn verbruiksmarge één keer toe.
  Contractversie, kWh-eenheid, eindige/niet-negatieve waarden, tijdzones, overlap,
  horizonbedekking en actualiteit (maximaal twee uur) worden gecontroleerd.
  Bij ontbrekende/ongeldige bron: wachten, geen nulvraag als bruikbare prognose.
- Lokale controle: volledige regressiesuite geslaagd (267 tests), aangevuld met
  vijf nieuwe regressies voor externe bronkoppeling, sensoren, DST en tellerreset:
  272 unieke geslaagde tests. De latere gerichte hercontroles slagen. Configuratie
  en bronverwerking zijn lokaal getest; grafiekdata is onafhankelijk doorgerekend
  en blijft binnen 20–100% SOC. Kaart en grafiektemplate zijn niet gewijzigd.
- Controlegrafiek gebruikt synthetische apparaatmetingen en prijzen: vaatwasser
  11:00, warmtepomp 13:00, koken 17:30, 7,2 kWh restverbruik per dag. Totaal 13,8
  kWh/dag, in de accu 16,56 kWh inclusief 20% marge. Geen zon, 10 kWh accu, 60%
  begin-SOC, veilige grens 20%, laden/ontladen 3 kW. Geen claim over nauwkeurigheid
  van echte apparaatprognoses: de aangeleverde CSV bevat alleen totaalverbruik.
- De gebruiker heeft de concrete wijziging en grafiek goedgekeurd en op
  19 oktober opdracht gegeven deze naar main te pushen.
- Nog open: installatie en live HA-
  controle met de werkelijk gekozen sensoren en bestaande apparaat-automatiseringen.

### Goedgekeurde wijziging: weekritme en flexibele vraag — 18 oktober

- Gewenst: bovenstaande combinatie van weekritme en prijsafhankelijk gedrag.
- Geïmplementeerd: maximaal vier recente metingen per weekdag/uur. Na minstens
  twee herhaalde verhogingen boven vergelijkbare dagen weegt dat weekuur
  zwaarder. Bestaande opslag zonder deze metingen blijft werken en leert verder.
- De verhoging van een weekuur boven andere vergelijkbare dagen wordt in de
  prognose als vermoedelijke routine beschermd tegen de prijsverschuiving.
  Het overige deel blijft gedeeltelijk verschuifbaar. Dit is een benadering,
  geen herkenning van individuele apparaten of gegarandeerde wasstart.
- Alleen volledig bekende uurprijzen tellen voor verschuiven; bij minder dan
  5 cent prijsverschil blijft het profiel staan. Geen verplaatsing naar een
  duurder uur, verstreken uur of het reeds begonnen uur. Dagenergie blijft gelijk.
- Goedgekeurd tijdvenster: flexibele werkzaamheden tussen 08:00 en 23:00.
  De bestaande correctie op dagverbruik blijft behouden.
- Analyse: CSV van 1 oktober 00:00 tot 18 oktober 13:30 lokale tijd; geen volle
  maand, twee dinsdagen. Kleine negatieve tellercorrecties tellen met hun teken
  mee. Intervallen boven 75 minuten en sprongen groter dan 10 kWh worden voor
  deze analyse uitgesloten, evenals onvolledig gedekte uren. Dit verandert
  de live tellerverwerking niet. Ontbrekende dekking is geen nulverbruik.
- Walk-forward controle met de later aangeleverde prijshistorie, op negen
  volledige toetsdagen (9–17 oktober), na zeven volledige trainingsdagen:
  gemiddelde absolute uurfout 0,3664 naar 0,3625 kWh, circa 1,1% verbetering.
  Dagfout circa 4,59 kWh blijft gelijk (afrondingsverschil <0,001 kWh).
  Elke toetsdag gebruikt uitsluitend eerdere verbruiksdagen; bruikbare uren
  van onvolledige dagen leren wel mee. Bij dubbele tijdstempels geldt de
  laatste tellerstand. Dit toetst dagvooruitprofielen met werkelijke tarieven,
  zonder veiligheidsmarge en actuele dagcorrectie; het is geen reconstructie
  van de eerder live getoonde voorspellingen. Aanname: dagtarieven vooraf
  bekend. Publicatiemomenten zijn niet uit de export af te leiden.
- Lokale controles: 111 gerichte tests, na correctie van een nieuwe test
  slagen de 33 prognosetests; de overige 76 waren reeds geslaagd. Grafiek
  en twee analysetests slagen. De definitieve grafiek gebruikt verbruik van
  vóór 16 oktober als training en echte tarieven van 16–17 oktober.
  Zon blijft synthetisch; aannames 10 kWh, 60% SOC/reserve, 20% minimum, 3 kW,
  EUR 0,08 minimumwinst, EUR 0,11 aftrek, geen extra prognosemarges.
  Onafhankelijke energiecontrole blijft binnen 20–100% SOC.
- De gebruiker heeft op 18 oktober de concrete wijziging en vergelijkingsgrafiek
  goedgekeurd en opdracht gegeven naar main te pushen.
- Nog te testen: nauwkeurigheid op langere historie met meer herhalingen en
  live Home Assistant. De CSV is niet automatisch in Home Assistant geïmporteerd.

### Goedgekeurde wijziging: grote pieken krijgen voorrang — 18 oktober

- Gebruiker bevestigt: sla een kleine eerdere top over wanneer die de grotere
  piek door de verplichte pauze verdringt. Dit vervangt de chronologische
  prioriteit voor nieuw te vinden pieken. De bestaande procentuele drempel blijft.
- Geïmplementeerd: bepaal kandidaatblokken inclusief vervroegd einde; kies bij
  overlap/pauzeconflict eerst de grootste piekhoogte boven de omliggende dalen.
  Gelijke hoogte krijgt de vroegste start. Retourneer gekozen blokken op tijd.
  Bestaande vastgezette blokken behouden hun start; geen nieuwe globale daglimiet.
- Controle met tarieven 18 oktober en aangenomen werkelijk einde 10:00, maximum
  5 uur en pauze 5 uur: 17:15–22:15 rond top 18:45, in plaats van 15:45–16:00.
  Dit is een scenario; het live bewaarde blok 18:30–21:30 blijft vast.
- 31 gerichte piekregressies geslaagd, naast de 6 sensortests van de onderstaande
  wijziging. De test met 0% geeft nu 5 in plaats van 6 blokken door prioriteit.
  De pauzetest gebruikt verder gescheiden pieken zodat beide zelfstandig passen.
- De gebruiker heeft de gecombineerde wijziging en grafiek op 18 oktober
  goedgekeurd en opdracht gegeven naar main te pushen.
- Nog open: installatie en live verificatie. Grafiekgenerator en template ongewijzigd.

### Goedgekeurde wijziging: gerichte sensordetails — 18 oktober

- Gebruiker wil Planner Score verwijderen. De entiteit wordt niet meer aangemaakt;
  setup verwijdert de bestaande registratie uitsluitend via de eigen unique ID.
- Home Demand Today behoudt de bestaande totale prognose voor vandaag in kWh.
  Attributen bevatten alleen vandaag, de uurprognose van vandaag en bronstatus/
  fouten van total_energy_sensor. Accu-, prijs- en planningsdetails blijven op
  Battery Strategy. De uurreeks blijft uitgesloten van Recorder.
- Price Window Start toont next_price_window_start en next_price_window_end voor
  het blok ná het geselecteerde blok. Zonder bekend volgend blok zijn ze leeg.
  Bij goedkope selectie wordt hiervoor het bekende goedkoopste blok morgen gebruikt.
- Gebruiker bevestigt 5 uur pauze vanaf uitschakelen. 10:00 uit betekent op zijn
  vroegst 15:00 aan; met aangeleverde tarieven kiest een verse berekening 15:45.
  Het live vastgezette blok 18:30–21:30 blijft vast, volgens eerdere afspraak.
  Vorig werkelijk blokeinde ontbreekt: exacte oorzaak van 18:30 niet bewezen.
  Live opgeslagen grens 0,406 wijkt af van 0,384 bij de huidige getoonde 10%.
- Zes gerichte sensortests geslaagd, inclusief registratieopschoning, volgende
  blokken, bronfiltering, dagfiltering en behoud van uitgebreide strategiedetails.
- Plannerberekeningen ongewijzigd. Controlegrafiek toont de aangeleverde tarieven
  met het live opgegeven blok 18:30–21:30, 5 uur maximum en 5 uur pauze.
- Samen met de voorrang voor grote pieken goedgekeurd op 18 oktober.
- Nog open: installatie en live verificatie.

### Lokale wijziging: piekgroepen en minimale duur - 22 oktober

- Goedgekeurde wens: neem lagere latere toppen in dezelfde piekgroep mee.
  Gebruik voor de venstergrens het volgende dal plus het ingestelde percentage
  van het verschil tussen dat dal en de hoofdtop. 50% is halverwege.
  Dit vervangt de eerdere dagdrempel voor het inkorten van het venster.
  De bestaande selectie van significante hoofdtoppen op dagverschil blijft.
- Geimplementeerd: kort beide flanken in binnen het duurste maximale blok.
  Overbrug tussendips tot de laatste kwalificerende top voor het volgende dal.
  De hoofdtop blijft inbegrepen, ook een vlakke top bij 100%.
  Hele-uurstarts ronden terug; maximumduur en minimale pauze blijven gelden.
- De dalherkenning volgt de daling tot een herstel van minstens de helft van
  die daling, nadat minstens de helft van de gemeten prominentie is gedaald.
  Kleine rimpels breken de groep daardoor niet op. Stop bij ontbrekende data.
  Deze structurele herkenningsregel is een implementatiekeuze, geen extra
  gebruikersinstelling.
- Nieuwe expliciete keuze: instelbare minimale piekduur, standaard 60 minuten.
  Sla kortere toekomstige blokken over; verleng ze niet. 0 schakelt het
  duurfilter uit. Bij een minimum boven het maximum passen geen nieuwe blokken.
  Een actief blok wordt niet wegens deze minimumduur afgebroken.
- Bestaande toekomstige blokken uit de oude versie worden eenmalig opnieuw
  gekozen zodra volledige dagprijzen beschikbaar zijn. Actieve en historische
  starts blijven vast; geen herselectie op ontbrekende of overlappende prijzen.
- Echte tarieven van 22/23 oktober, 50%, maximaal 5 uur, 5 uur pauze,
  kwartierstarts en minimum 60 minuten: avond 17:15-21:45, ochtend 06:30-10:15.
  Ochtendtop EUR 0,398, volgend middagdal EUR 0,239, grens EUR 0,3185/kWh.
  De lagere toppen om 09:00 en 10:00 blijven binnen hetzelfde ochtendblok.
  De avond eindigt met de nieuwe regel 30 minuten eerder dan de oude planning.
- Controle: 45 gerichte prijspiektests geslaagd. Inclusief echte tarieven,
  tussendips, afzonderlijke dalen, minimale duur, exacte grens, uitschakelen
  van het filter, herstart, oude/opgeslagen/actieve blokken en prijsuitval.
  Syntax en Nederlandse/Engelse instellingsteksten gecontroleerd.
  Oude drempelverwachtingen zijn aangepast aan deze expliciete nieuwe regel.
- Grafiek hergebruikt scripts/visualize_battery.py en de bestaande template.
  De gebruiker heeft op 22 oktober de definitieve vergelijking inclusief de
  kortere avond en minimumduur goedgekeurd en opdracht gegeven naar main
  te committen en pushen.
  Nog open: installatie/live controle in Home Assistant.

### Goedgekeurde wijziging: dure piekblokken eerder stoppen — 18 oktober

- Gebruikersverzoek: ingestelde lengte (hier 5 uur) is een maximum. Stop na
  de piek eerder als de prijs weer normaal is, zodat de kachel vaker kan werken.
- Gebruiker kiest als grens het omliggende dal plus de ingestelde piekdrempel.
  Geïmplementeerd: hoogste van beide dalbodems uit de bestaande piekhoogtemeting
  plus ingesteld percentage van hoogste minus laagste bekende piekdagprijs.
  Stop bij het eerste tariefinterval na de top op of onder deze grens.
- Kies eerst het bestaande duurste blok; behoud de start en kort het einde in.
  Sla de grens en werkelijke duur/gemiddelde prijs op. Nooit opnieuw verlengen.
  Minimum pauze geldt vanaf het eerdere einde; daarna kunnen meer pieken passen.
- Dit vervangt de eerdere eis om ook actieve eindtijden volledig vast te houden:
  actieve en toekomstige blokken mogen korter worden. Een reeds gepasseerde
  grens stopt een actief blok nu; herschrijf geen historische eindtijd.
  Ontbrekende/overlappende tarieven mogen geen vervroegde stop veroorzaken.
  Goedkope blokken houden hun vaste duur; kleine-blokkenopschoning blijft apart.
- Tests: 30 gerichte regressies, inclusief migratie, herstart, prijsuitval,
  maximumduur, pauze, echte tarieven en eerder afgeronde blokken. De oude
  migratietests gebruiken nu opgeslagen blokken uit de versie vóór deze wijziging.
  Bij 0% passen in de eerdere testdag nu 6 in plaats van 4 korte piekblokken.
- Controlegrafiek: echte tarieven 18 oktober vanaf middernacht, 5 uur maximum,
  aangenomen 1 uur pauze en 10% piekdrempel, zonder opgeslagen live blokken.
  Ochtend 08:30–10:30 in plaats van 08:30–13:30; grens EUR 0,359/kWh.
  Overige nieuwe blokken: 00:00–01:15, 15:45–16:00, 17:15–18:00, 19:00–20:15.
- De gebruiker heeft de concrete wijziging en grafiek op 18 oktober goedgekeurd
  en opdracht gegeven naar main te pushen.
- Nog open: installatie en live verificatie in Home Assistant.
  Grafiektemplate en generator zijn ongewijzigd.

### Goedgekeurde correctie: startsensor volgt gekozen prijsblok — 16 oktober

- Gebruikersverzoek: bij selectie duur moet de startsensor het geselecteerde
  dure blok tonen, bij goedkoop het goedkope blok. Geïmplementeerd via
  selected_price_window, inclusief bijbehorende eindtijd, prijs en duur.
- Naam gewijzigd naar Price Window Start. Bestaande unique ID/entity-ID en
  legacy attribuut cheapest_price_window_start blijven behouden voor bestaande
  automatiseringen; selected_price_window_start geeft dezelfde start weer.
- Zonder geselecteerd blok is de timestamp leeg, zonder terugval op goedkoop.
- Twee gerichte sensortests geslaagd: goedkope selectie, dure selectie,
  wisselend geselecteerd blok, ontbrekend blok en consistente attributen.
- Controlegrafiek gebruikt aangeleverde tarieven, 5 uur, aangenomen standaard
  pauze 1 uur en piekhoogte 10%, zonder opgeslagen blokken. De plannerberekening
  zelf is ongewijzigd. Live instellingen/opgeslagen piekblokken ontbreken.
- De gebruiker heeft de concrete wijziging en grafiek op 16 oktober goedgekeurd
  en opdracht gegeven naar main te pushen.
- Nog open: installatie en live controle in Home Assistant.

### Goedgekeurde correctie: duidelijke pieken via relatieve piekhoogte — 16 oktober

- Gewenst: in het getoonde voorbeeld verwacht de gebruiker twee duidelijke
  pieken (ochtend en avond). Kleine schommelingen moeten niet zelfstandig
  meetellen. Dit vervangt de eerdere werking waarbij iedere lokale top telt;
  het is geen limiet van twee pieken per dag en gebruikt geen rollend gemiddelde.
- De gebruiker kiest een instelbaar percentage van het prijsverschil, geen
  vaste grens in cent/kWh. Geïmplementeerd: piekhoogte boven de hoogste van
  de twee omliggende dalbodems, vergeleken met een percentage van de hoogste
  minus laagste bekende prijs van de lokale dag van de piek. Zoek aan beide
  kanten tot een hogere top of een datagat; kleine rimpels op een grotere
  piek krijgen daardoor niet de hoogte van de grote piek toegekend.
- Het percentage is instelbaar van 0 tot 100; 0 schakelt het hoogtefilter uit.
  Standaard 10% is de gekozen implementatiestandaard. Morgen heeft een eigen
  prijsverschil en verandert de drempel voor vandaag niet.
- De gebruiker kiest het verwijderen van kleine, nog niet gestarte blokken
  en vraagt ook dit instelbaar te maken. Daarvoor is een aparte schakelaar
  toegevoegd, standaard aan. Behoud de begin- en eindtijd van een actief blok
  en van toekomstige blokken die nog een voldoende hoge piek omvatten.
- Beoordeel opgeslagen blokken alleen opnieuw als alle tarieven van de
  betreffende lokale dag(en) volledig beschikbaar zijn. Bij ontbrekende
  prijzen blijven ze behouden. De schakelaar uit bewaart ook kleine blokken.
  Verwijderde toekomstige blokken mogen geen fictieve zoekgrens achterlaten;
  bewaar het einde van het laatste voltooide blok voor de minimale pauze.
  Bij oude opslag zonder herstelbaar voltooid einde wordt conservatief vanaf
  nu een volle pauze gehanteerd als een toekomstige zoekgrens vervalt.
- Gecontroleerd: 36 gerichte tests geslaagd, inclusief dezelfde echte prijzen,
  0/10/50%, meerdere duidelijke pieken, negatieve prijzen en schaalverandering,
  daggrenzen, oude opgeslagen blokken, de opschoonschakelaar, actieve blokken,
  ontbrekende tarieven en behoud van duur, pauze en prijsvensterwerking.
- Controlegrafiek: dezelfde aangeleverde prijzen van 10 oktober, doorgerekend
  vanaf 00:00, 3 uur hoog en minimaal 2 uur laag. Met 10% blijven 07:00–10:00
  en 18:00–21:00 over. De topverschillen zijn 6,1 en 7,2 cent; de drempel is
  ongeveer 2,2 cent. Grafiekgenerator/template zijn ongewijzigd, daarom geen
  herhaalde browsercontrole. Alleen lokaal getest.
- De gebruiker heeft de concrete correctie/grafiek op 16 oktober goedgekeurd
  en opdracht gegeven te pushen.
- Nog open: installatie en live controle in Home Assistant.

### Goedgekeurde wijziging: opeenvolgende dure prijspieken — 16 oktober

- Gewenst: de prijsvensterplanner zoekt lokale prijstoppen, zonder rollend
  gemiddelde (dit vervangt het aanvankelijke verzoek om een gemiddelde).
  Kies per piek de duurste aaneengesloten X uur rond die piek. Leg gevonden
  blokken meteen vast en zoek daarna de volgende piek; herberekeningen en
  herstarts mogen de gevonden blokken niet vooruit schuiven of verlengen.
- De bit mag nooit langer dan de ingestelde X uur aaneengesloten hoog zijn.
  De minimale lage tijd tussen blokken is afzonderlijk instelbaar.
- Lokaal geïmplementeerd: opeenvolgende gelijke topprijzen vormen één piek,
  bevestigd door lagere bekende prijzen aan beide kanten. Ook kleine lokale
  toppen tellen mee; er is geen minimumhoogte of gemiddelde als drempel.
  Alleen volledig met bekende tarieven gedekte blokken worden vastgelegd.
  Bij gelijke blokgemiddelden wordt het vroegste geschikte blok gekozen.
- De zoekvolgorde is chronologisch. Een piek waarvoor geen volledig blok past
  ná het vorige blok plus de vereiste pauze wordt overgeslagen. De planner
  zoekt verder; hij plakt blokken nooit aan elkaar en vult geen ontbrekende
  tarieven in om een piek te kunnen plannen. Daggrenzen beperken de piekzoeker
  niet. De keuze voor goedkoopste uren behoudt haar bestaande werking.
- De pauze is instelbaar in kwartierstappen van 0,25 tot 48 uur, standaard
  1 uur. Deze keuze is een implementatiestandaard, geen opgegeven gebruikerswaarde.
  Instellingen gelden voor nieuw te vinden blokken; bestaande blokken blijven
  vaststaan. Alleen een verlaagde maximale blokduur kort bestaande blokken in
  als ze anders de nieuwe bovengrens zouden overschrijden. Verhogen verlengt niet.
- Begin/einde worden met aparte tijdcallbacks gepubliceerd, ook zonder een
  nieuwe plannerupdate. Vastgelegde blokken blijven beschikbaar bij tijdelijk
  weggevallen tarieven. De gedeelde opslag van accu- en prijsplanners gebruikt
  een lock, zodat gelijktijdig opslaan geen nieuwe piek- of accustatus verliest.
- Lokaal: 31 gerichte regressies geslaagd, inclusief maximumduur, instelbare
  pauze, kwartierprijzen, negatieve prijzen, onvolledige prijzen, herstart,
  bronuitval, wintertijd, schakelen op de eindtijd en behoud van accustatus.
  De bestaande grafiekgenerator/template ondersteunt nu ook prijspiekblokken
  en een hoog/laag-lijn. Desktop- en mobiele controles voor beide grafiektypen
  slagen, inclusief legenda-interactie; geen JavaScript-fouten.
- Controlegrafiek: echte aangeleverde prijzen van 10 oktober, doorgerekend vanaf
  00:00 met 3 uur per blok en minimaal 2 uur pauze. Deze instellingen zijn een
  voorbeeld. De accuplanning blijft met dezelfde eerdere replay-invoer gelijk.
- De gebruiker heeft op 16 oktober expliciet opdracht gegeven deze wijziging
  te pushen. Controlegrafieken zijn vóór publicatie getoond.
- Nog open: installatie en live verificatie van de bit in Home Assistant.

### Goedgekeurde wijziging: thermostaatgedeelte verwijderen — 16 oktober

- Gewenst: de gebruiker vraagt het volledige thermostaatgedeelte te verwijderen.
  Accu- en prijsvensterplanning blijven beschikbaar met hun bestaande werking.
- Geïmplementeerd: thermostaatkeuze, instellingen, climate-entiteit, bijbehorende
  sensoren, verwarmings-/koelaansturing, eco-/voorverwarmplanning en het koelmodel
  verwijderd. Ook de bijbehorende resultaatvelden, runtime-toewijzingen,
  vertalingen en documentatie zijn opgeschoond.
- Bestaande thermostaatconfiguraties worden bij setup geweigerd en kunnen niet
  via de opties als accuplanner worden geopend. Ze moeten in Home Assistant
  worden verwijderd. De update bedient bestaande schakelaars niet; actieve
  verwarmings- of koelregeling moet vóór installatie elders worden overgenomen.
- Lokaal gecontroleerd: 205 bestaande Python-tests en vier nieuwe controles
  slagen. Nieuwe controles dekken oude configuraties, configuratie-/optieflows,
  prijsvensterplanning en updates zonder prijssensor. Diffcontrole slaagt.
- Replay van de aangeleverde prognoses van 10 oktober 09:15: 20% SOC, 10 kWh,
  20% veilige grens, 60% reserve, minimumwinst EUR 0,10/kWh, laden 2,5 kW,
  ontladen 3 kW, zonder extra prognosemarges. Alle behouden resultaatvelden
  zijn exact gelijk aan de versie vóór verwijdering. De vaste vergelijkingsgrafiek
  toont deze berekende planning, inclusief de afzonderlijke vooruitblik.
- De gebruiker heeft de concrete wijziging/grafiek op 16 oktober goedgekeurd.
- Nog open: installatie en live controle in Home Assistant. De kaart en de
  grafiektemplate zijn niet gewijzigd; daarom geen herhaalde browsercontrole.

### Goedgekeurde wijziging: gemiddelde winst over de netaanvulling — 10 oktober

- De gebruiker heeft bevestigd dat de minimumwinst gemiddeld over de volledige
  netaanvulling moet worden getoetst. Het overslaan van een niet rendabel vol
  te laden nieuwe cyclus blijft gelden, nu met deze gewijzigde winstdefinitie.
- Geïmplementeerd: gewogen importkosten met aftrek van gelijktijdige PV,
  toewijzing van beschikbare latere afname op waarde en toetsing van het totale
  voordeel. Na het bundelen van laaduren wordt dezelfde toets herhaald.
  De afzonderlijke kandidaatselectie eist niet meer in elk netlaadkwartier
  de hele minimumwinst; de volledige aanvulling moet gezamenlijk voldoen.
- Replay van dezelfde 20%-meting: vandaag circa 100% bereiken, met netladen
  vooral 12:00–13:00 en 13:45–15:00, en een laatste klein restant om 17:00.
  Daarna ontladen tot circa 60%; morgen geen volledige rendabele cyclus.
  De oorspronkelijke prognose geeft circa 4,54 kWh netinkoop tegen gemiddeld
  12,88 cent. Toegerekende beschikbare afname geeft circa 12,65 cent gemiddeld
  voordeel. Bij uitsluitend het getoonde ontladen tot 60%, zonder waarde voor
  de resterende voorraad, resteert circa 10,34 cent voordeel per gekochte kWh.
- Nieuwe controles: gemiddelde marge op/onder de grens, geen PV-subsidie,
  geen dubbele afname/vermogen of hergebruik van bestaande voorraad en
  onafhankelijke kosten-/energiecontrole van het uitgegeven plan. De eerdere
  afwijzingsreplay gebruikt nu expliciet 15 cent minimumwinst in plaats van
  10 cent; de aangeleverde bronmeting is ongewijzigd en de nieuwe 10-centreplay
  controleert juist dat de volle lading wordt toegestaan.
- Ook de oudere prijsankerreplay en de synthetische test voor vrije ruimte
  na huisverbruik zijn aangepast aan hun nu positieve gemiddelde rendement:
  zij controleren volledige lading en fysieke grenzen, inclusief herhaalde
  updates. Een opdracht met nul werkelijke netinkoop kan de zonneladingstoets
  niet omzeilen via een triviaal gemiddelde van nul kosten en nul opbrengst.
- De SOC-feedbacktest vond en verholp een extra fout: energie die al binnen
  de lopende laadfase is geladen, mag niet als oudere voorraad de eigen
  resterende netaanvulling wegdrukken. Bij een actieve zonne-/netlaadfase
  wordt die voorraad niet opnieuw van de afname voor de aanvulling afgetrokken;
  de gemiddelde winsttoets voor de nieuwe netenergie blijft verplicht.
- Eindcontrole: de brede ronde omvatte 212 tests; alleen de nieuwe
  SOC-feedbacktest faalde. Na de correctie zijn 89 gerichte regressies
  gecontroleerd, inclusief 34 opeenvolgende kwartierupdates tot vol, volledige
  cycli, reserve en herstart. Eén oude synthetische afwijzingsverwachting is
  expliciet naar 15 cent gezet omdat dezelfde cyclus bij gemiddeld 8 cent
  terecht slaagt; de gerichte herhaling slaagt. De overige gerichte controles
  slagen. Grafiekdata zijn met de definitieve uitvoer vergeleken; diffcontrole
  slaagt. Alleen lokaal getest, geen wijzigingen aan de weergavecode.
- De gebruiker heeft de concrete vergelijkingsgrafiek op 10 oktober
  goedgekeurd en opdracht gegeven naar main te committen en pushen.
- Nog open: installatie/live verificatie in Home Assistant.

### Goedgekeurde wijziging: onvolledige nieuwe cycli overslaan — 10 oktober

- De 20%-meting van 10 oktober 09:15 is gereproduceerd met aangeleverde
  tarieven/prognoses, 10 kWh, 20% veilige grens, 60% reserve, 10 cent
  minimumwinst, 2,5 kW laden en 3 kW ontladen, zonder extra prognosemarges.
- De uitvoerbare zonnelading bereikt ongeveer 54,6%. De oude vooruitblik
  behandelde deze zonnevoorraad als een lopende netcyclus en voegde om 17:00
  alsnog een halfuur netladen toe, hoewel de volledige netaanvulling eerder
  was afgewezen. Dit is lokaal gecorrigeerd: de vooruitblik bewaart de laadbron
  en uitsluitend zonneladen activeert die uitzondering niet op basis van SOC.
- De correctie maakt de accu niet kunstmatig vol: de ontlading wordt uit de
  werkelijk gesimuleerde eindlading berekend. De netaanvulling van ongeveer
  4,54 kWh voldoet in deze reconstructie niet aan de volledige winsttoets.
  Morgen ontbreken bekende tarieven; ook dan is de zonnebijdrage onvoldoende
  voor een volle accu vanaf 20%. De gebruiker koos vervolgens expliciet voor
  het overslaan van de hele nieuwe cyclus als volledig rendabel laden niet
  haalbaar is. Geen toestemming aangenomen om
  onrendabel netladen toe te voegen of met niet-geladen energie te ontladen.
- Lokaal slagen 17 gerichte tests: nieuwe meting en zonnefeedback, volledige
  winst/reserve en dagcyclusregressies. Vaste vergelijkingsgrafiek gegenereerd;
  ongewijzigde weergavecode, daarom geen herhaalde browsercontrole.
- Aanvullend lokaal geïmplementeerd: controleer na de netwinsttoets of de
  geselecteerde energie de volledige nieuwe lading dekt. Zo niet, sla die
  gelegenheid over zonder fictieve cyclus of reservevrijgave. Een volgende
  geschikte volledige zonnecyclus blijft mogelijk. Reeds lopende lading met
  aanwezige energie wordt niet vanwege een tegenvallende prognose afgebroken.
- De bestaande uitzondering voor onvermijdelijke restenergie blijft behouden:
  die energie telt mee voor vol laden. Bij de winsttoets voor een volgende
  lading wordt ook mogelijke rendabele export vóór die lading meegenomen;
  reeds afgegeven energie mag de aanvulling niet blokkeren. Huis en export
  delen daarbij hetzelfde vermogensbudget en de oude exportprijsgrens blijft.
  Geschikte uren na een duurder onderbrekingsblok mogen samen een volledige
  cyclus vormen. Vier oude synthetische testverwachtingen zijn expliciet
  aangepast: geen onvolledige nieuwe zonnecyclus en geen netcyclusuitzondering
  op basis van alleen lopend zonneladen. Bronmetingen zijn niet gewijzigd.
- Met deze keuze blijft de aangeleverde 20%-meting op 20% voor de hele horizon;
  zowel vandaag als morgen vervalt de nieuwe gedeeltelijke lading. De reserve
  verplicht niet tot bijladen. Aanvullende regressie controleert behoud van
  60% over herberekeningen en een volledige zonnecyclus na een overgeslagen dag.
- De gebruiker heeft de gewijzigde vergelijkingsgrafiek op 10 oktober
  goedgekeurd en opdracht gegeven naar main te committen en pushen.
- Nog open: installatie en live verificatie in Home Assistant.
- Eindcontrole van deze volledige-cycluswijziging: alle 207 Python-tests
  geslaagd. De vaste grafiek is opnieuw gegenereerd met de definitieve code
  en houdt in deze meting overal 20% aan. Diffcontrole geslaagd. Alleen lokaal
  getest; geen frontendwijziging of herhaalde browsercontrole.

### Lokale werkwijze en beoordeling meting — 9 oktober

- De compactere controleprocedure is vastgelegd in dit document en AGENTS.md.
  Er is voor deze beoordeling geen plannercode gewijzigd.
- De meting van 9 oktober 07:15 bevat geen uitvoerbare laadopdracht en houdt
  de 60%-reserve vast. Het zonneladen op 10 oktober 10:00–17:00 staat uitsluitend
  in de vooruitblik, met geschatte prijzen. Onafhankelijke integratie met het
  bestaande visualisatiescript (laden 2,5 kW, ontladen 3 kW) geeft circa
  4,17 kWh lading, van 20,05% naar 61,70%; de accu wordt dus niet vol.
- De geschatte importprijs is EUR 0,24174/kWh en de exportprijs EUR 0,12174/kWh.
  Dat geeft voor eigen verbruik 12 cent voordeel op zonnelading, tegenover
  10 cent minimumwinst. Netinkoop tegen hetzelfde daggemiddelde geeft geen
  voordeel. Dit is geen bewijs dat de volledige zonnelading later rendabel
  wordt verbruikt; een controle op de volledige netaanvulling is niet hetzelfde
  als een volledige afnametoets voor zonnelading. Nieuwe bekende tarieven en
  prognoses kunnen de vooruitblik wijzigen.
- Alleen de aangeleverde planning doorgerekend; geen nieuwe plannerreplay,
  volledige testsuite of live Home Assistant-controle nodig voor deze
  documentatiewijziging. Nog niet gecommit/gepusht.

### Goedgekeurde wijziging: volledige winsttoets en herstel van reserve — 8 oktober

- De gebruiker bevestigt de strengere toets voor een volledige nieuwe
  netaanvulling en heeft de minimumwinst in de UI op EUR 0,10/kWh gezet.
  Zonder rendabele aanvulling moet ook een lopende ontlading op 60% stoppen.
- Gereconstrueerd met de aangeleverde 90%-meting van 8 oktober 19:30 en
  minimumwinst 0,10: de oude code houdt nog een klein netlaadblok over en
  geeft de reserve vrij. De gebruiker meldt met nieuwere invoer geen laadblok;
  die nieuwere sensoruitvoer is niet aangeleverd.
- Lokaal geïmplementeerd: vereis voldoende rendabele afname voor de volledige
  nieuwe netaanvulling; tel de gelijktijdige zonnebijdrage niet als netinkoop.
  Controleer dit ook na het bundelen van laaduren. Een werkelijk lopende
  laadcyclus en de afgesproken negatieve-prijsuitzondering blijven beschermd.
- Latere geschatte tarieven mogen de economische toets ondersteunen binnen
  de bestaande horizon. De bestaande tijdgewogen daggemiddelden blijven
  ongewijzigd. Geschatte inkoopuren blijven uitsluitend vooruitblik; extra
  arbitragecycli houden hun toets op bekende tarieven. Er is geen extra dag
  aan de horizon toegevoegd; de vraag over zo'n uitbreiding staat nog open.
- Daarnaast wordt bij volledig weggevallen uitvoerbare laadopdrachten opnieuw
  met de reserve gerekend. Afgewezen kandidaten mogen geen diepere ontlading
  achterlaten en ook de sensorattributen moeten de herstelde reserve tonen.
- Nieuwe regressies: werkelijke meting bij 8 en 10 cent, updates rond 60%,
  herstart, instelbare reserve, geen duur bijladen onder de reserve, afgewezen
  laadkandidaten en wel/niet voldoende rendabele afname met geschatte tarieven.
  Een volledig rendabele synthetische cyclus blijft de reserve vrijgeven.
- Oudere regressies die een volle nieuwe netlading op basis van een beperkte
  winstkans eisten zijn expliciet aangepast aan de nieuwe eis. Hun werkelijke
  bronmetingen zijn niet gewijzigd. De synthetische continuïteitstest krijgt
  drie rendabele afname-uren voor zijn 3 kWh-cyclus; fysieke grenzen blijven
  apart gecontroleerd. Tests onderscheiden bestaande lading van nieuwe inkoop.
- Vergelijkingsgrafiek: dezelfde aangeleverde tarieven en prognoses, 90% SOC,
  10 kWh, veilige ondergrens 20%, extra reserve 60%, minimumwinst EUR 0,10,
  2,5 kW laden en 3 kW ontladen, zonder aanvullende prognosemarges. De nieuwe
  planning houdt 6 kWh over en bevat geen nieuwe lading op 9 oktober.
- Lokaal gecontroleerd: 203 unieke Python-tests. De volledige eindrun gaf
  één verouderde verwachting: altijd bijna leeg in de 5-oktoberreplay, ook als
  een update geen uitvoerbare aanvulling meer heeft. Deze verwachting is
  vervangen door controle van de herstelde reserve bij iedere update;
  daarna slagen alle tien gerichte dagcyclusregressies. De overige 202 tests
  slaagden in de volledige eindrun. Frontendtest, diffcontrole en grafiekcontrole
  op desktop/mobiel slagen; de grafiek is met de definitieve uitvoer vergeleken.
- De gebruiker heeft de concrete vergelijkingsgrafiek op 8 oktober goedgekeurd
  en opdracht gegeven deze wijziging naar main te committen en pushen.
- Nog open: installatie en live verificatie in Home Assistant.

### Goedgekeurde correctie: lopende netlading blokkeert avondontlading — 5 oktober

- Gewenste werking opnieuw bevestigd: eerst de dure avond en het verbruik
  tot de volgende ochtend uit de accu leveren, daarna een nieuwe daglading
  met zon en rendabele netaanvulling. Geen kleine nachtelijke bijlaadcycli.
- De meting van 16:02, 93% SOC, is gereproduceerd met een actieve netlaadfase.
  De uitzondering voor het afmaken van die fase werd ook toegepast op latere
  laadcycli. Onvoldoende rendabele nachtcycli hielden daardoor ontladen tegen;
  die laadopdrachten zelf vielen vervolgens weg doordat de accu nog vol zat.
- Lokaal beperkt tot de lopende cyclus. Daarnaast worden bewaarde fasegrenzen
  opnieuw bepaald uit de actuele opdrachten; een oude eindtijd wordt niet
  meer als fictieve laadopdracht toegevoegd. De cyclusvergrendeling blijft
  echte laadpauzes beschermen, ook bij herberekeningen en herstart.
- Dezelfde meting geeft nu netladen tot 16:19, ontladen vanaf 16:30 tot morgen
  09:00 en circa 23,54% SOC. Het voorspelde huisverbruik gebruikt 7,646 kWh;
  het restant hoeft niet onrendabel geëxporteerd te worden om 20% te halen.
  Daarna zonneladen, netaanvulling 13:30–14:00 en zon tot circa 16:15, weer vol.
- Grafiek gebruikt echte tarieven en prognoses, 10 kWh, veilige grens 20%,
  laden 2,5 kW, ontladen 3 kW, zonder extra prognosemarge. De niet-aangeleverde
  historische inkoopprijs is voor deze reconstructie aangenomen als EUR 0,211.
- Nieuwe regressies controleren avondontlading, geen nachtelijke bijlading,
  onafhankelijke energiegrenzen en updates met gemeten SOC en opslag/herstart.
  De volledige reeks van 198 Python-tests, frontendtest en browsercontrole
  van de vergelijking op desktop en mobiel slagen.
- De gebruiker heeft de concrete vergelijkingsgrafiek op 5 oktober goedgekeurd
  en opdracht gegeven deze correctie naar main te committen en pushen.
- Nog open: installatie en live verificatie in Home Assistant.

### Goedgekeurde vervolcorrectie: netlading bij weggevallen zonneoverschot — 5 oktober

- De nieuwe meting van 15:39, 92% SOC, heeft geen resterend zonneoverschot.
  De eerdere correctie in 1e176e6 begrensde uitsluitend door zon bepaalde
  laadvensters. Een door netladen bepaald venster selecteerde nog steeds
  goedkopere zon van morgen voor de ontbrekende 0,8 kWh van vandaag.
- Lokaal aangepast: ook netladen stopt zijn selectie vóór de volgende
  zonnedag. Dit begrenst zowel zonneladen als gemengde zon/netaanvulling.
  Zuiver nachtelijk netladen kan over middernacht lopen tot die volgende
  zonnegelegenheid. Latere tarieven blijven beschikbaar voor de winsttoets
  en een afzonderlijke volgende cyclus.
- Regressies met de echte import-/exportprijzen en prognoses: vandaag vol
  bij ontbrekende én bekende oude inkoopprijs, behoud van minimumwinst,
  overgang van de eerdere naar de verlaagde zonneprognose, vijfminutenupdates,
  werkelijke energie-inhoud en herstart tijdens een pauze.
- Synthetisch gecontroleerd: volledige netlading van 22:00 tot 01:00 blijft
  mogelijk, ook wanneer daarna een goedkopere zonnedag volgt.
- Voorbeeld met de aangeleverde 92%-meting: netladen 15:39–15:44 en
  16:00–16:15, tot 100%; daarna ontladen. Aannames blijven 2,5 kW laden en
  3 kW ontladen, zonder extra marges boven op de aangeleverde prognoses.
- Lokaal geslaagd: volledige reeks van 195 Python-tests, frontendtest,
  diffcontrole en browsercontrole van beide plannen op desktop en mobiel.
- De aanvullende 15:52-meting toont dezelfde fout in morgen: slechts 0,8 kWh
  zonnelading in de uitvoerbare cyclus, vervolgens veel late netlading in de
  vooruitblik. De sensor bevat geen ontladen_naar_net-opdracht; zonneoverschot
  tijdens accu_uit kan wel direct worden teruggeleverd.
- Dezelfde lokale correctie geeft met die nieuwe meting morgen zonneladen
  vanaf 09:00 en alleen netaanvulling van 13:30 tot 14:00. De vooruitblik
  begint na de ontlading met de werkelijk gesimuleerde resterende energie.
- Nieuwe regressie controleert dit complete plan, inclusief beide volle
  ladingen, energiegrenzen en geen overlappende opdrachten. De acht gerichte
  tests slagen na deze toevoeging (196 unieke geslaagde Python-tests).
- De gebruiker heeft de concrete vergelijkingsgrafiek voor vandaag en morgen
  op 5 oktober goedgekeurd en opdracht gegeven naar main te committen en pushen.
- Nog open: installatie en live verificatie in Home Assistant.

### Goedgekeurde correctie: onvolledige daglading — 5 oktober

- Gewenste werking bevestigd: het resterende kleine zonneoverschot mag de
  benodigde rendabele netaanvulling voor de lopende laadcyclus niet blokkeren.
- De aangeleverde meting van 14:32, 83% SOC, is gereproduceerd met de echte
  import- en exportprijzen en prognoses. De selectie gebruikte zonnelading van
  6 oktober voor de lopende daglading; de uitvoerbare planning hield daarvan
  alleen 0,064 kWh op 5 oktober over, zonder netaanvulling.
- Lokaal aangepast: een door zon bepaald daglaadvenster selecteert energie
  binnen die dag. Latere tarieven blijven beschikbaar voor de winsttoets;
  door netprijzen bepaalde nachtcycli kunnen nog over middernacht lopen.
- Tijdens een lopende laadcyclus wordt geen fictieve huisontlading tijdens
  laadpauzes bij de benodigde capaciteit opgeteld. Een lopende netlaadcyclus
  blijft ook tijdens pauzes/herstart herkenbaar via de bewaarde cyclusstatus
  en inkoopprijs; minimumwinst wordt opnieuw getoetst.
- Een geselecteerde netlaadopdracht in het lopende kwartier begint direct,
  zodat afronding van SOC de strategie niet een fractie na nu op uit laat staan.
- Nieuwe regressies: vandaag vol vóór avondontlading, vermogen en onafhankelijke
  energiegrenzen, behouden volgende cyclus in de vooruitblik, opeenvolgende
  vijfminutenupdates en herstart tijdens een tariefpauze.
- Grafiek gebruikt de aangeleverde prognoses zonder nogmaals marges toe te
  passen. Aannames: 2,5 kW laden en 3 kW ontladen; 10 kWh capaciteit, veilige
  grens 20%, extra reserve 60% en minimumwinst EUR 0,08 komen uit de meting.
- Lokaal geslaagd: volledige reeks van 190 Python-tests, plus de aanvullende
  test voor netladen over middernacht, frontendtest en grafiekcontrole. De
  correctie bereikt met deze aannames 100% rond 16:45 en ontlaadt vanaf 17:00.
- De gebruiker heeft de concrete vergelijkingsgrafiek op 5 oktober goedgekeurd
  en opdracht gegeven deze correctie naar main te committen en pushen.
- Nog open: installatie en live werking in Home Assistant.

### Minikaart: zichtbare moduskleuren en historisch SOC — 5 oktober

- Nieuwe wens: achtergrondkleuren van de accuplanning beter onderscheidbaar;
  historische details moeten het accupercentage tonen in plaats van planner score.
- Lokaal aangepast: gekleurde modusbanden 28% dekking (was 12%), neutrale
  achtergrond 8%. Afgeronde hoeken en transparante kaart blijven behouden.
- Verduidelijking: moduskleuren horen uitsluitend in de achtergrond; prijsstaafjes
  mogen niet mee verkleuren. Elke prijsstaaf heeft nu een ondoorzichtige basis in
  dashboard-kaartkleur, met daarboven de eigen prijskleur en bestaande dekking
  voor historie/voorspelling. Dit voorkomt kleurmenging met de accuplanning en
  behoudt de vervaagde toekomstkleuren, zonder nieuwe CSS-browservereisten.
- Visuele configuratie heeft `soc_entity` (Accupercentage %). Recorder-geschiedenis
  van die sensor wordt in dezelfde vijfminutenaanvraag meegenomen. Historische
  details tonen de laatste geregistreerde stand op of vóór het begin van het uur,
  met expliciet tijdstip. Geen historisch SOC beschikbaar betekent een streepje;
  niet de huidige stand, planner score of een geschat percentage.
- Frontend- en browsercontroles slagen: historisch SOC, ontbrekende/ongeldige
  standen, kleurweergave op licht/donker thema en behoud van vijfminutenverversing.
  Voorbeeld gebruikt echte verbruikshistorie/prijzen, synthetische zon/prognose/SOC.
  De gebruiker heeft de gecorrigeerde grafiek op 5 oktober goedgekeurd en
  opdracht gegeven naar main te pushen. Live controle na installatie staat open.

### Gewenste minikaart NSPanel Pro — 2 oktober

- Aparte compacte Lovelace-kaart, grafiek maximaal 150 px hoog; altijd vandaag
  van 00:00 tot 23:59. Alleen stroomprijs, huisverbruik en zonneopbrengst.
- Vóór nu uitsluitend gemeten verbruik en zon; na nu voorspellingen in dezelfde
  kleuren, licht vervaagd (aanpassing op expliciet verzoek van 2 oktober).
  Het lopende kwartier wordt bij nu gesplitst. Ontbrekende metingen blijven leeg.
- Batterijmodus zichtbaar als achtergrondkleur. Selectie toont prijs, verbruik,
  zon en modus naast de kolom, rechts in de linkerhelft en links in de rechterhelft.
- Verbruiks- en zonnesensor selecteerbaar in de visuele kaartconfiguratie.
- Aanvulling 2 oktober: uiterlijk volgens het aangeleverde voorbeeld en de
  bestaande kaart: afgeronde prijskolommen met tijdgewogen uurgemiddelden,
  groen/geel/rood volgens dezelfde prijsquantielen, gele zonlijn, paarse
  stippellijn voor verbruik, dubbele schaal, Nu-lijn en witte selectierand.
  Toekomst behoudt de kleuren met lagere dekking; batterijmodus blijft een subtiele achtergrond.
- Gewijzigd 2 oktober: als details open zijn, sluit iedere tik op de kaart het
  venster en de selectierand. Bij gesloten details opent een tik op een kolom de waarden.
  Een update houdt een verborgen selectie verborgen. Pop-up behoudt de oorspronkelijke
  donkere kleur en wordt alleen transparanter; dit vervangt het verzoek om lichter.
- Lokaal geïmplementeerd als `custom:smart-energy-planner-mini-card` in de bestaande
  frontendresource. Meetreeksen uit Recorder voor W/kW-sensoren, kwartiergemiddelden;
  prognose-energie wordt naar gemiddeld kW omgerekend. Geen plannerwijziging.
- Nog te controleren: weergave en aanraken op het echte NSPanel, beschikbare
  meetgeschiedenis in Home Assistant. Voorbeeldgegevens zijn synthetisch.
- Lokaal geslaagd: frontendtests en browsercontrole op 320 en 480 px, maximaal
  150 px hoog, selectie links/rechts, sluiten via pop-up en behoud na updates.
  Voorspellingen behouden dezelfde kleuren met lagere dekking.
- De gebruiker heeft de laatste voorbeeldgrafiek op 2 oktober goedgekeurd en
  expliciet opdracht gegeven deze minikaart naar main te committen en pushen.
- Nieuwe correcties gevraagd na installatie: geen decoratieve kaartachtergrond;
  transparant met behoud van modusbanden. Schaaltekst volgt het dashboardthema.
  Eenheden mogen niet door de schaalwaarden staan. De entiteitskiezer moet bij
  Home Assistant-updates open blijven en de ingevoerde zoektekst behouden.
- Lokaal aangepast: blijvende picker-elementen in de mini-editor en extra ruimte
  boven de schalen. Live controle staat open.
- Nieuwe eis: lichte kaart voor het trage NSPanel; niet vaak verversen.
  Lokaal geïmplementeerd: maximaal één automatische verversing per vijf minuten,
  geen hertekenen bij losse hass-updates, pauze bij verborgen/losgekoppeld dashboard.
  Selectie reageert direct. Hierdoor kunnen Nu en gegevens maximaal vijf minuten
  achterlopen. Meetgeschiedenis gebruikt minimal_response en geparste meetwaarden
  worden gecachet. Aaneengesloten modusbanden delen één SVG-element.
- Lokaal gecontroleerd: frontendtests en browsercontrole van schaalruimte,
  behoud van picker-focus/zoektekst met een testpicker, en 500 hass-updates zonder
  extra hertekenen of geschiedenisaanvragen. Vijfminutenverversing en stoppen bij
  loskoppelen gecontroleerd. De echte HA-kiezer en NSPanel blijven live te testen.
- De gebruiker heeft de gecorrigeerde grafiek en lichte verversing op 2 oktober
  goedgekeurd en opdracht gegeven deze correcties naar main te pushen.
- Nieuw verzoek na installatie: geen kaartrand, kleine afgeronde modusbanden en
  vloeiende lijnen. Geïmplementeerd met rand/schaduw uit, radius 3 en kubische
  interpolatie met behoud van vlakke stukken en gaten in ontbrekende meetgegevens.
- Aangeleverde configuratie gebruikt `sensor.planner_score`,
  `sensor.zonnepanelen_pvenergytotal` en `sensor.totaal_zelf_gebruikte_energie`.
  De gebruiker bevestigde kWh: huisverbruik heeft state_class total en zon
  total_increasing. Recorder-meetreeksen zijn niet aangeleverd.
  De kaart ondersteunt nu ook Wh/kWh: tellerdelta gedeeld door meetduur levert
  gemiddeld kW; total_increasing-reset telt de nieuwe stand. Geen extrapolatie
  na de laatste tellerstand of vervanging door prognoses. Eén uur vóór middernacht
  wordt mee opgehaald om het eerste meetinterval te kunnen berekenen.
- Voor verstreken prijskolommen publiceert de planner de bekende prijzen vanaf
  middernacht in plaats van slechts het afgelopen uur. De planning zelf verandert niet.
  Live controle van deze correcties staat nog open.
- Nord Pool `sensor.nordpool_kwh_nl_eur_3_10_0` is aangeleverd. Een expliciet
  gekozen prijssensor krijgt in de minikaart voorrang voor de volledige dagprijzen;
  zonder bruikbare sensorprijzen blijft de plannerreeks de bron. Uurgemiddelden blijven.
- Lokaal geslaagd voor deze correcties: 188 Python-tests, frontendtests voor
  kWh-delta/reset/geen extrapolatie en aangeleverde Nord Pool-uurgemiddelden,
  browsercontrole voor sluiten op kolom/pop-up/as, randloze kaart, ronde modusbanden,
  kubische lijnen, lichte verversing en stabiele editor. Voorbeeldgrafiek bevat
  aangeleverde prijzen; zon en verbruik blijven synthetisch wegens ontbrekende historie.
- De gebruiker heeft op 2 oktober deze correcties goedgekeurd en gevraagd de titel
  weg te halen en daarna te pushen. Na uitleg dat alleen het testvoorbeeld een
  uitlegtekst heeft, heeft de gebruiker bevestigd dat verwijderen niet nodig is.
  De minikaart heeft geen titel. Publicatie naar main is goedgekeurd.
- Nieuwe melding 2 oktober: grote verbruikspieken in de minikaart. Concrete
  kaartfout gereproduceerd: bij state_class total werden negatieve tellerdelta's
  overgeslagen; latere stijgingen telden wel. Tijdelijke correcties in een
  berekende teller konden zo extra verbruik veroorzaken. total-delta's worden nu
  met hun teken samengenomen binnen de weergegeven periode. De bestaande
  total_increasing-resetbehandeling blijft apart. Geen pieken afkappen of
  tellerstanden willekeurig gladstrijken.
- Lokaal gecontroleerd met een synthetische total-teller: tijdelijke stijgingen
  en dalingen heffen elkaar op; 0,5 kWh per kwartier blijft 2 kW. Browservoorbeeld
  toont dezelfde invoer voor/na de correctie, met aangeleverde Nord Pool-prijzen
  en synthetische zon/verbruik. Frontend- en browsercontroles slagen.
- De aangeleverde CSV bevestigt de oorzaak voor de getoonde dag: de oude
  berekening reproduceert exact 49,7434 kW. Met dezelfde echte tellerhistorie
  bedraagt het hoogste kwartiergemiddelde 1,7207 kW. Vandaag bevat 886 metingen
  en 577 dalingen. Ook correcties met identieke tijdstempels komen voor; eerst
  wordt de laatste stand op dat tijdstip gekozen, vervolgens worden delta's
  berekend. Zo verdwijnen wijzigingen zonder duur niet uit de energiebalans.
- De regressie controleert de echte CSV, zowel het maximum als de totale
  weergegeven energie tegenover het geïnterpoleerde verschil tussen begin- en
  eindstand. De vergelijking gebruikt echte verbruiksgegevens en aangeleverde
  Nord Pool-prijzen; zon en toekomstige verbruiksprognose blijven synthetisch.
  Frontend- en browsercontroles slagen. Live controle na installatie staat open.
- De gebruiker heeft de grafiek met echte verbruikshistorie goedgekeurd en
  opdracht gegeven te pushen, na afronden van beide schalen links op één decimaal.
  De detailwaarden blijven op twee decimalen; alleen schaaltekst verandert.
- Nieuw verzoek: beide schalen links volledig verwijderen. Verbruik en zon als
  uurgemiddelden tonen, met vloeiende kubische interpolatie tussen uurpunten.
  Het huidige uur behoudt aparte gemeten en voorspelde delen op de Nu-grens.
  Detailwaarden gebruiken dezelfde uurgemiddelden. Ontbrekende data blijft leeg;
  energie-inhoud en vijfminutenverversing blijven behouden. Frontend- en
  browsercontroles slagen, inclusief energiebehoud met de aangeleverde CSV.
  De gebruiker heeft deze grafiek op 2 oktober goedgekeurd en opdracht gegeven
  naar main te pushen. Live controle na installatie staat nog open.
- Nieuw verzoek: geschiedenis en voorspelling vloeiend aan elkaar blenden.
  Lokaal aangepast: één doorlopende kubische lijn door de gemeten en voorspelde
  uurpunten, met ongewijzigde bronwaarden en detailwaarden. Gaten in ontbrekende
  gegevens blijven onderbrekingen. Vanaf Nu vervaagt de lijn geleidelijk over
  30 minuten naar de bestaande 60% dekking. Geen animatie of extra verversingen.
  De interpolatie rond Nu is een visuele verbinding tussen de twee bronnen;
  ze verandert de gemeten/voorspelde uurgemiddelden niet. Het laatste gemeten
  gemiddelde vormt het anker op Nu, waarna de lijn vloeiend naar het eerste
  bruikbare voorspelde uurpunt loopt. Een voorspeld punt binnen 15 minuten van
  Nu wordt voor de visuele verbinding overgeslagen; vlak vóór een uurgrens mag
  een paar seconden resterende voorspelling geen bijna verticale sprong veroorzaken.
  Detailwaarden en energie blijven ongewijzigd. De aangeleverde NSPanel-screenshot
  laat de oude verticale sprong in de gele lijn zien. Browsercontrole met bewust
  afwijkende synthetische zon en echte verbruikshistorie slaagt, ook voor het anker
  op Nu. Frontendtests slagen. De gebruiker heeft deze voorbeeldgrafiek op
  2 oktober goedgekeurd en opdracht gegeven naar main te pushen. Live controle
  na installatie staat nog open.


### Goedgekeurde correctie 27 september: doorladen binnen 0,5 cent prijsverschil

- De aangeleverde 53%-meting is exact gereproduceerd, inclusief de pauzes
  om 12:45 en 13:15. Zij bespaarden samen circa EUR 0,00146.
- De gebruiker heeft de band van EUR 0,005/kWh goedgekeurd. Binnen een
  aansluitende rendabele band verschuift dezelfde hoeveelheid laadenergie
  naar voren. Herberekeningen behouden een al begonnen laadfase.
- Met dezelfde prognose: zonneladen van 12:38 tot circa 15:42 in plaats
  van onderbroken tot 16:30; ontladen blijft vanaf 18:00. De prognoses zijn
  overgenomen zonder aanvullende marge; maximaal vermogen aangenomen 3 kW.
- De gebruiker heeft de grafiek en concrete wijziging op 27 september
  goedgekeurd voor commit en push naar main. Live verificatie staat nog open.
- Lokaal geslaagd: 163 Python-tests, kaarttest en browsercontrole van de
  vergelijkingsgrafiek. De tests omvatten opeenvolgende SOC-updates, grotere
  prijsverschillen en behoud van de minimumwinst bij netladen.

### Goedgekeurde correctie 26 september: netladen vult zonneladen aan

- De gebruiker bevestigde dat netladen zonne-energie niet vervangt. De oude
  selectie rekende ten onrechte het volledige laadvermogen tegen importtarief.
- Lokaal aangepast: vergelijk gemengde laadkosten en behoud de gezamenlijke
  vermogenslimiet. Controleer de minimumwinst van netaanvulling op het ongewogen
  importtarief. Bij afwijzing van de aanvulling blijft geschikte zonnelading over.
- Nieuwe controles: goedkope aanvulling boven duurdere latere zon, goedkopere
  zon behouden, minimumwinst niet verbergen met goedkope zon, opeenvolgende updates.
- De nieuwe 13:30-meting is afgebroken vóór de prognoses. De voorbeeldgrafiek
  gebruikt daarom de eerdere volledige 26-septemberprognose met 29% SOC;
  dit is geen exacte reconstructie van de nieuwste meting. Live verificatie
  staat nog open.
- Alle 160 Python-tests, de kaarttest en browsercontrole van de grafiek slagen.
  De gebruiker heeft tijdens het afronden expliciet gevraagd deze correctie
  te pushen; de voorbeeldgrafiek wordt bij de terugkoppeling meegeleverd.

### Goedgekeurde correctie 26 september: integratie-icoon

- Het bestaande icoon en logo moeten zichtbaar zijn in het integratieoverzicht.
- De bestaande PNG-bestanden zijn toegevoegd onder de door Home Assistant
  vanaf 2026.3 ondersteunde map `custom_components/smart_energy_planner/brand/`.
  Bestanden in de repositoryhoofdmap of direct naast manifest.json volstaan niet.
- PNG-formaat, leesbaarheid en gelijkheid aan de bestaande afbeeldingen zijn
  lokaal gecontroleerd. Controle in Home Assistant staat nog open.
- De gebruiker heeft op 26 september deze correctie goedgekeurd voor commit
  en push naar main.

### Goedgekeurde correctie 26 september: geen onnodige pauze na export

- Het energiebudget voor export en huisverbruik werd volledig op maximaal
  vermogen uitgevoerd, met daarna uit tot de kwartiergrens. Het budget moet
  het huis juist gedurende het hele geselecteerde kwartier kunnen bedienen.
- Lokaal aangepast: bereken de exportduur uit het overschot gedeeld door het
  vermogen boven het huisverbruik; vervolg direct met normaal ontladen.
- Gereproduceerd met de eerdere volledige-accumeting van 25 september.
  De nieuwste screenshot bevat geen sensorwaarden voor een exacte reconstructie.
- Gerichte controles voor de overgang, behoud van het energiebudget en terecht
  uitschakelen zonder huisverbruik slagen. Alle 156 Python-tests, de kaarttest
  en browsercontrole van de grafiek slagen. Live controle staat nog open.
- De gebruiker heeft de getoonde grafiek en deze correctie goedgekeurd en
  op 26 september toestemming gegeven voor commit en push naar main.

### Correctie 26 september: laadstart schuift bij updates vooruit

- Gereproduceerd met de meting van 26 september, 20% SOC: het lopende
  kwartier werd telkens uitgesloten. Een bewaarde ontlaadstatus voegde bovendien
  opnieuw 30 minuten wachttijd toe terwijl de bruikbare energie al op was.
- Lokaal aangepast: gebruik de resterende minuten van het huidige kwartier;
  pas de wachttijd voor ontladen alleen toe zolang er nog bruikbare energie is.
  De bestaande tolerantie van 0,05 kWh en de bescherming tegen pendelen blijven.
- Nieuwe regressiecontroles: zonneladen tot vol met opeenvolgende updates op
  onronde tijdstippen en berekende SOC, herstelde status bij 20%, netladen tussen
  kwartiergrenzen en niet bijladen tijdens een onvoltooide ontlaadcyclus.
- Lokaal geslaagd: 154 Python-tests, kaarttest, diffcontrole en browsercontrole
  van de vergelijkingsgrafiek op desktop- en telefoonbreedte.
- De gebruiker heeft voor deze correctie expliciet gevraagd direct na het
  oplossen en controleren te pushen; hiervoor is geen tweede akkoord nodig.
  De gebruikelijke grafiek blijft onderdeel van de terugkoppeling.
- Nog open: live verificatie na installatie in Home Assistant.

### Goedgekeurde correctie: volle accu behoudt volgende laadcyclus

- De gebruiker heeft op 25 september de reconstructie van de 100%-meting
  goedgekeurd en opdracht gegeven deze correctie naar main te pushen.
- De laadcyclus wordt vóór de nieuwe selectie afgesloten zodra de accu vol
  is. Uitvoerbare export van overtollige energie kan de volgende rendabele
  laadcyclus mogelijk maken; de energiesimulatie bewaakt de veilige ondergrens.
- Lokaal gecontroleerd: 150 Python-tests, kaarttest en browsercontrole.
  De vier cyclusregressietests zijn na uitbreiding met opeenvolgende updates
  van 99% naar 100% opnieuw geslaagd. Live verificatie staat nog open.

### Goedgekeurde wijziging: twee cycli en aparte vooruitblik

- Op 25 september heeft de gebruiker de grafiek met twee uitvoerbare cycli
  en een afzonderlijke vooruitblik goedgekeurd en commit/push naar main gevraagd.
- De lopende cyclus telt mee; pauzes en wisselingen tussen laadbronnen niet.
  De vooruitblik blijft apart, ook bij bekende prijzen, en wordt op een kopie
  van de plannerstatus berekend vanaf de verwachte energie aan de cyclusgrens.
- Lokaal gecontroleerd: 149 Python-tests, kaarttest en browsercontrole van de
  grafiek. Na de laatste grenscorrecties zijn de drie cyclusregressietests
  opnieuw geslaagd. Live verificatie na installatie staat nog open.

- Prijsgerichte bronkeuze met EUR 0,11 zonnevoordeel, negatieve netprijzen,
  reservevrijgave en cyclusvergrendeling zijn lokaal aangepast.
- Na het laatste rendabele laadvenster mag een onvolledige laadcyclus overgaan
  naar avondontlading. Minimumwinst en extra reserve blijven van toepassing.
- Beide laadbronnen wachten tijdens ontladen op de veilige ondergrens
  (bestaande tolerantie 0,05 kWh). Dit kan een goedkoop laadvenster laten vervallen.
  Ook toekomstige opdrachten controleren de daadwerkelijk gesimuleerde energie.
- De zonneprognosemarge werkt door in de gehele energiebalans. Standaard 20%;
  een expliciet opgeslagen 0% blijft uit. De bestaande vraagmarge blijft apart.
- Een rekenfout bij export is verholpen: eigen verbruik en export delen hetzelfde
  maximale ontlaadvermogen; export krijgt alleen het resterende vermogen.
- Lokaal gecontroleerd: 137 Python-tests, de frontend-cardtest, compilatie en
  diffcontrole. Tests omvatten opeenvolgende SOC-updates, de cyclusuitzondering,
  vroegere avondontlading en onafhankelijke controle van de energiegrenzen.
- De bijgewerkte grafiek bevat de aangeleverde prognose met en zonder zonmarge
  en duidelijk benoemde synthetische scenario's. Browsercontrole geslaagd.
- De gebruiker heeft op 24 september 2026 de grafiek goedgekeurd en expliciet
  opdracht gegeven deze wijzigingen naar main te committen en pushen.
  Dit document en AGENTS.md horen bij dezelfde goedgekeurde wijziging.
- **Nog open:** live verificatie in Home Assistant na installatie. De lokale
  tests en goedkeuring betekenen niet dat de draaiende integratie is bijgewerkt.

### Goedgekeurde wijziging na commit 13bce4b

- Instelbare belastingaftrek en consistente zonne-/terugleverprijs toegevoegd.
- Afzonderlijke voorlopige planning voor morgen en aanduiding in Lovelace toegevoegd.
- Lokale eindcontrole geslaagd: 145 Python-tests, frontend-cardtest, compilatie,
  diffcontrole en browsercontrole van de grafiek. De grafiek is een reconstructie
  met eerder aangeleverde data, geen nieuwe live meting.
- De gebruiker heeft op 25 september 2026 de grafiek goedgekeurd en opdracht
  gegeven deze wijzigingen naar main te committen en pushen.
- Nog open: installatie en live verificatie in Home Assistant.

### Lokale correctie 2 oktober: laadvenster bij onvermijdelijk restant

- De 26%-meting is gereproduceerd met een aangenomen historische inkoopprijs
  van EUR 0,30/kWh. Die prijs ontbreekt in de sensorinformatie; vanaf EUR 0,29
  ontstaat dezelfde ochtendplanning zonder laadvenster. Dit bevestigt een
  mogelijke oorzaak, niet de exacte opgeslagen inkoopprijs in Home Assistant.
- De zon dekt vanaf 09:00 het huisverbruik. Ongeveer 0,49 kWh boven de veilige
  grens kan daardoor vóór het zonneladen niet worden benut; export haalt de
  oude winstgrens niet. De volledige-cyclusblokkering schrapte het laadvenster.
- De geïmplementeerde uitzondering controleert de hele geselecteerde laadfase:
  geen verdere huisafname en geen bekende rendabele export. Dan mag de accu
  het restant behouden en de vrije capaciteit aanvullen. Bij mogelijke verdere
  ontlading blijft de cyclusbescherming actief. De prognose wijzigt geen
  huidige cyclusstatus vóór de daadwerkelijke laadstart.
- Een theoretische ontlaadwachttijd wordt niet telkens opnieuw vooruit gezet
  als er gedurende die wachttijd geen bruikbare afname is. Opeenvolgende
  herberekeningen behouden zo de laadstart.
- Reconstructie: huisontlading tot 09:00, circa 24,9% over, zonneladen
  11:45–15:59 tot 100%. Aannames: 10 kWh, 20% veilige grens, laden 2,5 kW,
  ontladen 3 kW, aangeleverde prognoses zonder aanvullende marges. De meting
  gebruikt EUR 0,12 verschil tussen import en export; de replay volgt dit.
- Lokaal geslaagd: volledige suite van 187 tests; daarna de vijf gerichte
  restanttests inclusief een aanvullende hersteltest (188 unieke tests).
  Kaarttest, diffcontrole en browsercontrole op desktop en mobiel geslaagd.
  De oude 75%-regressie is expliciet aangepast aan de nieuwe uitzondering:
  ook daar mag een onvermijdelijk restant de zonnecyclus niet meer blokkeren.
- De gebruiker heeft deze concrete grafiek op 2 oktober goedgekeurd en opdracht
  gegeven de correctie naar main te committen en pushen.
- Nog open: installatie en live verificatie in Home Assistant.

### Lokale correctie 27 september: rendement bij werkelijk gekozen laadstart

- Een vroeg prijsanker kon op de vorige dag liggen terwijl de geselecteerde
  laaduren pas morgen vallen. De rendementscontrole gebruikte daardoor te veel
  bestaande energie en verwierp het goedkope blok. De voorraad wordt nu op de
  daadwerkelijk geselecteerde laadstart geraamd. Minimumwinst en de controle
  op gesimuleerde ontlading blijven bestaan.
- De meting van 16:54 is gereproduceerd: laden verschuift van 15:15–18:27 naar
  11:30–14:30 en 15:00–15:12. Replay met aangeleverde prognoses, 10 kWh, veilige
  grens 20%, maximaal laden 2,5 kW (8 kWh / 3,2 uur), ontladen 3 kW.
- 165 plannertests en de kaarttest geslaagd, plus twee tests van de herbruikbare
  visualisatie. Browsercontrole met vergelijking en mobiele breedte geslaagd.
- De gebruiker heeft deze grafiek op 27 september goedgekeurd en opdracht
  gegeven de correctie en het visualisatiescript naar main te committen en pushen.
- Nog open: installatie en live verificatie in Home Assistant.

### Lokale wijziging 29 september: bestaande stroom voor eigen verbruik

- Op expliciet akkoord blokkeert de historische inkoopprijs huisverbruik niet meer.
  Nieuwe netlading en export houden de winstcontrole. Veilige ondergrens, extra
  reserve en cyclusvergrendeling blijven behouden. Tests zijn aan deze afspraak
  aangepast; blokkeren van onvoltooide ontlaadcycli blijft getest.
- Replay met 75% SOC en aangenomen historische inkoop EUR 0,322, 2,5 kW laden
  en 3 kW ontladen: huisverbruik tot de 60%-reserve. Geen laadvenster vandaag,
  wegens te weinig afname vóór de zonuren en behoud van exportbescherming.
- Een synthetisch scenario met voldoende eigen verbruik voltooit de ontlading
  wel vóór een nieuw laadvenster. Herhaalde updates en reserve zijn getest.
- Lokaal: 170 Python-tests, frontendtest en browsercontrole geslaagd.
- De gebruiker heeft de concrete grafiek op 29 september goedgekeurd en
  opdracht gegeven deze wijziging naar main te committen en pushen.
- Nog open: installatie en live verificatie in Home Assistant.


### Lokale wijziging 29 september: beperkte nachtcyclus vóór goedkoper dagladen

- Geïmplementeerd: een noodzakelijke nachtelijke netlaadcyclus koopt alleen
  voldoende voor rendabele afname vóór een goedkoper volgend laadmoment.
  Deze bewust gedeeltelijke cyclus mag daarna ontladen zonder eerst 100% te
  bereiken. De minimumwinst blijft gelden voor deze nieuwe netenergie.
- De gedeeltelijke cyclus wordt bewaard bij updates en een herstart. Een
  lopende gemengde daglading wordt hierdoor niet in kleine cycli opgesplitst.
- Replay van de meting van 29 september 18:59 (68%): bestaande energie gaat
  naar huisverbruik; geen onnodige nachtelijke aankoop. Op 30 september volgt
  zonneladen vanaf circa 09:16, zon met netaanvulling 11:45–13:30 en vervolgens
  zonneladen tot 16:00. Aannames: 10 kWh, veilige grens 20%, laden 2,5 kW,
  ontladen 3 kW; geen historische inkoopprijs in de aangeleverde meting.
- Synthetisch met lege bruikbare accu: beperkte nachtlading, rendabele
  ochtendontlading en opnieuw dagladen. Ook met vijfminutenupdates en herstel
  van opgeslagen cyclusgegevens getest; de energie blijft binnen de grenzen.
- Lokaal geslaagd: 173 Python-tests, frontendtest en browsercontrole van de
  vergelijking, inclusief wisselen van planning en mobiele breedte.
- De gebruiker heeft deze concrete grafiek op 29 september goedgekeurd en
  opdracht gegeven de wijziging naar main te committen en pushen.
- Nog open: installatie en live verificatie in Home Assistant.


### Lokale wijziging 30 september: volledige rendabele cycli

- De uitzondering voor gedeeltelijke nachtlading uit 846c3d8 is vervangen.
  Oude opgeslagen partial_grid_cycle-velden worden niet meer toegepast.
- Extra laadcycli vóór een goedkopere aanvulling moeten voldoende bekende,
  rendabele ontlaadcapaciteit hebben voor de volledige bruikbare accu.
  Eigen verbruik gebruikt het importtarief, export het teruglevertarief;
  beide delen het maximale ontlaadvermogen. Een enkele prijspiek volstaat niet.
- Een eerdere volledige nachtcyclus kan nu vóór het goedkopere dagminimum
  worden geselecteerd wanneer rendabele ochtendafname/export de accu kan legen.
  Voltooide cycli mogen ook op dezelfde dag opvolgen; de simulatie controleert
  bij elke laadstart de werkelijk resterende energie. Meer dan twee richtingen
  blijft als afzonderlijke vooruitblik weergegeven volgens de bestaande afspraak.
- De eerdere volledige meting van 29 september 18:59, 68% SOC, geeft geen
  rendabele extra volledige nachtcyclus. Dagladen blijft behouden. De nieuwste
  screenshot bevat onvoldoende invoer voor een exacte reconstructie daarvan.
- Synthetisch met een ochtendimportprijs van EUR 0,60 (export EUR 0,49): volledig
  nachtladen, rendabele ochtendontlading tot 20% en opnieuw dagladen tot 100%.
  Ook dagladen/avondontlading/nachtladen/ochtendontlading/dagladen is getest.
- Lokaal: 176 Python-tests en de kaarttest geslaagd. De cycluscontroles omvatten
  vijfminutenupdates, herstart, oude gedeeltelijke status, een te korte prijspiek,
  minimumwinst bij export en onafhankelijke energiegrenzen. Browsercontrole van
  beide grafieken en mobiele breedte geslaagd. Grafieken gebruiken 10 kWh,
  20% veilige grens, 2,5 kW laden en 3 kW ontladen, zonder extra prognosemarge.
- De gebruiker heeft beide grafieken en deze concrete wijziging op 30 september
  goedgekeurd en opdracht gegeven naar main te committen en pushen.
- Nog open: installatie en live verificatie in Home Assistant.


### Lokale correctie 1 oktober: opstarten zonder geldige SOC

- Gereproduceerd: meerdere updates zonder SOC initialiseren een lege accu en
  activeren vervolgens de laadvergrendeling. Bij terugkomst van 39% SOC blijft
  de ochtendontlading daardoor geblokkeerd. Met de aangeleverde meting en een
  behouden ontlaadstatus is ontladen wel mogelijk. Zonder opstartlog is niet
  bewezen dat precies deze volgorde in de draaiende installatie is opgetreden.
- Zonder SOC geeft de planner nu een wachtresultaat met accu_uit en geen
  opdrachten. Cyclusstatus en het opgeslagen tijdstempel worden niet gewijzigd.
  Na terugkomst van de sensor wordt opnieuw met de echte SOC gerekend.
- Ook herstelt de integratie nu de opgeslagen battery_grid_charge_price vanuit
  de opslag bij setup; dit veld werd eerder wel opgeslagen maar niet ingelezen.
- Nieuwe regressies: herhaalde ontbrekende SOC bij koude start, behouden laad-
  en ontlaadrichting, en JSON-opslag gevolgd door een nieuw runtime-object met
  de echte setup-veldtoewijzing. Bij gelijke invoer is het volledige uitvoerbare
  plan plus vooruitblik gelijk vóór en na herstel, inclusief inkoopprijs.
- De meting van 1 oktober 08:34, 39%: herstelde ontlading tot 11:45, daarna
  netladen tot vol en avondontlading in de vooruitblik. Grafiek rekent met
  10 kWh, veilige grens 20%, 2,5 kW laden, 3 kW ontladen, EUR 0,11 aftrek en
  aangeleverde prognoses zonder extra marge. Historische inkoopprijs ontbreekt
  in de meting; voor deze grafiek is geen historische exportprijsgrens aangenomen.
- Lokaal: 179 Python-tests, kaarttest en browsercontrole van vergelijking en
  mobiele breedte geslaagd.
- De gebruiker heeft deze concrete grafiek op 1 oktober goedgekeurd en opdracht
  gegeven de correctie naar main te committen en pushen.
- Nog open: installatie en live verificatie in Home Assistant.


### Lokale wijziging 1 oktober: minder schakelen binnen één cent

- Laden bundelt geplande energie naar voren binnen aaneengesloten rendabele
  blokken met dezelfde bron en hoogstens 1 cent totale prijsvariatie. Dit
  gebeurt ook bij toekomstige cycli en bij meerdere prijsbanden in één cyclus.
- Huisontlading gebruikt binnen 1 cent van elke resterende prijspiek eerst
  eerdere afname. Daardoor blijft de noodzakelijke uitperiode meer bijeen.
  Geen extra export om een pauze cosmetisch weg te werken. Grotere verschillen,
  ontbrekende afname, winstgrenzen en veilige SOC kunnen pauzes blijven vereisen.
- De extra volledige arbitragecyclus wordt na bundeling opnieuw gecontroleerd
  op voldoende rendabele afname tegen de nieuwe maximale importprijs.
- Reconstructie met de meting van 1 oktober 08:34, 39% SOC: netladen wordt
  teruggebracht van zes naar drie blokken; het eerste loopt 11:45 tot circa
  13:11. Zelfde aannames als de herstartgrafiek: 10 kWh, veilige grens 20%,
  2,5 kW laden, 3 kW ontladen, EUR 0,11 aftrek, geen extra prognosemarge en
  geen aangeleverde historische inkoopprijs.
- Lokaal geslaagd: 183 Python-tests, kaarttest, diffcontrole en browsercontrole
  op desktop- en telefoonbreedte. Inclusief toekomstige netlading, exact 1 cent,
  grotere verschillen, winstgrens, herhaalde herberekeningen en energiebalans.
- De gebruiker heeft deze concrete grafiek op 1 oktober goedgekeurd en opdracht
  gegeven de wijziging naar main te committen en pushen.
- Nog open: installatie en live verificatie in Home Assistant.

### Controle 22 oktober: vooraf plannen en reserve in winstberekening

- Netaanvulling gebruikt dezelfde geschiktheid vóór ontlading als de primaire
  laadselectie. De bestaande fysieke simulatie moet daarna bevestigen dat de
  accu op tijd kan ontladen; de berekende leeglooptijd door uitsluitend
  huisverbruik mag een gemengde zon/netcyclus niet vooraf uitsluiten.
- Zonder gevonden volgend goedkoper laadmoment begrenst de winstberekening
  de afname met de ingestelde extra reserve. De achterblijvende energie krijgt
  geen fictieve verkoopopbrengst. Ook na het bundelen geldt die controle.
- Meting 22 oktober 11:00, SOC 90%: geen volledige rendabele netcyclus bij
  60% reserve. Een ochtendberekening met dezelfde prognoses zou circa 7,69 kWh
  inkopen voor EUR 1,78, tegenover slechts circa EUR 1,67 huisbesparing na
  het laden; bewust kleiner cycleren is door de gebruiker afgewezen.
- Synthetisch controlescenario: dezelfde prognoses, avondimportprijzen vanaf
  16:00 verdubbeld, 90% SOC om 06:00 aangenomen (geen historische meting).
  Ontladen vóór middagladen blijft bij 42 updates van 15 minuten behouden.
  Onafhankelijke integratie controleert 20–100% SOC en minimumwinst zonder
  opbrengst van ochtendexport of behouden voorraad aan netlading toe te rekenen.
- Replays: 10 kWh, 2,5 kW laden, 3 kW ontladen, geen extra marge bovenop de
  aangeleverde prognoses. Historische inkoopprijs ontbreekt in deze meting.
- Controle: brede suite 288 tests, 283 direct geslaagd. Vijf oude verwachtingen
  rekenden met verkoop van de 60%-reserve. Economische afwijzing is nu expliciet
  getest; dezelfde timing-/capaciteitstests draaien bij 20% reserve. Daarna
  alle 10 gerichte tests geslaagd, inclusief de vijf betrokken tests en nieuwe
  regressies. Productiecode bleef tijdens deze testaanpassingen gelijk.
- Grafiek gebruikt de bestaande generator/template; geen frontendwijziging.
- De gebruiker heeft de concrete grafiek op 22 oktober goedgekeurd en opdracht
  gegeven deze wijziging naar main te committen en pushen.
- Nog open: installatie en live verificatie in Home Assistant.

### Goedgekeurde correctie: eerder voltooien van gemengde lading — 28 oktober

- Geïmplementeerd: wanneer een nieuwe zongeleide aanvulling de netwinsttoets
  niet haalt, probeert de selectie opnieuw met een strikt eerdere eindgrens.
  De horizon voor latere afname blijft intact; de volledige laadcyclus en
  bestaande veiligheidscontroles worden opnieuw getoetst. Lopende lading
  behoudt de bestaande bescherming.
- Aanleiding: meting 28 oktober 15:57, 100% SOC, 10 kWh, minimum 20%, reserve
  60%, laden 2,5 kW, ontladen 3 kW en minimumvoordeel EUR 0,10/kWh. De oude
  selectie koos voor het laatste beetje netstroom 29 oktober 23:30 en miste
  daardoor de avondbesparing. De correctie vindt voltooiing om 15:30.
- De aangeleverde vraag- en zonprognoses bevatten hun marges al; de replay
  past deze niet opnieuw toe. Import en export gebruiken de aangeleverde tarieven.
- Gecontroleerd: de nieuwe meting ontlaadt tot 20%, laadt op 29 oktober tussen
  09:30 en 15:30 met zon en net weer vol en gebruikt daarna energie voor het
  huis tot circa 60%. De afzonderlijke netwinsttoets komt uit op 27,84 cent/kWh.
  De onafhankelijke grafiekintegratie geeft 20,001–100,010% en eindigt op 60,021%
  (kleine verschillen door afgeronde prognoses). Ook 96 kwartierupdates met
  SOC-terugkoppeling en een herstart tijdens de aanvulling slagen.
- De oude regressie van 22 oktober om 11:00 vindt door dezelfde correctie een
  volledige aanvulling tot 17:27 met 11,25 cent/kWh voordeel; de afwijzingsverwachting
  is expliciet vervangen door controles op reservevrijgave en veilig volladen.
- Alle 311 actuele tests zijn over de gerichte en brede controlerondes geslaagd.
  De bescherming van lopende zonnelading is na twee gevonden regressies hersteld
  en opnieuw gecontroleerd, samen met de nieuwe middagcyclus en SOC-terugkoppeling.
- De gebruiker heeft op 28 oktober de concrete wijziging en grafiek goedgekeurd
  en opdracht gegeven naar `main` te committen en pushen.
- Nog open: installatie en live verificatie in Home Assistant.

### Goedgekeurde correctie: ochtendwaarde behouden en netladen zonder zon — 2 november

- Live gelezen: broncode op de server is gelijk aan de gepushte versie. Recorder
  bevestigt `ontladen_naar_net` om 04:00 en 04:25, met toen een laadstart om 05:45.
  Om 04:43 werd de laadstart 10:00. Recorder bewaart de volledige prognosereeksen
  niet; een exacte historische replay is daarom niet mogelijk.
- De aangeleverde meting van 07:12 is gereconstrueerd vanaf 04:00 met de toen
  eveneens geregistreerde 36% SOC. Dit reproduceert de vroege verkoop en het
  losse laadkwartier om 05:45, gevolgd door vasthouden tijdens de ochtendpiek en
  voltooiing van dezelfde lading pas in de middag.
- Geïmplementeerd: geen onvolledig vroeg laaddeel vóór waardevolle huisafname
  als daar geen volledige lading past en de latere mogelijkheid voldoende
  capaciteit heeft. Toets voor zon en net op dezelfde manier. De zoektocht naar
  eerdere voltooiing geldt nu ook voor zuivere netcycli. Een bovengrens op de
  mogelijke tariefmarge voorkomt zinloze herhaling bij vlakke/dure tarieven.
- Nieuwe simulatie: bewaren tot de ochtendpiek, ontladen tot 20%, daarna
  aanvullen met zon/net (of net alleen in het nulzon-scenario) tot 100%.
- De SOC-bronsensor staat volgens Recorder sinds 1 november 17:26 op 36%.
  Dit bewijst geen defecte sensor, maar verkoopcommando's bewijzen hierdoor
  evenmin hoeveel energie de accu werkelijk heeft afgegeven. Geen wijziging
  aan inverter, bronintegratie of automatisering uitgevoerd.
- Gecontroleerd: alle 314 actuele tests geslaagd over de gerichte en brede
  controlerondes. De laatste 30 regressies controleren ook afmaken van lopend
  netladen, negatieve prijzen en bescherming van lopende zonnelading.
  De nieuwe test doorloopt 44 kwartierupdates met SOC-terugkoppeling en herstart.
- De nulzon- en 0,001 kWh-overschotvarianten zijn synthetisch: dezelfde echte
  prijzen en vraag, uitsluitend de zon aangepast. Beide vinden zelfstandig
  rendabel netladen. Een hogere minimumwinst wordt nog steeds gerespecteerd.
- Onafhankelijke grafiekintegratie van de reconstructie: circa 20–100% SOC,
  eindigend op circa 60% (19,995–99,997%, einde 60,007% door afgeronde prognoses).
  Nieuwe timing: eigen verbruik rond 07:45–09:15; zon vanaf 10:00, net vanaf
  11:00, klaar om 14:45; avondverbruik vanaf 16:15. Zonder zon begint netladen
  eveneens om 11:00 en wordt de accu voor de avond vol.
- De gebruiker heeft op 2 november de concrete wijziging en grafiek goedgekeurd
  en opdracht gegeven naar `main` te committen en pushen.
- Nog open: installatie en live verificatie. De draaiende Home Assistant is
  niet gewijzigd.

### E16-B6-R7 — uit volgens plan of geblokkeerd?

Een geldige, gelijkblijvende accustand volstaat voor een vooruitblik. Toon
geplande rust niet als ontbrekende accustand. Onderscheid alleen vooruitblik,
wachten op meetbewijs en een verbruikte startpoging. Meld deze redenen pas na
de veiligheidscontroles.

Laat de strategiesensor aan het begin van een nieuwe, nog niet vrijgegeven
actie een herberekening vragen, ook als de omvormer niets meldt. Een timer
mag zelf geen opdracht vrijgeven of verlengen. Trek vervangen timers in en
start geen nieuwe poging per aansluitend kwartier met dezelfde modus.

### Prijsbalken op de grote kaart en de minikaart

- Beide kaarten tonen ook de beschikbare prijzen van eerder vandaag. De grote
  kaart opent rond nu; terugscrollen verkort de vooruitblik niet. De rollende
  minikaart behoudt bekende prijzen over middernacht zolang de planner draait.
- De grote kaart toont aaneengesloten kwartieren met dezelfde modus en
  vrijgavestatus als één selecteerbaar blok met waarden over de hele periode.
  Een pauze, moduswissel of overgang naar een vooruitblik blijft een grens.
  Dit verandert niets aan de afzonderlijke stuurmomenten.

- Door PriceWindow geselecteerde uren behouden hun felle kleur. Overige
  prijsbalken krijgen een subtiel zachtere tint van dezelfde kleur.
- De minikaart toont alleen de grafiek. Toekomstige prijsbalken blijven iets
  donkerder dan historische balken, onafhankelijk van het dashboardthema.
