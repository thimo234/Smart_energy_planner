"use strict";

// The Dutch price fixtures start at local midnight, regardless of CI timezone.
process.env.TZ = 'Europe/Amsterdam';

const assert = require("node:assert/strict");
const path = require("node:path");

global.HTMLElement = class { style = {}; };
global.window = {};
const registered = new Map();
global.customElements = {
  define(name, constructor) {
    registered.set(name, constructor);
  },
};

require(path.resolve(
  __dirname,
  "../custom_components/smart_energy_planner/frontend/smart-energy-planner-card.js",
));

const Card = registered.get("smart-energy-planner-card");
assert.match(Card.prototype.plannerEngineNotice({attributes: {
  battery_planner_engine: 'v2', battery_planner_engine_reason: 'battery_cost_and_cloud_risk',
}}), /Planner v2.*minder zon/);
assert.match(Card.prototype.plannerEngineNotice({attributes: {
  battery_planner_engine: 'v2', battery_planner_engine_reason: 'time_budget',
}}), /Planner v2.*rekentijdlimiet/);
for (const [reason, message] of [
  ['no_battery_action', /stand-by/],
  ['no_battery_action_timeout', /stand-by.*rekentijdlimiet/],
  ['no_feedback_alternative', /Geen geldig alternatief/],
  ['feedback_search_timeout', /Geen geldig alternatief binnen de rekentijdlimiet/],
]) {
  assert.match(Card.prototype.plannerEngineNotice({attributes: {
    battery_planner_engine: 'v2', battery_planner_engine_reason: reason,
  }}), message);
}
assert.equal(Card.prototype.plannerEngineNotice({attributes: {}}), '');
const Mini = registered.get('smart-energy-planner-mini-card');
assert.ok(Mini);
const sharedSolar = new Mini();
sharedSolar.config = {planner_entity:'sensor.strategy'};
sharedSolar._hass = {states:{'sensor.strategy':{attributes:{source_entities:{solar_energy_sensor:'sensor.pv_total'}}}}};
assert.equal(sharedSolar.historyEntities().solar, 'sensor.pv_total');
sharedSolar.config.solar_entity = 'sensor.manual_pv';
assert.equal(sharedSolar.historyEntities().solar, 'sensor.manual_pv');
const mini = new Mini();
mini.setConfig({planner_entity:'sensor.planner', consumption_entity:'sensor.house', solar_entity:'sensor.sun'});
mini.config.soc_entity = 'sensor.soc';
mini._history['sensor.soc'] = [
  {last_changed:'2026-08-07T10:00:00Z',state:'63'},
  {last_changed:'2026-08-07T11:00:00Z',state:'52'},
  {last_changed:'2026-08-07T12:00:00Z',state:'unavailable'},
];
assert.equal(mini.historicalSoc(new Date('2026-08-07T09:00:00Z')),undefined);
assert.equal(mini.historicalSoc(new Date('2026-08-07T10:30:00Z')),63);
assert.equal(mini.historicalSoc(new Date('2026-08-07T11:00:00Z')),52);
assert.equal(mini.historicalSoc(new Date('2026-08-07T12:30:00Z')),undefined, 'unavailable SOC must not be replaced by a current or older valid value');
mini._hass = {states:{'sensor.house':{attributes:{unit_of_measurement:'W'}}}};
mini.querySelector = () => ({addEventListener() {}});
for (const [windows, reason, notice] of [
  [[], 'no_feedback_alternative', /Geen geldig alternatief/],
  [[{mode:'accu_uit', start:'2026-08-07T00:00:00Z', end:'2026-08-08T00:00:00Z'}], 'no_battery_action', /stand-by/],
]) {
  mini._hass.states['sensor.planner'] = {attributes:{battery_planner_engine:'v2',
    battery_planner_engine_reason:reason, planned_battery_mode_windows:windows}};
  assert.match(Card.prototype.plannerEngineNotice(mini._hass.states['sensor.planner']), notice);
  mini.render();
  assert.doesNotMatch(mini.innerHTML, notice);
}
mini._history = {'sensor.house':[
  {state:'1000', last_changed:'2026-08-07T10:00:00Z', attributes:{unit_of_measurement:'W'}},
  {state:'3000', last_changed:'2026-08-07T10:15:00Z', attributes:{unit_of_measurement:'W'}},
  {state:'unavailable', last_changed:'2026-08-07T10:30:00Z'}
]};
assert.equal(mini.recordedPower('sensor.house',new Date('2026-08-07T10:00:00Z'),new Date('2026-08-07T10:30:00Z')),2);
assert.equal(mini.recordedPower('sensor.house',new Date('2026-08-07T10:30:00Z'),new Date('2026-08-07T11:00:00Z')),undefined);
assert.equal(mini.forecastPower([{start:'2026-08-07T10:00:00Z',end:'2026-08-07T10:30:00Z',estimated_kwh:1}],new Date('2026-08-07T10:00:00Z'),new Date('2026-08-07T10:30:00Z')),2);
const splitNow = new Date('2026-08-07T12:07:00');
mini._history = {};
const miniDay = mini.miniSlots({attributes:{}},splitNow);
assert.equal(miniDay.start.getHours(),0);
assert.equal(miniDay.end.getDate(),miniDay.start.getDate()+1);
assert.ok(miniDay.slots.some(s => +s.end === +splitNow && !s.future));
assert.ok(miniDay.slots.some(s => +s.start === +splitNow && s.future));
assert.ok(miniDay.slots.every(s => s.demand === undefined), 'missing measurements and forecasts must remain missing');
const rolling = new Mini();
rolling.setConfig({planner_entity:'sensor.planner', rolling_window:true, history_hours:6});
rolling._hass = {states:{}};
const midnightNow = new Date('2026-10-25T00:07:00+02:00');
const rollingDay = rolling.miniSlots({attributes:{}},midnightNow);
assert.equal(+rollingDay.start, +new Date('2026-10-24T18:07:00+02:00'));
assert.equal(+rollingDay.end, +new Date('2026-10-25T17:07:00+01:00'));
assert.equal(+rollingDay.slots[0].end, +new Date('2026-10-24T18:15:00+02:00'));
assert.equal(+rollingDay.slots.at(-1).end, +rollingDay.end);
const hours = rolling.miniHourlyPower({attributes:{}},midnightNow,rollingDay.start,rollingDay.end);
assert.equal(+hours[0].end, +new Date('2026-10-24T19:00:00+02:00'));
assert.ok(hours.some(s => +s.start === +new Date('2026-10-25T02:00:00+02:00')));
assert.ok(hours.some(s => +s.start === +new Date('2026-10-25T02:00:00+01:00')));
assert.ok(hours.some(s => +s.start === +midnightNow && s.future));
rolling.setConfig({planner_entity:'sensor.planner', rolling_window:true, history_hours:0});
assert.equal(+rolling.miniSlots({attributes:{}},midnightNow).start, +midnightNow);
rolling.setConfig({planner_entity:'sensor.planner', rolling_window:true, history_hours:24});
assert.equal(+rolling.miniSlots({attributes:{}},midnightNow).end, +midnightNow);
{
  // Scrollable: the whole day and all known prices, opening like the rolling window.
  const view = new Mini(), hour = 3600000;
  view.setConfig({planner_entity:'sensor.planner', scrollable:true});
  const at = value => new Date(`2026-12-${value}:00+01:00`);
  const range = now => view.miniRange(now);
  assert.equal(+range(at('30T15:40')).start, +at('30T00:00'));
  assert.equal(+range(at('30T15:40')).end, +at('31T12:40'), 'without prices still 24 hours after the opening view');
  assert.equal(+range(at('30T01:00')).start, +at('29T22:00'), 'history before midnight can be shown');
  view._hass = {states:{'sensor.planner':{state:'accu_uit',attributes:{planned_battery_mode_windows:[],
    upcoming_energy_price_windows:Array.from({length:48},(_,i) => ({start:new Date(+at('30T00:00')+i*hour).toISOString(),end:new Date(+at('30T00:00')+(i+1)*hour).toISOString(),price:.2}))}}}};
  assert.equal(+range(at('30T15:40')).end, +at('30T00:00') + 48*hour, 'all known prices can be reached');
  const scale = view.chartScrollScale({scrollWidth:980,dataset:{startMs:'0',endMs:'1000',plotShare:'0.5'}});
  assert.equal(scale.pxPerMs, .49);
}
{
  // Wide screens get wider hours, so the opening view fits: three hours before now.
  const view = new Card(), at = hour => new Date(+new Date('2026-12-30T00:00:00+01:00') + hour*3600000);
  for (const [width, now, end] of [[360,9,24],[770,9,24],[1250,9,24],[1870,9,24],[1870,15.5,48]]) {
    view.viewWidth = () => width;
    const total = view.chartWidth([], at(0), at(end), at(now)), {left, right} = view.chartPadding();
    assert.ok(left+(total-left-right)/end*(now-3) <= total-width+1, `the opening view can be at the left edge at ${width}`);
  }
  view.viewWidth = () => 1870;
  assert.equal(view.chartWidth([], at(0), at(24), at(23.9)), 26+24*120, 'the hours stay limited late in the evening');
}
const MiniEditor = registered.get('smart-energy-planner-mini-card-editor');
const formOwner = {createElement: () => new EventTarget()};
const makeEditor = Type => {
  const view = new Type(), saved = [];
  view.ownerDocument = formOwner;
  view.append = form => { view.form = form; };
  view.dispatchEvent = event => {
    assert.equal(event.type, 'config-changed');
    saved.push(event.detail.config);
    // The dashboard can immediately feed the saved config back to the editor.
    view.setConfig({...event.detail.config});
  };
  const fill = changes => view.form.dispatchEvent(new CustomEvent('value-changed', {detail:{value:{...view.form.data,...changes}}}));
  return {view, saved, fill, fields: () => view.form.schema.map(field => field.name)};
};
{
  const {view, saved, fill, fields} = makeEditor(MiniEditor);
  view.setConfig({planner_entity:'sensor.planner', consumption_entity:'sensor.house'});
  view.hass = {states:{}};
  assert.deepEqual(fields(), ['planner_entry','scrollable','rolling_window']);
  fill({rolling_window:true});
  assert.deepEqual(fields(), ['planner_entry','scrollable','rolling_window','history_hours']);
  assert.equal(view.form.data.history_hours, 6);
  for (const value of [8, 24, 0]) { fill({history_hours:value}); assert.equal(saved.at(-1).history_hours, value); }
  assert.equal(saved.length, 4);
  fill({});
  assert.equal(saved.length, 4, 'nothing changed, nothing saved');
  assert.equal(saved.at(-1).consumption_entity, 'sensor.house');
  assert.equal(saved.at(-1).planner_entity, 'sensor.planner', 'an existing link stays until another planner is chosen');
  fill({scrollable:true});
  assert.deepEqual(fields(), ['planner_entry','scrollable'], 'scrolling needs no hours');
  assert.equal(saved.at(-1).scrollable, true);
  const card = new Mini(); card.setConfig(saved.at(-1).scrollable && {...saved.at(-1), history_hours:12});
  assert.equal(card.config.history_hours, 3, 'scrolling always opens three hours before now');
}
{
  // A card is linked to the home; its battery planning is found through the devices.
  const platform = 'smart_energy_planner', strategy = {state:'accu_uit',attributes:{planned_battery_mode_windows:[],source_entities:{}}};
  const hass = {devices:{house:{model:'Household',config_entries:['home'],identifiers:[[platform,'home']]},
      battery:{model:'battery',config_entries:['home'],primary_config_entry:'home',identifiers:[[platform,'b']]},
      other:{model:'battery',config_entries:['away'],identifiers:[[platform,'o']]}},
    entities:{'sensor.forecast':{device_id:'house',platform},'sensor.away':{device_id:'other',platform},'sensor.strategy':{device_id:'battery',platform}},
    states:{'sensor.forecast':{state:'1',attributes:{}},'sensor.away':strategy,'sensor.strategy':strategy}};
  for (const [config, expected] of [[{planner_entry:'home'},'sensor.strategy'],[{planner_entry:'away'},'sensor.away'],
    [{planner_device:'battery'},'sensor.strategy'],[{planner_entry:'gone'},undefined]]) {
    const card = new Card(); card.setConfig(config); card._hass = hass;
    assert.equal(card.plannerEntity, expected);
  }
  assert.deepEqual(Card.getStubConfig(hass), {planner_entry:'home'});
  const {view, saved, fill} = makeEditor(registered.get('smart-energy-planner-card-editor'));
  view.setConfig({planner_device:'battery', title:'Prijzen', solar_entity:'sensor.old'}); view.hass = hass;
  assert.equal(view.form.data.planner_entry, 'home', 'a card linked to the battery shows its home');
  fill({title:undefined});
  assert.deepEqual(saved.at(-1), {planner_device:'battery', title:'', solar_entity:'sensor.old'});
  fill({planner_entry:'away'});
  assert.deepEqual(saved.at(-1), {planner_entry:'away', title:''});
}
mini._hass.states['sensor.energy'] = {attributes:{unit_of_measurement:'kWh',state_class:'total_increasing'}};
mini._history['sensor.energy'] = [
  {state:'100',last_changed:'2026-08-07T10:00:00Z'},
  {state:'101',last_changed:'2026-08-07T10:30:00Z'},
  {state:'0.5',last_changed:'2026-08-07T11:00:00Z'},
];
assert.equal(mini.recordedPower('sensor.energy',new Date('2026-08-07T10:00:00Z'),new Date('2026-08-07T10:30:00Z')),2);
assert.equal(mini.recordedPower('sensor.energy',new Date('2026-08-07T10:30:00Z'),new Date('2026-08-07T11:00:00Z')),1, 'counter reset accounts only for the new reading');
assert.equal(mini.recordedPower('sensor.energy',new Date('2026-08-07T11:00:00Z'),new Date('2026-08-07T11:15:00Z')),undefined, 'energy counter must not extrapolate after its last reading');
mini._hass.states['sensor.total'] = {attributes:{unit_of_measurement:'kWh',state_class:'total'}};
mini._history['sensor.total'] = [
  {state:'1000',last_changed:'2026-08-07T10:00:00Z'},
  {state:'1003',last_changed:'2026-08-07T10:05:00Z'},
  {state:'1000',last_changed:'2026-08-07T10:05:02Z'},
  {state:'1000.5',last_changed:'2026-08-07T10:15:00Z'},
];
assert.ok(Math.abs(mini.recordedPower('sensor.total',new Date('2026-08-07T10:00:00Z'),new Date('2026-08-07T10:15:00Z'))-2) < 1e-8, 'total corrections must cancel: 0.5 kWh over 15 min is 2 kW, not an invented spike');
assert.equal(mini.recordedPower('sensor.total',new Date('2026-08-07T10:05:00Z'),new Date('2026-08-07T10:05:02Z')),-5400, 'retain signed total corrections until period aggregation');
const actualConsumption = require('./fixtures/nspanel_consumption_history_2026_10_02.json');
mini._hass.states[actualConsumption.entity_id] = {attributes:actualConsumption.attributes};
mini._history[actualConsumption.entity_id] = actualConsumption.rows.map(([last_changed,state]) => ({last_changed,state}));
const actualStart = +new Date('2026-10-02T00:00:00+02:00'), actualEnd = +new Date(actualConsumption.now);
const actualQuarters = [];
for (let t=actualStart;t<actualEnd;t+=900000) {
  const end = Math.min(t+900000,actualEnd);
  actualQuarters.push({power:mini.recordedPower(actualConsumption.entity_id,new Date(t),new Date(end)),duration:end-t});
}
assert.ok(Math.abs(Math.max(...actualQuarters.map(q=>q.power))-1.720704404669761)<1e-8, 'actual CSV must no longer reproduce the false 49.74 kW peak');
const uniqueReadings = [...new Map(actualConsumption.rows.map(([time,state])=>[+new Date(time),Number(state)])).entries()].sort((a,b)=>a[0]-b[0]);
const counterAt = time => {
  const i = uniqueReadings.findIndex(([t]) => t>=time);
  if (uniqueReadings[i][0]===time) return uniqueReadings[i][1];
  const [a,va] = uniqueReadings[i-1], [b,vb] = uniqueReadings[i];
  return va+(vb-va)*(time-a)/(b-a);
};
const calculatedEnergy = actualQuarters.reduce((sum,q)=>sum+q.power*q.duration/3600000,0);
assert.ok(Math.abs(calculatedEnergy-(counterAt(actualEnd)-counterAt(actualStart)))<1e-8, 'displayed energy must equal the independently interpolated start/end counter difference');
mini.config.consumption_entity = actualConsumption.entity_id;
const hourlyActual = mini.miniHourlyPower({attributes:{}},new Date(actualEnd),new Date(actualStart),new Date(actualStart+86400000));
assert.equal(hourlyActual.length,25, 'current hour must retain separate measured and forecast parts');
assert.ok(hourlyActual.every(p => p.future ? p.demand === undefined : Number.isFinite(p.demand)), 'missing forecasts must not substitute for recorded values');
const hourlyEnergy = hourlyActual.filter(p => !p.future).reduce((sum,p)=>sum+p.demand*(+p.end-+p.start)/3600000,0);
assert.ok(Math.abs(hourlyEnergy-calculatedEnergy)<1e-8, 'hourly aggregation must conserve the actual CSV energy');
const duplicateStart = +new Date('2026-10-01T16:30:00Z'), duplicateEnd = duplicateStart+900000;
const duplicatePower = mini.recordedPower(actualConsumption.entity_id,new Date(duplicateStart),new Date(duplicateEnd));
assert.ok(Math.abs(duplicatePower/4-(counterAt(duplicateEnd)-counterAt(duplicateStart)))<1e-8, 'same-timestamp corrections in the actual CSV must not create thousands of kWh');
const nordpoolFixture = require('./fixtures/nspanel_nordpool_2026_10_02.json');
mini.config.price_entity = nordpoolFixture.entity_id;
mini._hass.states[nordpoolFixture.entity_id] = {attributes:{raw_today:nordpoolFixture.raw_today}};
const priceDay = mini.miniSlots({attributes:{upcoming_energy_price_windows:[]}},new Date('2026-10-02T14:07:00+02:00'));
assert.equal(priceDay.slots.find(s => +s.start === +new Date('2026-10-02T00:00:00+02:00')).price,.356);
assert.equal(mini.weightedAveragePrice(new Date('2026-10-02T00:00:00+02:00'),new Date('2026-10-02T01:00:00+02:00'),mini.extractAllPriceWindows(undefined,mini._hass.states[nordpoolFixture.entity_id])),(.356+.348+.338+.335)/4);
assert.ok(Card, "card custom element should be registered");

const card = new Card();
const horizonStart = new Date("2026-08-07T12:00:00+02:00");
const horizonEnd = new Date("2026-08-07T14:00:00+02:00");
const iso = date => date.toISOString();
const midHour = new Date(+horizonStart + 1800000);
const selectedEnd = new Date(+horizonStart + 2700000);
const hourBoundary = new Date(+horizonStart + 3600000);
const lowWindow = {start:iso(midHour),end:iso(selectedEnd)};
const nextDayWindow = {start:iso(horizonEnd),end:iso(new Date(+horizonEnd+3600000))};
const highWindow = {start:iso(new Date(+horizonEnd+3600000)),end:iso(new Date(+horizonEnd+7200000))};
const windowStates = {
  'binary_sensor.low': {state:'off',attributes:{planner_kind:'price_window',price_window_type:'cheapest',...lowWindow,tomorrow_cheapest_price_window:nextDayWindow}},
  'binary_sensor.high': {state:'off',attributes:{planner_kind:'price_window',price_window_type:'most_expensive',planned_price_peak_windows:[highWindow]}},
  'binary_sensor.offline': {state:'unavailable',attributes:{planner_kind:'price_window',price_window_type:'cheapest',start:iso(hourBoundary),end:iso(horizonEnd)}},
  'sensor.unrelated': {state:'on',attributes:{price_window_type:'cheapest',start:iso(hourBoundary),end:iso(horizonEnd)}},
};
card._hass = {states:windowStates};
const selectedWindows = card.selectedPriceWindows();
assert.deepEqual(selectedWindows.map(w => [w.start.toISOString(),w.end.toISOString()]), [lowWindow,nextDayWindow,highWindow].map(w => [w.start,w.end]));
card.setConfig({planner_entity:'sensor.planner',price_window_entities:['binary_sensor.high']});
assert.deepEqual(card.selectedPriceWindows().map(w => iso(w.start)), [highWindow.start]);
card.setConfig({planner_entity:'sensor.planner'});
const priceBars = [{start:horizonStart,end:hourBoundary,price:.2},{start:hourBoundary,end:horizonEnd,price:.4}];
const chart = card.renderChart(priceBars,[],[],[],{attributes:{}},horizonStart,horizonEnd,new Date(+horizonStart-1),430);
const units = [...chart.matchAll(/<text x="([\d.]+)" y="([\d.]+)" class="([^"]+)">(&euro;|kW)<\/text>/g)];
assert.deepEqual(units.map(unit => unit[4]), ['&euro;', 'kW']);
assert.ok(chart.indexOf('&euro;') < chart.indexOf('class="chart-scroll"'), 'the scale stays outside the scrolling part');
assert.equal(chart.match(/&euro;/g).length, 1);
assert.equal(units[0][1], units[1][1], 'scale units share the same horizontal anchor');
assert.equal(Number(units[1][2]) - Number(units[0][2]), 12, 'power stands below the price');
assert.doesNotMatch(units[0][3], /axis-kwh/);
assert.match(units[1][3], /axis-kwh/);

const cleanCard = new Card();
cleanCard.setConfig({planner_entity:'sensor.planner', demand_entity:'sensor.missing_demand'});
cleanCard.updateHtml = html => { cleanCard.innerHTML = html; };
cleanCard.hass = {states:{'sensor.planner':{state:'accu_uit', attributes:{
  battery_planner_engine:'v2', battery_planner_engine_reason:'no_battery_action',
  planned_battery_mode_windows:[],
}}}};
assert.doesNotMatch(cleanCard.innerHTML, /Planner v2|Verbruiksvoorspelling niet beschikbaar|Na twee cycli|class="subtitle"/);
assert.match(cleanCard.innerHTML, /class="title"/);
assert.match(cleanCard.innerHTML, /class="legend"/);
assert.match(cleanCard.innerHTML, /data-selected-time/);
for (const [reason, expected] of [
  ['scheduled_standby', null],
  ['waiting_for_fault_recovery_soc', /na een storing/],
  ['missing_battery_home_cutoff', /modus voor ontladen/],
  ['battery_home_mode_unavailable', /niet bereikbaar/],
  ['battery_home_mode_not_off', /niet op/],
  ['battery_home_settling', /vijf minuten/],
  ['battery_home_energy_uncertain', /reserve/],
  ['battery_start_budget_spent', /startpoging/],
  ['waiting_for_battery_soc', /actuele accustand/],
  ['battery_preview_only', /alleen planning/i],
  ['missing_battery_dc_limits', /vermogensgrenzen/],
  ['battery_fault_or_unknown', /storingsstatus/],
  ['waiting_for_battery_stop', /stilstand/],
  ['forecast_cost', null], ['<script>bad()</script>', null], ['constructor', null],
]) {
  cleanCard.hass = {states:{'sensor.planner':{state:'accu_uit', attributes:{
    battery_planner_engine:'dispatch_v3', battery_planner_engine_reason:reason,
  }}}};
  if (expected) assert.match(cleanCard.innerHTML, expected);
  else assert.doesNotMatch(cleanCard.innerHTML, /class="dispatch-notice"|bad\(\)/);
}

const missing = cleanCard.dispatchNotice({attributes: {
  battery_planner_engine:'dispatch_v3', battery_planner_engine_reason:'missing_battery_dc_limits',
  battery_plan_rejection_reasons:['missing_battery_dc_limits','missing_battery_home_cutoff','<script>bad()</script>', 'constructor'],
}});
assert.match(missing, /vermogensgrenzen.*Growatt-modus.*20%/);
assert.doesNotMatch(missing, /bad|constructor|vermogensgrenzen.*vermogensgrenzen/);

// Live fault revocation replaces all engine attributes with a stopped schedule.
const revokedAttributes = {
  status:'battery_fault_or_unknown', planned_battery_mode_windows:[],
};
cleanCard.hass = {states:{'sensor.planner':{state:'accu_uit', attributes:revokedAttributes}}};
assert.match(cleanCard.innerHTML, /class="dispatch-notice" role="status">Accu geblokkeerd: de storingsstatus/);
cleanCard.hass = {states:{'sensor.planner':{state:'accu_uit', attributes:{...revokedAttributes,battery_planner_engine:'v2'}}}};
assert.doesNotMatch(cleanCard.innerHTML, /class="dispatch-notice"/);

// At execute_until the sensor switches off without refreshing the plan attributes.
const gridStart = {
  start:'2026-09-17T13:00:00+02:00', end:'2026-09-17T13:15:00+02:00',
  execute_until:'2026-09-17T13:10:00+02:00', mode:'laden_van_net', price:0.156,
};
const feedbackAttributes = {
  status:'ready', battery_planner_engine:'dispatch_v3', battery_planner_engine_reason:'awaiting_start_feedback',
  planned_battery_mode_windows:[gridStart],
};
cleanCard.hass = {states:{'sensor.planner':{state:gridStart.mode, attributes:feedbackAttributes}}};
assert.match(cleanCard.innerHTML, /Start vrijgegeven\. De planner wacht op een nieuwe accustand/);
cleanCard.hass = {states:{'sensor.planner':{state:'accu_uit', attributes:feedbackAttributes}}};
assert.match(cleanCard.innerHTML, /De planner wacht op een nieuwe accustand/);
assert.doesNotMatch(cleanCard.innerHTML, /Start vrijgegeven/);

// Dips and peaks get one labelled bracket; bar colours only express the price.
assert.doesNotMatch(chart, /price-window-|style="fill:/);
assert.match(chart, /class="chart-bg"/);
assert.match(chart, /price-marker-low[\s\S]*?▼ Dal €/);
assert.doesNotMatch(new Card().renderChart(priceBars,[],[],[],{attributes:{}},horizonStart,horizonEnd,new Date(+horizonStart-1),430), /price-marker/);
const repeatedHour = new Date('2026-10-25T02:00:00+02:00');
const winterQuarters = Array.from({length:8}, (_, i) => ({
  start:new Date(+repeatedHour+i*900000),end:new Date(+repeatedHour+(i+1)*900000),price:i < 4 ? .1 : .2,
}));
const winterBars = card.displayPriceWindows(winterQuarters,{attributes:{}},repeatedHour,winterQuarters.at(-1).end);
assert.deepEqual(winterBars.map(bar => iso(bar.start)), ['2026-10-25T00:00:00.000Z','2026-10-25T01:00:00.000Z']);
const miniPriceCard = new Mini();
miniPriceCard.setConfig({planner_entity:'sensor.planner'});
const miniPlannerState = {attributes:{battery_planner_engine:'v2',battery_planner_engine_reason:'feedback_search_timeout'}};
miniPriceCard._hass = {states:{...windowStates,'sensor.planner':miniPlannerState}};
miniPriceCard._historyError = true;
miniPriceCard.miniSlots = () => ({start:horizonStart,end:horizonEnd,slots:priceBars,schedule:[]});
miniPriceCard.miniHourlyPower = () => [];
miniPriceCard.querySelector = () => ({addEventListener(){}});
assert.match(miniPriceCard.plannerEngineNotice(miniPlannerState), /Planner v2/);
miniPriceCard.render();
assert.match(miniPriceCard.innerHTML, /^<ha-card[^>]*><svg\b[\s\S]*<\/svg><\/ha-card>$/,
  'Mini card should render only the chart, even when diagnostic notices are available');
const miniBarStyles = () => [...miniPriceCard.innerHTML.matchAll(/data-price-bar="(past|future)"[^>]*fill="([^"]+)"([^>]*?)\/>/g)].map(([,part,fill,style]) => [part,fill,style.trim()]);
const expectedMiniStyles = fills => fills.flatMap(fill => [['past',fill,''],['future',fill,'style="filter:brightness(0.86)"']]);
assert.deepEqual(miniBarStyles(), expectedMiniStyles(['#369858','#ae454c']));
assert.match(miniPriceCard.innerHTML, /data-price-marker="low"[\s\S]*?▼ Dal/);
const expensiveStates = {'binary_sensor.high': {state:'off',attributes:{planner_kind:'price_window',price_window_type:'most_expensive',planned_price_peak_windows:[{start:iso(hourBoundary),end:iso(horizonEnd)}]}}};
card._hass = {states:expensiveStates};
const expensiveChart = card.renderChart(priceBars,[],[],[],{attributes:{}},horizonStart,horizonEnd,new Date(+horizonStart-1),430);
assert.match(expensiveChart, /price-marker-high[\s\S]*?▲ Piek €/);
miniPriceCard._hass.states = {...expensiveStates,'sensor.planner':miniPlannerState};
miniPriceCard.render();
assert.deepEqual(miniBarStyles(), expectedMiniStyles(['#369858','#ae454c']));
assert.match(miniPriceCard.innerHTML, /data-price-marker="high"[\s\S]*?▲ Piek/);
miniPriceCard._hass.states = {'sensor.planner':miniPlannerState};
miniPriceCard.render();
assert.deepEqual(miniBarStyles(), expectedMiniStyles(['#369858','#ae454c']));

// A track as browsers behave: while hidden it has no width, reads 0 and ignores writes.
const track = (visible, start = 0) => {
  const listeners = {};
  let offset = 0;
  return {visible, dataset:{startMs:String(start),endMs:String(start+1000),plotWidth:'560'},
    get clientWidth() { return this.visible ? 300 : 0; },
    get scrollWidth() { return this.visible ? 658 : 0; },
    get scrollLeft() { return this.visible ? offset : 0; },
    set scrollLeft(value) { if (this.visible) offset = Math.max(0,Math.min(value,358)); },
    addEventListener(type,listener) { (listeners[type] ||= []).push(listener); },
    fire(type, event = {}) { (listeners[type] || []).forEach(listener => listener({type,...event})); }};
};
globalThis.requestAnimationFrame = callback => callback();
const near = (actual, expected, message) => assert.ok(Math.abs(actual-expected) < .01, `${message}: ${actual} != ${expected}`);
const scrollSetup = () => {
  const view = new Card(), dom = {visible:true,start:0};
  view.chartPadding = () => ({left:0,right:0});
  view.querySelector = selector => selector === '.chart-scroll' ? dom.chart : selector === '.mode-scroll' ? dom.mode : null;
  Object.defineProperty(view,'innerHTML',{set(){dom.chart = track(dom.visible,dom.start);dom.mode = track(dom.visible,dom.start);}});
  view.attachSelectionHandlers = view.restoreSelection = () => {};
  let version = 0;
  const show = visible => { dom.visible = dom.chart.visible = dom.mode.visible = visible;
    if (visible && dom.chart.clientWidth !== view._placedWidth) view.restoreScrollPosition(); };
  const user = (offset, name = 'chart') => { dom[name].fire('pointerdown'); dom[name].scrollLeft = offset; dom[name].fire('scroll'); };
  return {view,dom,show,user,refresh:now => view.updateHtml(`<chart ${++version}>`,now)};
};
{
  const {dom,show,refresh} = scrollSetup();
  refresh(400);
  near(dom.chart.scrollLeft,224,'opens at now');
  refresh(450);
  near(dom.chart.scrollLeft,252,'follows now');
  near(dom.mode.scrollLeft,252,'both tracks follow now');
  show(false); refresh(460); refresh(470); show(true);
  near(dom.chart.scrollLeft,470*.56,'a refresh while hidden does not jump into history');
  refresh(480);
  near(dom.chart.scrollLeft,480*.56,'and keeps following now');
  dom.chart.scrollLeft = 0; dom.chart.fire('scroll'); refresh(490);
  near(dom.chart.scrollLeft,490*.56,'a jump without a gesture is not a choice of the user');
}
{
  const {dom,show,user,refresh} = scrollSetup();
  refresh(400); user(100); refresh(450);
  near(dom.chart.scrollLeft,100,'a manual position is kept');
  show(false); refresh(460); show(true);
  near(dom.chart.scrollLeft,100,'also when refreshed while hidden');
  dom.start = 50; refresh(470);
  near(dom.chart.scrollLeft,72,'the same time stays at the left edge');
  dom.start = 0; refresh(475); user(0,'mode'); refresh(480);
  near(dom.chart.scrollLeft,0,'the start of the day can be chosen, also on the mode track');
  user(480*.56); refresh(500);
  near(dom.chart.scrollLeft,500*.56,'scrolling back to now follows now again');
}
{
  const {dom,show,user,refresh} = scrollSetup(), realNow = Date.now;
  let clock = 1e6; Date.now = () => clock;
  refresh(400);
  dom.chart.scrollLeft = 0; dom.chart.fire('scroll');
  near(dom.chart.scrollLeft,224,'a jump by the browser is undone at once');
  dom.mode.scrollLeft = 0; dom.mode.fire('scroll');
  near(dom.chart.scrollLeft,224,'the mode track cannot drag the chart along');
  dom.chart.fire('pointermove',{buttons:0}); dom.chart.scrollLeft = 0; dom.chart.fire('scroll');
  near(dom.chart.scrollLeft,224,'hovering is not scrolling');
  dom.chart.fire('pointerdown'); clock += 5000;
  dom.chart.scrollLeft = 0; dom.chart.fire('scroll'); refresh(410);
  near(dom.chart.scrollLeft,410*.56,'an earlier tap does not turn a later jump into a choice');
  user(100); clock += 900; dom.chart.scrollLeft = 80; dom.chart.fire('scroll'); clock += 2900;
  dom.chart.scrollLeft = 60; dom.chart.fire('scroll');
  near(dom.chart.scrollLeft,80,'only a scroll that follows a gesture counts');
  user(60); clock += 5000; refresh(420);
  near(dom.chart.scrollLeft,60,'the choice stays while the card is open');
  dom.start = 1000; refresh(1400);
  near(dom.chart.scrollLeft,224,'a time chosen yesterday returns to now');
  Date.now = realNow;
}
{
  // A chart that has no width directly after insertion is placed once it has one.
  const {view,dom,refresh} = scrollSetup(), realFrame = globalThis.requestAnimationFrame;
  const frames = []; globalThis.requestAnimationFrame = callback => frames.push(callback);
  const paint = () => { dom.chart.visible = dom.mode.visible = true; frames.splice(0).forEach(run => run()); };
  dom.visible = false; refresh(400); paint();
  near(dom.chart.scrollLeft,224,'placed as soon as ha-card shows its content');
  refresh(450); view._gestureUntil = Date.now() + 3000; paint();
  near(dom.chart.scrollLeft,252,'also when touched meanwhile');
  globalThis.requestAnimationFrame = realFrame;
  const card = new Card(), start = text => +card.scrollbackStart(new Date(text));
  assert.equal(start('2026-12-30T15:40:00+01:00'), +new Date('2026-12-30T00:00:00+01:00'));
  assert.equal(start('2026-12-30T01:10:00+01:00'), +new Date('2026-12-29T22:00:00+01:00'));
}
{
  // Reopening an app that stayed in the background starts at now.
  const {view,dom,user} = scrollSetup(), realDocument = globalThis.document;
  const handlers = {}; let time = 400, version = 0;
  globalThis.document = {...realDocument, hidden:false, addEventListener:(type,handler) => { handlers[type] = handler; }, removeEventListener() {}};
  view.refreshHistory = () => {};
  view.render = () => view.updateHtml(`<open ${++version}>`,time);
  view.connectedCallback();
  user(0); near(dom.chart.scrollLeft,0,'moved to midnight');
  document.hidden = true; handlers.visibilitychange(); near(dom.chart.scrollLeft,0,'nothing changes while hidden');
  time = 500; document.hidden = false; handlers.visibilitychange();
  near(dom.chart.scrollLeft,280,'reopening starts at now');
  view.disconnectedCallback(); globalThis.document = realDocument;
}
{
  // Looking back ends by itself, and a lost offset is noticed without an event.
  const {dom,user,refresh} = scrollSetup(), real = {set:globalThis.setTimeout, clear:globalThis.clearTimeout, now:Date.now};
  let clock = 1e6, id = 0; const timers = new Map();
  const wait = ms => { clock += ms; for (const [key,{at,run}] of [...timers]) if (at <= clock) { timers.delete(key); run(); } };
  Date.now = () => clock;
  globalThis.setTimeout = (run,ms) => { timers.set(++id,{at:clock+ms,run}); return id; };
  globalThis.clearTimeout = key => timers.delete(key);
  refresh(400); dom.chart.scrollLeft = 0; wait(500);
  near(dom.chart.scrollLeft,224,'a silently lost offset is restored');
  user(100); wait(15000);
  near(dom.chart.scrollLeft,100,'history stays while it is viewed');
  dom.chart.fire('pointerdown'); refresh(410); wait(15000);
  near(dom.chart.scrollLeft,100,'a tap extends the visit, a refresh does not end it');
  refresh(420); wait(6000);
  near(dom.chart.scrollLeft,420*.56,'and returns to now after twenty seconds');
  refresh(430);
  near(dom.chart.scrollLeft,430*.56,'following now again');
  user(210); wait(21000); refresh(500);
  near(dom.chart.scrollLeft,280,'a slightly shifted tap does not pin the chart');
  globalThis.setTimeout = real.set; globalThis.clearTimeout = real.clear; Date.now = real.now;
}

// Prices come from the price sensor; the planner only fills what it lacks.
{
  const at = q => new Date(+new Date('2026-12-28T00:00:00+01:00') + q*900000).toISOString();
  const raw = (q,value) => ({start:at(q),end:at(q+1),value});
  const view = new Mini();
  view.setConfig({planner_entity:'sensor.planner',rolling_window:true});
  const planner = {state:'accu_uit',attributes:{source_entities:{price_sensor:'sensor.price'},planned_battery_mode_windows:[]}};
  const price = {state:'0.1',attributes:{raw_yesterday:[raw(-2,.4),raw(-1,.5)],raw_today:[raw(0,.1),raw(1,.2)],raw_tomorrow:[]}};
  view._hass = {states:{'sensor.planner':planner,'sensor.price':price}};
  const list = () => view.extractAllPriceWindows(planner).map(w => [(+w.start - +new Date(at(0)))/900000,(+w.end - +new Date(at(0)))/900000,w.price,w.priceKnown !== false]);
  const known = [[-2,-1,.4,true],[-1,0,.5,true],[0,1,.1,true],[1,2,.2,true]];
  assert.deepEqual(list(),known);
  planner.attributes.upcoming_energy_price_windows = [{start:at(1),end:at(2),price:.9,price_known:false},{start:at(2),end:at(3),price:.3,price_known:false}];
  assert.deepEqual(list(),[...known,[2,3,.3,false]],'an expected price never replaces a known one');
  const before = view.displayKey(planner);
  price.attributes.raw_tomorrow = [raw(2,.35)];
  assert.notEqual(view.displayKey(planner),before,'new prices are shown');
  assert.deepEqual(list().at(-1),[2,3,.35,true]);
  planner.attributes.upcoming_energy_price_windows = [{start:at(0),end:at(2),price:.15,price_known:true}];
  assert.deepEqual(list().slice(2),[[0,2,.15,true],[2,3,.35,true]],'an hourly average wins');
}

// The planner writes running counters twice a minute; that is no reason to redraw.
const redraws = (async () => {
  globalThis.document ||= {};
  for (const Type of [Card,Mini]) {
    const view = new Type();
    view.setConfig({planner_entity:'sensor.planner'});
    view._cardConnected = true;
    let count = 0;
    view.render = () => { count++; };
    const slot = Math.ceil(Date.now()/900000)*900000, iso = quarters => new Date(slot+quarters*900000).toISOString();
    const send = (state = 'ontladen', extra = {}, end = 4, soc = 80) => { view.hass = {callApi:async()=>[],states:{'sensor.soc':{state:String(soc)},'sensor.planner':{state,attributes:{
      status:'ready',source_entities:{battery_soc_sensor:'sensor.soc'},upcoming_energy_price_windows:[{start:iso(0),end:iso(8),price:.2}],
      planned_battery_mode_windows:[{start:new Date().toISOString(),end:iso(end),mode:'ontladen'}],...extra}}}}; };
    const drawn = async action => { await new Promise(setImmediate); count = 0; action(); await new Promise(setImmediate); return count; };
    send();
    assert.equal(await drawn(() => { for (let i = 0; i < 20; i++) send('ontladen',{next_discharge_window_start:i},4,80+i/100); }),0,'counters do not redraw');
    assert.equal(await drawn(() => send('accu_uit')),1,'a new mode does');
    assert.equal(await drawn(() => send('accu_uit',{},8)),1,'a longer block does');
    assert.equal(await drawn(() => send('accu_uit',{},8,79)),1,'a new battery level does');
    assert.equal(await drawn(() => view.refreshHistory()),1,'the regular refresh draws once');
  }
})();
redraws.catch(error => { console.error(error); process.exit(1); });

const points = card.extractSolarPoints(
  {
    attributes: {
      estimated_hourly_solar_forecast: [
        {
          start: "2026-08-07T12:00:00+02:00",
          end: "2026-08-07T12:30:00+02:00",
          estimated_kwh: 1.0,
          estimated_kw: 2.0,
        },
        {
          start: "2026-08-07T12:30:00+02:00",
          end: "2026-08-07T13:00:00+02:00",
          estimated_kwh: 2.0,
          estimated_kw: 4.0,
        },
      ],
    },
  },
  horizonStart,
  horizonEnd,
);

// Zero generation is a value, including the last interval and the open counter tail.
{
  const a = new Date('2026-08-07T01:15:00Z'), b = new Date('2026-08-07T01:30:00Z');
  const rows = [{start:'2026-08-07T01:00:00Z',end:b.toISOString(),estimated_kw:0}];
  const zero = card.extractSolarPoints({attributes:{estimated_hourly_solar_forecast:rows}},a,b);
  assert.equal(zero.length,1);
  assert.match(card.solarPath(zero, t => (+t - +a)/60000, v => v, b), /15\.00 0\.00$/);
  const view = new Mini();
  const pv = {state:'42',attributes:{unit_of_measurement:'kWh'}};
  view._hass = {states:{'sensor.pv':pv}};
  view._history = {'sensor.pv':[{...pv,last_changed:rows[0].start}]};
  assert.equal(view.solarCurvePower('sensor.pv',a,b,rows),0);
  assert.equal(view.recordedPower('sensor.pv',a,b),undefined);
  assert.equal(view.solarCurvePower('sensor.pv',a,b,[]),undefined);
  assert.equal(view.solarCurvePower('sensor.pv',a,b,[{...rows[0],estimated_kw:1}]),undefined);
  pv.state = 'unavailable';
  assert.equal(view.solarCurvePower('sensor.pv',a,b,rows),undefined);
}

// Only gaps outside the original Solcast series may be filled with zero.
{
  const base = Date.parse('2026-08-07T10:00:00Z');
  const at = minutes => new Date(base + minutes * 60000);
  const slot = (minutes, pv_estimate) => ({period_start:at(minutes).toISOString(), pv_estimate});
  const visible = (rows, start, end) => card.extractSolarPoints(
    {attributes:{detailedForecast:rows}}, at(start), at(end),
  ).map(p => [(p.start - base) / 60000, !!p.synthetic]);
  const gap = [slot(0,0), slot(120,0)];
  assert.deepEqual({
    unavailableEdges: visible([slot(0,'unavailable'), slot(30,0), slot(60,null)], -30, 120),
    startsInGap: visible(gap, 60, 150),
    endsInGap: visible(gap, 0, 90),
  }, {
    unavailableEdges: [[-30,true], [30,false], [90,true]],
    startsInGap: [[120,false]],
    endsInGap: [[0,false]],
  });
}

// Partial hours still contribute to accounting, but must break the solar curve.
{
  const view = new Mini();
  view.setConfig({planner_entity:'sensor.planner',solar_entity:'sensor.pv'});
  view._hass = {states:{'sensor.pv':{state:'0',attributes:{unit_of_measurement:'W'}}}};
  const at = time => new Date(`2026-08-07T${time}:00Z`);
  const sample = (time, state) => ({last_changed:at(time).toISOString(),state});
  view._history = {'sensor.pv':[
    sample('09:00','0'), sample('10:00','0'), sample('10:15','unavailable'), sample('10:45','0'),
  ]};
  const slot = (time, pv_estimate) => ({period_start:at(time).toISOString(),pv_estimate});
  const state = {attributes:{detailedForecast:[
    slot('11:00',0), slot('11:30','unavailable'), slot('12:00',0), slot('12:30',0),
    slot('13:00',2), slot('13:00',2), // duplicate is not coverage of 13:30
  ]}};
  const hours = view.miniHourlyPower(state, at('11:00'), at('09:00'), at('14:00'));
  assert.deepEqual(hours.map(h => h.solar), [0,0,0,0,2]);
  assert.deepEqual(hours.map(h => h.solarCurve), [0,undefined,undefined,0,undefined]);
}

const sourcePoints = points.filter((point) => !point.synthetic);
const gapPoints = points.filter((point) => point.synthetic);
assert.deepEqual(sourcePoints.map((point) => point.value), [2.0, 4.0]);
assert.equal(sourcePoints[0].time.toISOString(), new Date("2026-08-07T12:00:00+02:00").toISOString());
assert.deepEqual(gapPoints.map((point) => point.value), [0, 0]);
assert.equal(gapPoints[0].start.toISOString(), new Date("2026-08-07T13:00:00+02:00").toISOString());

const line = card.linePath(
  points,
  (date) => date.getTime() / 60000,
  (value) => 100 - value,
);
sourcePoints.forEach((point) => {
  const coordinate = `${(point.time.getTime() / 60000).toFixed(2)} ${(100 - point.value).toFixed(2)}`;
  assert.ok(line.includes(coordinate), `curve should pass through ${coordinate}`);
});

const runningDayPoints = card.extractSolarPoints(
  {
    attributes: {
      estimated_hourly_solar_forecast: [{
        start: "2026-08-07T12:00:00+02:00",
        end: "2026-08-07T12:30:00+02:00",
        estimated_kw: 3.2,
      }],
    },
  },
  new Date("2026-08-07T11:30:00+02:00"),
  new Date("2026-08-07T13:00:00+02:00"),
);
assert.equal(
  runningDayPoints.some((point) => point.synthetic && point.time < sourcePoints[0].time),
  false,
  "a short leading gap must not pull the running forecast curve down to zero",
);

const previewState = {
  state: 'accu_uit',
  attributes: {
    planned_battery_mode_windows: [
      {start: '2026-08-07T12:00:00+02:00', end: '2026-08-07T13:00:00+02:00', execute_until: '2026-08-07T13:00:00+02:00', mode: 'ontladen'},
      {start: '2026-08-07T13:00:00+02:00', end: '2026-08-07T14:00:00+02:00', execute_until: '2026-08-07T13:00:00+02:00', mode: 'laden_met_zonne_energie'},
    ],
  },
};
const previewSchedule = card.extractModeSchedule(previewState, horizonStart, horizonEnd);
assert.equal(card.isPreviewTime(previewState, new Date('2026-08-07T12:30:00+02:00')), false);
assert.equal(card.isPreviewTime(previewState, new Date('2026-08-07T13:30:00+02:00')), true);
assert.equal(previewSchedule[0].mode, 'ontladen');
assert.equal(previewSchedule[1].mode, 'laden_met_zonne_energie');
previewState.attributes.planned_battery_mode_windows.pop();
assert.equal(card.extractModeSchedule(previewState, horizonStart, horizonEnd)[1].mode, 'accu_uit');
console.log("frontend card solar forecast and estimated schedule checks passed");
// Only adjacent intervals of the same kind and release status form one selectable block.
{
  const view = new Card();
  view.setConfig({planner_entity:'sensor.strategy'});
  const at = n => new Date(+new Date('2026-11-28T13:00:00+01:00') + n * 900000);
  const commands = ['laden_van_net','laden_van_net','ontladen','ontladen','accu_uit','ontladen']
    .map((mode,i) => ({start:at(i),end:at(i+1),execute_until:at(i+1),mode}));
  const previews = [6,7,9].map(i => ({start:at(i),end:at(i+1),mode:'ontladen',execute_until:at(i)}));
  const state = {state:'accu_uit',attributes:{planned_battery_mode_windows:[...commands,...previews]}};
  const bands = view.modeBands(view.extractModeSchedule(state,at(0),at(10)),at(0),at(10));
  assert.deepEqual(Array.from(bands,b => [+b.start,+b.end,b.mode,b.preview]), [
    [0,2,'laden_van_net',false],[2,4,'ontladen',false],[4,5,'accu_uit',false],
    [5,6,'ontladen',false],[6,8,'ontladen',true],[8,9,'accu_uit',false],[9,10,'ontladen',true],
  ].map(([a,b,mode,preview])=>[+at(a),+at(b),mode,preview]));
}
// A real dispatch forecast is not the executable schedule. Keep the two separate.
for (const view of [card, mini]) {
  const start = '2026-12-18T15:15:00+01:00', end = '2026-12-18T15:30:00+01:00';
  const a = new Date('2026-12-18T12:59:58+01:00'), b = new Date('2026-12-18T16:00:00+01:00');
  const state = {state:'accu_uit', attributes:{
    planned_battery_mode_windows:[{start,end,execute_until:start,mode:'ontladen'}]}};
  const bands = () => view.modeBands(view.extractModeSchedule(state,a,b),a,b);
  const at = new Date(start);
  assert.equal(view.modeAtTime(bands(),at),'ontladen');
  assert.equal(view.isPreviewTime(state,at),true);
  assert.equal(view.currentMode(state,bands(),at),'accu_uit');
  assert.equal(view.modeAtTime(bands(),new Date(end)),'accu_uit');
  const stop = '2026-12-18T15:21:18+01:00';
  state.attributes.planned_battery_mode_windows[0].execute_until = stop;
  assert.equal(view.isPreviewTime(state,at),false);
  assert.equal(view.currentMode(state,bands(),at),'ontladen');
  assert.equal(view.isPreviewTime(state,new Date(stop)),true);
  assert.equal(view.currentMode(state,bands(),new Date(stop)),'accu_uit');
  assert.equal(view.modeAtTime(bands(),new Date(stop)),'ontladen');
}


// The hourly mini tooltip must split command and preview even between quarter-hours.
{
  const view = new Mini(), tooltip = {};
  const start = '2099-12-18T15:00:00+01:00', stop = '2099-12-18T15:21:18+01:00', end = '2099-12-18T16:00:00+01:00';
  view.setConfig({planner_entity:'sensor.strategy'});
  view.miniRange = () => ({start:new Date(start), end:new Date('2099-12-18T17:00:00+01:00')});
  view._hass = {states:{'sensor.strategy':{state:'accu_uit', attributes:{
    planned_battery_mode_windows:[{start,end,execute_until:stop,mode:'ontladen'}]
  }}}};
  view.querySelector = selector => selector === '[data-tooltip]' ? tooltip : {addEventListener(){}};
  const modes = index => {
    view._miniSelected = index;
    view.render();
    return [...tooltip.innerHTML.matchAll(/<text [^>]+>([^<]*)<\/text>/g)].map(m => m[1]).slice(4);
  };
  assert.deepEqual(modes(0), ['15:00 Ontladen', '15:21:18 Ontladen (vooruitblik)']);
  assert.deepEqual(modes(1), ['Uit']);
}

// Old separate forecast settings cannot override the centralized planner source.
for (const Type of [Card, Mini]) {
  const view=new Type();
  view.setConfig({planner_entity:'sensor.strategy',demand_entity:'sensor.old',price_entity:'sensor.old_price',solar_forecast_entity:'sensor.old_sun',consumption_entity:'sensor.actual'});
  assert.equal(view.config.demand_entity,undefined);
  assert.equal(view.config.price_entity,undefined);
  assert.equal(view.config.solar_forecast_entity,undefined);
  assert.equal(view.config.consumption_entity,'sensor.actual');
  const state={attributes:{estimated_hourly_home_demand:[{estimated_kwh:2}],estimated_hourly_solar_forecast:[{estimated_kw:3}]}};
  assert.deepEqual(view.forecastRows(state,'demand'),state.attributes.estimated_hourly_home_demand);
  assert.deepEqual(view.forecastRows(state,'solar'),state.attributes.estimated_hourly_solar_forecast);
  // With their own sensors the series are read there, once, across all days.
  const demand=[{start:'2026-12-28T20:00:00+01:00',end:'2026-12-28T21:00:00+01:00',estimated_kwh:.8}];
  const day=(start,kwh)=>({state:'1',attributes:{quarters:[{start,kwh}]}});
  view._hass={states:{'sensor.use_forecast':{state:'20',attributes:{estimated_hourly_home_demand:demand}},
    'sensor.today':day('2026-12-28T23:45:00+01:00',.1),'sensor.tomorrow':day('2026-12-29T00:00:00+01:00',.2)}};
  const lean={state:'accu_uit',attributes:{source_entities:{demand_forecast_sensor:'sensor.use_forecast',
    solar_forecast_sensors:['sensor.today','sensor.tomorrow']}}};
  assert.deepEqual(view.forecastRows(lean,'demand'),demand);
  assert.deepEqual(view.forecastRows(lean,'solar').map(r=>[+new Date(r.start),+new Date(r.end),r.estimated_kwh]),[
    [Date.parse('2026-12-28T23:45:00+01:00'),Date.parse('2026-12-29T00:00:00+01:00'),.1],
    [Date.parse('2026-12-29T00:00:00+01:00'),Date.parse('2026-12-29T00:15:00+01:00'),.2]]);
  view._hass.states['sensor.tomorrow'].state='unavailable';
  assert.equal(view.forecastRows(lean,'solar').length,1);
  view._hass={states:{}};
  assert.deepEqual(view.forecastRows(lean,'demand'),[]);
}
global.CustomEvent=class {constructor(type,options){Object.assign(this,{type},options);}};
for (const name of ['smart-energy-planner-card-editor','smart-energy-planner-mini-card-editor']) {
  const editor=new (registered.get(name))();
  editor.config={planner_entity:'sensor.strategy',demand_entity:'sensor.old',price_entity:'sensor.old',solar_forecast_entity:'sensor.old',solar_entity:'sensor.actual'};
  editor.dispatchEvent=()=>{};
  editor.updateConfig({title:'Planning'});
  assert.equal(editor.config.demand_entity,undefined);
  assert.equal(editor.config.price_entity,undefined);
  assert.equal(editor.config.solar_forecast_entity,undefined);
  assert.equal(editor.config.solar_entity,'sensor.actual');
}
console.log('Planner-only source and editor migration checks passed');

const actualSnapshot=require('./fixtures/battery_2026_10_19_chart_units.json');
const actualState={state:'accu_uit',attributes:actualSnapshot};
const at=new Date('2026-10-19T13:00:00+02:00'), until=new Date('2026-10-19T14:00:00+02:00');
const bigDemand=card.extractDemandPoints(actualState,undefined,at,until);
const bigSolar=card.extractSolarPoints(actualState,at,until);
assert.equal(card.hourEnergy(actualState,at,until).demand,2.604);
assert.equal(card.periodValues(at,until,[],bigDemand,bigSolar).demand,mini.forecastPower(actualSnapshot.estimated_hourly_home_demand,at,until));
assert.equal(card.periodValues(at,until,[],bigDemand,bigSolar).solar,mini.forecastPower(actualSnapshot.estimated_hourly_solar_forecast,at,until,true));
const quarterSolar=card.extractSolarPoints({attributes:{estimated_hourly_solar_forecast:[{start:at.toISOString(),end:new Date(+at+900000).toISOString(),estimated_kwh:.5}]}},at,new Date(+at+900000));
assert.equal(quarterSolar[0].value,2);
assert.equal(card.modeAtTime(card.modeBands(card.extractModeSchedule(actualState,at,until),at,until),at),'accu_uit');
console.log('Actual snapshot: large/mini demand 2.604 kW, solar 2.79056 kW and mode agree');

const periodSnapshot=require('./fixtures/battery_2026_10_19_period_energy.json');
const charging=periodSnapshot.planned_battery_mode_windows.find(w=>w.mode==='laden_met_zonne_energie');
const from=new Date(charging.start), to=new Date(charging.end);
const periodState={attributes:periodSnapshot};
const periodDemand=card.extractDemandPoints(periodState,undefined,from,to);
const periodSolar=card.extractSolarPoints(periodState,from,to);
const energy=card.periodValues(from,to,[],periodDemand,periodSolar);
assert.equal(energy.demand.toFixed(2),'5.83');
assert.equal(energy.solar.toFixed(2),'13.93');
assert.equal(card.pointEnergy(from,to,[]),undefined);
assert.equal(card.pointEnergy(from,to,periodDemand.slice(1)),undefined);
assert.equal(periodSolar[0].value,3.42368);
console.log('Selected charging window totals: demand 5.83 kWh and solar 13.93 kWh');

for (const Type of [Card, Mini]) {
  const view = new Type();
  view.setConfig({planner_entity:'sensor.plan'});
  const start = Date.parse('2026-10-19T13:00:00+02:00');
  const time = minutes => new Date(start + minutes * 60000);
  const rows = values => values.map(([minute,state]) => ({last_changed:time(minute).toISOString(),state:String(state)}));
  const quarters = [.10,.30,.20,.20].map((estimated_kwh,i) => ({start:time(i*15), end:time(i*15+15), estimated_kwh}));
  const plan = {state:'accu_uit',attributes:{source_entities:{total_energy_sensor:'sensor.use',solar_energy_sensor:'sensor.pv'},
    estimated_hourly_home_demand:quarters, estimated_hourly_solar_forecast:quarters.map(q=>({...q,estimated_kwh:0}))}};
  view._hass = {states:{'sensor.plan':plan,'sensor.use':{attributes:{unit_of_measurement:'kWh',state_class:'total'}},
    'sensor.pv':{attributes:{unit_of_measurement:'Wh',state_class:'total_increasing'}}}};
  view._history = {'sensor.use':rows([[-3,10],[5,10.4],[8,10.25],[45,10.6],[60,10.75],[61,12]]),
    'sensor.pv':rows([[-5,200],[65,250]]), 'sensor.plan':rows([[-5,'ontladen'],[8,'unavailable'],[10,'ontladen'],[30,'accu_uit'],[40,'laden_van_net']])};
  const hour = now => view.hourEnergy(plan,time(28),time(now));
  assert.equal(hour(75).demand.toFixed(2),'0.80');
  assert.equal(hour(75).actualDemand,.75);
  if (Type === Card) {
    const points = [0,15,30,45].map(m=>({start:new Date(time(m)),end:new Date(time(m+15)),time:new Date(time(m+7)),value:9}));
    const series = (id, m) => view.chartSeries(points, id, time(0),time(60),time(m));
    assert.equal(series('sensor.use',75).history[0].value,.75);
    assert.equal(series('sensor.use',75).forecast.length,0);
    // The step just after the hour was mostly generated within it.
    assert.equal(series('sensor.pv',75).history[0].value.toFixed(4),'0.0458');
    assert.equal(series('sensor.missing',75).history.length,0);
    const running = series('sensor.use',32);
    assert.equal(running.history[0].value,.25*60/32);
    assert.equal(+running.history[0].end,+time(32));
    assert.equal(+running.forecast[0].start,+time(32));
    assert.equal(running.forecast.length,2);
    assert.equal(+points[2].start,+time(30));
    const chartAt = m => view.renderChart([],points,points,[],plan,time(0),time(60),time(m),430);
    const pastChart = chartAt(75);
    const curve = (svg, kind='demand') => svg.match(new RegExp('<path d="([^"]+)" class="'+kind+'-line"'))[1];
    assert.match(curve(pastChart), / C /);
    assert.doesNotMatch(curve(pastChart), /[HV]/);
    assert.match(curve(pastChart,'solar'), / C /);
    const present = chartAt(32);
    const nowX = Number(present.match(/<line x1="([\d.]+)" [^>]+class="now-line"/)[1]);
    assert.equal(curve(present).split('M').length,2);
    assert.ok(curve(present).includes(', '+nowX.toFixed(2)+' '));
    view._historyUntil = +time(30);
    assert.equal(curve(chartAt(32)).split('M').length,2);
    assert.equal(+series('sensor.use',32).history[0].end,+time(30));
    view._historyUntil = +time(26);
    assert.equal(curve(chartAt(32)).split('M').length,3);
    delete view._historyUntil;
    view.measuredEnergy = (_,start) => [1,3,2][(+start-+time(0))/3600000];
    const past = curve(view.renderChart([],[],[],[],plan,time(0),time(180),time(180),430));
    const ys = Array.from(past.matchAll(/, [\d.]+ ([\d.]+)(?= C|$)/g), m=>Number(m[1]));
    assert.ok(ys[0] > ys[1] && ys[1] < ys[2],past);
    delete view.measuredEnergy;
    view._historyError = true;
    assert.doesNotMatch(chartAt(75), /class="(?:demand|solar)-line"/);
    view._historyError = false;
  }
  assert.equal(hour(75).solar,0);
  assert.equal(hour(75).actualSolar,0);
  assert.equal(hour(32).actualDemand,.25);
  assert.equal(hour(32).running,true);
  assert.equal(hour(32).demand.toFixed(2),'0.80');
  assert.equal(hour(-2).actualDemand,undefined);
  const history = () => view.recordedBands(time(0),time(50)).map(b=>[+b.start,+b.end,b.mode,b.historical]);
  assert.deepEqual(history(), [
    [start,+time(8),'ontladen',true], [+time(10),+time(30),'ontladen',true],
    [+time(30),+time(40),'accu_uit',true], [+time(40),+time(50),'laden_van_net',true],
  ]);
  view._historyUntil = +time(37);
  assert.deepEqual(history().at(-1), [+time(30),+time(37),'accu_uit',true]);
  delete view._historyUntil;
  view._history['sensor.use']=rows([[-2,1],[9,'unknown'],[20,2]]);
  assert.equal(hour(32).actualDemand,undefined);
  view._history['sensor.pv']=rows([[-2,200],[9,'unavailable'],[9.02,200],[20,500]]);
  assert.equal(hour(32).actualSolar,.3);
  view._history['sensor.pv']=rows([[-2,200],[30,'unavailable'],[33,200]]);
  assert.equal(hour(32).actualSolar,undefined);
  view._history['sensor.pv']=rows([[5,12]]);
  assert.equal(hour(32).actualSolar,undefined);
  view._hass.states['sensor.use'].attributes.unit_of_measurement='W';
  view._history['sensor.use']=rows([[-1,1000],[15,2000]]);
  assert.equal(hour(30).actualDemand,.75);
  plan.attributes.estimated_hourly_home_demand=quarters.slice(1);
  assert.equal(hour(75).demand,undefined);
  plan.attributes.estimated_hourly_home_demand=[quarters[1],...quarters.slice(1)];
  assert.equal(hour(75).demand,undefined);
  for (const zone of ['+02:00','+01:00']) {
    const stamp = new Date(`2026-10-25T02:25:00${zone}`);
    assert.equal(+view.hourEnergy(plan,stamp,stamp).start,+stamp-25*60000);
  }
}
console.log('Full and mini: selected clock-hour kWh, partial actuals, gaps, DST and recorded strategies passed');

// A stepping counter that corrects itself just after the hour (28 December 2026).
for (const Type of [Card, Mini]) {
  const view = new Type();
  const at = clock => new Date(`2026-12-28T${clock}+01:00`);
  const rows = [['15:55:30',78.82],['16:10:31',78.95],['16:25:25',79.09],['16:40:37',79.23],['16:47:22',79.33],
    ['16:51:02',79.32],['16:57:07',79.42],['17:01:40',79.41]].map(([clock,v]) => ({last_changed:at(clock).toISOString(),state:String(v)}));
  view.config = {consumption_entity:'sensor.use'};
  view._hass = {states:{'sensor.use':{state:'79.41',attributes:{unit_of_measurement:'kWh',state_class:'total'}}}};
  view._history = {'sensor.use':rows};
  const line = clock => {
    const now = at(clock);
    view._historyUntil = +now;
    const points = Type === Card ? view.chartSeries([],'sensor.use',at('16:00:00'),at('18:00:00'),now).history
      : view.miniHourlyPower({attributes:{}},now,at('16:00:00'),at('18:00:00')).filter(p => !p.future);
    return points.map(p => p.demandCurve ?? p.value);
  };
  // Raw: -0.01 kWh in two minutes would be drawn as -0.3 kW.
  assert.ok(view.measuredEnergy('sensor.use',at('17:00:00'),at('17:02:00')) < 0);
  for (const clock of ['17:00:20','17:02:00','17:10:00','17:29:00']) {
    const [previous, current] = line(clock);
    assert.ok(previous > .5 && previous < .65, `${Type.name} ${clock} ${previous}`);
    assert.ok(current >= 0 && current < 1, `${Type.name} ${clock} ${current}`);
  }
  assert.ok(Math.abs(line('17:02:00')[1] - .5) < .2);
}

// Little sun: 0.1 kWh takes 38 minutes and the last step was 50 minutes ago (29 December 2026).
for (const Type of [Card, Mini]) {
  const view = new Type();
  const at = clock => new Date(`2026-12-29T${clock}:00+01:00`);
  view.config = {solar_entity:'sensor.pv', consumption_entity:'sensor.use'};
  view._hass = {states:{'sensor.pv':{state:'15368.3',attributes:{unit_of_measurement:'kWh',state_class:'total_increasing'}}}};
  const history = [['06:51',15368],['10:33',15368.1],['11:11',15368.2],['11:49',15368.3]];
  const load = rows => { view._history = {'sensor.pv':rows.map(([clock,v]) => ({last_changed:at(clock).toISOString(),state:String(v)}))}; };
  const line = (clock, kw = .4) => {
    const now = at(clock), forecast = [{start:at('00:00'),end:at('23:00'),estimated_kw:kw}];
    view._historyUntil = +now;
    view.forecastRows = (_, kind) => kind === 'solar' ? forecast : [];
    const points = Type === Card ? view.chartSeries(forecast.map(p => ({...p,time:p.start,value:kw})),'sensor.pv',at('08:00'),at('23:00'),now).history
      : view.miniHourlyPower({attributes:{}},now,at('08:00'),at('23:00')).filter(p => !p.future);
    return Object.fromEntries(points.map(p => [p.start.getTime(), p.solarCurve ?? p.value]));
  };
  const near = (value, expected, text) => assert.ok(Math.abs(value - expected) < .005, `${Type.name} ${text} ${value}`);
  load(history);
  const now = line('12:39');
  near(now[+at('08:00')], 0, 'before sunrise');
  near(now[+at('11:00')], .1539, 'between steps');
  near(now[+at('12:00')], .12, 'waiting for the next step');
  near(line('12:39', 0)[+at('12:00')], 0, 'after sunset');
  near(line('14:30')[+at('14:00')], 0, 'long silence');
  assert.equal(view.measuredEnergy('sensor.pv',at('12:00'),at('12:39')), 0);
  load([...history,['13:20',15368.4]]);
  near(line('13:30')[+at('12:00')], .1 * 60 / 91, 'hour without a step');
  load([['06:51',15368],['10:33','unavailable'],['11:40',15368.2]]);
  assert.equal(line('12:39')[+at('11:00')], undefined);
}

// Een net begonnen uur zonder opgehaalde meting is geen nul (0.2.77).
{
  const at = time => new Date(`2026-12-31T${time}+01:00`), pv = 'sensor.pv_total', view = new Mini();
  view.config = {planner_entity:'sensor.p'};
  view._hass = {states:{[pv]:{state:'9', attributes:{unit_of_measurement:'kWh', state_class:'total_increasing'}}}};
  view._history = {[pv]:['10:00','10:10','10:20','10:30','10:40','10:50','10:58'].map((t, i) => ({last_changed:at(`${t}:00`).toISOString(), state:String(5 + i * .4)}))};
  view._historyUntil = +at('10:59:30');
  const expected = [{start:at('08:00:00'), end:at('16:00:00'), estimated_kw:2}];
  const line = (from, now) => view.solarLinePower(pv, at(from), at(now), at(now), expected, (a, b) => view.measuredCurvePower(pv, a, b));
  assert.ok(line('11:00:00', '11:01:00') > 1.5, `${line('11:00:00', '11:01:00')}`);
  // Alleen het opgehaalde deel telt; de paar minuten daarna verdunnen het gemiddelde niet.
  view._historyUntil = +at('11:01:00');
  assert.ok(line('11:00:00', '11:04:00') > 1.5, `${line('11:00:00', '11:04:00')}`);
}
