// Run with playwright-core on NODE_PATH and CHROMIUM_BIN set to a Chromium executable.
const assert = require('node:assert/strict');
const path = require('node:path');
const { chromium } = require('playwright-core');

async function main() {
  const browser = await chromium.launch({executablePath: process.env.CHROMIUM_BIN});
  try {
    const page = await browser.newPage({viewport:{width:390,height:900},timezoneId:'Europe/Amsterdam',locale:'nl-NL'});
    const errors = [];
    page.on('pageerror', error => errors.push(error.message));
    await page.clock.install({time: new Date('2026-11-28T12:30:00+01:00')});
    await page.setContent(`<main style="display:grid;grid-template-columns:1fr;width:320px;gap:8px">
      <smart-energy-planner-card></smart-energy-planner-card>
      <smart-energy-planner-mini-card></smart-energy-planner-mini-card>
      <div id="sibling">Sibling dashboard card</div></main>`);
    await page.addScriptTag({path:path.resolve(__dirname,'../custom_components/smart_energy_planner/frontend/smart-energy-planner-card.js')});
    const result = await page.evaluate(async () => {
      const large = document.querySelector('smart-energy-planner-card');
      const mini = document.querySelector('smart-energy-planner-mini-card');
      const sibling = document.querySelector('#sibling');
      const id = 'sensor.' + 'smart_energy_planner_'.repeat(8) + 'battery_strategy';
      large.setConfig({planner_entity:id});
      mini.setConfig({planner_entity:id,height:105});
      let finishHistory;
      const send = (planner, windows = {}) => {
        const states = planner ? {[id]:planner,...windows} : windows;
        large.hass = mini.hass = {states,callApi:() => new Promise(resolve => { finishHistory = resolve; })};
      };
      const layout = () => ({
        widths:[large,mini,sibling].map(el => el.getBoundingClientRect().width),
        miniHeight:mini.getBoundingClientRect().height,
        miniText:mini.textContent.trim(),
        chart:Boolean(large.querySelector('.chart')),
        bars:mini.querySelectorAll('[data-price-bar]').length,
      });
      send();
      const missing = layout();
      send({state:'unavailable',attributes:{}});
      const unavailable = layout();
      const requestedWhileUnavailable = Boolean(finishHistory);
      const period = (hour, price) => ({start:`2026-11-28T${hour}:00:00+01:00`,end:`2026-11-28T${hour+1}:00:00+01:00`,price});
      const prices = [period(12,.2),period(13,.3),period(14,.5)];
      const planner = {state:'accu_uit',attributes:{battery_planner_engine:'dispatch_v3',battery_planner_engine_reason:'waiting_for_battery_soc',upcoming_energy_price_windows:prices}};
      planner.attributes.planned_battery_mode_windows = [{...prices[1],mode:'ontladen',execute_until:prices[1].start}];
      const windows = {'binary_sensor.cheap':{state:'off',attributes:{planner_kind:'price_window',price_window_type:'cheapest',start:prices[0].start,end:prices[0].end}},
        'binary_sensor.expensive':{state:'off',attributes:{planner_kind:'price_window',price_window_type:'most_expensive',start:prices[2].start,end:prices[2].end}}};
      send(planner,windows);
      const ready = {...layout(), notice:large.querySelector('.dispatch-notice')?.textContent, miniNotice:!!mini.querySelector('.dispatch-notice'), chartScroll:large.querySelector('.chart-scroll')?.scrollWidth,
        historyPending:Boolean(finishHistory),
        markers:[...large.querySelectorAll('.price-marker text')].map(el=>el.textContent),
        preview:large.querySelector('.mode-box.mode-preview')?.dataset.selectedMode,
        previewWidth:mini.querySelector('[data-mode-band][data-preview]')?.getBoundingClientRect().width,
        futureFilter:getComputedStyle(mini.querySelector('[data-price-bar="future"]') || mini).filter};
      send({state:'unknown',attributes:{}});
      const interrupted = layout();
      send(planner,windows);
      const recovered = layout();
      finishHistory?.([]);
      await Promise.resolve();
      return {layouts:{missing,unavailable,ready,interrupted,recovered},requestedWhileUnavailable};
    });
    assert.deepEqual(errors, []);
    assert.equal(result.requestedWhileUnavailable,false);
    for (const [phase, layout] of Object.entries(result.layouts)) {
      assert.deepEqual(layout.widths,[320,320,320],phase);
      assert.equal(layout.miniHeight,105,phase);
      if (['missing','unavailable','interrupted'].includes(phase)) {
        assert.equal(layout.miniText,'',phase);
        assert.equal(layout.chart,false,phase);
        assert.equal(layout.bars,0,phase);
      } else {
        assert.equal(layout.chart,true,phase);
        assert.equal(layout.bars,6,phase);
      }
    }
    const {ready} = result.layouts;
    assert.match(ready.notice, /actuele accustand/);
    assert.equal(ready.miniNotice, false);
    assert.match(ready.preview, /vooruitblik/);
    assert.ok(ready.previewWidth > 0);
    assert.ok(ready.historyPending, 'the chart does not wait on the Recorder response');
    assert.ok(ready.chartScroll > 320, 'only the main chart scrolls, not the dashboard');
    assert.deepEqual(ready.markers.map(m => m.replace(',','.')),['▼ Dal €0.20','▲ Piek €0.50']);
    assert.equal(ready.futureFilter,'brightness(0.86)');
    console.log('Chromium startup and recovery: both cards and their sibling stay 320px wide; mini stays 105px and recovers before history resolves.');

    const history = await page.evaluate(() => {
      const large = document.querySelector('smart-energy-planner-card');
      const mini = document.querySelector('smart-energy-planner-mini-card');
      const id = 'sensor.full_day';
      large.setConfig({planner_entity:id});
      mini.setConfig({planner_entity:id,height:105});
      const at = q => new Date(+new Date('2026-11-28T00:00:00+01:00') + q*900000).toISOString();
      const send = price => {
        const attributes = {price_resolution:'quarter_hourly',
          upcoming_energy_price_windows:Array.from({length:96},(_,i)=>({start:at(i),end:at(i+1),price:i>=32 && i<36 ? .17 : i<54?price:.4})),
          planned_battery_mode_windows:['laden_van_net','laden_van_net','laden_van_net','laden_van_net',
            'ontladen','ontladen'].map((mode,i)=>({start:at(52+i),end:at(53+i),execute_until:at(53+i),mode}))};
        large.hass = mini.hass = {states:{[id]:{state:'accu_uit',attributes}},callApi:async()=>[]};
      };
      large.hass = {states:{}};
      send(.2);
      const scroll = large.querySelector('.chart-scroll');
      const boxes = mode => large.querySelectorAll(`.mode-box[data-mode="${mode}"]`);
      boxes('laden_van_net')[0].click();
      const snapshot = {
        first:new Date(+large.querySelector('.price-bar').dataset.windowStartMs).toISOString(), midnight:at(0),
        miniBars:mini.querySelectorAll('[data-price-bar="past"]').length,
        initial:scroll.scrollLeft, modeScroll:large.querySelector('.mode-scroll').scrollLeft,
        charging:boxes('laden_van_net').length,discharging:boxes('ontladen').length,
        period:large.querySelector('[data-selected-time]').textContent,
        price:large.querySelector('[data-selected-price]').textContent,
      };
      scroll.dispatchEvent(new WheelEvent('wheel'));
      scroll.scrollLeft = 0;
      large.querySelector(`.price-bar[data-window-start-ms="${Date.parse(at(32))}"]`)
        .dispatchEvent(new MouseEvent('click', {bubbles:true}));
      snapshot.pastMode = large.querySelector('[data-selected-mode-pill]').textContent;
      snapshot.pastPrice = large.querySelector('[data-selected-price]').textContent;
      const slot = mini.querySelector('[data-slot="8"]');
      slot.dispatchEvent(new MouseEvent('click', {bubbles:true}));
      snapshot.miniTooltip = mini.querySelector('[data-tooltip]').textContent;
      const bar = mini.querySelectorAll('[data-price-bar="past"]')[8].getBBox();
      const clip = mini.querySelector('clipPath[id$="-past"] rect').getBBox();
      snapshot.miniVisible = bar.height > 0 && bar.x >= clip.x && bar.x + bar.width <= clip.x + clip.width;
      send(.21);
      const afterRefresh = large.querySelector('.chart-scroll').scrollLeft;
      // Home Assistant detaches and re-attaches a cached page: open at now again.
      const next = large.nextSibling, parent = large.parentNode;
      large.remove();
      parent.insertBefore(large,next);
      const reopened = large.querySelector('.chart-scroll').scrollLeft;
      const stroke = ['demand','solar'].map(key => [...mini.querySelectorAll(`linearGradient[id$="-${key}"] stop`)]
        .map(stop => stop.getAttribute('stop-color')));
      return {...snapshot,afterRefresh,reopened,stroke};
    });
    assert.equal(history.first,history.midnight);
    assert.ok(history.initial > 0);
    assert.equal(history.reopened,history.initial,'a reopened page starts at now');
    for (const [measured,forecast] of history.stroke) assert.notEqual(measured,forecast);
    assert.equal(history.miniBars,24);
    assert.ok(history.miniVisible);
    assert.match(history.miniTooltip,/08:00–09:00 .*Prijs: 0[,.]170* €\/kWh/);
    assert.equal(Number(history.pastPrice.replace(',','.')),.17);
    assert.equal(history.pastMode,'-');
    assert.ok(history.initial > 0);
    assert.equal(history.initial,history.modeScroll);
    assert.equal(history.afterRefresh,0);
    assert.equal(history.charging,1);
    assert.equal(history.discharging,1);
    assert.equal(history.period,'13:00 - 14:00');
    assert.equal(Number(history.price.replace(',','.')),.3);

    const energy = await page.evaluate(async () => {
      const at = q => new Date(+new Date('2026-11-28T00:00:00+01:00') + q*900000).toISOString();
      const quarters = [32,48].flatMap(first => [.1,.3,.2,.2].map((estimated_kwh,i) =>
        ({start:at(first+i),end:at(first+i+1),estimated_kwh})));
      const attributes = {price_resolution:'quarter_hourly',
        upcoming_energy_price_windows:Array.from({length:96},(_,i)=>({start:at(i),end:at(i+1),price:.17})),
        source_entities:{total_energy_sensor:'sensor.use',solar_energy_sensor:'sensor.pv'},
        estimated_hourly_home_demand:quarters,
        estimated_hourly_solar_forecast:quarters.map(q=>({...q,estimated_kwh:0}))};
      const rows = (entity_id,values) => values.map(([q,state])=>({entity_id,last_changed:at(q),state:String(state)}));
      const meter = {attributes:{unit_of_measurement:'kWh',state_class:'total'}};
      const hass = {states:{'sensor.plan':{state:'accu_uit',attributes},'sensor.use':meter,'sensor.pv':meter},
        callApi:async()=>[rows('sensor.use',[[0,10],[34,10.5],[35,10.75],[48,11],[49,11.25]]),
          rows('sensor.pv',[[0,25]]),rows('sensor.plan',[[0,'unknown'],[31.75,'accu_uit'],[32,'ontladen'],[35,'accu_uit']])]};
      const [large,mini] = ['smart-energy-planner-card','smart-energy-planner-mini-card'].map(name=>{
        const view = document.createElement(name);
        view.setConfig({planner_entity:'sensor.plan'});
        document.querySelector('main').append(view);
        view.hass = hass;
        return view;
      });
      await Promise.resolve(); await Promise.resolve();
      const summary = () => [large.querySelector('[data-selected-time]').textContent,
        large.querySelector('[data-selected-demand]').textContent,
        ...Array.from(large.querySelectorAll('[data-measured]'),x=>x.textContent.trim().replace(/\s+/g,' '))];
      const current = summary();
      const bounds = large.querySelector('.chart-scroll').getBoundingClientRect();
      const x = large.querySelector('.now-line').getBoundingClientRect().left;
      large.querySelector('.chart-scroll').scrollLeft = 0;
      large.querySelector(`.price-bar[data-window-start-ms="${Date.parse(at(32))}"]`)
        .dispatchEvent(new MouseEvent('click',{bubbles:true}));
      mini.querySelector('[data-slot="8"]').dispatchEvent(new MouseEvent('click',{bubbles:true}));
      const past = summary(), tooltip = mini.querySelector('[data-tooltip]').textContent;
      const block = large.querySelector('.mode-history.mode-ontladen');
      const span = [+block.dataset.modeStartMs,+block.dataset.modeEndMs].map(ms=>(ms-Date.parse(at(0)))/900000);
      const solid = element => {
        const css = getComputedStyle(element);
        return [css.backgroundColor,css.backgroundImage,css.opacity,css.filter,css.borderStyle.includes('dashed')];
      };
      const discharge = solid(block);
      const off = [...large.querySelectorAll('.mode-history.mode-accu-uit')];
      large.style.setProperty('--primary-text-color','#222');
      off[0]?.click();
      const narrow = off[0]?.getBoundingClientRect().width;
      const shadow = off[0] && getComputedStyle(off[0]).boxShadow;
      const label = large.querySelector('[data-selected-mode-pill]').textContent;
      const grey = off.map(solid);
      const chart = large.querySelector('.chart');
      const range = [chart.classList.contains('range-selected'),
        large.querySelectorAll('.price-bar.in-range').length > 0, large.querySelectorAll('.price-bar.selected').length];
      large.querySelector('.price-bar[data-selection-time]').dispatchEvent(new MouseEvent('click',{bubbles:true}));
      const single = [chart.classList.contains('range-selected'),
        large.querySelectorAll('.price-bar.in-range').length, large.querySelectorAll('.price-bar.selected').length];
      large.remove(); mini.remove();
      return {range,single,current,past,tooltip,span,discharge,grey,label,narrow,shadow,visible:x >= bounds.left && x < bounds.right};
    });
    assert.ok(energy.visible);
    assert.deepEqual(energy.range,[true,true,0]);
    assert.deepEqual(energy.single,[false,0,1]);
    assert.deepEqual(energy.span,[32,35]);
    assert.deepEqual(energy.discharge,['rgb(251, 188, 4)','none','1','none',false]);
    const grey = ['rgb(154, 160, 166)','none','1','none',false];
    assert.deepEqual(energy.grey,[grey,grey]);
    assert.equal(energy.label,'Uit (historie)');
    assert.ok(energy.narrow > 0 && energy.narrow < 6);
    // The ring of a very short block sits outside it; other blocks use the normal ring.
    assert.match(energy.shadow,/^rgb\(34, 34, 34\) 0px 0px 0px 2px,/);
    assert.match(energy.current.join(' '),/Nu · 12:00–13:00 0[,.]80 Tot nu 0[,.]25 Tot nu 0[,.]00/);
    assert.match(energy.past.join(' '),/08:00–09:00 0[,.]80 Gemeten 0[,.]75 Gemeten 0[,.]00/);
    assert.match(energy.tooltip,/08:00–09:00 · verwacht \/ gemeten.*Verbruik: 0[,.]80 \/ 0[,.]75 kWh.*Zon: 0[,.]00 \/ 0[,.]00 kWh/);

    await page.clock.pauseAt(new Date('2026-11-29T00:07:00+01:00'));
    await page.evaluate(() => {
      const card = document.querySelector('smart-energy-planner-mini-card');
      const editor = card.constructor.getConfigElement();
      document.body.append(editor);
      const id = 'sensor.rolling_planner';
      const meter = 'sensor.rolling_meter';
      const iso = time => new Date(time).toISOString();
      window.historyCalls = [];
      const hass = {states:{[id]:{state:'accu_uit',attributes:{upcoming_energy_price_windows:[
        {start:iso('2026-11-28T23:00:00+01:00'),end:iso('2026-11-29T00:00:00+01:00'),price:.2},
        {start:iso('2026-11-29T00:00:00+01:00'),end:iso('2026-11-29T01:00:00+01:00'),price:.3},
      ]}},[meter]:{state:'800',attributes:{unit_of_measurement:'W'}}},async callApi(method,path) {
        historyCalls.push(path);
        return [[{entity_id:meter,state:'800',last_changed:iso('2026-11-28T17:00:00+01:00')}]];
      }};
      card.hass = editor.hass = hass;
      const config = {planner_entity:id,consumption_entity:meter,height:105};
      editor.setConfig(config);
      editor.addEventListener('config-changed', event => card.setConfig(event.detail.config));
    });
    const editor = page.locator('smart-energy-planner-mini-card-editor');
    const mini = page.locator('smart-energy-planner-mini-card');
    const hours = editor.getByLabel('Uren geschiedenis');
    assert.equal(await hours.isVisible(), false);
    await editor.getByLabel('Rollend venster van 24 uur').check();
    assert.equal(await hours.inputValue(), '6');
    const labels = () => mini.locator('text[y="145"]').allTextContents();
    assert.deepEqual(await labels(), ['18:07','06:07','18:07']);
    assert.ok((await page.evaluate(() => historyCalls.at(-1))).includes('2026-11-28T16%3A07%3A00.000Z'));
    assert.equal(await mini.locator('[data-price-bar="past"]').count(), 2);
    assert.equal(await mini.locator('[data-price-bar="future"]').count(), 2);
    assert.ok(await mini.evaluate(card => card.miniHourlyPower(card.readyPlannerState(), new Date(), ...Object.values(card.miniRange(new Date())))
      .some(point => !point.future && point.demand === .8)), 'Recorder power reaches the past portion of the graph');
    assert.deepEqual(await mini.evaluate(card => [...card.firstElementChild.children].map(el => el.localName)), ['svg']);
    assert.equal((await mini.boundingBox()).height, 105);
    await page.clock.runFor(5 * 60000);
    assert.deepEqual(await labels(), ['18:12','06:12','18:12']);
    assert.equal(await hours.locator('option').count(), 25);
    await hours.selectOption('8');
    assert.deepEqual(await labels(), ['16:12','04:12','16:12']);
    await hours.selectOption('24');
    assert.deepEqual(await labels(), ['00:12','12:12','00:12']);
    await hours.selectOption('0');
    assert.deepEqual(await labels(), ['00:12','12:12','00:12']);
    assert.equal(await mini.locator('clipPath[id$="-past"] rect').getAttribute('width'), '0');
    const historyCallCount = await page.evaluate(() => historyCalls.length);
    await page.clock.runFor(5 * 60000);
    assert.equal(await page.evaluate(() => historyCalls.length), historyCallCount, 'no Recorder requests in forecast-only mode');
    assert.deepEqual(errors, []);
    console.log('Chromium rolling mini: visual settings, history across midnight, automatic time advance, and compact markup verified.');

    await page.evaluate(() => {
      const platform = 'smart_energy_planner';
      const devices = {a:{name:'Accuplanner A',model:'battery',identifiers:[[platform,'a']]},
        b:{name:'Accuplanner B',model:'battery',identifiers:[[platform,'b']]},
        demand:{name:'Verbruiksplanner',model:'demand',identifiers:[[platform,'demand']]}};
      const entities = {'sensor.renamed_a':{device_id:'a',platform}, 'sensor.renamed_b':{device_id:'b',platform},
        'sensor.b_profit':{device_id:'b',platform}, 'sensor.forecast':{device_id:'demand',platform}};
      const base = document.querySelector('smart-energy-planner-mini-card').readyPlannerState().attributes;
      const strategy = sources => ({state:'accu_uit',attributes:{...base,planned_battery_mode_windows:[],source_entities:sources}});
      const states = {'sensor.renamed_a':strategy({total_energy_sensor:'sensor.a_meter'}),
        'sensor.renamed_b':strategy({demand_forecast_sensor:'sensor.forecast',battery_soc_sensor:'sensor.b_soc',solcast_today_sensor:'sensor.solcast'}),
        'sensor.b_profit':{state:'1',attributes:base}, 'sensor.forecast':{state:'2',attributes:{source_entities:{total_energy_sensor:'sensor.b_meter'}}}};
      window.deviceHass = {devices, entities, states, async callApi(method, path) { historyCalls.push(path); return []; }};
      window.deviceConfigs = [];
      for (const suffix of ['', '-mini']) {
        const card = document.querySelector(`smart-energy-planner${suffix}-card`);
        const editor = card.constructor.getConfigElement();
        editor.id = `device-editor${suffix}`;
        editor.setConfig({planner_entity:'sensor.renamed_a', ...(suffix ? {consumption_entity:'sensor.old_meter',solar_entity:'sensor.old_solar'} : {})});
        editor.hass = card.hass = deviceHass;
        editor.addEventListener('config-changed', event => {
          deviceConfigs.push(event.detail.config);
          card.setConfig(event.detail.config);
        });
        document.body.append(editor);
      }
    });
    for (const suffix of ['', '-mini']) {
      const picker = page.locator(`#device-editor${suffix}`).getByLabel('Smart Energy Planner');
      assert.deepEqual((await picker.locator('option').allTextContents()).filter(name => name.startsWith('Accu')), ['Accuplanner A','Accuplanner B']);
      assert.equal(await picker.locator('option', {hasText:'Verbruiksplanner'}).count(), 0);
      assert.equal(await picker.inputValue(), '');
      await picker.selectOption('a');
      assert.deepEqual(await page.evaluate(() => deviceConfigs.at(-1)), {planner_device:'a'});
      await picker.selectOption('b');
      assert.deepEqual(await page.evaluate(() => deviceConfigs.at(-1)), {planner_device:'b'});
      assert.ok(await page.locator(`smart-energy-planner${suffix}-card`).evaluate(card => card.readyPlannerState() === deviceHass.states['sensor.renamed_b']));
    }
    const historyIds = () => page.evaluate(() => new URL(historyCalls.at(-1), 'http://localhost/').searchParams.get('filter_entity_id').split(',').sort());
    assert.deepEqual(await historyIds(), ['sensor.b_meter','sensor.b_soc','sensor.renamed_b']);
    await page.evaluate(() => {
      const card = document.querySelector('smart-energy-planner-mini-card');
      const {states} = deviceHass;
      card.hass = {...deviceHass, states:{...states, 'sensor.forecast':{...states['sensor.forecast'],attributes:{source_entities:{total_energy_sensor:'sensor.new_meter'}}}}};
    });
    assert.deepEqual(await historyIds(), ['sensor.b_soc','sensor.new_meter','sensor.renamed_b']);
    assert.deepEqual(errors, []);
    console.log('Chromium device selection: both visual editors select only battery planner devices; mini Recorder follows the selected planner.');
    for (const width of [390,1280]) {
      await page.setViewportSize({width,height:900});
      const check = await page.evaluate(() => {
        const view = document.createElement('smart-energy-planner-card');
        view.setConfig({planner_entity:'sensor.plan'});
        const time = m => new Date(+new Date(2026,9,19,13) + m*60000);
        const rows = values => values.map((state,i)=>({state:String(state), last_changed:time(i*60).toISOString()}));
        const plan = {state:'accu_uit',attributes:{source_entities:{total_energy_sensor:'sensor.use',solar_energy_sensor:'sensor.pv'}}};
        const meter = {attributes:{unit_of_measurement:'kWh',state_class:'total'}};
        view._hass = {states:{'sensor.plan':plan,'sensor.use':meter,'sensor.pv':meter}};
        view._history = {'sensor.use':rows([10,11,14,16]), 'sensor.pv':rows([1,1,1,1])};
        const points = Array.from({length:16},(_,i)=>({start:time(i*15),end:time(i*15+15),time:time(i*15+7),value:4}));
        const box = document.createElement('div');
        document.body.append(box);
        const draw = () => {
          box.innerHTML = view.renderChart([],points,points.map(p=>({...p,value:0})),[],plan,time(0),time(240),time(180),innerWidth);
          return box.querySelector('.demand-line').getAttribute('d');
        };
        const path = draw(), demand = box.querySelector('.demand-line'), solar = box.querySelector('.solar-line');
        const now = Number(box.querySelector('.now-line').getAttribute('x1'));
        const left = demand.getPointAtLength(0).x;
        const yAt = minute => {
          const x = left+(now-left)*minute/180;
          let lo=0, hi=demand.getTotalLength();
          for (let i=0;i<24;i++) {
            const mid = (lo+hi)/2;
            if (demand.getPointAtLength(mid).x < x) lo=mid; else hi=mid;
          }
          return demand.getPointAtLength(hi).y;
        };
        const night = solar.getBBox();
        const result = {continuous:path.split('M').length===2 && !/[HV]/.test(path),
          measured:yAt(30)>yAt(60) && yAt(60)>yAt(90) && yAt(90)<yAt(150),
          join:Math.abs(yAt(180)-yAt(150))<.1 && yAt(187)<yAt(180),
          eased:yAt(195)<yAt(180) && yAt(225)<yAt(195) && yAt(225)-yAt(195)<-1,
          zero:night.width>0 && night.height===0 && night.y===202};
        points[5].value = 99;
        result.pastForecastIgnored = draw() === path;
        view._history['sensor.use'] = rows([10,12,14,16]);
        result.meterChangesCurve = draw() !== path;
        view._historyUntil = +time(170);
        result.gap = draw().split('M').length === 3;
        box.remove();
        return result;
      });
      assert.deepEqual(check,{continuous:true,measured:true,join:true,eased:true,zero:true,pastForecastIgnored:true,meterChangesCurve:true,gap:true});
      console.log(`Chromium ${width}px: measured curve, Now join, gaps and zero solar passed`);
    }
    assert.deepEqual(errors, []);

    // Home Assistant's own ha-card shows its content only after its first render:
    // until then the chart has no width and cannot be placed.
    for (const width of [390, 1280]) {
      const view = await browser.newPage({viewport:{width,height:900},timezoneId:'Europe/Amsterdam',locale:'nl-NL'});
      await view.clock.install({time: new Date('2026-12-30T15:40:00+01:00')});
      await view.setContent('<main></main>');
      await view.addScriptTag({path:path.resolve(__dirname,'../custom_components/smart_energy_planner/frontend/smart-energy-planner-card.js')});
      await view.evaluate(() => {
        customElements.define('ha-card', class extends HTMLElement {
          constructor() {
            super();
            const root = this.attachShadow({mode:'open'});
            Promise.resolve().then(() => { root.innerHTML = '<style>:host{display:block}</style><slot></slot>'; });
          }
        });
        const at = q => new Date(+new Date('2026-12-30T00:00:00+01:00') + q*900000).toISOString();
        const attributes = {price_resolution:'quarter_hourly', planned_battery_mode_windows:[],
          upcoming_energy_price_windows:Array.from({length:192},(_,i)=>({start:at(i),end:at(i+1),price:.17}))};
        for (const [name, config] of [['smart-energy-planner-card',{}],['smart-energy-planner-mini-card',{scrollable:true}]]) {
          const card = document.createElement(name);
          card.setConfig({planner_entity:'sensor.plan',...config});
          card.hass = {states:{'sensor.plan':{state:'accu_uit',attributes}},callApi:async()=>[]};
          document.querySelector('main').append(card);
        }
      });
      await view.clock.runFor(1000);
      const hours = await view.evaluate(() => [...document.querySelectorAll('.chart-scroll')].map(chart => {
        const {startMs, endMs, plotWidth, plotShare} = chart.dataset;
        const plot = Number(plotWidth) || chart.scrollWidth * Number(plotShare);
        // The large card keeps 16 px free before its first hour.
        return (Date.now() - startMs - (chart.scrollLeft - (plotWidth ? 16 : 0)) / plot * (endMs - startMs)) / 3600000;
      }));
      assert.equal(hours.length, 2);
      for (const value of hours) assert.ok(Math.abs(value - 3) < .1, `opens three hours before now at ${width}px: ${hours}`);
      await view.close();
    }
    console.log('Chromium with a real ha-card: both cards open three hours before now.');
  } finally {
    await browser.close();
  }
}
main().catch(error => { console.error(error); process.exitCode = 1; });
