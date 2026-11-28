// Run with playwright-core on NODE_PATH and CHROMIUM_BIN set to a Chromium executable.
const assert = require('node:assert/strict');
const path = require('node:path');
const { chromium } = require('playwright-core');

async function main() {
  const browser = await chromium.launch({executablePath: process.env.CHROMIUM_BIN});
  try {
    const page = await browser.newPage({viewport:{width:390,height:900},timezoneId:'Europe/Amsterdam'});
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
      const planner = {state:'accu_uit',attributes:{upcoming_energy_price_windows:prices,planned_battery_mode_schedule:[]}};
      const windows = {'binary_sensor.cheap':{state:'off',attributes:{planner_kind:'price_window',price_window_type:'cheapest',start:prices[0].start,end:prices[0].end}},
        'binary_sensor.expensive':{state:'off',attributes:{planner_kind:'price_window',price_window_type:'most_expensive',start:prices[2].start,end:prices[2].end}}};
      send(planner,windows);
      const ready = {...layout(), chartScroll:large.querySelector('.chart-scroll')?.scrollWidth,
        historyPending:Boolean(finishHistory),
        selected:[...large.querySelectorAll('.price-window-emphasized')].map(el=>getComputedStyle(el).fill),
        regular:[...large.querySelectorAll('.price-window-muted')].map(el=>getComputedStyle(el).fill),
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
    assert.ok(ready.historyPending, 'the chart does not wait on the Recorder response');
    assert.ok(ready.chartScroll > 320, 'only the main chart scrolls, not the dashboard');
    assert.deepEqual(ready.selected,['rgb(0, 168, 79)','rgb(233, 54, 72)']);
    assert.deepEqual(ready.regular,['rgb(239, 111, 124)']);
    assert.equal(ready.futureFilter,'brightness(0.86)');
    console.log('Chromium startup and recovery: both cards and their sibling stay 320px wide; mini stays 105px and recovers before history resolves.');
  } finally {
    await browser.close();
  }
}
main().catch(error => { console.error(error); process.exitCode = 1; });
