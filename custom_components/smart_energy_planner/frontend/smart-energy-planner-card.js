function plannerOnlyConfig(config) {
  const result = {...config};
  for (const key of ['price_entity', 'demand_entity', 'solar_forecast_entity', 'solar_forecast_tomorrow_entity']) delete result[key];
  return result;
}

const PLANNER_DOMAIN = 'smart_energy_planner';
const HISTORY_ENTITY_KEYS = ['consumption_entity', 'solar_entity', 'soc_entity'];
const PLANNER_DEVICE_FIELD = '<label>Smart Energy Planner <select data-planner-device></select></label>';

function isBatteryStrategy(state) {
  const attrs = state?.attributes;
  return Array.isArray(attrs?.planned_battery_mode_windows) && !!attrs.source_entities;
}

function plannerDevices(hass) {
  return Object.entries(hass?.devices || {}).filter(([, device]) =>
    device.model === 'battery' && device.identifiers?.some(([domain]) => domain === PLANNER_DOMAIN));
}

function strategyEntity(hass, deviceId) {
  return Object.keys(hass?.entities || {}).find(id => {
    const entry = hass.entities[id];
    return entry.device_id === deviceId && entry.platform === PLANNER_DOMAIN
      && id.startsWith('sensor.') && isBatteryStrategy(hass.states?.[id]);
  });
}

class SmartEnergyPlannerCard extends HTMLElement {
  static getConfigElement() {
    return document.createElement("smart-energy-planner-card-editor");
  }

  static getStubConfig(hass) {
    const [device] = plannerDevices(hass);
    if (device) return {planner_device: device[0]};
    const states = Object.keys(hass?.states || {});
    const plannerEntity = states.find((entityId) => {
      const attributes = hass.states[entityId]?.attributes || {};
      return Array.isArray(attributes.planned_battery_mode_windows);
    });

    return {
      planner_entity: plannerEntity || "sensor.smart_energy_planner_battery_strategy",
    };
  }

  setConfig(config) {
    if (!config.planner_device && !config.planner_entity) {
      throw new Error("Selecteer een Smart Energy Planner-apparaat");
    }
    // These cards render into light DOM, so :host would not constrain the grid item.
    Object.assign(this.style, {display:'block', width:'100%', minWidth:'0', maxWidth:'100%', contain:'inline-size'});
    this.config = {
      title: "Energieprijs planning",
      show_title: true,
      show_legend: true,
      ...plannerOnlyConfig(config),
    };
    this._lastHtml = "";
    this._selectedTimestamp = undefined;
    this._selectedRangeStart = undefined;
    this._selectedRangeEnd = undefined;
    this.config.history_hours = miniHistoryHours(config.history_hours ?? (config.scrollable === true ? LOOKBACK_HOURS : undefined));
    this._history = {};
    this._historyUntil = undefined;
    this._historyError = false;
    this._historyKey = undefined;
    this._historyGeneration = (this._historyGeneration || 0) + 1;
    this._powerCache = new Map();
    this._miniSelected = undefined;
    if (this._cardConnected) {
      this.render();
      this.refreshHistory();
    }
  }

  connectedCallback() {
    this._cardConnected = true;
    this._lastHtml = "";
    // A reopened page starts at now, whatever was viewed before.
    this._scrollAnchor = undefined;
    this._gestureUntil = 0;
    if (typeof ResizeObserver === 'function') {
      this._resizeObserver ||= new ResizeObserver(() => {
        // A hidden chart has no width and no scroll offset: place it again
        // once it is laid out, but leave a chart alone that only grew taller.
        const width = this.querySelector(".chart-scroll")?.clientWidth;
        if (!width) this._placedWidth = 0;
        else if (width !== this._placedWidth) {
          this.render();
          this.restoreScrollPosition();
        }
      });
      this._resizeObserver.observe(this);
    }
    clearInterval(this._timer);
    this._timer = setInterval(() => this.refreshHistory(), MINI_REFRESH);
    this._visibilityHandler = () => {
      if (document.hidden) return;
      // An app kept in the background reopens the same page: start at now too.
      this._scrollAnchor = undefined;
      this._gestureUntil = 0;
      this._lastHtml = "";
      this.render();
      this.refreshHistory();
    };
    document.addEventListener('visibilitychange', this._visibilityHandler);
    this.render();
    this.refreshHistory();
  }

  disconnectedCallback() {
    this._cardConnected = false;
    this._resizeObserver?.disconnect();
    clearInterval(this._timer);
    clearTimeout(this._returnTimer);
    clearTimeout(this._placeTimer);
    document.removeEventListener('visibilitychange', this._visibilityHandler);
  }

  set hass(hass) {
    const previous = this.readyPlannerState();
    const previousSources = this.historyEntityIds().join(',');
    this._hass = hass;
    if (!this._cardConnected) { this.render(); return; }
    const current = this.readyPlannerState();
    const shown = this.displayKey(current);
    if (previousSources !== this.historyEntityIds().join(',')) {
      this._historyKey = undefined;
      this._historyGeneration = (this._historyGeneration || 0) + 1;
      this._history = {};
      this._historyUntil = undefined;
      this._historyError = false;
      this._powerCache?.clear();
      this._displayKey = shown;
      this.render();
      this.refreshHistory();
      return;
    }
    // Rebuild only for something the viewer can see. The planner also updates
    // running counters twice a minute; those wait for the regular refresh.
    if (shown !== this._displayKey) {
      this._displayKey = shown;
      this.render();
    }
    if (!previous && current) this.refreshHistory();
  }

  displayKey(state) {
    const quarter = time => Math.round(+new Date(time) / 900000);
    const attributes = state?.attributes || {};
    const list = (key, attrs = attributes) => Array.isArray(attrs?.[key]) ? attrs[key] : [];
    const prices = this.priceSensor(state)?.attributes;
    // A running block restarts at "now" in every plan; only its end is news.
    return JSON.stringify([
      !!state, state?.state, attributes.status, attributes.battery_planner_engine_reason,
      attributes.battery_planner_engine, attributes.battery_plan_rejection_reasons,
      Math.round(this._hass?.states?.[attributes.source_entities?.battery_soc_sensor]?.state),
      Math.floor(Date.now() / 900000),
      ...['demand', 'solar'].map(kind => this.forecastStates(state, kind).length),
      list('planned_battery_mode_windows').map(w => [w.mode, quarter(w.end)]),
      list('upcoming_energy_price_windows').length,
      quarter(list('upcoming_energy_price_windows').at(-1)?.end),
      list('raw_today', prices).length, list('raw_today', prices)[0]?.start, list('raw_tomorrow', prices).length,
      this.selectedPriceWindows(),
    ]);
  }

  async refreshHistory() {
    if (!this._cardConnected || document.hidden || !this.readyPlannerState()) return;
    const generation = this._historyGeneration;
    await this.loadHistory();
    if (this._cardConnected && !document.hidden && generation === this._historyGeneration) this.render();
  }

  miniRange(now) {
    if (this.config.rolling_window === true) {
      const start = new Date(+now - this.config.history_hours * MINI_HOUR);
      return {start, end:new Date(+start + 24 * MINI_HOUR)};
    }
    const start = new Date(now); start.setHours(0, 0, 0, 0);
    const end = new Date(start); end.setDate(end.getDate() + 1);
    return {start, end};
  }

  historyEntities() {
    const config = this.config || {};
    const planner = this.plannerEntity;
    const sources = this._hass?.states?.[planner]?.attributes?.source_entities;
    const demand = this._hass?.states?.[sources?.demand_forecast_sensor]?.attributes;
    return {
      planner,
      consumption: config.consumption_entity || sources?.total_energy_sensor || demand?.source_entities?.total_energy_sensor,
      solar: config.solar_entity || sources?.solar_energy_sensor,
      soc: config.soc_entity || sources?.battery_soc_sensor,
    };
  }

  historyEntityIds() {
    return [...new Set(Object.values(this.historyEntities()).filter(id => typeof id === 'string' && id.includes('.')))];
  }

  async loadHistory(now = new Date()) {
    if (!this._hass || !this.config || (this.config.rolling_window === true && !this.config.history_hours && !this.scrollable)) return false;
    const generation = this._historyGeneration;
    if (this._loadingGeneration === generation) return false;
    const start = this.historyStart(now);
    const ids = this.historyEntityIds();
    if (!ids.length) return false;
    const key = `${this.scrollable ? `scroll:${new Date(+start).toDateString()}:${now.toDateString()}` : this.config.rolling_window === true ? 'rolling' : start.toISOString()}:${ids.join(',')}`;
    if (key === this._historyKey && +now - this._lastHistoryRequest < MINI_REFRESH) return false;
    this._historyKey = key;
    this._lastHistoryRequest = +now;
    this._loadingGeneration = generation;
    try {
      // Energy counters need a preceding reading to calculate the first interval.
      const historyStart = new Date(+start - MINI_HOUR);
      const result = await this._hass.callApi('GET', `history/period/${encodeURIComponent(historyStart.toISOString())}?filter_entity_id=${encodeURIComponent(ids.join(','))}&end_time=${encodeURIComponent(now.toISOString())}&minimal_response`);
      if (generation === this._historyGeneration) {
        this._historyUntil = +now;
        this._history = Object.fromEntries(result.filter(rows => rows.length).map(rows => [rows[0].entity_id, rows]));
        this._historyKey = key;
        this._historyError = false;
      }
    } catch (_) { if (generation === this._historyGeneration) this._historyError = true; }
    finally { if (this._loadingGeneration === generation) this._loadingGeneration = undefined; }
    return generation === this._historyGeneration;
  }

  recordedPower(entity, start, end) {
    return this.recordedPowerStats(entity, start, end).value;
  }

  recorderSeries(entity) {
    const rows = this._history[entity] || [];
    this._powerCache ||= new Map();
    let cache = this._powerCache.get(entity);
    const fallbackUnit = this._hass?.states?.[entity]?.attributes?.unit_of_measurement;
    const stateClass = this._hass?.states?.[entity]?.attributes?.state_class;
    if (!cache || cache.rows !== rows || cache.unit !== fallbackUnit || cache.stateClass !== stateClass) {
      // Multiple corrections at exactly the same timestamp have no duration.
      // Use the final reading at that timestamp before calculating deltas.
      const samples = [...new Map(rows.map(row => [+new Date(row.last_changed || row.last_updated),row])).entries()]
        .filter(([time]) => Number.isFinite(time)).sort((a,b) => a[0]-b[0]).map(([,row]) => row);
      cache = {rows,unit:fallbackUnit,stateClass,intervals:samples.map((row,i) => {
        const value = this.parseNumber(row.state), unit = row.attributes?.unit_of_measurement || fallbackUnit;
        const start = +new Date(row.last_changed || row.last_updated);
        const end = i + 1 < samples.length ? +new Date(samples[i+1].last_changed || samples[i+1].last_updated) : Infinity;
        let power = value !== undefined && ['W','kW'].includes(unit) ? value * (unit === 'W' ? .001 : 1) : undefined;
        if (['Wh','kWh'].includes(unit) && Number.isFinite(end) && end > start && value !== undefined) {
          const next = this.parseNumber(samples[i+1].state);
          if (next !== undefined) {
            // A total counter may decrease (e.g. an asynchronously updated
            // import + solar - export template). Its signed corrections must
            // cancel the subsequent rise, otherwise we invent consumed energy.
            const counterClass = row.attributes?.state_class || stateClass;
            const delta = next >= value || counterClass === 'total' ? next-value : counterClass === 'total_increasing' ? Math.max(0,next) : undefined;
            if (delta !== undefined) power = delta * (unit === 'Wh' ? .001 : 1) * 3600000 / (end-start);
          }
        }
        return {start,end,value:power,reading:value,unit,counterClass:row.attributes?.state_class || stateClass};
      })};
      this._powerCache.set(entity,cache);
    }
    return cache.intervals;
  }

  recordedPowerStats(entity, start, end) {
    let total = 0, covered = 0;
    for (const row of this.recorderSeries(entity)) {
      if (row.start >= +end) break;
      const a = Math.max(+start,row.start), b = Math.min(+end,row.end,Date.now());
      if (b > a && row.value !== undefined) {
        total += row.value * (b - a); covered += b - a;
      }
    }
    // Recorder intervals never overlap. Keep partial averages for accounting.
    return {value: covered ? total / covered : undefined, complete: covered === end - start};
  }

  forecastPower(raw, start, end, solar = false) {
    return this.forecastPowerStats(raw, start, end, solar).value;
  }

  forecastPowerStats(raw, start, end, solar, preferEnergy = false) {
    let total = 0, covered = 0;
    const spans = [];
    (raw || []).forEach(row => {
      const a = +new Date(row.start), b = +new Date(row.end);
      const overlap = Math.max(0, Math.min(+end, b) - Math.max(+start, a));
      const kw = this.parseNumber(solar ? row.estimated_kw ?? row.pv_estimate : undefined);
      const kwh = this.parseNumber(row.estimated_kwh ?? row.forecast_kwh);
      const power = b > a && kwh !== undefined ? kwh * 3600000 / (b - a) : undefined;
      const value = preferEnergy ? power ?? kw : kw ?? power;
      if (overlap && value !== undefined) {
        total += value * overlap; covered += overlap;
        spans.push({a,b});
      }
    });
    // Overlapping forecast rows must not count twice toward curve coverage.
    let cursor = +start;
    for (const {a,b} of spans.sort((x,y) => x.a - y.a)) {
      if (a > cursor || (preferEnergy && Math.max(a, +start) !== cursor)) break;
      cursor = Math.max(cursor, b);
    }
    return {value: covered ? total / covered : undefined, energy: total / MINI_HOUR,
      complete: cursor >= +end && (!preferEnergy || covered === end - start)};
  }

  measuredEnergy(entity, start, end) {
    if (!entity || this._historyError || !(end > start) || +end > this._historyUntil) return undefined;
    const series = this.recorderSeries(entity);
    const first = series.find(row => row.start <= +start && row.end > +start);
    if (!first || first.reading === undefined) return undefined;
    if (['W','kW'].includes(first.unit)) {
      const stats = this.recordedPowerStats(entity, start, end);
      return stats.complete ? stats.value * (end - start) / MINI_HOUR : undefined;
    }
    if (!['Wh','kWh'].includes(first.unit)) return undefined;
    // Recorder stores changes, not periodic readings. Use the counter at each
    // boundary; never spread the next PV increment over earlier quiet hours.
    let previous = first.reading, total = 0, missingSince;
    for (const row of series) {
      if (row.start <= +start) continue;
      if (row.start > +end) break;
      if (row.unit !== first.unit) return undefined;
      if (row.reading === undefined) {
        missingSince ??= row.start;
        continue;
      }
      // A brief outage bracketed by the same counter value changes no energy.
      if (missingSince !== undefined) {
        if (row.start - missingSince > 60000 || row.reading !== previous) return undefined;
        missingSince = undefined;
      }
      const delta = row.reading - previous;
      if (delta < 0 && row.counterClass !== 'total') {
        if (row.counterClass !== 'total_increasing' || row.reading < 0) return undefined;
        total += row.reading;
      } else total += delta;
      previous = row.reading;
    }
    return missingSince === undefined ? total * (first.unit === 'Wh' ? .001 : 1) : undefined;
  }

  linePower(start, end, read) {
    // The running hour starts with minutes of data, while a counter moves in
    // steps of up to 0.1 kWh and may correct itself downwards. Average at least
    // LINE_SPAN for the drawn point; energy figures keep the exact interval.
    const running = +end % MINI_HOUR !== 0 && end - start < LINE_SPAN;
    const value = (running ? read(new Date(+end - LINE_SPAN), end) : undefined) ?? read(start, end);
    return Number.isFinite(value) ? Math.max(0, value) : undefined;
  }

  solarLinePower(entity, start, end, now, forecast, read) {
    // A PV counter moves per 0.1 kWh. Little sun takes an hour per step, which
    // is not zero power. Spread each step over the time since the previous one;
    // this only shapes the line, energy figures keep the exact readings.
    const value = this.linePower(start, end, read);
    const series = this.recorderSeries(entity);
    if (value === undefined || !['Wh','kWh'].includes(series[0]?.unit)) return value;
    const steps = [];
    let previous;
    for (const row of series) {
      if (row.reading === undefined) continue;
      if (row.reading < previous) return value;
      if (row.reading > previous) {
        const last = steps.at(-1)?.end, scale = row.unit === 'Wh' ? .001 : 1;
        const from = row.start - last <= STEP_SPAN ? last : row.start - MINI_HOUR;
        steps.push({start:from, end:row.start, power:(row.reading - previous) * scale * MINI_HOUR / (row.start - from)});
      }
      previous = row.reading;
    }
    const last = steps.at(-1);
    if (!last) return value;
    // No step yet means less than one step since then, and nothing after sunset.
    const until = Math.min(+now, this._historyUntil ?? +now), quiet = until - last.end;
    const expected = this.forecastPowerStats(forecast, start, end, true);
    if (quiet > 0 && quiet <= STEP_SPAN && !(expected.complete && expected.value === 0)) {
      steps.push({start:last.end, end:until, power:last.power * Math.min(1, (last.end - last.start) / quiet)});
    }
    return steps.reduce((sum, step) => sum + step.power
      * Math.max(0, Math.min(+end, step.end) - Math.max(+start, step.start)), 0) / (end - start);
  }

  hourEnergy(state, time, now) {
    // Align on the absolute timeline so the two autumn 02:00 hours stay distinct.
    const start = new Date(+time - time.getMinutes()*60000 - time.getSeconds()*1000 - time.getMilliseconds());
    const end = new Date(+start + MINI_HOUR);
    const running = start <= now && now < end;
    const until = running ? new Date(Math.min(+now, this._historyUntil ?? +now)) : end;
    const {consumption,solar} = this.historyEntities();
    const forecast = kind => {
      const stats = this.forecastPowerStats(this.forecastRows(state,kind),start,end,kind === 'solar',true);
      return stats.complete ? stats.energy : undefined;
    };
    return {start,end,running,future:start > now,demand:forecast('demand'),solar:forecast('solar'),
      actualDemand:start <= now ? this.measuredEnergy(consumption,start,until) : undefined,
      actualSolar:start <= now ? this.measuredEnergy(solar,start,until) : undefined};
  }

  recordedBands(start, now) {
    const end = new Date(Math.min(+now,this._historyUntil ?? +now));
    const schedule = (this._history[this.plannerEntity] || [])
      .map(row => ({at:new Date(row.last_changed || row.last_updated),mode:row.state}))
      .filter(row => row.at < end).sort((a,b) => a.at-b.at);
    schedule.push({at:end});
    // Filter after splitting: unknown/unavailable are gaps, but recorded standby is a mode.
    const modes = ['accu_uit','laden_van_net','laden_met_zonne_energie','ontladen','ontladen_naar_net'];
    return this.modeBands(schedule,start,end).filter(b => modes.includes(b.mode))
      .map(b => ({...b,historical:true}));
  }

  get scrollable() { return false; }

  getCardSize() {
    return 4;
  }

  get plannerEntity() {
    return this.config?.planner_device
      ? strategyEntity(this._hass, this.config.planner_device)
      : this.config?.planner_entity;
  }

  readyPlannerState() {
    const state = this._hass?.states?.[this.plannerEntity];
    return state?.attributes && !['unknown', 'unavailable'].includes(state.state) ? state : undefined;
  }

  render() {
    if (!this.config || !this._hass) {
      return;
    }

    const plannerState = this.readyPlannerState();
    const priceState = this.config.price_entity
      ? this._hass.states[this.config.price_entity]
      : undefined;
    const demandState = this.config.demand_entity
      ? this._hass.states[this.config.demand_entity]
      : undefined;

    if (!plannerState) {
      this.updateHtml(this.renderWaiting());
      return;
    }

    const now = new Date();
    const defaultStart = this.getHorizonStart(plannerState, now);
    const allPriceWindows = this.extractAllPriceWindows(plannerState, priceState);
    const fallbackHorizonEnd = this.getFallbackHorizonEnd(plannerState, demandState, defaultStart);
    const horizonEnd = this.getHorizonEnd(allPriceWindows, defaultStart, fallbackHorizonEnd);
    // Extend only the scrollback, not the configured forward horizon.
    // Shortly after midnight the opening view starts yesterday, on a whole hour.
    const horizonStart = this.scrollbackStart(now);
    let priceWindows = this.clipPriceWindows(allPriceWindows, horizonStart, horizonEnd);
    if (!priceWindows.length) {
      priceWindows = this.neutralPriceWindows(plannerState, horizonStart, horizonEnd);
    }
    const demandPoints = this.extractDemandPoints(plannerState, demandState, horizonStart, horizonEnd);
    const solarPoints = this.extractSolarPoints(plannerState, horizonStart, horizonEnd);
    // The published plan describes current/future modes, not recorded history.
    const modeSchedule = this.extractModeSchedule(plannerState, now, horizonEnd);
    const modeBands = [...this.recordedBands(horizonStart, now), ...this.modeBands(modeSchedule, now, horizonEnd)];
    const chartWidth = this.chartWidth(priceWindows, horizonStart, horizonEnd, now);

    this.updateHtml(`
      <ha-card>
        <div class="card">
          ${this.config.show_title === false ? "" : this.renderHeader()}
          ${this.renderSummary(priceWindows, plannerState, now)}
          ${this.dispatchNotice(plannerState)}
          ${this.renderChart(priceWindows, demandPoints, solarPoints, modeBands, plannerState, horizonStart, horizonEnd, now, chartWidth)}
          ${this.renderModeTimeline(modeBands, plannerState, priceWindows, demandPoints, solarPoints, horizonStart, horizonEnd, now, chartWidth)}
          ${this.config.show_legend ? this.renderLegend() : ""}
        </div>
      </ha-card>
      ${this.renderStyles()}
    `, +now - LOOKBACK_HOURS * MINI_HOUR);
  }

  dispatchNotice(plannerState) {
    const {battery_planner_engine: engine, battery_planner_engine_reason: engineReason, status} = plannerState.attributes || {};
    const liveFault = engine == null && status === 'battery_fault_or_unknown';
    if (engine !== 'dispatch_v3' && !liveFault) return '';
    const reason = liveFault ? status : engineReason;
    if (typeof reason !== 'string') return '';
    const messages = {
      waiting_for_fault_recovery_soc: 'Accu blijft uit na een storing. Wacht op een nieuwe accustand na herstel.',
      missing_battery_home_cutoff: 'Beveiligde modus voor ontladen ontbreekt. Kies de Growatt-modus alleen als de omvormer ook zonder Home Assistant zelfstandig bij 20% stopt.',
      battery_home_mode_unavailable: 'De Growatt-modus is niet bereikbaar. Controleer de gekoppelde schakelaar.',
      battery_home_mode_not_off: 'De Growatt-modus staat niet op ‘Accu uit’. Geen nieuwe ontlaadstart.',
      battery_home_settling: 'Na terugkeer op ‘Accu uit’ wacht de planner vijf minuten en beoordeelt de start dan opnieuw.',
      battery_home_energy_uncertain: 'Geen veilige ontlaadstart: de laatste accustand biedt onvoldoende zekerheid over de resterende reserve.',
      battery_start_budget_spent: 'Geen nieuwe startpoging: de vorige accustand is al gebruikt. Wacht op terugmelding van de omvormer.',
      waiting_for_battery_soc: 'Accu wacht op een actuele accustand. De voorspelling is nog geen opdracht.',
      battery_preview_only: 'Alleen planning: APX-aansturing staat uit of het accuprofiel wijkt af van 10 kWh en 20% minimum.',
      missing_battery_dc_limits: 'Accu geblokkeerd: de vermogensgrenzen aan de accuzijde ontbreken.',
      battery_fault_or_unknown: 'Accu geblokkeerd: de storingsstatus is onbekend of meldt een fout.',
      waiting_for_battery_stop: 'Accu wacht op veilige stilstand voor de volgende opdracht.',
      invalid_battery_inputs: 'Accu geblokkeerd: controleer de accugegevens.',
      missing_price_or_demand: 'Accu wacht op prijzen of de verbruiksverwachting.',
      missing_data: 'Accu wacht op ontbrekende gegevens.',
      awaiting_start_feedback: ['laden_van_net', 'laden_met_zonne_energie', 'ontladen', 'ontladen_naar_net'].includes(plannerState.state)
        ? 'Start vrijgegeven. De planner wacht op een nieuwe accustand.'
        : 'De planner wacht op een nieuwe accustand.',
    };
    if (!Object.hasOwn(messages, reason)) return '';
    const details = plannerState.attributes?.battery_plan_rejection_reasons;
    const notices = [messages[reason]];
    if (reason === 'missing_battery_dc_limits' && Array.isArray(details)) {
      for (const key of ['missing_battery_home_cutoff', 'battery_home_mode_unavailable']) {
        if (details.includes(key)) notices.push(messages[key]);
      }
    }
    return `<div class="dispatch-notice" role="status">${notices.join(' ')}</div>`;
  }

  plannerEngineNotice(plannerState) {
    const {battery_planner_engine: engine, battery_planner_engine_reason: reason} = plannerState.attributes || {};
    if (engine !== 'v2') return '';
    const reasons = {
      battery_cost_and_cloud_risk: 'Accuplan gekozen op kosten, minder zon en schakelgedrag.',
      manual_plan_selected: 'Handmatig gekozen accuplan.',
      plan_retained: 'Geen ander geldig plan; het huidige accuplan blijft actief.',
      approved_plan: 'Goedgekeurd accuplan krijgt voorrang.',
      active_charge: 'De bestaande laadfase blijft leidend.',
      no_valid_plan: 'Geen geldig accuplan gevonden; geen nieuwe accuopdracht.',
      no_battery_action: 'De accu blijft stand-by: geen laad- of ontlaadvenster geselecteerd.',
      no_battery_action_timeout: 'De accu blijft stand-by: binnen de rekentijdlimiet is geen laad- of ontlaadvenster geselecteerd.',
      no_feedback_alternative: 'Geen geldig alternatief voor de afgekeurde planning; geen nieuwe accuopdracht.',
      feedback_search_timeout: 'Geen geldig alternatief binnen de rekentijdlimiet; geen nieuwe accuopdracht.',
      missing_data: 'Onvoldoende gegevens om accuvarianten te vergelijken.',
      time_budget: 'De accuplanner bereikte de rekentijdlimiet.',
      optimizer_error: 'De accuvarianten konden niet worden berekend; geen nieuwe accuopdracht.',
    };
    return `<div class="legend">Planner v2${Object.hasOwn(reasons, reason) ? ` · ${reasons[reason]}` : ''}</div>`;
  }

  renderHeader() {
    return `
      <div class="header">
        <div class="title">${this.escape(this.config.title || "")}</div>
      </div>
    `;
  }

  getHorizonStart(plannerState, now) {
    const start = new Date(now);
    const resolution = String(plannerState?.attributes?.price_resolution || "");
    if (resolution === "quarter_hourly") {
      start.setMinutes(Math.floor(start.getMinutes() / 15) * 15, 0, 0);
      start.setHours(start.getHours() - 1);
      return start;
    }
    start.setMinutes(0, 0, 0);
    start.setHours(start.getHours() - 1);
    return start;
  }

  getHorizonEnd(priceWindows, horizonStart, fallbackHorizonEnd) {
    const configuredHours = this.parseNumber(this.config.max_hours_to_show);
    if (configuredHours !== undefined && configuredHours > 0) {
      return new Date(horizonStart.getTime() + configuredHours * 60 * 60 * 1000);
    }

    const lastKnownEnd = priceWindows
      .filter((window) => window.end > horizonStart)
      .reduce((latest, window) => Math.max(latest, window.end.getTime()), 0);

    if (lastKnownEnd > horizonStart.getTime()) {
      return new Date(lastKnownEnd);
    }
    return fallbackHorizonEnd || new Date(horizonStart.getTime() + 24 * 60 * 60 * 1000);
  }

  getFallbackHorizonEnd(plannerState, demandState, horizonStart) {
    const candidates = [];
    const collectEnd = (items) => {
      if (!Array.isArray(items)) {
        return;
      }
      items.forEach((item) => {
        const end = this.parseDate(item.end || item.to);
        if (end && end > horizonStart) {
          candidates.push(end.getTime());
        }
      });
    };
    collectEnd(demandState?.attributes?.estimated_hourly_home_demand);
    collectEnd(this.forecastRows(plannerState, 'solar'));
    collectEnd(this.forecastRows(plannerState, 'demand'));
    collectEnd(plannerState?.attributes?.planned_battery_mode_windows);
    const latest = Math.max(...candidates, 0);
    return latest > horizonStart.getTime()
      ? new Date(latest)
      : new Date(horizonStart.getTime() + 24 * 60 * 60 * 1000);
  }

  neutralPriceWindows(plannerState, horizonStart, horizonEnd) {
    const fallbackPrice = this.parseNumber(this.priceSensor(plannerState)?.state) ?? 0;
    const windows = [];
    let cursor = new Date(horizonStart);
    while (cursor < horizonEnd) {
      const end = new Date(Math.min(cursor.getTime() + 60 * 60 * 1000, horizonEnd.getTime()));
      windows.push({ start: cursor, end, price: fallbackPrice, priceKnown: false });
      cursor = end;
    }
    return windows;
  }

  currentSlotStart(plannerState, now) {
    const start = new Date(now);
    const resolution = String(plannerState?.attributes?.price_resolution || "");
    if (resolution === "quarter_hourly") {
      start.setMinutes(Math.floor(start.getMinutes() / 15) * 15, 0, 0);
      return start;
    }

    start.setMinutes(0, 0, 0);
    return start;
  }

  chartPadding() {
    return { left: 16, right: 10 };
  }

  chartWidth(priceWindows, horizonStart, horizonEnd, now) {
    const horizonHours = Math.max(1, (horizonEnd.getTime() - horizonStart.getTime()) / (60 * 60 * 1000));
    const pad = this.chartPadding();
    // On a wide screen the whole day would fit, leaving nothing to scroll and
    // midnight at the left edge. Widen the hours until the opening view fits.
    const ahead = (horizonEnd - now) / MINI_HOUR + LOOKBACK_HOURS;
    const fit = ahead > 0 ? (this.viewWidth() - pad.right) / ahead : 0;
    const perHour = Math.max(28, Math.min(MAX_HOUR_WIDTH, fit || 0));
    return Math.max(430, Math.ceil(pad.left + pad.right + (horizonHours * perHour)));
  }

  scrollbackStart(now) {
    const midnight = new Date(now), from = new Date(+now - LOOKBACK_HOURS * MINI_HOUR);
    midnight.setHours(0, 0, 0, 0);
    from.setMinutes(0, 0, 0);
    return new Date(Math.min(+midnight, +from));
  }

  historyStart(now) { return this.scrollbackStart(now); }

  viewWidth() {
    return this.querySelector?.(".chart-scroll")?.clientWidth || this.clientWidth || 0;
  }

  hourLabel(values) {
    return `${this.formatTime(values.start)}–${this.formatTime(values.end)}`;
  }

  renderSummary(priceWindows, plannerState, now) {
    const currentValues = this.hourEnergy(plannerState, now, now);
    currentValues.price = priceWindows.find(w => w.start <= now && now < w.end)?.price;

    return `
      <div class="summary">
        <div class="metric">
          <span>Tijd</span>
          <strong data-selected-time>Nu · ${this.hourLabel(currentValues)}</strong>
        </div>
        <div class="metric">
          <span>Prijs</span>
          <strong data-selected-price>${this.formatSelectedValue(currentValues.price)}</strong>
        </div>
        ${['demand','solar'].map(key => `
          <div class="metric">
            <span>${key === 'demand' ? 'Verbruik' : 'Zon'} (kWh)</span>
            <span data-forecast-label>Verwacht</span>
            <strong data-selected-${key}>${this.formatSelectedValue(currentValues[key])}</strong>
            <div data-measured>
              <span>Tot nu</span>
              <strong>${this.formatSelectedValue(key === 'demand' ? currentValues.actualDemand : currentValues.actualSolar)}</strong>
            </div>
          </div>`).join('')}
      </div>
    `;
  }

  selectedPriceWindows() {
    const states = this._hass?.states || {};
    const configured = this.config?.price_window_entities;
    const entities = Array.isArray(configured) ? configured : Object.keys(states);
    const windows = [];
    for (const id of entities) {
      const entity = states[id];
      const attrs = entity?.attributes;
      if (typeof id !== 'string' || !id.startsWith('binary_sensor.') || attrs?.planner_kind !== 'price_window'
        || !['on', 'off'].includes(entity.state)) continue;
      // Off means the window is not active now, not that it is absent.
      if (attrs.price_window_type === 'cheapest') {
        windows.push(...[attrs, attrs.tomorrow_cheapest_price_window].map(w => ({...w, kind:'low'})));
      } else if (attrs.price_window_type === 'most_expensive') {
        const peaks = Array.isArray(attrs.planned_price_peak_windows) ? attrs.planned_price_peak_windows : [];
        windows.push(...[attrs, ...peaks].map(w => ({...w, kind:'high'})));
      }
    }
    return windows.flatMap(window => {
      if (typeof window?.start !== 'string' || typeof window.end !== 'string') return [];
      const start = new Date(window.start), end = new Date(window.end);
      return start < end ? [{start, end, kind:window.kind}] : [];
    });
  }

  priceMarkers(windows, prices, from, to) {
    // One entry per cheap or expensive period, with its lowest or highest price.
    const seen = new Set();
    return windows.flatMap(({kind, start:a, end:b}) => {
      const start = new Date(Math.max(+a, +from)), end = new Date(Math.min(+b, +to));
      const key = `${kind}:${+start}:${+end}`;
      if (start >= end || seen.has(key)) return [];
      seen.add(key);
      const values = prices.filter(p => p.priceKnown !== false && Number.isFinite(p.price) && p.start < end && start < p.end)
        .map(p => p.price);
      const low = kind === 'low';
      return values.length ? [{low, start, end, price:low ? Math.min(...values) : Math.max(...values)}] : [];
    });
  }

  renderPriceMarkers(windows, priceWindows, x, horizonStart, horizonEnd) {
    // One bracket above the bars. Colours keep their price meaning.
    return this.priceMarkers(windows, priceWindows, horizonStart, horizonEnd).map(({low, start, end, price}) => {
      const left = x(start) + 3, right = Math.max(left + 4, x(end) - 3);
      return `<g class="price-marker price-marker-${low ? 'low' : 'high'}">
        <path d="M ${left.toFixed(2)} 23 V 18 H ${right.toFixed(2)} V 23"></path>
        <text x="${((left + right) / 2).toFixed(2)}" y="12">${low ? '▼ Dal' : '▲ Piek'} €${this.formatSelectedValue(price)}</text>
        <title>${low ? 'Goedkope' : 'Dure'} periode ${this.formatTime(start)} - ${this.formatTime(end)}</title></g>`;
    }).join('');
  }

  chartSeries(points, entity, from, to, now) {
    // Historical kWh become average kW for the measured part of each hour.
    const history = [];
    const until = Math.min(+now, +to, this._historyUntil ?? +now);
    for (let a = +from; a < until;) {
      const b = Math.min(until, (Math.floor(a / MINI_HOUR) + 1) * MINI_HOUR);
      const start = new Date(a), end = new Date(b);
      const read = (from, to) => {
        const energy = this.measuredEnergy(entity, from, to);
        return energy === undefined ? undefined : energy * MINI_HOUR / (to - from);
      };
      const value = entity && entity === this.historyEntities().solar
        ? this.solarLinePower(entity, start, end, now, points.map(p => ({...p, estimated_kw:p.value})), read)
        : this.linePower(start, end, read);
      if (value !== undefined) history.push({start, end, value});
      a = b;
    }
    // Leave the full original forecast available for the selected hour.
    const forecast = points.filter(p => p.end > now && p.start < to);
    if (forecast.length && forecast[0].start <= now) {
      forecast[0] = {...forecast[0], start:new Date(now), time:new Date(now)};
    }
    return {history, forecast};
  }

  chartEnergyPath({history, forecast}, x, y, horizonEnd, now) {
    // Draw measured intervals through their midpoints. Anchor both edges of
    // each contiguous run, so a Recorder gap never becomes an estimate.
    const midpoint = p => ({...p, time:new Date((+p.start + +p.end) / 2)});
    const knots = [];
    history.forEach((point, i) => {
      if (+history[i-1]?.end !== +point.start) knots.push({...point, time:point.start});
      knots.push(midpoint(point));
      if (+point.end !== +history[i+1]?.start) knots.push({...point, time:point.end});
    });
    // Recorder requests use the request time, not the later render time.
    // Move only the visual endpoint, never the measured interval or kWh.
    const last = knots.at(-1);
    if (last && +last.end === this._historyUntil && +forecast[0]?.start === +now
        && now - last.end <= MINI_REFRESH) {
      last.time = last.end = now;
    }
    if (+last?.end === +forecast[0]?.start) {
      // The measurement owns the join at Now. Ease towards the forecast over
      // JOIN_EASE instead of drawing a jump; the selected values stay exact.
      const [first, ...rest] = forecast;
      const later = rest.findIndex(p => +p.time >= +now + JOIN_EASE);
      const next = later < 0 ? rest.length - 1 : later;
      const joined = next > 0 && rest.slice(0, next + 1).every((p, i) => +p.start === +(i ? rest[i-1] : first).end);
      if (joined) {
        knots.push(...rest.slice(next).map((p, i) => i ? p : {...p, start:now}));
      } else {
        knots.push(midpoint(first));
        if (!rest.length || rest[0].start > first.end) knots.push({...first, time:first.end});
        knots.push(...rest);
      }
    } else {
      knots.push(...forecast);
    }
    return this.solarPath(knots, x, y, horizonEnd);
  }

  renderChart(priceWindows, demandPoints, solarPoints, modeBands, plannerState, horizonStart, horizonEnd, now, chartWidth) {
    const width = chartWidth;
    const height = 270;
    const horizontalPad = this.chartPadding();
    const pad = { top: 26, right: horizontalPad.right, bottom: 68, left: horizontalPad.left };
    const plotWidth = width - pad.left - pad.right;
    const plotHeight = height - pad.top - pad.bottom;
    const displayPriceWindows = this.displayPriceWindows(priceWindows, plannerState, horizonStart, horizonEnd);
    const selectedWindows = this.selectedPriceWindows();
    const knownPriceValues = displayPriceWindows
      .filter((window) => window.priceKnown !== false)
      .map((window) => window.price);
    const priceValues = knownPriceValues.length
      ? knownPriceValues
      : displayPriceWindows.map((window) => window.price);
    const entities = this.historyEntities();
    const demand = this.chartSeries(demandPoints, entities.consumption, horizonStart, horizonEnd, now);
    const solar = this.chartSeries(solarPoints, entities.solar, horizonStart, horizonEnd, now);
    const energyValues = [...demand.history, ...solar.history, ...demand.forecast, ...solar.forecast].map(p => p.value);
    const minPrice = Math.min(...priceValues, 0);
    const maxPrice = Math.max(...priceValues, 0.01);
    const maxEnergy = Math.max(...energyValues, 0.1);
    const timeSpan = horizonEnd.getTime() - horizonStart.getTime();

    const x = (date) => {
      const ratio = (date.getTime() - horizonStart.getTime()) / timeSpan;
      return pad.left + Math.max(0, Math.min(1, ratio)) * plotWidth;
    };
    const yPrice = (value) => {
      const ratio = (value - minPrice) / Math.max(maxPrice - minPrice, 0.0001);
      const baseline = pad.top + plotHeight;
      const barScale = plotHeight * 0.78;
      return baseline - (ratio * barScale);
    };
    const yDemand = (value) => {
      const ratio = value / Math.max(maxEnergy, 0.0001);
      return pad.top + (1 - ratio) * plotHeight;
    };

    const lineId = this._lineId ||= `line-${Math.random().toString(36).slice(2)}`;
    const energyPath = series => this.chartEnergyPath(series, x, yDemand, horizonEnd, now);
    const demandPath = energyPath(demand);
    const solarPath = energyPath(solar);
    const hoursToShow = (horizonEnd.getTime() - horizonStart.getTime()) / (60 * 60 * 1000);
    const ticks = this.timeTicks(horizonStart, horizonEnd, hoursToShow);
    const priceTicks = this.valueTicks(minPrice, maxPrice, 4);
    // The power at the height of each price line, plus the top of the chart.
    const powerTicks = [...priceTicks.map(yPrice), pad.top]
      .map(y => ({y, value: maxEnergy * (1 - (y - pad.top) / plotHeight)}));
    const sortedKnownPrices = [...knownPriceValues].sort((left, right) => left - right);
    const lowThreshold = this.quantileThreshold(sortedKnownPrices, 1 / 3, minPrice);
    const highThreshold = this.quantileThreshold(sortedKnownPrices, 2 / 3, maxPrice);
    const nowInRange = now >= horizonStart && now <= horizonEnd;
    const nowValues = this.hourEnergy(plannerState, now, now);
    const nowX = nowInRange ? x(now) : x(priceWindows[0]?.start || horizonStart);

    return `
      <div class="chart-wrap">
        <svg class="chart-scale" width="${SCALE_WIDTH}" height="${height}" viewBox="0 0 ${SCALE_WIDTH} ${height}" aria-hidden="true">
          ${priceTicks.map((tick) => `<text x="${SCALE_WIDTH - 3}" y="${yPrice(tick) - 1}" class="axis label-right">${this.formatNumber(tick)}</text>`).join("")}
          ${powerTicks.map(({y, value}) => `<text x="${SCALE_WIDTH - 3}" y="${y + 10}" class="axis axis-kwh label-right">${this.formatNumber(value)}</text>`).join("")}
          <text x="${SCALE_WIDTH - 3}" y="${height - 40}" class="axis axis-unit label-right">&euro;</text>
          <text x="${SCALE_WIDTH - 3}" y="${height - 28}" class="axis axis-unit axis-kwh label-right">kW</text>
        </svg>
        <div class="chart-scroll" data-start-ms="${+horizonStart}" data-end-ms="${+horizonEnd}" data-plot-width="${plotWidth}">
          <svg
            class="chart"
            style="width:${width}px;min-width:430px;"
            viewBox="0 0 ${width} ${height}"
            role="img"
            aria-label="Energy price planning chart"
            data-now-time="Nu"
            data-now-x="${nowX.toFixed(2)}"
            data-now-price="${this.formatSelectedValue(priceWindows.find(w => w.start <= now && now < w.end)?.price)}"
            data-now-demand="${this.formatSelectedValue(nowValues.demand)}"
            data-now-solar="${this.formatSelectedValue(nowValues.solar)}"
            data-now-mode="${this.escape(this.modeLabel(this.currentMode(plannerState, modeBands, now)))}"
          >
            <defs>${['demand','solar'].map(key => lineGradient(lineId,key,x,now)).join('')}</defs>
            <rect x="0" y="0" width="${width}" height="${height}" class="chart-bg"></rect>
            ${priceTicks.map((tick) => `
              <line x1="${pad.left}" y1="${yPrice(tick)}" x2="${width - pad.right}" y2="${yPrice(tick)}" class="grid"></line>
            `).join("")}
            ${ticks.map((tick) => `
              <line x1="${x(tick)}" y1="${pad.top}" x2="${x(tick)}" y2="${height - pad.bottom}" class="grid vertical"></line>
              <text x="${x(tick)}" y="${height - 45}" class="axis label-center">${this.formatTime(tick)}</text>
            `).join("")}
            ${displayPriceWindows.map((window) => {
              const xStart = x(window.start);
              const xEnd = x(window.end);
              const barWidth = Math.max(7, xEnd - xStart - 4);
              const yValue = yPrice(window.price);
              const barHeight = Math.max(2, (pad.top + plotHeight) - yValue);
              const isCurrentWindow = window.start <= now && window.end > now;
              const selectTime = isCurrentWindow ? now : new Date((window.start.getTime() + window.end.getTime()) / 2);
              const values = this.hourEnergy(plannerState, selectTime, now);
              const selectedMode = this.modeAtTime(modeBands, selectTime);
              const priceCategory = this.priceClass(window.price, lowThreshold, highThreshold, window.priceKnown);
              return `
                <rect
                  x="${(xStart + 2).toFixed(2)}"
                  y="${yValue.toFixed(2)}"
                  width="${barWidth.toFixed(2)}"
                  height="${barHeight.toFixed(2)}"
                  rx="7"
                  class="price-bar ${priceCategory}${isCurrentWindow ? " selected" : ""}${window.end <= now ? " price-past" : ""}"
                  data-selection-time="${this.escape(this.hourLabel(values))}"
                  data-selection-ms="${window.start.getTime()}"
                  data-mode-time="${selectTime.getTime()}"
                  data-selection-x="${((xStart + xEnd) / 2).toFixed(2)}"
                  data-window-start-ms="${window.start.getTime()}"
                  data-window-end-ms="${window.end.getTime()}"
                  data-selected-price="${this.formatSelectedValue(window.price)}"
                  data-selected-demand="${this.formatSelectedValue(values.demand)}"
                  data-selected-solar="${this.formatSelectedValue(values.solar)}"
                  data-actual-label="${values.future ? '' : values.running ? 'Tot nu' : 'Gemeten'}"
                  data-actual-demand="${this.formatSelectedValue(values.actualDemand)}"
                  data-actual-solar="${this.formatSelectedValue(values.actualSolar)}"
                  data-selected-mode="${selectedMode ? this.escape(this.modeLabel(selectedMode) + (selectTime < now ? ' (historie)' : this.isPreviewTime(plannerState, selectTime, modeBands) ? ' (vooruitblik)' : window.priceKnown === false ? ' (schatting)' : '')) : '-'}"
                  ${isCurrentWindow ? "data-now-selection" : ""}
                ></rect>
              `;
            }).join("")}
            ${this.renderPriceMarkers(selectedWindows, priceWindows, x, horizonStart, horizonEnd)}
            ${demandPath ? `<path d="${demandPath}" class="demand-line" style="stroke:url(#${lineId}-demand)"></path>` : ""}
            ${solarPath ? `<path d="${solarPath}" class="solar-line" style="stroke:url(#${lineId}-solar)"></path>` : ""}
            ${nowInRange ? `
              <line x1="${x(now).toFixed(2)}" y1="${pad.top}" x2="${x(now).toFixed(2)}" y2="${height - pad.bottom}" class="now-line"></line>
              <text x="${(x(now) + 8).toFixed(2)}" y="${pad.top + 16}" class="now-label">Nu</text>
            ` : ""}
          </svg>
        </div>
      </div>
    `;
  }

  renderModeTimeline(modeBands, plannerState, priceWindows, demandPoints, solarPoints, horizonStart, horizonEnd, now, chartWidth) {
    const horizonMs = horizonEnd.getTime() - horizonStart.getTime();
    const currentMode = this.currentMode(plannerState, modeBands, now);
    const nowInRange = now >= horizonStart && now <= horizonEnd;
    const visibleModeStart = horizonStart;
    const pad = this.chartPadding();
    const plotWidth = Math.max(1, chartWidth - pad.left - pad.right);
    const modeLeft = (date) => {
      const ratio = (date.getTime() - horizonStart.getTime()) / horizonMs;
      return pad.left + Math.max(0, Math.min(1, ratio)) * plotWidth;
    };
    const modeWidth = (start, end) => {
      const ratio = (end.getTime() - start.getTime()) / horizonMs;
      return Math.max(0, ratio) * plotWidth;
    };
    const nowLeft = nowInRange ? modeLeft(now) : 0;
    return `
      <div class="mode-panel">
        <div class="mode-panel-header">
          <span data-mode-panel-label>Geselecteerde plannermodus</span>
          <strong class="mode-pill mode-${this.modeClass(currentMode)}" data-selected-mode-pill>${this.modeLabel(currentMode)}</strong>
        </div>
        <div class="mode-scroll">
          <div class="mode-track" style="width:${chartWidth}px;min-width:430px;">
            ${modeBands.filter((band) => band.end > visibleModeStart).map((band) => {
              const start = band.start < visibleModeStart ? visibleModeStart : band.start;
              const end = band.end;
              const left = modeLeft(start);
              const width = modeWidth(start, end);
              const {consumption,solar} = this.historyEntities();
              const values = band.historical ? {
                price:this.weightedAveragePrice(start,end,priceWindows),
                demand:this.measuredEnergy(consumption,start,end),solar:this.measuredEnergy(solar,start,end),
              } : this.periodValues(start, end, priceWindows, demandPoints, solarPoints);
              const suffix = band.historical ? ' (historie)' : band.preview ? ' (vooruitblik)' : '';
              return `
                <div
                  class="mode-box mode-${this.modeClass(band.mode)}${band.historical ? ' mode-history' : band.preview ? ' mode-preview' : ''}${width < 8 ? ' mode-narrow' : ''}"
                  style="left:${Math.max(0, left).toFixed(2)}px;width:${Math.max(1, width).toFixed(2)}px;"
                  title="${this.escape(`${this.formatTime(start)} - ${this.formatTime(end)} ${this.modeLabel(band.mode)}${suffix}`)}"
                  data-selection-time="${this.escape(`${this.formatTime(start)} - ${this.formatTime(end)}`)}"
                  data-selection-ms="${start.getTime()}"
                  data-selected-price="${this.formatSelectedValue(values.price)}"
                  data-energy-unit="kWh" data-period-label="${band.historical ? 'Gemeten' : 'Verwacht'}"
                  data-selected-demand="${this.formatSelectedValue(values.demand)}"
                  data-selected-solar="${this.formatSelectedValue(values.solar)}"
                  data-selected-mode="${this.escape(this.modeLabel(band.mode) + suffix)}"
                  data-mode-start-ms="${start.getTime()}"
                  data-mode-end-ms="${end.getTime()}"
                  data-mode="${this.escape(band.mode)}"
                >
                </div>
              `;
            }).join("")}
            ${nowInRange ? `<div class="mode-now-line" style="left:${nowLeft.toFixed(2)}px;"></div>` : ""}
          </div>
        </div>
      </div>
    `;
  }

  renderLegend() {
    const modes = [
      ["accu_uit", "Uit"],
      ["laden_met_zonne_energie", "Laden zon"],
      ["laden_van_net", "Laden net"],
      ["ontladen", "Ontladen"],
      ["ontladen_naar_net", "Naar net"],
    ];

    return `
      <div class="legend">
        ${modes.map(([mode, label]) => `
          <span class="swatch mode-${this.modeClass(mode)}"></span><span>${label}</span>
        `).join("")}
      </div>
    `;
  }

  priceSensor(plannerState) {
    return this._hass?.states?.[plannerState?.attributes?.source_entities?.price_sensor];
  }

  // The planner only adds what the price sensor lacks, such as expected prices
  // after the last known one, and yesterday for sensors that forget it.
  extractAllPriceWindows(plannerState, priceState) {
    const published = this.publishedPriceWindows(plannerState);
    const feed = this.sensorPriceWindows(this.priceSensor(plannerState) || priceState);
    const windows = [];
    const add = rows => {
      const free = rows.filter(row => !windows.some(w => w.start < row.end && w.end > row.start));
      windows.push(...free);
    };
    // A different tariff in the planner, such as an hourly average, replaces the feed.
    add(published.filter(w => w.priceKnown));
    add(feed);
    add(published.filter(w => !w.priceKnown));
    return windows.sort((a, b) => a.start - b.start);
  }

  publishedPriceWindows(plannerState) {
    const rows = plannerState?.attributes?.upcoming_energy_price_windows;
    return (Array.isArray(rows) ? rows : []).map(entry => ({start:this.parseDate(entry.start), end:this.parseDate(entry.end),
      price:this.parseNumber(entry.price), priceKnown:entry.price_known !== false}))
      .filter(w => w.start && w.end && w.price !== undefined);
  }

  sensorPriceWindows(priceState) {
    const attributes = priceState?.attributes || {};
    const todayStart = new Date();
    todayStart.setHours(0, 0, 0, 0);
    const windows = ['raw_yesterday', 'raw_today', 'raw_tomorrow']
      .flatMap(key => Array.isArray(attributes[key]) ? attributes[key] : [])
      .map((entry, index) => this.parsePriceEntry(entry, index, todayStart)).filter(Boolean)
      .sort((a, b) => a.start - b.start);
    return this.normalizePriceWindowEnds(windows);
  }

  clipPriceWindows(priceWindows, horizonStart, horizonEnd) {
    return priceWindows
      .map((window) => {
        if (window.end <= horizonStart || window.start >= horizonEnd) {
          return undefined;
        }
        return {
          start: new Date(Math.max(window.start.getTime(), horizonStart.getTime())),
          end: new Date(Math.min(window.end.getTime(), horizonEnd.getTime())),
          price: window.price,
          priceKnown: window.priceKnown,
        };
      })
      .filter(Boolean)
      .sort((a, b) => a.start - b.start);
  }

  displayPriceWindows(priceWindows, plannerState, horizonStart, horizonEnd) {
    const horizonHours = Math.max(
      1,
      Math.ceil((horizonEnd.getTime() - horizonStart.getTime()) / (60 * 60 * 1000)),
    );
    const hasSubHourlyWindows = priceWindows.some((window) => (
      window.end.getTime() - window.start.getTime()
    ) < 59 * 60 * 1000);
    const hasNonHourlyBoundaries = priceWindows.some((window) => (
      window.start.getMinutes() !== 0
      || window.start.getSeconds() !== 0
      || window.end.getMinutes() !== 0
      || window.end.getSeconds() !== 0
    ));
    const hasMoreThanHourlyWindows = priceWindows.length > horizonHours + 1;

    if (!hasSubHourlyWindows && !hasNonHourlyBoundaries && !hasMoreThanHourlyWindows) {
      return priceWindows;
    }

    const windows = [];
    // Floor within the same offset, including the second 02:00 in wintertime.
    let cursor = new Date(+horizonStart - horizonStart.getMinutes() * 60000
      - horizonStart.getSeconds() * 1000 - horizonStart.getMilliseconds());

    while (cursor < horizonEnd) {
      const bucketStart = new Date(Math.max(cursor.getTime(), horizonStart.getTime()));
      const nextHour = new Date(cursor.getTime() + 60 * 60 * 1000);
      const bucketEnd = new Date(Math.min(nextHour.getTime(), horizonEnd.getTime()));
      const overlappingWindows = priceWindows.filter((window) => (
        this.overlapMs(bucketStart, bucketEnd, window.start, window.end) > 0
      ));
      const price = this.weightedAveragePrice(bucketStart, bucketEnd, overlappingWindows);
      if (price !== undefined) {
        windows.push({
          start: bucketStart,
          end: bucketEnd,
          price,
          priceKnown: overlappingWindows.length > 0
            && overlappingWindows.every((window) => window.priceKnown !== false),
        });
      }
      cursor = nextHour;
    }

    return windows.length ? windows : priceWindows;
  }

  extractPriceWindows(plannerState, priceState, horizonStart, horizonEnd) {
    return this.clipPriceWindows(
      this.extractAllPriceWindows(plannerState, priceState),
      horizonStart,
      horizonEnd,
    );
  }

  parsePriceEntry(entry, index, todayStart) {
    if (typeof entry === "number") {
      const start = new Date(todayStart.getTime() + index * 60 * 60 * 1000);
      return { start, end: undefined, price: entry };
    }
    if (!entry || typeof entry !== "object") {
      return undefined;
    }

    const start = this.parseDate(
      entry.start || entry.start_time || entry.from || entry.datetime || entry.time || entry.date,
    );
    let end = this.parseDate(entry.end || entry.end_time || entry.to);
    const price = this.parseNumber(
      entry.value ?? entry.price ?? entry.total ?? entry.marketprice ?? entry.market_price,
    );

    if (!start || price === undefined) {
      return undefined;
    }
    return { start, end, price };
  }

  normalizePriceWindowEnds(windows) {
    return windows
      .map((window, index) => {
        const nextStart = windows[index + 1]?.start;
        const inferredEnd = nextStart && nextStart > window.start
          ? nextStart
          : undefined;
        const fallbackMs = this.inferPriceWindowDurationMs(windows, index);
        const explicitEnd = window.end && window.end > window.start
          ? window.end
          : undefined;
        const end = inferredEnd && (!explicitEnd || inferredEnd < explicitEnd)
          ? inferredEnd
          : explicitEnd || inferredEnd || new Date(window.start.getTime() + fallbackMs);
        return { ...window, end };
      })
      .filter((window) => window.end > window.start);
  }

  inferPriceWindowDurationMs(windows, index) {
    const intervals = [];
    for (let cursor = Math.max(0, index - 3); cursor < Math.min(windows.length - 1, index + 3); cursor += 1) {
      const current = windows[cursor];
      const next = windows[cursor + 1];
      const interval = next.start.getTime() - current.start.getTime();
      if (interval > 0 && interval <= 60 * 60 * 1000) {
        intervals.push(interval);
      }
    }
    return intervals.length ? Math.min(...intervals) : 60 * 60 * 1000;
  }

  // The forecasts live in their own sensors; the planner only names them.
  forecastStates(plannerState, kind) {
    const configured = this.config?.[kind === 'demand' ? 'demand_entity' : 'solar_forecast_entity'];
    const sources = plannerState?.attributes?.source_entities;
    const ids = configured ? [configured]
      : kind === 'demand' ? [sources?.demand_forecast_sensor] : sources?.solar_forecast_sensors;
    return (ids || []).map(id => this._hass?.states?.[id])
      .filter(state => state && !['unknown', 'unavailable'].includes(state.state));
  }

  forecastRows(plannerState, kind) {
    const attr = kind === 'demand' ? 'estimated_hourly_home_demand' : 'estimated_hourly_solar_forecast';
    const states = this.forecastStates(plannerState, kind);
    // Without a forecast sensor of its own, the planner publishes the series.
    return (states.length ? states : [plannerState]).flatMap(state => {
      const attrs = state?.attributes || {};
      if (Array.isArray(attrs[attr])) return attrs[attr];
      if (kind !== 'solar') return [];
      if (Array.isArray(attrs.quarters)) {
        return attrs.quarters.map(({start, kwh}) => ({start, end:new Date(+new Date(start) + 900000).toISOString(), estimated_kwh:kwh}));
      }
      const raw = attrs.detailedForecast || attrs.detailedHourly;
      if (!Array.isArray(raw)) return [];
      return raw.map(slot => {
        const start = this.parseDate(slot.period_start || slot.start);
        const end = this.parseDate(slot.period_end || slot.end)
          || (start && new Date(+start + (attrs.detailedForecast ? 1800000 : 3600000)));
        const kw = this.parseNumber(slot.pv_estimate);
        return start && end && end > start
          ? {start: start.toISOString(), end: end.toISOString(), estimated_kw: kw} : null;
      }).filter(Boolean);
    });
  }

  extractDemandPoints(plannerState, demandState, horizonStart, horizonEnd) {
    const own = this.forecastRows(plannerState, 'demand');
    const raw = own.length ? own : demandState?.attributes?.estimated_hourly_home_demand;
    if (!Array.isArray(raw) || !raw.length) {
      return [];
    }

    const points = raw
      .map((slot) => {
        const start = this.parseDate(slot.start);
        const end = this.parseDate(slot.end);
        const energy = this.parseNumber(slot.estimated_kwh);
        if (!start || !end || end <= start || energy === undefined) {
          return undefined;
        }
        const value = energy * 3600000 / (end - start);
        const midpoint = new Date((start.getTime() + end.getTime()) / 2);
        return { start, end, time: midpoint, value };
      })
      .filter((point) => point && point.time >= horizonStart && point.time <= horizonEnd)
      .sort((a, b) => a.time - b.time);
    return this.fillEnergyPointGaps(points, horizonStart, horizonEnd);
  }

  extractSolarPoints(plannerState, horizonStart, horizonEnd) {
    const raw = this.forecastRows(plannerState, 'solar');
    if (!Array.isArray(raw) || !raw.length) {
      return [];
    }

    // Bound the series before clipping: even an unavailable interval marks
    // where the forecast starts or ends. Only pad outside those bounds.
    let seriesStart = Infinity, seriesEnd = -Infinity;
    const points = [];
    for (const slot of raw) {
      const start = this.parseDate(slot.start), end = this.parseDate(slot.end);
      if (!start || !end || end <= start) continue;
      seriesStart = Math.min(seriesStart, +start);
      seriesEnd = Math.max(seriesEnd, +end);
      if (end <= horizonStart || start >= horizonEnd) continue;
      const energy = this.parseNumber(slot.estimated_kwh ?? slot.forecast_kwh);
      const value = this.parseNumber(slot.estimated_kw ?? slot.pv_estimate)
        ?? (energy !== undefined ? energy * 3600000 / (end - start) : undefined);
      if (value === undefined) continue;
      // Match Solcast's period_start timestamp unless clipped at the left edge.
      points.push({start, end, time: start < horizonStart ? horizonStart : start, value: Math.max(0, value)});
    }
    if (!points.length) return [];
    points.sort((a, b) => a.time - b.time);
    return this.fillEnergyPointGaps(points, horizonStart, horizonEnd)
      .filter(p => !p.synthetic || p.end <= seriesStart || p.start >= seriesEnd);
  }

  solarPath(points, x, y, horizonEnd) {
    const runs = [];
    let run = [];
    const finish = () => {
      if (!run.length) return;
      const last = run.at(-1);
      if ((last.value === 0 || run.length === 1) && +last.time < +last.end) {
        run.push({time:new Date(Math.min(+last.end,+horizonEnd)), value:last.value});
      }
      runs.push(this.linePath(run,x,y));
      run = [];
    };
    for (const point of points) {
      if (run.length && run.at(-1).end < point.start) finish();
      if (!run.length && point.synthetic) run.push({...point,time:point.start});
      run.push(point);
    }
    finish();
    return runs.join(' ');
  }

  fillEnergyPointGaps(points, horizonStart, horizonEnd) {
    const durations = points
      .map((point) => point.end?.getTime() - point.start?.getTime())
      .filter((duration) => Number.isFinite(duration) && duration > 0)
      .sort((left, right) => left - right);
    const intervalMs = durations.length
      ? durations[Math.floor(durations.length / 2)]
      : 60 * 60 * 1000;
    const filled = [...points];
    let cursor = new Date(horizonStart);
    const firstPoint = points[0];
    const shortLeadingGapEnd = firstPoint?.start?.getTime();
    const omitShortLeadingZero = Boolean(
      firstPoint
      && firstPoint.value > 0
      && shortLeadingGapEnd > horizonStart.getTime()
      && shortLeadingGapEnd - horizonStart.getTime() <= intervalMs * 1.5
    );

    while (cursor < horizonEnd) {
      const end = new Date(Math.min(cursor.getTime() + intervalMs, horizonEnd.getTime()));
      const hasData = points.some((point) => (
        point.end > cursor && point.start < end
      ));
      const isOmittedLeadingGap = omitShortLeadingZero && end.getTime() <= shortLeadingGapEnd;
      if (!hasData && !isOmittedLeadingGap) {
        filled.push({
          start: new Date(cursor),
          end,
          time: new Date((cursor.getTime() + end.getTime()) / 2),
          value: 0,
          synthetic: true,
        });
      }
      cursor = end;
    }

    return filled.sort((left, right) => left.time - right.time);
  }

  planWindows(plannerState) {
    const windows = plannerState?.attributes?.planned_battery_mode_windows;
    return (Array.isArray(windows) ? windows : []).map(row => ({mode:row?.mode,
      start:this.parseDate(row?.start), end:this.parseDate(row?.end), until:this.parseDate(row?.execute_until)}))
      .filter(w => w.start && w.end && w.until && w.mode && w.mode !== 'accu_uit');
  }

  previewWindows(plannerState) {
    return this.planWindows(plannerState).filter(w => w.until >= w.start && w.until < w.end)
      .map(w => ({start:w.until, end:w.end, mode:w.mode}));
  }

  // Only the released part of a window is a command; a following command wins.
  commandSchedule(plannerState) {
    return this.planWindows(plannerState).filter(w => w.until > w.start).sort((a,b) => a.start - b.start)
      .flatMap(w => [{at:w.start, mode:w.mode}, {at:w.until, mode:'accu_uit'}]);
  }

  isPreviewTime(plannerState, time, bands) {
    if (bands) return !!bands.find(b => b.start <= time && time < b.end)?.preview;
    return !!this.extractModeSchedule(plannerState, time, new Date(+time + 1))[0]?.preview;
  }

  extractModeSchedule(plannerState, horizonStart, horizonEnd) {
    const commands = this.commandSchedule(plannerState);
    const previews = this.previewWindows(plannerState);
    // Split on exact boundaries, including partial releases. A command always wins.
    const times = new Set([+horizonStart, +horizonEnd]);
    const include = t => { if (t > horizonStart && t < horizonEnd) times.add(+t); };
    commands.forEach(c => include(c.at));
    previews.forEach(w => { include(w.start); include(w.end); });
    let mode = 'accu_uit';
    let index = 0;
    return [...times].sort((a,b) => a-b).map(t => {
      while (index < commands.length && commands[index].at <= t) mode = commands[index++].mode;
      const preview = mode === 'accu_uit' && previews.find(w => w.start <= t && t < w.end);
      return {at:new Date(t), mode:preview ? preview.mode : mode, preview:!!preview};
    });
  }

  modeBands(schedule, horizonStart, horizonEnd) {
    const bands = [];
    for (let index = 0; index < schedule.length - 1; index += 1) {
      const current = schedule[index];
      const next = schedule[index + 1];
      const start = new Date(Math.max(current.at.getTime(), horizonStart.getTime()));
      const end = new Date(Math.min(next.at.getTime(), horizonEnd.getTime()));
      if (end > start) {
        const previous = bands.at(-1);
        if (previous && +previous.end === +start && previous.mode === current.mode
            && previous.preview === !!current.preview) {
          previous.end = end;
        } else {
          bands.push({ start, end, mode: current.mode, preview: !!current.preview });
        }
      }
    }
    return bands;
  }

  stepPath(windows, x, y) {
    if (!windows.length) {
      return "";
    }

    const parts = [];
    windows.forEach((window, index) => {
      const xStart = x(window.start);
      const xEnd = x(window.end);
      const yValue = y(window.value);
      if (index === 0) {
        parts.push(`M ${xStart.toFixed(2)} ${yValue.toFixed(2)}`);
      } else {
        parts.push(`L ${xStart.toFixed(2)} ${yValue.toFixed(2)}`);
      }
      parts.push(`L ${xEnd.toFixed(2)} ${yValue.toFixed(2)}`);
    });
    return parts.join(" ");
  }

  smoothPath(points, x, y) {
    // Monotone cubic: no overshoot and no corner at a knot.
    const coords = points.map(p => ({x:x(p.time),y:y(p.value)})).filter((p,i,all) => !i || p.x > all[i-1].x);
    if (!coords.length) return '';
    const slopes = coords.slice(1).map((p,i) => (p.y-coords[i].y)/(p.x-coords[i].x));
    const tangents = coords.map((_p,i) => {
      if (!i) return slopes[0] || 0;
      if (i === coords.length-1) return slopes.at(-1) || 0;
      const a = slopes[i-1], b = slopes[i];
      if (a*b <= 0) return 0;
      const before = coords[i].x-coords[i-1].x, after = coords[i+1].x-coords[i].x;
      const w1 = 2*after+before, w2 = after+2*before;
      return (w1+w2)/(w1/a+w2/b);
    });
    let d = `M ${coords[0].x.toFixed(2)} ${coords[0].y.toFixed(2)}`;
    for (let i=1;i<coords.length;i++) {
      const a = coords[i-1], b = coords[i], dx = (b.x-a.x)/3;
      d += ` C ${(a.x+dx).toFixed(2)} ${(a.y+tangents[i-1]*dx).toFixed(2)}, ${(b.x-dx).toFixed(2)} ${(b.y-tangents[i]*dx).toFixed(2)}, ${b.x.toFixed(2)} ${b.y.toFixed(2)}`;
    }
    return d;
  }

  linePath(points, x, y) {
    if (!points.length) {
      return "";
    }
    if (points.length === 1) {
      return `M ${x(points[0].time).toFixed(2)} ${y(points[0].value).toFixed(2)}`;
    }

    return this.smoothPath(points, x, y);
  }

  timeTicks(start, end, hoursToShow) {
    const tickHours = hoursToShow <= 12 ? 2 : hoursToShow <= 30 ? 4 : 6;
    const ticks = [];
    const tick = new Date(start);
    tick.setMinutes(0, 0, 0);
    if (tick < start) {
      tick.setHours(tick.getHours() + 1);
    }
    while (tick <= end) {
      if (tick.getHours() % tickHours === 0) {
        ticks.push(new Date(tick));
      }
      tick.setHours(tick.getHours() + 1);
    }
    return ticks;
  }

  valueTicks(min, max, count) {
    if (count <= 1) {
      return [min, max];
    }
    const ticks = [];
    const step = (max - min) / (count - 1);
    for (let index = 0; index < count; index += 1) {
      ticks.push(min + step * index);
    }
    return ticks;
  }

  parseDate(value) {
    if (!value) {
      return undefined;
    }
    const parsed = value instanceof Date ? value : new Date(value);
    return Number.isNaN(parsed.getTime()) ? undefined : parsed;
  }

  parseNumber(value) {
    if (value === undefined || value === null || value === "") {
      return undefined;
    }
    const parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : undefined;
  }

  modeClass(mode) {
    return String(mode || "accu_uit").replaceAll("_", "-");
  }

  modeLabel(mode) {
    const labels = {
      accu_uit: "Uit",
      laden_met_zonne_energie: "Laden zon",
      laden_van_net: "Laden net",
      ontladen: "Ontladen",
      ontladen_naar_net: "Naar net",
      not_applicable: "N.v.t.",
    };
    return labels[String(mode)] || String(mode || "Onbekend").replaceAll("_", " ");
  }

  currentMode(plannerState, modeBands, now) {
    if (this.isPreviewTime(plannerState, now, modeBands)) return 'accu_uit';
    const activeMode = this.modeAtTime(modeBands, now);
    if (activeMode) {
      return activeMode;
    }

    return String(plannerState?.state || "accu_uit");
  }

  modeAtTime(modeBands, time) {
    return modeBands.find((band) => band.start <= time && band.end > time)?.mode;
  }

  periodValues(start, end, priceWindows, demandPoints, solarPoints) {
    return {
      price: this.weightedAveragePrice(start, end, priceWindows),
      demand: this.pointEnergy(start, end, demandPoints),
      solar: this.pointEnergy(start, end, solarPoints),
    };
  }

  weightedAveragePrice(start, end, priceWindows) {
    let weightedPrice = 0;
    let totalMs = 0;

    priceWindows.forEach((window) => {
      const overlapMs = this.overlapMs(start, end, window.start, window.end);
      if (overlapMs <= 0) {
        return;
      }
      weightedPrice += window.price * overlapMs;
      totalMs += overlapMs;
    });

    return totalMs > 0 ? weightedPrice / totalMs : undefined;
  }

  pointEnergy(start, end, points) {
    let energy = 0, covered = 0;
    for (const point of points) {
      const overlap = this.overlapMs(start, end, point.start || point.time, point.end || point.time);
      energy += point.value * overlap / 3600000;
      covered += overlap;
    }
    // An incomplete forecast is not a complete period total.
    return end > start && Math.abs(covered - (end - start)) < 1 ? energy : undefined;
  }

  overlapMs(start, end, otherStart, otherEnd) {
    return Math.max(
      0,
      Math.min(end.getTime(), otherEnd.getTime()) - Math.max(start.getTime(), otherStart.getTime()),
    );
  }

  quantileThreshold(sortedValues, fraction, fallback) {
    if (!sortedValues.length) {
      return fallback;
    }
    const index = Math.max(0, Math.min(
      sortedValues.length - 1,
      Math.ceil(sortedValues.length * fraction) - 1,
    ));
    return sortedValues[index];
  }

  priceClass(price, lowThreshold, highThreshold, priceKnown = true) {
    if (!priceKnown) {
      return "price-unknown";
    }
    if (price <= lowThreshold) {
      return "price-low";
    }
    if (price >= highThreshold) {
      return "price-high";
    }
    return "price-mid";
  }

  formatTime(date) {
    return new Intl.DateTimeFormat(undefined, {
      hour: "2-digit",
      minute: "2-digit",
    }).format(date);
  }

  formatNumber(value) {
    return Number(value).toFixed(2);
  }

  formatSelectedValue(value, fallback = "-") {
    if (value === undefined || value === null || Number.isNaN(Number(value))) {
      return fallback;
    }
    return this.formatNumber(value);
  }

  escape(value) {
    return String(value)
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;");
  }

  renderWaiting() {
    return `<ha-card style="display:block;background:transparent;border:0;box-shadow:none">
      <div role="status" style="padding:7px;overflow-wrap:anywhere">Wachten op plannerdata: ${this.escape(this.plannerEntity || 'Smart Energy Planner')}</div>
    </ha-card>`;
  }

  updateHtml(html, defaultStart) {
    if (html === this._lastHtml) {
      return;
    }
    this.rememberScroll();
    if (Number.isFinite(defaultStart)) this._scrollDefault = defaultStart;
    this._lastHtml = html;
    this.innerHTML = html;
    this.attachSelectionHandlers();
    this.attachScrollSync();
    this._gestureUntil = 0;
    this.restoreScrollPosition();
    this.confirmScroll();
    this.restoreSelection();
  }

  chartScrollScale(chart) {
    const start = Number(chart?.dataset.startMs);
    const span = Number(chart?.dataset.endMs) - start;
    const width = Number(chart?.dataset.plotWidth);
    return span > 0 && width > 0 ? {start, pxPerMs: width / span} : undefined;
  }

  defaultScroll(scale) {
    return this.chartPadding().left + (this._scrollDefault - scale.start) * scale.pxPerMs;
  }

  gestureActive() {
    return Date.now() < (this._gestureUntil || 0);
  }

  // A browser can drop the offset of a chart that was only just inserted,
  // without a scroll event. Look again once it has been painted.
  confirmScroll() {
    const check = () => {
      const chart = this.querySelector(".chart-scroll");
      if (!chart?.clientWidth) return;
      // The real ha-card shows its content only after its own first render, so
      // a chart that was just inserted has no width yet and is not placed.
      if (!this._placedWidth || (!this.gestureActive()
          && Math.abs(chart.scrollLeft - this._placedScroll) > 1)) this.restoreScrollPosition();
    };
    requestAnimationFrame(check);
    clearTimeout(this._placeTimer);
    this._placeTimer = setTimeout(check, 400);
    this._placeTimer?.unref?.();
  }

  // Looking back is temporary: a card that stays open returns to now after
  // twenty seconds without a touch. A tap that moved the chart slightly counts too.
  returnToNowLater() {
    clearTimeout(this._returnTimer);
    if (!Number.isFinite(this._scrollAnchor)) return;
    this._returnTimer = setTimeout(() => {
      this._scrollAnchor = undefined;
      this._gestureUntil = 0;
      this.restoreScrollPosition();
    }, SCROLL_RETURN);
    this._returnTimer?.unref?.();
  }

  // Only a gesture of the user leaves "now". The offset alone cannot tell:
  // it also reads 0 while the page is hidden or before the chart has a width.
  rememberScroll() {
    const chart = this.querySelector(".chart-scroll");
    const scale = this.chartScrollScale(chart);
    if (!this.gestureActive() || !scale || !chart.clientWidth || !this._placedWidth) return;
    if (Math.abs(chart.scrollLeft - this._placedScroll) <= 1) return;
    this._placedScroll = chart.scrollLeft;
    this._scrollAnchor = Math.abs(chart.scrollLeft - this.defaultScroll(scale)) <= 8
      ? undefined
      : scale.start + (chart.scrollLeft - this.chartPadding().left) / scale.pxPerMs;
    this.returnToNowLater();
  }

  restoreScrollPosition() {
    const chart = this.querySelector(".chart-scroll");
    const scale = this.chartScrollScale(chart);
    this._placedWidth = 0;
    if (!scale || !chart.clientWidth) return;
    // A time chosen yesterday is no longer on the chart.
    if (this._scrollAnchor < scale.start - this.chartPadding().left / scale.pxPerMs - 1) this._scrollAnchor = undefined;
    const wanted = Number.isFinite(this._scrollAnchor)
      ? this.chartPadding().left + (this._scrollAnchor - scale.start) * scale.pxPerMs
      : this.defaultScroll(scale);
    if (!Number.isFinite(wanted)) return;
    chart.scrollLeft = Math.max(0, Math.min(wanted, chart.scrollWidth - chart.clientWidth));
    this._placedScroll = chart.scrollLeft;
    this._placedWidth = chart.clientWidth;
    const mode = this.querySelector(".mode-scroll");
    if (mode) mode.scrollLeft = chart.scrollLeft;
  }

  restoreSelection() {
    if (Number.isFinite(this._selectedRangeStart) && Number.isFinite(this._selectedRangeEnd)) {
      const selectedElement = [...this.querySelectorAll(".mode-box")]
        .find((element) => Number(element.dataset.modeStartMs) === this._selectedRangeStart
          && Number(element.dataset.modeEndMs) === this._selectedRangeEnd);

      if (selectedElement) {
        selectedElement.dispatchEvent(new Event("click"));
        return;
      }
    }

    if (!Number.isFinite(this._selectedTimestamp)) {
      return;
    }

    const selectedElement = [...this.querySelectorAll(".price-bar[data-selection-ms]")]
      .find((element) => Number(element.dataset.selectionMs) === this._selectedTimestamp);

    if (selectedElement) {
      selectedElement.dispatchEvent(new Event("click"));
    }
  }

  attachScrollSync() {
    const chartScroll = this.querySelector(".chart-scroll");
    const modeScroll = this.querySelector(".mode-scroll");
    if (!chartScroll) {
      return;
    }

    let syncing = false;
    const sync = (source, target) => {
      if (syncing || !target) {
        return;
      }
      syncing = true;
      target.scrollLeft = source.scrollLeft;
      requestAnimationFrame(() => {
        syncing = false;
      });
    };

    for (const [source, target] of [[chartScroll, modeScroll], [modeScroll, chartScroll]].filter(([source]) => source)) {
      for (const gesture of ["pointerdown", "pointermove", "touchstart", "touchmove", "wheel", "keydown"]) {
        source.addEventListener(gesture, (event) => {
          // A mouse that only passes over the chart does not scroll it.
          if (event?.type === "pointermove" && !event.buttons) return;
          this._gestureUntil = Date.now() + 3000;
          this.returnToNowLater();
        }, { passive: true, capture: true });
      }
      source.addEventListener("scroll", () => {
        if (!this.gestureActive()) {
          // The browser moved the chart, not the user: put it back at once.
          if (chartScroll.clientWidth && Math.abs(chartScroll.scrollLeft - this._placedScroll) > 1) {
            this.restoreScrollPosition();
          }
          return;
        }
        // Scrolling continues on its own after a swipe.
        this._gestureUntil = Math.max(this._gestureUntil, Date.now() + 1000);
        sync(source, target);
        this.rememberScroll();
      }, { passive: true });
    }
  }

  attachSelectionHandlers() {
    const selectedTime = this.querySelector("[data-selected-time]");
    const selectedPrice = this.querySelector("[data-selected-price]");
    const selectedDemand = this.querySelector("[data-selected-demand]");
    const selectedSolar = this.querySelector("[data-selected-solar]");
    const selectedMode = this.querySelector("[data-selected-mode]");
    const selectedModePill = this.querySelector("[data-selected-mode-pill]");

    if (!selectedTime || !selectedPrice || !selectedDemand || !selectedSolar) {
      return;
    }

    const selectModeBand = (selectionMs) => {
      const selectedTimestamp = Number(selectionMs);
      if (!Number.isFinite(selectedTimestamp)) {
        return undefined;
      }

      const modeBand = [...this.querySelectorAll(".mode-box")].find((band) => {
        const start = Number(band.dataset.modeStartMs);
        const end = Number(band.dataset.modeEndMs);
        return Number.isFinite(start)
          && Number.isFinite(end)
          && start <= selectedTimestamp
          && end > selectedTimestamp;
      });

      this.querySelectorAll(".selected-mode").forEach((selected) => selected.classList.remove("selected-mode"));
      if (modeBand) {
        modeBand.classList.add("selected-mode");
      }
      return modeBand;
    };

    const updateModePill = (modeLabel, modeBand) => {
      if (selectedMode) {
        selectedMode.textContent = modeLabel || "-";
      }
      if (!selectedModePill) {
        return;
      }

      const mode = modeBand?.dataset.mode;
      selectedModePill.textContent = modeLabel || "-";
      selectedModePill.className = `mode-pill mode-${this.modeClass(mode)}`;
    };

    const clearBars = () => {
      this.querySelector(".chart")?.classList.remove("range-selected");
      this.querySelectorAll(".selected, .in-range").forEach((bar) => bar.classList.remove("selected", "in-range"));
    };

    const applySelection = (dataset, element, options = {}) => {
      const selectedTimestamp = Number(dataset.selectionMs);
      if (Number.isFinite(selectedTimestamp)) {
        this._selectedTimestamp = selectedTimestamp;
      }
      if (!options.preserveRange) {
        this._selectedRangeStart = undefined;
        this._selectedRangeEnd = undefined;
      }
      this.querySelectorAll('[data-forecast-label]').forEach(label => {
        label.textContent = dataset.periodLabel || 'Verwacht';
      });
      this.querySelectorAll('[data-measured]').forEach((box,i) => {
        box.hidden = !dataset.actualLabel;
        box.querySelector('span').textContent = dataset.actualLabel || '';
        box.querySelector('strong').textContent = i ? dataset.actualSolar : dataset.actualDemand;
      });
      selectedTime.textContent = dataset.selectionTime || dataset.nowTime || "Nu";
      selectedPrice.textContent = dataset.selectedPrice || dataset.nowPrice || "-";
      selectedDemand.textContent = dataset.selectedDemand || dataset.nowDemand || "-";
      selectedSolar.textContent = dataset.selectedSolar || dataset.nowSolar || "-";
      const modeBand = selectModeBand(dataset.modeTime || dataset.selectionMs);
      updateModePill(dataset.selectedMode || dataset.nowMode || modeBand?.title || "-", modeBand);

      if (element) {
        clearBars();
        element.classList.add("selected");
      }
    };

    const priceBars = () => [...this.querySelectorAll(".price-bar")];
    const priceBarOverlaps = (element, start, end) => {
      const windowStart = Number(element.dataset.windowStartMs);
      const windowEnd = Number(element.dataset.windowEndMs);
      return Number.isFinite(windowStart)
        && Number.isFinite(windowEnd)
        && windowStart < end
        && windowEnd > start;
    };
    const findPriceBarForTimestamp = (timestamp) => priceBars().find((element) => {
      const start = Number(element.dataset.windowStartMs);
      const end = Number(element.dataset.windowEndMs);
      return Number.isFinite(start)
        && Number.isFinite(end)
        && start <= timestamp
        && timestamp < end;
    });
    const selectPriceBarsForRange = (start, end) => {
      const selectedBars = priceBars().filter((element) => priceBarOverlaps(element, start, end));
      clearBars();
      this.querySelector(".chart")?.classList.add("range-selected");
      selectedBars.forEach((element) => element.classList.add("in-range"));
      return selectedBars;
    };

    this.querySelectorAll(".price-bar[data-selection-time]").forEach((element) => {
      element.addEventListener("click", () => applySelection(element.dataset, element));
    });

    this.querySelectorAll(".mode-box").forEach((element) => {
      element.addEventListener("click", () => {
        const modeStart = Number(element.dataset.modeStartMs);
        if (!Number.isFinite(modeStart)) {
          return;
        }

        const modeEnd = Number(element.dataset.modeEndMs);
        if (Number.isFinite(modeEnd) && modeEnd > modeStart) {
          this._selectedRangeStart = modeStart;
          this._selectedRangeEnd = modeEnd;
          this._selectedTimestamp = undefined;
          applySelection(element.dataset, undefined, { preserveRange: true });
          this._selectedTimestamp = undefined;
          this._selectedRangeStart = modeStart;
          this._selectedRangeEnd = modeEnd;
          selectPriceBarsForRange(modeStart, modeEnd);
        } else {
          const priceBar = findPriceBarForTimestamp(modeStart);
          if (priceBar) {
            applySelection(priceBar.dataset, priceBar);
          }
        }
        selectModeBand(modeStart);
      });
    });
  }

  renderStyles() {
    return `
      <style>
        ha-card {
          background: transparent;
          border: 0;
          box-shadow: none;
        }
        .card {
          min-height: 260px;
          padding: 7px;
        }
        .header {
          display: flex;
          align-items: flex-start;
          justify-content: space-between;
          gap: 8px;
          margin-bottom: 5px;
        }
        .title {
          color: var(--primary-text-color);
          font-size: 14px;
          font-weight: 600;
          line-height: 1.25;
        }
        .dispatch-notice { margin: 6px 0; font-size: 13px; overflow-wrap: anywhere; }
        .summary {
          display: grid;
          gap: 4px;
          grid-template-columns: repeat(4, minmax(0, 1fr));
          margin: 0 0 2px;
        }
        .metric {
          background: rgba(0, 0, 0, 0.16);
          border-radius: 6px;
          min-width: 0;
          padding: 4px 5px;
        }
        .metric span {
          color: var(--secondary-text-color);
          display: block;
          font-size: 10px;
          line-height: 1.2;
        }
        .metric strong {
          color: var(--primary-text-color);
          display: block;
          font-size: 14px;
          line-height: 1.25;
          margin-top: 1px;
          overflow-wrap: anywhere;
        }
        .mode-current strong {
          font-size: 16px;
        }
        .badge {
          color: var(--primary-text-color);
          background: var(--secondary-background-color);
          border-radius: 6px;
          font-size: 12px;
          line-height: 1.2;
          max-width: 180px;
          overflow-wrap: anywhere;
          padding: 6px 8px;
          text-align: right;
        }
        .chart-wrap {
          position: relative;
          display: flex;
          align-items: flex-start;
        }
        .chart-wrap .chart-scroll {
          flex: 1 1 0;
          min-width: 0;
        }
        .chart-scale {
          flex: none;
        }
        .chart-scale .axis {
          font-size: 10px;
        }
        .mode-scroll {
          margin-left: ${SCALE_WIDTH}px;
        }
        .chart-scroll,
        .mode-scroll {
          overflow-x: auto;
          overflow-y: hidden;
          -webkit-overflow-scrolling: touch;
        }
        .chart-scroll {
          scrollbar-color: rgba(255, 255, 255, 0.55) rgba(255, 255, 255, 0.16);
          scrollbar-width: thin;
        }
        .chart-scroll::-webkit-scrollbar {
          height: 10px;
        }
        .chart-scroll::-webkit-scrollbar-track {
          background: rgba(255, 255, 255, 0.16);
          border-radius: 999px;
        }
        .chart-scroll::-webkit-scrollbar-thumb {
          background: rgba(255, 255, 255, 0.55);
          border-radius: 999px;
        }
        .mode-scroll {
          -ms-overflow-style: none;
          scrollbar-width: none;
        }
        .mode-scroll::-webkit-scrollbar {
          display: none;
        }
        .chart-scroll {
          padding-right: 0;
        }
        .chart {
          display: block;
          height: auto;
          overflow: visible;
        }
        .chart-bg {
          fill: transparent;
        }
        .grid {
          stroke: var(--divider-color);
          stroke-dasharray: 4 5;
          stroke-width: 1.2;
        }
        .grid.vertical {
          opacity: 0.55;
        }
        .axis {
          fill: var(--primary-text-color);
          font-size: 12px;
          font-weight: 600;
        }
        .axis-unit {
          font-size: 11px;
          font-weight: 500;
        }
        .axis-kwh {
          fill: var(--secondary-text-color);
        }
        .label-right {
          text-anchor: end;
        }
        .label-center {
          text-anchor: middle;
        }
        .price-bar {
          cursor: pointer;
          opacity: 0.72;
        }
        .price-bar.price-past {
          opacity: 0.42;
        }
        .demand-line {
          fill: none;
          stroke: #ab47bc;
          stroke-dasharray: 6 6;
          stroke-linecap: round;
          stroke-linejoin: round;
          stroke-width: 5;
        }
        .solar-line {
          fill: none;
          stroke: #fdd835;
          stroke-linecap: round;
          stroke-linejoin: round;
          stroke-width: 5;
        }
        .selected {
          filter: brightness(1.25);
          opacity: 0.95;
          stroke: var(--primary-text-color);
          stroke-width: 3;
        }
        .price-marker path {
          fill: none;
          stroke: currentColor;
          stroke-linecap: round;
          stroke-linejoin: round;
          stroke-width: 2.5;
        }
        .price-marker text {
          fill: currentColor;
          font-size: 12px;
          font-weight: 700;
          text-anchor: middle;
        }
        .price-marker-low {
          color: #2e9e4f;
        }
        .price-marker-high {
          color: #e5483b;
        }
        /* A period is one calm highlight: dim the rest, no outline per bar. */
        .chart.range-selected .price-bar {
          opacity: 0.22;
        }
        .chart.range-selected .price-bar.in-range {
          opacity: 0.95;
        }
        .now-line {
          stroke: var(--primary-text-color);
          stroke-dasharray: 3 3;
          stroke-linecap: round;
          stroke-width: 3;
        }
        .now-label {
          fill: var(--primary-text-color);
          font-size: 12px;
          font-weight: 700;
        }
        .mode-band {
          opacity: 0.2;
        }
        .price-low {
          fill: #43a047;
          background: #43a047;
        }
        .price-mid {
          fill: #f9ab00;
          background: #f9ab00;
        }
        .price-high {
          fill: #d93025;
          background: #d93025;
        }
        .price-unknown {
          fill: #9aa0a6;
          background: #9aa0a6;
          opacity: 0.42;
        }
        .mode-accu-uit {
          fill: #9aa0a6;
          background: #9aa0a6;
        }
        .mode-laden-met-zonne-energie {
          fill: #34a853;
          background: #34a853;
        }
        .mode-laden-van-net {
          fill: #4285f4;
          background: #4285f4;
        }
        .mode-ontladen {
          fill: #fbbc04;
          background: #fbbc04;
        }
        .mode-ontladen-naar-net {
          fill: #ea4335;
          background: #ea4335;
        }
        .mode-not-applicable {
          fill: #9aa0a6;
          background: #9aa0a6;
        }
        .mode-panel {
          margin-top: 2px;
        }
        .mode-panel-header {
          align-items: center;
          color: var(--secondary-text-color);
          display: flex;
          font-size: 12px;
          justify-content: space-between;
          gap: 8px;
          margin-bottom: 4px;
        }
        .mode-pill {
          border-radius: 999px;
          color: #fff;
          font-size: 12px;
          line-height: 1.2;
          padding: 5px 9px;
          text-shadow: 0 1px 1px rgba(0, 0, 0, 0.25);
          white-space: nowrap;
        }
        .mode-track {
          background: var(--secondary-background-color);
          border-radius: 8px;
          height: 30px;
          overflow: hidden;
          position: relative;
        }
        .mode-now-line {
          background: var(--primary-text-color);
          bottom: 0;
          box-shadow: 0 0 0 1px rgba(0, 0, 0, 0.25);
          position: absolute;
          top: 0;
          transform: translateX(-50%);
          width: 3px;
          z-index: 2;
        }
        .mode-box {
          border-right: 1px solid rgba(255, 255, 255, 0.28);
          bottom: 0;
          cursor: pointer;
          left: 0;
          box-sizing: border-box;
          min-width: 6px;
          overflow: hidden;
          position: absolute;
          top: 0;
        }
        .mode-box.mode-history {
          /* Short recorded states must not extend into a gap or beyond Recorder's cutoff. */
          min-width: 0;
          box-sizing: border-box;
          border: 0;
        }
        .mode-box.mode-preview {
          outline: 1px dashed currentColor;
          outline-offset: -2px;
          opacity: .75;
        }
        .mode-box.selected-mode {
          border-radius: 4px;
          box-shadow: inset 0 0 0 2px var(--primary-text-color);
          opacity: 1;
          outline: none;
          z-index: 1;
        }
        .mode-box.mode-narrow.selected-mode {
          /* The ring sits outside a very short block, which stays visible. */
          border-radius: 0;
          box-shadow: 0 0 0 2px var(--primary-text-color), inset 0 2px var(--primary-text-color), inset 0 -2px var(--primary-text-color);
        }
        .legend {
          align-items: center;
          color: var(--secondary-text-color);
          display: flex;
          flex-wrap: wrap;
          font-size: 12px;
          gap: 6px;
          margin-top: 5px;
        }
        .swatch {
          border-radius: 3px;
          display: inline-block;
          height: 10px;
          width: 18px;
        }
        .legend-line {
          display: inline-block;
          height: 0;
          width: 24px;
        }
        .legend-line.price {
          border-top: 3px solid var(--primary-color);
        }
        .legend-line.demand {
          border-top: 3px dashed #ab47bc;
        }
        .legend-line.now {
          border-top: 3px dashed var(--primary-text-color);
        }
        @media (max-width: 520px) {
          .summary {
            grid-template-columns: repeat(2, minmax(0, 1fr));
          }
          .chart-scroll {
            -ms-overflow-style: none;
            scrollbar-width: none;
          }
          .chart-scroll::-webkit-scrollbar {
            display: none;
          }
          .mode-box {
            font-size: 10px;
          }
        }
      </style>
    `;
  }
}

class SmartEnergyPlannerCardEditor extends HTMLElement {
  setConfig(config) {
    this.config = plannerOnlyConfig(config);
    this.render();
  }

  set hass(hass) {
    this._hass = hass;
    this.render();
  }

  render() {
    if (!this._hass || !this.config) return;
    if (!this.querySelector('[data-planner-device]')) {
      this.innerHTML = `<div style="display:grid;gap:16px">${PLANNER_DEVICE_FIELD}
        <ha-textfield label="Titel"></ha-textfield><ha-formfield label="Titel tonen"><ha-switch></ha-switch></ha-formfield></div>`;
      this.bindPlannerDeviceField();
      this.querySelector('ha-textfield').addEventListener('input', event => this.updateConfig({title: event.target.value}));
      this.querySelector('ha-switch').addEventListener('change', event => this.updateConfig({show_title: event.target.checked}));
    }
    this.syncPlannerDeviceField();
    this.querySelector('ha-textfield').value = this.config.title ?? '';
    this.querySelector('ha-switch').checked = this.config.show_title !== false;
  }

  bindPlannerDeviceField() {
    this.querySelector('[data-planner-device]').addEventListener('change', event => {
      event.stopPropagation();
      const device = event.target.value;
      if (!device) return;
      const config = {...this.config};
      delete config.planner_entity;
      for (const key of HISTORY_ENTITY_KEYS) delete config[key];
      this.config = config;
      this.updateConfig({planner_device: device});
    });
  }

  syncPlannerDeviceField() {
    const select = this.querySelector('[data-planner-device]');
    const devices = plannerDevices(this._hass).map(([id, device]) => [id, device.name_by_user || device.name || id]);
    devices.sort((a, b) => a[1].localeCompare(b[1]));
    const legacy = this.config.planner_entity;
    const selected = this.config.planner_device || '';
    const entries = [['', legacy ? `Bestaande entiteit: ${legacy}` : 'Kies een planner'], ...devices];
    if (this.config.planner_device && !devices.some(([id]) => id === selected)) {
      entries.push([selected, 'Geselecteerde planner niet beschikbaar']);
    }
    const optionsKey = JSON.stringify(entries);
    if (this._plannerOptionsKey !== optionsKey) {
      select.replaceChildren(...entries.map(([value, label]) => {
        const option = this.ownerDocument.createElement('option');
        option.value = value;
        option.textContent = label;
        option.disabled = !value;
        return option;
      }));
      this._plannerOptionsKey = optionsKey;
    }
    const value = entries.some(([id]) => id === selected) ? selected : '';
    if (select.value !== value) select.value = value;
  }

  updateConfig(changedConfig) {
    this.config = {
      ...this.config,
      ...changedConfig,
    };
    this.config = plannerOnlyConfig(this.config);
    delete this.config.hours_to_show;
    this.dispatchEvent(
      new CustomEvent("config-changed", {
        bubbles: true,
        composed: true,
        detail: { config: this.config },
      }),
    );
  }
}

const MINI_HOUR = 3600000;
const MINI_REFRESH = 300000;
// Visual transition from the last measurement to the forecast.
const JOIN_EASE = 90 * 60000;
const LINE_SPAN = 30 * 60000;
const SCROLL_RETURN = 20000;
// Hours before now at the left edge when a scrollable chart opens.
const LOOKBACK_HOURS = 3;
// Room for the fixed price and power scale beside the scrolling chart.
const SCALE_WIDTH = 32;
// Pixels per hour; only close to the end of the known prices is this not enough.
const MAX_HOUR_WIDTH = 120;
// A longer pause between two PV counter steps is night, not little sun.
const STEP_SPAN = 2 * MINI_HOUR;
// Measured and forecast share a hue; the colour changes over half an hour after now.
const LINE_COLORS = {demand:['#ab47bc','#dc9fe5'], solar:['#fdd835','#ffa94d']};
const lineGradient = (id, key, x, now) => `<linearGradient id="${id}-${key}" gradientUnits="userSpaceOnUse" x1="${x(now).toFixed(2)}" x2="${x(new Date(+now + 1800000)).toFixed(2)}" y1="0" y2="0"><stop offset="0" stop-color="${LINE_COLORS[key][0]}"/><stop offset="1" stop-color="${LINE_COLORS[key][1]}"/></linearGradient>`;

function miniHistoryHours(value) {
  if (typeof value !== 'number' && (typeof value !== 'string' || !value.trim())) return 6;
  const hours = Number(value);
  return Number.isFinite(hours) ? Math.max(0, Math.min(24, Math.round(hours))) : 6;
}

// Compact day or rolling view. Recorded power is averaged over the elapsed part of
// each slot; forecasts never substitute for unavailable measurements.
class SmartEnergyPlannerMiniCard extends SmartEnergyPlannerCard {
  static getConfigElement() { return document.createElement('smart-energy-planner-mini-card-editor'); }
  formatTime(date) { return `${String(date.getHours()).padStart(2,'0')}:${String(date.getMinutes()).padStart(2,'0')}`; }
  getCardSize() { return 2; }
  get scrollable() { return this.config?.scrollable === true; }
  historyStart(now) { return this.miniRange(now).start; }

  // Scrolling adds the whole day and every known price around the same 24 hours.
  miniRange(now) {
    if (!this.scrollable) return super.miniRange(now);
    const from = +now - this.config.history_hours * MINI_HOUR;
    const midnight = new Date(now); midnight.setHours(0, 0, 0, 0);
    const state = this.readyPlannerState?.();
    const prices = state ? this.extractAllPriceWindows(state, this._hass.states[this.config.price_entity]) : [];
    return {start:new Date(Math.min(+midnight, from)),
      end:new Date(Math.max(from + 24 * MINI_HOUR, ...prices.map(price => +price.end)))};
  }

  // The drawing scales with the card, unlike the large card.
  chartScrollScale(chart) {
    const start = Number(chart?.dataset.startMs), span = Number(chart?.dataset.endMs) - start;
    const width = chart?.scrollWidth * Number(chart?.dataset.plotShare);
    return span > 0 && width > 0 ? {start, pxPerMs:width / span} : undefined;
  }
  chartPadding() { return {left:0, right:0}; }

  *miniIntervals(start, end, minutes) {
    const step = minutes * 60000;
    // Move on the absolute timeline after aligning to a local clock boundary.
    // Using setHours here could merge the two repeated hours at the DST change.
    const aligned = +start - (start.getMinutes() % minutes) * 60000 - start.getSeconds() * 1000 - start.getMilliseconds();
    for (let t = aligned; t < +end; t += step) {
      yield [Math.max(+start, t), Math.min(+end, t + step)];
    }
  }

  historicalSoc(time) {
    const {soc} = this.historyEntities();
    if (!soc) return undefined;
    const rows = this._history[soc] || [];
    let latest;
    for (const row of rows) {
      const at = +new Date(row.last_changed || row.last_updated);
      if (at <= +time && (!latest || at >= latest.at)) latest = {at,row};
    }
    const value = this.parseNumber(latest?.row.state);
    return value !== undefined && value >= 0 && value <= 100 ? value : undefined;
  }

  solarCurvePower(entity, start, end, forecast, measured = this.recordedPowerStats(entity, start, end)) {
    if (measured.value !== undefined) return measured.complete ? measured.value : undefined;
    // Recorder has no closing sample while the PV total is stationary. Only
    // extend that tail, never bridge a sensor outage or alter energy accounting.
    const live = this._hass.states[entity], last = this._history[entity]?.at(-1);
    if (this._historyError || !last || !['Wh','kWh'].includes(live?.attributes?.unit_of_measurement)
        || this.parseNumber(live.state) === undefined || this.parseNumber(last.state) !== this.parseNumber(live.state)
        || !(+new Date(last.last_changed || last.last_updated) <= +start)) return undefined;
    if (+new Date(live.last_changed) <= +start && +new Date(live.last_reported) >= +end) return 0;
    let cursor = +start;
    for (const row of forecast || []) {
      const a = +new Date(row.start), b = +new Date(row.end);
      if (!(a < +end && b > +start)) continue;
      if (a > cursor || this.parseNumber(row.estimated_kw ?? row.pv_estimate
          ?? row.estimated_kwh ?? row.forecast_kwh) !== 0) return undefined;
      cursor = Math.max(cursor, b);
    }
    return cursor >= +end ? 0 : undefined;
  }

  miniSlots(state, now) {
    const {start, end} = this.miniRange(now);
    const priceState = this._hass.states[this.config.price_entity];
    const sensorPrices = priceState ? this.extractAllPriceWindows(undefined, priceState) : [];
    const prices = sensorPrices.length ? sensorPrices : this.extractAllPriceWindows(state);
    const schedule = this.modeBands(this.extractModeSchedule(state, start, end), start, end);
    const {planner, consumption, solar} = this.historyEntities();
    const demandForecast = this.forecastRows(state, 'demand');
    const solarForecast = this.forecastRows(state, 'solar');
    const slots = [];
    for (const [a, b] of this.miniIntervals(start, end, 15)) {
      // Split the current column exactly at now, keeping history and forecast separate.
      const boundaries = [a, b];
      if (+now > a && +now < b) boundaries.splice(1, 0, +now);
      for (let i = 0; i < boundaries.length - 1; i++) {
        const a = new Date(boundaries[i]), b = new Date(boundaries[i + 1]);
        const future = +a >= +now;
        const history = !future && (this._history[planner] || []).filter(r => +new Date(r.last_changed || r.last_updated) <= +a).at(-1);
        slots.push({start: a, end: b, future,
          price: this.weightedAveragePrice(a, b, prices),
          demand: future ? this.forecastPower(demandForecast, a, b) : this.recordedPower(consumption, a, b),
          solar: future ? this.forecastPower(solarForecast, a, b, true) : this.recordedPower(solar, a, b),
          mode: future ? schedule.find(s => s.start <= a && s.end > a)?.mode : history?.state});
      }
    }
    return {start, end, slots, schedule};
  }

  measuredCurvePower(entity, start, end) {
    // Same counter reading as the large card. A quiet counter is not a gap, and
    // the running hour is measured up to the last Recorder request.
    const until = +end > this._historyUntil && end - this._historyUntil <= MINI_REFRESH ? new Date(this._historyUntil) : end;
    const energy = this.measuredEnergy(entity, start, until);
    return energy === undefined ? undefined : energy * MINI_HOUR / (until - start);
  }

  miniHourlyPower(state, now, start, end) {
    const points = [];
    const demand = this.forecastRows(state, 'demand');
    const solarForecast = this.forecastRows(state, 'solar');
    const {consumption, solar} = this.historyEntities();
    for (const [a, b] of this.miniIntervals(start, end, 60)) {
      const boundaries = [a, b];
      if (+now > a && +now < b) boundaries.splice(1,0,+now);
      for (let i=0;i<boundaries.length-1;i++) {
        const a = new Date(boundaries[i]), b = new Date(boundaries[i+1]), future = a>=now;
        const pv = future ? this.forecastPowerStats(solarForecast,a,b,true) : this.recordedPowerStats(solar,a,b);
        const solarCurve = future ? (pv.complete ? pv.value : undefined)
          : this.solarLinePower(solar,a,b,now,solarForecast,(from,to) => this.measuredCurvePower(solar,from,to)) ?? this.solarCurvePower(solar,a,b,solarForecast,pv);
        const used = future ? this.forecastPower(demand,a,b) : this.recordedPower(consumption,a,b);
        points.push({start:a,end:b,future,demand:used,
          demandCurve:future ? used : this.linePower(a,b,(from,to) => this.measuredCurvePower(consumption,from,to)
            ?? this.recordedPower(consumption,from,to)),
          solar:pv.value, solarCurve});
      }
    }
    return points;
  }

  render() {
    if (!this.config) return;
    const height = Math.min(150, Math.max(80, Number(this.config.height) || 150));
    const state = this.readyPlannerState();
    if (!state) {
      this.innerHTML = `<ha-card aria-busy="true" style="display:block;height:${height}px;box-sizing:border-box;background:transparent;border:0;box-shadow:none"></ha-card>`;
      return;
    }
    const now = new Date(), {start, end, slots, schedule} = this.miniSlots(state, now);
    const selectedWindows = this.selectedPriceWindows();
    const scrollable = this.scrollable;
    const share = scrollable ? Math.max(1, (end - start) / (24 * MINI_HOUR)) : 1;
    const left = 8, right = left + 462 * share, width = right + 10, top = 12, bottom = 126;
    const x = t => left + (+t - +start) / (+end - +start) * (right - left);
    const values = slots.map(s => s.price).filter(v => Number.isFinite(v));
    let min = Math.min(0, ...values), max = Math.max(0.01, ...values);
    const yp = v => bottom - (v - min) / (max - min) * (bottom - top) * .78;
    const hourlyPower = this.miniHourlyPower(state,now,start,end);
    const powerMax = Math.max(1, ...hourlyPower.flatMap(s => [s.demandCurve,s.solarCurve]).filter(Number.isFinite));
    const ye = v => bottom - v / powerMax * (bottom - top);
    const colors = {laden_van_net:'#448aff', laden_met_zonne_energie:'#ffc107', ontladen:'#43a047', ontladen_naar_net:'#ab47bc'};
    // Price columns may be clipped by the rolling viewport; energy always covers the clock hour.
    const columns = [];
    for (const [from, to] of this.miniIntervals(start, end, 60)) {
      const a = new Date(from), b = new Date(to);
      const parts = slots.filter(s => s.start >= a && s.start < b);
      columns.push({start:a,end:b,price:this.weightedAveragePrice(a,b,parts.filter(s => Number.isFinite(s.price))),future:a >= now});
    }
    const hourlyPrices = columns.map(c => c.price).filter(Number.isFinite).sort((a,b) => a-b);
    min = Math.min(0,...hourlyPrices); max = Math.max(.01,...hourlyPrices);
    const lowThreshold = this.quantileThreshold(hourlyPrices,1/3,min);
    const highThreshold = this.quantileThreshold(hourlyPrices,2/3,max);

    const curve = key => {
      const runs = []; let run = [], previous;
      const finish = () => {
        if (run.length) { run.push({time:previous.end,value:run.at(-1).value}); runs.push(run); }
        run = []; previous = undefined;
      };
      hourlyPower.forEach((s, i) => {
        if (!Number.isFinite(s[key])) { finish(); return; }
        // One continuous interpolation joins measured and forecast hour points.
        // The underlying averages and missing-data gaps remain unchanged.
        if (previous && +previous.end !== +s.start) finish();
        if (!run.length) run.push({time:s.start,value:s[key]});
        // Anchor the transition at the last measured average. Forecast styling
        // starts at now, then the curve approaches its first forecast hour knot.
        if (previous && !previous.future && s.future) run.push({time:s.start,value:previous[key]});
        const midpoint = new Date((+s.start + +s.end)/2);
        // Ease from the last measurement to the forecast, like the large card.
        const following = hourlyPower[i+1];
        const easing = s.future && +midpoint < +now+JOIN_EASE && run.length
          && +following?.start === +s.end && Number.isFinite(following[key]);
        if (!easing) run.push({time:midpoint,value:s[key]});
        previous = s;
      });
      finish();
      return runs.map(points => this.smoothPath(points,x,ye)).join(' ');
    };
    const splitX = Math.max(left,Math.min(right,x(now)));
    const clipId = this._miniClipId || (this._miniClipId = `mini-${Math.random().toString(36).slice(2)}`);
    const backgrounds = [];
    const upcoming = schedule.filter(b => b.end > now).map(b => ({...b, start:b.start < now ? now : b.start}));
    [...slots.filter(s => !s.future), ...upcoming].forEach(slot => {
      const last = backgrounds.at(-1);
      if (last && last.mode === slot.mode && last.preview === slot.preview && +last.end === +slot.start) last.end = slot.end;
      else backgrounds.push({start:slot.start,end:slot.end,mode:slot.mode,preview:slot.preview});
    });
    const curvePaths = {demand:curve('demandCurve'),solar:curve('solarCurve')};
    const rolling = this.config.rolling_window === true;
    const middle = new Date((+start + +end) / 2);
    const label = scrollable ? 'Energie, horizontaal te scrollen' : rolling ? 'Energie in een rollend venster van 24 uur' : 'Energie vandaag, 00:00 tot 23:59';
    if (scrollable) {
      this.rememberScroll();
      this._scrollDefault = +now - this.config.history_hours * MINI_HOUR;
    }
    const ticks = [];
    if (scrollable) for (const [at] of this.miniIntervals(start, end, 60)) {
      if (new Date(at).getHours() % 6 === 0 && at > +start + 2 * MINI_HOUR && x(at) < right - 14) ticks.push(at);
    }
    const label6 = at => `<text x="${x(at)}" y="145" text-anchor="middle">${this.formatTime(new Date(at))}</text>`;
    const open = scrollable ? `<div class="chart-scroll" data-start-ms="${+start}" data-end-ms="${+end}" data-plot-share="${(right - left) / width}" style="overflow-x:auto;overflow-y:hidden;overscroll-behavior-x:contain;scrollbar-width:none">` : '';
    this.innerHTML = `<ha-card style="display:block;overflow:hidden;background:transparent;border:0;box-shadow:none;color:var(--primary-text-color,#222)">${open}<svg viewBox="0 0 ${width} 150" preserveAspectRatio="none" style="display:block;width:${(width / 4.8).toFixed(3)}%;height:${height}px;touch-action:${scrollable ? 'pan-x pan-y' : 'pan-y'}" role="img" aria-label="${label}${this._historyError ? ' · Meetgeschiedenis niet beschikbaar' : ''}">
      <defs><clipPath id="${clipId}-past"><rect x="${left}" y="0" width="${splitX-left}" height="132"/></clipPath><clipPath id="${clipId}-future"><rect x="${splitX}" y="0" width="${right-splitX}" height="132"/></clipPath>
      ${['demand','solar'].map(key => lineGradient(clipId,key,x,now)).join('')}</defs>
      ${backgrounds.map(s => `<rect data-mode-band${s.preview ? ' data-preview stroke="currentColor" stroke-dasharray="4 3"' : ''} rx="3" x="${x(s.start)}" y="${top}" width="${x(s.end)-x(s.start)}" height="${bottom-top}" fill="${colors[s.mode] || '#888'}" opacity="${s.preview ? '.18' : colors[s.mode] ? '.28' : '.08'}"/>`).join('')}
      <path d="M${left} ${yp(0)}H${right}" stroke="var(--primary-text-color,#222)" opacity=".3"/>
      ${columns.map(s => {
        if (s.price === undefined) return '';
        const shape = `x="${x(s.start)+1.5}" y="${Math.min(yp(0),yp(s.price))}" rx="5" width="${Math.max(1,x(s.end)-x(s.start)-3)}" height="${Math.max(.5,Math.abs(yp(0)-yp(s.price)))}"`;
        // An opaque dashboard-colored base keeps mode colors behind the bars.
        // Darken the forecast directly so it stays darker on light and dark themes.
        const category = this.priceClass(s.price,lowThreshold,highThreshold);
        const fill = category === 'price-low' ? '#369858' : category === 'price-high' ? '#ae454c' : '#c5a52b';
        return `<rect data-price-base ${shape} fill="var(--card-background-color, #fff)"/>` + ['past','future'].map(part => `<rect data-price-bar="${part}" clip-path="url(#${clipId}-${part})" ${shape} fill="${fill}"${part === 'future' ? ' style="filter:brightness(0.86)"' : ''}/>`).join('');
      }).join('')}
      ${['demand','solar'].map(key => `<path data-line="${key}" d="${curvePaths[key]}" fill="none" stroke="url(#${clipId}-${key})" stroke-width="${key === 'solar' ? 3 : 2.8}" stroke-linecap="round" stroke-linejoin="round"${key === 'demand' ? ' stroke-dasharray="4 4"' : ''}/>`).join('')}
      ${this.priceMarkers(selectedWindows, slots, start, end).map(({low, start:a, end:b, price}) => {
        const from = x(a) + 1.5, to = Math.max(from + 3, x(b) - 1.5), color = low ? '#2e9e4f' : '#e5483b';
        return `<g data-price-marker="${low ? 'low' : 'high'}"><path d="M${from} 12V9.5H${to}V12" fill="none" stroke="${color}" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/><text x="${Math.max(left+26,Math.min(right-26,(from+to)/2))}" y="7" font-size="8.5" font-weight="700" text-anchor="middle" fill="${color}">${low ? '▼ Dal' : '▲ Piek'} ${this.formatSelectedValue(price)}</text></g>`;
      }).join('')}
      <path d="M${x(now)} 12V126" stroke="var(--primary-text-color,#222)" stroke-width="1.5" stroke-linecap="round" stroke-dasharray="2 3"/>
      <g fill="var(--primary-text-color,#222)" font-size="9"><text x="${Math.min(right-18,x(now)+4)}" y="20">Nu</text>
      ${scrollable ? `<text x="${left}" y="145">${this.formatTime(start)}</text>${ticks.map(label6).join('')}</g>` : `<text x="${left}" y="145">${this.formatTime(start)}</text><text x="${x(middle)}" y="145" text-anchor="middle">${rolling ? this.formatTime(middle) : '12:00'}</text><text x="${right}" y="145" text-anchor="end">${rolling ? this.formatTime(end) : '23:59'}</text></g>`}
      <g data-selected-column></g>
      ${columns.map((s,i) => `<rect data-slot="${i}" x="${x(s.start)}" y="0" width="${x(s.end)-x(s.start)}" height="132" fill="transparent"/>`).join('')}
      <g data-tooltip style="cursor:pointer"></g>
      </svg>${scrollable ? '</div>' : ''}</ha-card>`;
    if (scrollable) {
      this.attachScrollSync();
      this._gestureUntil = 0;
      this.restoreScrollPosition();
      this.confirmScroll();
    }
    const select = index => {
      this._miniSelected = index;
      const s = columns[index], pos = x(s.start), boxWidth = 196;
      const column = s;
      const columnX = x(column.start), columnEndX = x(column.end);
      const view = scrollable ? this.querySelector('.chart-scroll') : undefined;
      const unit = view?.scrollWidth ? width / view.scrollWidth : 0;
      const center = unit ? (view.scrollLeft + view.clientWidth / 2) * unit : (left+right)/2;
      const bx = pos > center ? Math.max(left,columnX-boxWidth-5) : Math.min(right-boxWidth,columnEndX+5);
      const energy = this.hourEnergy(state, s.start, now);
      const heading = energy.future ? 'verwacht' : `verwacht / ${energy.running ? 'tot nu' : 'gemeten'}`;
      const pair = (expected,actual) => this.formatSelectedValue(expected)
        + (energy.future ? '' : ` / ${this.formatSelectedValue(actual)}`) + ' kWh';
      const lines = [`${this.hourLabel(energy)} · ${heading}`,
        `Prijs: ${this.formatSelectedValue(s.price)} €/kWh`, `Verbruik: ${pair(energy.demand,energy.actualDemand)}`,
        `Zon: ${pair(energy.solar,energy.actualSolar)}`];
      if (s.future) {
        // Use the drawn bands: a command can expire between quarter-hour samples.
        const bands = backgrounds.filter(b => b.start < s.end && b.end > s.start);
        if (bands.length > 5) {
          const preview = bands.every(b => b.preview) ? ' (vooruitblik)' : bands.some(b => b.preview) ? ' (deels vooruitblik)' : '';
          lines.push(`Wisselend${preview}`);
        } else {
          for (const band of bands) {
            const from = band.start < s.start ? s.start : band.start;
            const seconds = from.getSeconds() ? `:${String(from.getSeconds()).padStart(2,'0')}` : '';
            const prefix = bands.length > 1 ? `${this.formatTime(from)}${seconds} ` : '';
            lines.push(prefix + this.modeLabel(band.mode || 'onbekend') + (band.preview ? ' (vooruitblik)' : ''));
          }
        }
      } else {
        const soc = this.historicalSoc(s.start);
        lines.push(`Accu om ${this.formatTime(s.start)}: ${soc === undefined ? '—' : `${Math.round(soc)}%`}`);
      }
      const step = Math.min(16, 104 / (lines.length - 1));
      const boxHeight = 26 + (lines.length - 1) * step, boxY = (top + bottom - boxHeight) / 2;
      this.querySelector('[data-selected-column]').innerHTML = column.price === undefined ? '' : `<rect x="${columnX+1.5}" y="${Math.min(yp(0),yp(column.price))}" width="${Math.max(1,columnEndX-columnX-3)}" height="${Math.max(2,Math.abs(yp(0)-yp(column.price)))}" rx="5" fill="none" stroke="#fff" stroke-width="2"/>`;
      this.querySelector('[data-tooltip]').innerHTML = `<rect x="${bx}" y="${boxY}" width="${boxWidth}" height="${boxHeight}" rx="5" fill="#15294a" fill-opacity=".72" stroke="#8fa9c4" stroke-opacity=".4"/>${lines.map((line,i) => `<text x="${bx+7}" y="${boxY+15+i*step}" font-size="10" fill="${i === 2 ? '#dc8be1' : i === 3 ? '#ffda37' : '#e8eef8'}">${this.escape(line)}</text>`).join('')}`;
    };
    // A click only follows a real tap, not a finger that scrolls the page.
    this.querySelector('ha-card').addEventListener('click', event => {
      if (this._miniSelected !== undefined) {
        this._miniSelected = undefined;
        this.querySelector('[data-tooltip]').innerHTML = '';
        this.querySelector('[data-selected-column]').innerHTML = '';
        return;
      }
      const target = event.target.closest('[data-slot]');
      if (target) select(Number(target.dataset.slot));
    });
    if (this._miniSelected !== undefined && columns[this._miniSelected]) select(this._miniSelected);
  }
}

class SmartEnergyPlannerMiniCardEditor extends SmartEnergyPlannerCardEditor {
  render() {
    if (!this._hass || !this.config) return;
    if (!this.querySelector('[data-planner-device]')) {
      this.innerHTML = `<div style="display:grid;gap:16px">${PLANNER_DEVICE_FIELD}
        <label><input data-key="scrollable" type="checkbox"> Horizontaal scrollen, zoals de grote kaart</label>
        <label data-rolling><input data-key="rolling_window" type="checkbox"> Rollend venster van 24 uur</label>
        <label data-history-hours>Uren geschiedenis <select data-key="history_hours">${Array.from({length:25}, (_, hours) =>
          `<option value="${hours}">${hours} uur</option>`).join('')}</select></label>
        <p>Met scrollen opent de grafiek bij nu met de gekozen uren geschiedenis ervoor. Zonder scrollen en zonder rollend venster toont de grafiek de kalenderdag. Historische gegevens komen alleen uit metingen die Recorder heeft opgeslagen.</p></div>`;
      this.bindPlannerDeviceField();
      for (const key of ['scrollable', 'rolling_window']) {
        this.querySelector(`[data-key="${key}"]`).addEventListener('change', event => {
          event.stopPropagation();
          this.updateConfig({[key]:event.target.checked});
          this.render();
        });
      }
      this.querySelector('[data-key="history_hours"]').addEventListener('change', event => {
        event.stopPropagation();
        this.updateConfig({history_hours:miniHistoryHours(event.target.value)});
      });
    }
    this.syncPlannerDeviceField();
    const rolling = this.config.rolling_window === true;
    const scrollable = this.config.scrollable === true;
    this.querySelector('[data-key="scrollable"]').checked = scrollable;
    this.querySelector('[data-key="rolling_window"]').checked = rolling;
    this.querySelector('[data-rolling]').hidden = scrollable;
    this.querySelector('[data-history-hours]').hidden = !rolling && !scrollable;
    const hours = this.querySelector('[data-key="history_hours"]');
    const value = String(miniHistoryHours(this.config.history_hours ?? (scrollable ? LOOKBACK_HOURS : undefined)));
    if (hours.value !== value) hours.value = value;
  }
  updateConfig(changes) {
    this.config = plannerOnlyConfig({...this.config, ...changes});
    this.dispatchEvent(new CustomEvent('config-changed', {bubbles:true, composed:true, detail:{config:this.config}}));
  }
}

customElements.define('smart-energy-planner-mini-card-editor', SmartEnergyPlannerMiniCardEditor);
customElements.define("smart-energy-planner-mini-card", SmartEnergyPlannerMiniCard);
customElements.define("smart-energy-planner-card", SmartEnergyPlannerCard);
customElements.define("smart-energy-planner-card-editor", SmartEnergyPlannerCardEditor);

window.customCards = window.customCards || [];
window.customCards.push({type: 'smart-energy-planner-mini-card', name: 'Smart Energy Planner Mini', description: 'Compacte daggrafiek voor NSPanel Pro (150 px).'});
window.customCards.push({
  type: "smart-energy-planner-card",
  name: "Smart Energy Planner Card",
  description: "Shows upcoming energy prices, expected demand, and planned battery modes.",
});
