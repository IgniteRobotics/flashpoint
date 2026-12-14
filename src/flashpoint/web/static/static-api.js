/* Flashpoint static API (ADR-0020): in a static export, FP.api answers History's and
   Anomalies' endpoints in the browser, from the rows `flashpoint report --static` wrote to
   data/history.js and data/anomalies.js. It mirrors web/api.py and views/queries.py and
   views/anomalies.py; tests/web/test_browser_static_parity.py holds the two to the same
   answers. Read-only: there is no triage, no AdvantageScope launch and no windowed detail. */
(() => {
  'use strict';

  const FP = window.FP;
  const PHASES = ['match', 'auto', 'teleop'];
  const HEALTH_ORDER = ['NO-DATA', 'NEEDS-PRO', 'N/A', 'OK', 'WARN', 'HOT'];
  const LOW_ALIGNMENT = ['low', 'very-low', 'none'];
  const FILTERS = ['season', 'robot', 'event', 'match_type', 'phase', 'subsystem', 'slot', 'unit'];
  const MATCH_SCOPE = ['season', 'robot', 'event', 'match_type'];
  const COLUMN = { slot: 'slot_id', unit: 'unit_id' };
  const TABS = ['open', 'resolved', 'dismissed'];
  const TAB_OF = {
    new: 'open',
    investigating: 'open',
    resolved: 'resolved',
    dismissed: 'dismissed',
  };
  const SEVERITY_RANK = { HIGH: 0, MED: 1, LOW: 2 };

  let history = null;
  let anomalies = null;
  FP.staticHistory = (payload) => {
    history = payload;
  };
  FP.staticAnomalies = (payload) => {
    anomalies = payload;
  };

  class ApiError extends Error {}

  /* Column-wise tables back to rows (strings are dictionary codes). */
  function rows(table) {
    const out = [];
    const columns = Object.entries(table.columns);
    for (let i = 0; i < table.n; i += 1) {
      const row = {};
      for (const [name, col] of columns) {
        if (col.codes) row[name] = col.codes[i] == null ? null : col.dict[col.codes[i]];
        else row[name] = col.values[i];
      }
      out.push(row);
    }
    return out;
  }

  let tables = null;
  async function loadHistory() {
    if (!history) await FP.loadScript('data/history.js');
    if (!history) throw new ApiError('this export has no History data; export it again');
    if (!tables) {
      tables = {};
      for (const [name, table] of Object.entries(history.tables)) tables[name] = rows(table);
    }
    return history;
  }
  async function loadAnomalies() {
    if (!anomalies) await FP.loadScript('data/anomalies.js');
    if (!anomalies) throw new ApiError('this export has no Anomalies data; export it again');
    return anomalies;
  }

  /* DuckDB's ORDER BY: ascending, NULLs last; strings by code unit (ASCII keys). */
  const cmp1 = (a, b) => {
    if (a === b) return 0;
    if (a == null) return 1;
    if (b == null) return -1;
    return a < b ? -1 : a > b ? 1 : 0;
  };
  const by =
    (...keys) =>
    (a, b) => {
      for (const k of keys) {
        const c = cmp1(a[k], b[k]);
        if (c) return c;
      }
      return 0;
    };

  /* ---------- History (views/queries.py) ---------- */

  function filtersOf(params) {
    const f = { phase: 'match' };
    for (const key of FILTERS) if (params[key] != null) f[key] = params[key];
    if (!PHASES.includes(f.phase))
      throw new ApiError(`unknown phase '${f.phase}'; one of ['match', 'auto', 'teleop']`);
    return f;
  }
  const where = (f, keys) => (row) =>
    keys.every((k) => f[k] == null || row[COLUMN[k] || k] === f[k]);

  function metric(name) {
    const m = history.metrics[name];
    if (!m) {
      const names = Object.keys(history.metrics).sort();
      throw new ApiError(
        `unknown metric '${name}'; one of [${names.map((n) => `'${n}'`).join(', ')}]`,
      );
    }
    return m;
  }

  function matches(f) {
    const seen = new Map();
    for (const r of tables.features.filter(where(f, [...MATCH_SCOPE, 'phase']))) {
      const row = { match_key: r.match_key, t: r.t, event: r.event, robot: r.robot };
      seen.set(JSON.stringify(row), row);
    }
    return [...seen.values()].sort(by('t', 'match_key'));
  }

  function trend(metricName, grouping, f) {
    const m = metric(metricName);
    if (grouping !== 'unit' && grouping !== 'slot')
      throw new ApiError(`unknown grouping '${grouping}'; one of ['unit', 'slot']`);
    const x = matches(f);
    const points = tables[m.view].filter(where(f, FILTERS)).map((r) => ({
      series:
        grouping === 'unit'
          ? r.unit_id
          : r.robot == null || r.slot_id == null
            ? null
            : r.robot + '/' + r.slot_id,
      match_key: r.match_key,
      t: r.t,
      value: r[m.column],
      alignment: r.alignment,
      robot: r.robot,
      slot_id: r.slot_id,
      role: r.role,
      unit_id: r.unit_id,
    }));
    points.sort(by('series', 't', 'match_key'));
    const previous = new Map();
    for (const p of points) {
      const place = p.robot + '\u0000' + p.slot_id;
      p.slot_changed = previous.has(p.series) && previous.get(p.series) !== place;
      previous.set(p.series, place);
      p.low_alignment = LOW_ALIGNMENT.includes(p.alignment);
    }
    return {
      metric: metricName,
      label: m.label,
      unit: m.unit,
      reference: m.reference,
      by: grouping,
      matches: x,
      points,
    };
  }

  function health(tempMax, statuses) {
    const L = history.limits;
    if (tempMax == null) {
      const found = new Set(statuses);
      const only = (s) => found.size > 0 && [...found].every((v) => v === s);
      if (only(L.not_tracked)) return 'N/A';
      if (only(L.needs_pro)) return 'NEEDS-PRO';
      return 'NO-DATA';
    }
    if (tempMax >= L.temp_fault_c) return 'HOT';
    if (tempMax >= L.temp_warn_c) return 'WARN';
    return 'OK';
  }
  function worse(level, anomaly) {
    if (anomaly == null) return level;
    const raised = anomaly.severity === 'HIGH' ? 'HOT' : 'WARN';
    return HEALTH_ORDER.indexOf(raised) > HEALTH_ORDER.indexOf(level) ? raised : level;
  }
  /* Each unit's highest temperature in range and its rows' statuses (features and CAN). */
  function temperature(f) {
    const out = new Map();
    const add = (r, temp) => {
      if (!out.has(r.unit_id)) out.set(r.unit_id, { max: null, statuses: new Set() });
      const u = out.get(r.unit_id);
      if (temp != null && (u.max == null || temp > u.max)) u.max = temp;
      if (r.temp_status != null) u.statuses.add(r.temp_status);
    };
    for (const r of tables.features.filter(where(f, FILTERS))) add(r, r.temp_max_c);
    for (const r of tables.can.filter(where(f, FILTERS))) add(r, null);
    return out;
  }
  function unitHealth(unit, temps, anomaly) {
    const t = temps.get(unit);
    return worse(health(t ? t.max : null, t ? [...t.statuses] : []), anomaly);
  }
  const openUnit = (unit) => (unit == null ? null : history.open_units[unit] || null);

  function devices(metricName, f) {
    const m = metric(metricName);
    const groups = new Map();
    for (const r of tables[m.view].filter(where(f, FILTERS))) {
      if (!groups.has(r.unit_id)) groups.set(r.unit_id, []);
      groups.get(r.unit_id).push(r);
    }
    const temps = temperature(f);
    const argMax = (list, key) => {
      let best = null;
      for (const r of list)
        if (r[key] != null && r.t != null && (best == null || r.t > best.t)) best = r;
      return best ? best[key] : null;
    };
    const ids = [...groups.keys()].sort(cmp1);
    return ids.map((unit) => {
      const list = groups.get(unit);
      const times = list
        .map((r) => r.t)
        .filter((t) => t != null)
        .sort(cmp1); // ISO strings: Math.min/max would give NaN
      const spark = [...list].sort(by('t', 'match_key')).map((r) => r[m.column]);
      const values = spark.filter((v) => v != null);
      const t = temps.get(unit);
      const anomaly = openUnit(unit);
      return {
        unit_id: unit,
        slot_id: argMax(list, 'slot_id'),
        role: argMax(list, 'role'),
        robot: argMax(list, 'robot'),
        subsystem: argMax(list, 'subsystem'),
        first_t: times.length ? times[0] : null,
        last_t: times.length ? times[times.length - 1] : null,
        matches: new Set(list.map((r) => r.match_key).filter((k) => k != null)).size,
        spark,
        temp_max_c: t ? t.max : null,
        serial: unit?.startsWith('ctre:') ? unit.slice(5) : unit,
        latest: values.length ? values[values.length - 1] : null,
        change: values.length >= 2 ? values[values.length - 1] - values[0] : null,
        anomalies: anomaly,
        temperature: unitHealth(unit, temps, null),
        health: unitHealth(unit, temps, anomaly),
      };
    });
  }

  function summary(f) {
    const feats = tables.features.filter(where(f, FILTERS));
    const distinct = (list, key) => new Set(list.map((r) => r[key]).filter((v) => v != null)).size;
    const usage = tables.usage.filter(
      where(
        f,
        FILTERS.filter((k) => k !== 'phase'),
      ),
    );
    const powered = usage.reduce((sum, r) => sum + (r.powered_s == null ? 0 : r.powered_s), 0);
    const temps = temperature(f);
    let flagged = 0;
    for (const unit of temps.keys())
      if (['WARN', 'HOT'].includes(unitHealth(unit, temps, openUnit(unit)))) flagged += 1;
    return {
      units: distinct(feats, 'unit_id'),
      matches: distinct(feats, 'match_key'),
      powered_h: powered / 3600,
      units_warn_hot: flagged,
    };
  }

  function unit(id, params) {
    const base = history.units[id];
    if (!base) {
      const needle = id.toLowerCase();
      const known = Object.keys(history.units);
      const suggestions = needle ? known.filter((u) => u.toLowerCase().includes(needle)) : [];
      return { found: false, unit_id: id, suggestions: suggestions.slice(0, 5) };
    }
    const season = params.season || null;
    const robot = params.robot || null;
    if (!base.found || (season == null && robot == null)) return base;
    const scoped = history.unit_totals[(season || '') + '|' + (robot || '')]?.[id];
    if (scoped && scoped.found === false)
      return { found: false, unit_id: id, suggestions: scoped.suggestions };
    if (!scoped && !(base.lifeline || []).length)
      return { found: false, unit_id: id, suggestions: [] };
    return { ...base, totals: scoped || history.empty_totals };
  }

  function match(key) {
    return (
      history.matches[key] || {
        match_key: key,
        built: false,
        file: null,
        build_command: 'flashpoint report --match ' + key,
        sources: [],
      }
    );
  }

  /* ---------- Anomalies (views/anomalies.py) ---------- */

  /* The match keys in a season, robot and event, from every phase's feature rows. */
  function matchKeys(scope) {
    const keys = new Set();
    for (const r of tables.features) {
      if (scope.season != null && r.season !== scope.season) continue;
      if (scope.robot != null && r.robot !== scope.robot) continue;
      if (scope.event != null && (r.match_key == null || r.match_key.split('_')[0] !== scope.event))
        continue;
      keys.add(r.match_key);
    }
    return keys;
  }

  function sorted(items) {
    const byTime = [...items].sort((a, b) => {
      const c = cmp1(b.last_start || '', a.last_start || '');
      return c || cmp1(b.id, a.id);
    });
    const rank = (i) => (i.severity in SEVERITY_RANK ? SEVERITY_RANK[i.severity] : 3);
    return byTime.sort((a, b) => rank(a) - rank(b));
  }

  async function queue(params) {
    const sens = params.sens || 'normal';
    const tab = params.tab || 'open';
    if (!FP.SENSITIVITIES.includes(sens))
      throw new ApiError(`unknown sensitivity '${sens}'; one of ['relaxed', 'normal', 'strict']`);
    if (!TABS.includes(tab))
      throw new ApiError(`unknown tab '${tab}'; one of ['open', 'resolved', 'dismissed']`);
    const data = await loadAnomalies();
    const scope = { season: params.season, robot: params.robot, event: params.event };
    let within = null;
    if (scope.season != null || scope.robot != null || scope.event != null) {
      await loadHistory();
      within = matchKeys(scope);
    }
    const chosen = data.items.filter((i) => {
      if (i.detected && !FP.shownAt(i.sensitivity, sens)) return false;
      if (params.unit != null && i.subject_key !== params.unit && i.subject !== params.unit)
        return false;
      if (params.match != null && !i.flagged_keys.includes(params.match)) return false;
      if (params.robot != null && i.robot !== params.robot && i.robot != null) return false;
      if (within) {
        const keys = i.flagged_keys.length ? i.flagged_keys : [i.onset_match_key];
        if (!keys.some((k) => within.has(k))) return false;
      }
      return true;
    });
    const counts = Object.fromEntries(
      TABS.map((t) => [t, chosen.filter((i) => TAB_OF[i.state] === t).length]),
    );
    return {
      sensitivity: sens,
      tab,
      items: sorted(chosen.filter((i) => TAB_OF[i.state] === tab)),
      counts,
      high: chosen.filter((i) => TAB_OF[i.state] === 'open' && i.severity === 'HIGH').length,
      scanned_through: data.scanned_through,
      built_at: data.built_at,
      building_baseline: data.building_baseline,
      detected: data.detected,
      restart_pending: data.restart_pending,
      writable: false,
    };
  }

  async function anomalyRoutes(rest, params) {
    if (rest === '') return queue(params);
    const data = await loadAnomalies();
    if (rest === 'summary') return data.badge;
    const detail = data.details[rest];
    if (!detail) throw new ApiError('no anomaly ' + rest);
    return detail;
  }

  /* ---------- routing (web/api.py) ---------- */

  FP.staticApi = async (path, params) => {
    const values = {};
    for (const [k, v] of Object.entries(params || {})) if (v != null && v !== '') values[k] = v;
    const slash = path.indexOf('/');
    const name = slash < 0 ? path : path.slice(0, slash);
    const rest = slash < 0 ? '' : decodeURIComponent(path.slice(slash + 1));
    if (name === 'anomalies') return anomalyRoutes(rest, values);
    const known = ['filters', 'summary', 'trend', 'devices', 'unit', 'match'];
    if (!known.includes(name))
      throw new ApiError('no such endpoint: /api/' + name + ' (not in a static export)');
    await loadHistory();
    if (name === 'filters')
      return {
        empty: history.empty,
        values: history.filters.values,
        combos: history.filters.combos,
      };
    if (name === 'unit') return unit(rest, values);
    if (name === 'match') return match(rest);
    const f = filtersOf(values);
    if (name === 'summary') return { empty: history.empty, tiles: summary(f) };
    if (name === 'trend') return trend(values.metric || 'peak_temp', values.by || 'unit', f);
    const metricName = values.metric || 'peak_temp';
    return { metric: metricName, rows: devices(metricName, f) };
  };
})();
