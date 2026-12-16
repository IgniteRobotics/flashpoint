/* ==========================================================================
   Imports: after an event, one screen that says which matches are missing
   logs, which imported with problems, and which have suspect clock alignment
   (spec: import-status). The audit is one table per event, one row per match,
   a light per check group; below it, the files and sessions outside any match;
   then every import in the activity journal. Served mode only.
   URL: #view=imports[&event=…][&match=<key> opens that row][&import=<id> opens
   that import]
   ========================================================================== */
(() => {
  'use strict';
  const FP = window.FP;
  const { h } = FP;
  const ALL = FP.ALL;

  const GROUPS = ['Logs', 'Import', 'Timing', 'Identity'];
  // Levels in the app's status language: glyph and word, never colour alone.
  const LEVELS = {
    ok: ['ok', 'OK'],
    info: ['na', 'INFO'],
    warning: ['warn', 'WARN'],
    problem: ['fault', 'PROBLEM'],
  };
  const COUNT_ORDER = ['problem', 'warning', 'info', 'ok'];
  const OUTCOMES = {
    ok: ['ok', 'OK'],
    problems: ['warn', 'PROBLEMS'],
    failed: ['fault', 'FAILED'],
    stopped: ['warn', 'STOPPED'],
    interrupted: ['warn', 'INTERRUPTED'],
    running: ['na', 'RUNNING'],
  };
  const TRIGGERS = { manual: 'Manual import', acquire: 'Auto-import', setup: 'Robot file saved' };
  const PAGE = 50;
  const FIND_PAGES = 20; // pages read to find a linked import before giving up

  let ui = null;

  /* ---------- small pieces ---------- */
  const level = (name) => LEVELS[name] || ['warn', String(name).toUpperCase()];
  function light(group, name) {
    const [cls, word] = level(name);
    const text = group + ': ' + name;
    return h(
      'span',
      {
        class: 'audit-light',
        role: 'img',
        'aria-label': text,
        title: text,
        dataset: { light: group, level: name },
      },
      FP.status(cls, word),
    );
  }
  const seconds = (s) =>
    s == null ? '—' : s < 60 ? s.toFixed(1) + ' s' : Math.round(s / 60) + ' min';
  const filters = () => {
    const f = FP.filters(ui.state);
    const out = {};
    for (const k of ['season', 'robot', 'event']) if (f[k] !== ALL) out[k] = f[k];
    return out;
  };

  /* ---------- loading ---------- */
  async function loadAudit() {
    const mine = ui;
    try {
      const body = await FP.api('imports/audit', filters());
      if (ui !== mine) return;
      ui.audit = body;
      ui.auditError = null;
    } catch (err) {
      if (ui !== mine) return;
      ui.auditError = String(err.message || err);
    }
    if (ui.openEvents === null && ui.audit) {
      // The newest event opens with the filter on all; a chosen or linked event always does.
      const f = FP.filters(ui.state);
      const first = ui.audit.events[0]?.event;
      const linked = ui.state.match ? ui.state.match.split('_')[0] : null;
      ui.openEvents = new Set([f.event !== ALL ? f.event : first, linked].filter(Boolean));
    }
    renderBar();
    renderAudit();
    if (ui.state.match && !ui.scrolledToMatch) {
      const row = document.querySelector('tr[data-match="' + CSS.escape(ui.state.match) + '"]');
      if (row) {
        ui.scrolledToMatch = true;
        row.scrollIntoView({ block: 'center' });
      }
    }
  }

  async function loadActivity(reset) {
    const mine = ui;
    const offset = reset ? 0 : ui.imports.length;
    const limit = reset ? Math.max(PAGE, ui.imports.length) : PAGE;
    try {
      const body = await FP.api('imports/activity', {
        offset,
        limit,
        problems: ui.problems ? '1' : '0',
      });
      if (ui !== mine) return;
      ui.imports = reset ? body.imports : ui.imports.concat(body.imports);
      ui.total = body.total;
      ui.activityError = null;
    } catch (err) {
      if (ui !== mine) return;
      ui.activityError = String(err.message || err);
    }
    renderActivity();
  }

  /* A linked import (from the import panel) may be past the first page: read on to it. */
  async function findLinked() {
    const id = ui.state.import;
    if (!id) return;
    for (let i = 0; i < FIND_PAGES; i += 1) {
      if (!ui || ui.imports.some((x) => x.id === id) || ui.imports.length >= ui.total) break;
      await loadActivity(false);
    }
    const item = document.querySelector('[data-import="' + CSS.escape(id) + '"]');
    if (item) item.scrollIntoView({ block: 'center' });
  }

  /* ---------- the filter bar ---------- */
  function renderBar() {
    const bar = FP.filterBar({
      filters: FP.filters(ui.state),
      combos: ui.audit?.combos || [],
      unknownText: '(not in this lake)',
      onChange: (patch) => {
        FP.setFilters(patch);
        ui.state = FP.state();
        if (patch.event && patch.event !== ALL) ui.openEvents?.add(patch.event);
        loadAudit();
      },
    });
    if (ui.bar) ui.bar = FP.swap(ui.bar, bar);
    else {
      FP.fill(document.getElementById('imports-bar'), bar);
      ui.bar = bar;
    }
  }

  /* ---------- the audit ---------- */
  function countsText(counts) {
    return COUNT_ORDER.filter((k) => counts[k])
      .map((k) => counts[k] + ' ' + k)
      .join(' · ');
  }

  function checkView(c) {
    const [cls, word] = level(c.level);
    return h(
      'li',
      { class: 'audit-check', dataset: { check: c.id, level: c.level } },
      FP.status(cls, word),
      ' ',
      h('span', { class: 'label' }, c.group.toUpperCase()),
      ' ',
      c.message,
      c.command ? [' ', h('code', { class: 'audit-command' }, c.command)] : null,
      c.link ? [' ', h('a', { href: c.link }, 'Robot file in Setup')] : null,
    );
  }

  function toggleRow(key) {
    if (ui.openRows.has(key)) ui.openRows.delete(key);
    else ui.openRows.add(key);
    renderAudit();
    document.querySelector('tr[data-match="' + CSS.escape(key) + '"] [data-expand-match]')?.focus();
  }

  function rowView(r) {
    const open = ui.openRows.has(r.match_key);
    const detailId = 'audit-detail-' + r.match_key;
    const launch =
      ui.launch?.available && !r.missing
        ? h(
            'button',
            {
              type: 'button',
              class: 'btn btn--sm btn--ghost',
              dataset: { launch: r.match_key },
              title: 'Open ' + r.label + ' in AdvantageScope',
              on: {
                click: (event) => {
                  const result = event.target.closest('td').querySelector('.audit-launch');
                  FP.launch(r.match_key, event.target, result);
                },
              },
            },
            'AS',
          )
        : null;
    const row = h(
      'tr',
      {
        dataset: { match: r.match_key, missing: String(Boolean(r.missing)), level: r.level },
        class: r.missing ? 'audit-row audit-row--missing' : 'audit-row',
      },
      h(
        'td',
        null,
        h(
          'button',
          {
            type: 'button',
            class: 'btn btn--sm btn--ghost audit-expand',
            'aria-expanded': String(open),
            'aria-controls': detailId,
            'aria-label': (open ? 'Hide' : 'Show') + ' checks for ' + r.label,
            dataset: { expandMatch: r.match_key },
            on: { click: () => toggleRow(r.match_key) },
          },
          open ? '−' : '+',
        ),
      ),
      h(
        'td',
        { class: 'audit-label' },
        r.label,
        r.missing ? [' ', h('span', { class: 'pill' }, 'NO LOGS')] : null,
      ),
      h('td', { class: 'meta' }, r.robot || '—'),
      GROUPS.map((g) => h('td', null, light(g, r.lights[g]))),
      h(
        'td',
        { class: 'audit-actions' },
        r.missing
          ? null
          : h(
              'a',
              {
                class: 'btn btn--sm',
                href: FP.link({ view: 'replay', m: r.match_key }),
                dataset: { replay: r.match_key },
              },
              'REPLAY',
            ),
        launch ? [' ', launch, h('span', { class: 'audit-launch', 'aria-live': 'polite' })] : null,
      ),
    );
    if (!open) return [row];
    const detail = h(
      'tr',
      { class: 'audit-detail', id: detailId, dataset: { for: r.match_key } },
      h(
        'td',
        { colspan: String(4 + GROUPS.length) },
        r.checks.length
          ? h('ul', { class: 'audit-checks' }, r.checks.map(checkView))
          : h('p', { class: 'meta' }, 'Every check passed.'),
      ),
    );
    return [row, detail];
  }

  function toggleEvent(event) {
    if (ui.openEvents.has(event)) ui.openEvents.delete(event);
    else ui.openEvents.add(event);
    renderAudit();
    document
      .querySelector('[data-event="' + CSS.escape(event) + '"] .audit-event__toggle')
      ?.focus();
  }

  function eventView(e) {
    const open = ui.openEvents.has(e.event);
    const tableId = 'audit-table-' + e.event;
    return h(
      'section',
      { class: 'audit-event', dataset: { event: e.event, open: String(open) } },
      h(
        'div',
        { class: 'audit-event__head' },
        h(
          'button',
          {
            type: 'button',
            class: 'btn btn--sm btn--ghost audit-event__toggle',
            'aria-expanded': String(open),
            'aria-controls': tableId,
            on: { click: () => toggleEvent(e.event) },
          },
          (open ? '− ' : '+ ') + e.event.toUpperCase(),
        ),
        ' ',
        h('span', { class: 'audit-counts meta' }, countsText(e.counts)),
      ),
      h('p', { class: 'audit-schedule meta' }, e.schedule.message),
      e.warnings.map((w) =>
        h(
          'p',
          { class: 'audit-warning', dataset: { robot: w.robot } },
          FP.status('warn', 'WARN'),
          ' ',
          w.message,
          ' ',
          h('a', { href: w.link }, 'Robot file in Setup'),
        ),
      ),
      open
        ? h(
            'div',
            { class: 'table-wrap', id: tableId },
            h(
              'table',
              { class: 'table audit-table' },
              h(
                'thead',
                null,
                h(
                  'tr',
                  null,
                  h('th', null, h('span', { class: 'sr-only' }, 'Details')),
                  h('th', null, 'MATCH'),
                  h('th', null, 'ROBOT'),
                  GROUPS.map((g) => h('th', null, g.toUpperCase())),
                  h('th', null, h('span', { class: 'sr-only' }, 'Open')),
                ),
              ),
              h('tbody', null, e.rows.flatMap(rowView)),
            ),
          )
        : null,
    );
  }

  function groupsView() {
    const a = ui.audit;
    const outside = h(
      'details',
      { id: 'imports-outside', class: 'imports-group', open: ui.outsideOpen || null },
      h('summary', { class: 'label' }, 'NOT IN ANY MATCH (' + a.not_in_match.length + ')'),
      a.not_in_match.length
        ? h(
            'ul',
            null,
            a.not_in_match.map((f) =>
              h(
                'li',
                { dataset: { name: f.name } },
                h('b', null, f.name),
                ' ',
                h('span', { class: 'meta' }, f.kind),
                ' · ',
                f.message,
                f.command ? [' ', h('code', null, f.command)] : null,
              ),
            ),
          )
        : h('p', { class: 'meta' }, 'Every failed or quarantined file names a match.'),
    );
    outside.addEventListener('toggle', () => {
      ui.outsideOpen = outside.open;
    });
    const sessions = h(
      'details',
      { id: 'imports-sessions', class: 'imports-group', open: ui.sessionsOpen || null },
      h('summary', { class: 'label' }, 'NOT A MATCH (' + a.not_a_match.length + ')'),
      a.not_a_match.length
        ? h(
            'ul',
            null,
            a.not_a_match.map((s) =>
              h(
                'li',
                { dataset: { session: s.session_id } },
                h('b', null, s.start ? FP.when(s.start) + ' (' + s.start.slice(0, 10) + ')' : '—'),
                ' ',
                h('span', { class: 'meta' }, s.robot || 'no robot'),
                ' · ',
                s.files.join(', '),
              ),
            ),
          )
        : h('p', { class: 'meta' }, 'Every session has a match key.'),
    );
    sessions.addEventListener('toggle', () => {
      ui.sessionsOpen = sessions.open;
    });
    return [outside, sessions];
  }

  function renderAudit() {
    const box = document.getElementById('imports-audit');
    if (!box) return;
    if (ui.auditError) {
      FP.fill(
        box,
        h('h2', { class: 'label' }, 'AUDIT'),
        h('p', { class: 'callout' }, ui.auditError),
      );
      return;
    }
    const a = ui.audit;
    FP.fill(
      box,
      h('h2', { class: 'label' }, 'AUDIT'),
      a.events.length
        ? a.events.map(eventView)
        : h('p', { class: 'meta' }, 'No matches for these filters.'),
      groupsView(),
    );
  }

  /* ---------- activity ---------- */
  function toggleImport(id) {
    if (ui.openImports.has(id)) ui.openImports.delete(id);
    else ui.openImports.add(id);
    renderActivity();
    document.querySelector('[data-import="' + CSS.escape(id) + '"] [data-expand-import]')?.focus();
  }

  function importDetail(i) {
    return h(
      'div',
      { class: 'import-detail' },
      h(
        'ul',
        { class: 'import-steps' },
        i.steps.map((s) => {
          const [cls, word] = OUTCOMES[s.outcome] || ['na', String(s.outcome || '—').toUpperCase()];
          return h(
            'li',
            null,
            h('span', { class: 'label' }, s.step.toUpperCase()),
            ' ',
            FP.status(cls, word),
            ' ',
            h('span', { class: 'meta' }, seconds(s.duration_s)),
          );
        }),
      ),
      i.file_results.length
        ? h(
            'ul',
            { class: 'import-files' },
            i.file_results.map((f) =>
              h(
                'li',
                { dataset: { result: f.result } },
                h('b', null, f.name),
                ' ',
                f.pull ? 'pull ' : '',
                f.result,
                f.reason ? ' (' + f.reason + ')' : '',
                f.match
                  ? [
                      ' · ',
                      h(
                        'a',
                        { href: FP.link({ view: 'replay', m: f.match }) },
                        FP.matchLabel(f.match),
                      ),
                    ]
                  : null,
              ),
            ),
          )
        : h('p', { class: 'meta' }, 'No files processed.'),
      i.errors.map((e) => h('p', { class: 'callout' }, e.step + ' failed: ' + e.error)),
    );
  }

  function importView(i) {
    const open = ui.openImports.has(i.id);
    const [cls, word] = OUTCOMES[i.outcome] || ['warn', String(i.outcome).toUpperCase()];
    const f = i.files;
    return h(
      'div',
      { class: 'imports-item', dataset: { import: i.id, outcome: i.outcome } },
      h(
        'button',
        {
          type: 'button',
          class: 'imports-item__head',
          'aria-expanded': String(open),
          dataset: { expandImport: i.id },
          on: { click: () => toggleImport(i.id) },
        },
        h('b', null, FP.when(i.started)),
        ' ',
        TRIGGERS[i.trigger] || i.trigger,
        i.source ? ' · ' + i.source : '',
        ' ',
        FP.status(cls, word),
        ' ',
        h(
          'span',
          { class: 'meta' },
          seconds(i.duration_s),
          ' · ',
          f.ingested + ' ingested, ' + f.failed + ' failed, ' + f.quarantined + ' quarantined',
        ),
      ),
      open ? importDetail(i) : null,
    );
  }

  function renderActivity() {
    const box = document.getElementById('imports-activity');
    if (!box) return;
    const toggle = h(
      'label',
      { class: 'imports-problems', for: 'imports-problems' },
      h('input', {
        type: 'checkbox',
        id: 'imports-problems',
        checked: ui.problems,
        on: {
          change: (event) => {
            ui.problems = event.target.checked;
            ui.imports = [];
            loadActivity(true);
          },
        },
      }),
      ' Problems only',
    );
    let list;
    if (ui.activityError) list = h('p', { class: 'callout' }, ui.activityError);
    else if (!ui.imports.length)
      list = h(
        'p',
        { class: 'meta empty' },
        ui.problems ? 'No imports with problems.' : 'No imports recorded yet',
      );
    else list = ui.imports.map(importView);
    const more =
      ui.imports.length < ui.total
        ? h(
            'button',
            {
              type: 'button',
              class: 'btn btn--sm',
              id: 'imports-more',
              on: { click: () => loadActivity(false) },
            },
            'SHOW ' + Math.min(PAGE, ui.total - ui.imports.length) + ' MORE',
          )
        : null;
    FP.swap(
      box,
      h(
        'section',
        { id: 'imports-activity', class: 'imports-activity', 'aria-label': 'Activity' },
        h(
          'div',
          { class: 'imports-activity__head' },
          h('h2', { class: 'label' }, 'ACTIVITY'),
          toggle,
        ),
        list,
        more,
      ),
    );
  }

  /* ---------- the view ---------- */
  function mount(el, state) {
    ui = {
      el,
      state,
      audit: null,
      auditError: null,
      imports: [],
      total: 0,
      problems: false,
      activityError: null,
      openEvents: null,
      openRows: new Set(state.match ? [state.match] : []),
      openImports: new Set(state.import ? [state.import] : []),
      launch: null,
      bar: null,
      outsideOpen: false,
      sessionsOpen: false,
      scrolledToMatch: false,
    };
    FP.fill(
      el,
      h('div', { id: 'imports-bar' }),
      h(
        'div',
        { class: 'layout' },
        h(
          'div',
          { class: 'main pad imports', id: 'imports' },
          h(
            'section',
            { id: 'imports-audit', class: 'imports-audit', 'aria-label': 'Audit' },
            h('p', { class: 'meta' }, 'Loading the audit…'),
          ),
          h('section', {
            id: 'imports-activity',
            class: 'imports-activity',
            'aria-label': 'Activity',
          }),
        ),
      ),
    );
    FP.launchAvailability().then((a) => {
      if (!ui) return;
      ui.launch = a;
      if (ui.audit) renderAudit();
    });
    loadAudit();
    loadActivity(true).then(findLinked);
  }

  FP.view({
    id: 'imports',
    label: 'Imports',
    needsApi: true,
    mount,
    /* After an import's derive (spec: import-notices, "Views refresh in place"). */
    refresh: (info) => {
      if (!ui) return;
      if (info.derived) loadAudit();
      loadActivity(true);
    },
    unmount: () => {
      ui = null;
    },
  });
})();
