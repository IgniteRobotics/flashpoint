/* ==========================================================================
   Live CAN: which CTRE device dropped out, rebooted or faulted while the pit
   crew shake-tests (disabled) or drive-tests (enabled) the robot, and whether
   it was one device or the whole bus (spec: live-can-health, ADR-0016).

   The server does the detecting; this view only renders its server-sent
   events: snapshots (connection, buses, devices) and events. Each bus has its
   own event log, beside its cards (live-can-bus-logs). Marks and the event
   logs live in this page only: a reload drops them, other viewers never see
   them. Served mode only.
   URL: #view=live
   ========================================================================== */
(() => {
  'use strict';
  const FP = window.FP;
  const { h } = FP;

  const STREAM = 'api/live/can/stream';
  // The guide's address comes from the server (FP.docLink); without one it is named by title.
  const GUIDE = [
    'live-can-publisher',
    'Live CAN health guide, \u201cAdding it to robot code\u201d',
  ];
  const MAX_LOG = 500; // per bus
  const EMPTY_LOG = 'No events on this bus yet.';
  const MAX_MARK = 60;
  // Device states, worst first, with the status language the rest of the app uses. A lone
  // dropout is a warning; repeated dropouts (an episode) are a fault (live-can-dropout-episodes).
  const STATES = {
    disconnected: ['fault', 'DISCONNECTED'],
    sustained: ['fault', 'SUSTAINED'],
    intermittent: ['fault', 'INTERMITTENT'],
    dropped: ['warn', 'DROPPED'],
    rebooted: ['fault', 'REBOOTED'],
    faulted: ['warn', 'FAULTED'],
    missing: ['retired', 'MISSING'],
    unmapped: ['retired', 'UNMAPPED'],
    ok: ['ok', 'OK'],
  };
  // A bus's pill: its open episode, else a bus-wide dropout in the last 5 seconds.
  const BUS_PILLS = {
    sustained: ['fault', 'BUS SUSTAINED'],
    intermittent: ['fault', 'BUS INTERMITTENT'],
    dropped: ['fault', 'BUS DROPPED'],
  };
  // The first word of each event line.
  const VERBS = {
    dropout: 'DROPOUT',
    'bus-dropout': 'BUS DROP',
    reboot: 'REBOOT',
    fault: 'FAULT',
    disconnected: 'LOST',
    reconnected: 'BACK',
    'bus-errors': 'BUS ERR',
    restart: 'RESTART',
    'episode-start': 'EPISODE',
    'episode-escalate': 'NOW SUSTAINED',
    'episode-end': 'EPISODE END',
  };
  const CONNECTION = {
    closed: 'NOT CONNECTED',
    connecting: 'CONNECTING',
    connected: 'CONNECTED',
  };
  const BUS_COUNTS = [
    ['BusOffCount', 'bus off'],
    ['TxFullCount', 'tx full'],
    ['ReceiveErrorCount', 'rx errors'],
    ['TransmitErrorCount', 'tx errors'],
  ];

  let ui = null;

  /* ---------- formatting ---------- */
  const clock = (epoch) => {
    const d = new Date(epoch * 1000);
    const pad = (n, w = 2) => String(n).padStart(w, '0');
    return (
      pad(d.getHours()) +
      ':' +
      pad(d.getMinutes()) +
      ':' +
      pad(d.getSeconds()) +
      '.' +
      pad(d.getMilliseconds(), 3)
    );
  };
  const pct = (value) => (value == null ? '—' : Math.round(value * 100) + '%');
  const volts = (value) => (value == null ? '—' : FP.fmt(value, 2) + ' V');
  const ms = (value) => (value == null ? '—' : FP.fmt(value, 0) + ' ms');
  const ago = (seconds) => {
    if (seconds == null) return '—';
    if (seconds < 60) return Math.round(seconds) + ' s ago';
    if (seconds < 3600) return Math.round(seconds / 60) + ' min ago';
    return Math.round(seconds / 3600) + ' h ago';
  };
  const who = (e) => (e.slot ? e.slot + ' (' + e.device + ')' : e.device);
  // An episode belongs to a device, or to a whole bus (bus-wide dropouts).
  const whose = (e) => (e.device ? who(e) + ' on ' + e.bus : 'bus ' + e.bus);
  const episodeFacts = (e) =>
    [
      e.dropout_updates + ' dropout updates',
      pct(e.share) + ' dropped',
      e.max_age_ms != null ? ms(e.max_age_ms) : null,
    ].filter(Boolean);

  function describe(e) {
    const verb = VERBS[e.kind] || String(e.kind).toUpperCase();
    switch (e.kind) {
      case 'dropout':
        return [
          verb,
          who(e) + ' on ' + e.bus,
          '×' + e.count + (e.max_age_ms != null ? ' · ' + ms(e.max_age_ms) : ''),
        ];
      case 'bus-dropout':
        return [
          verb,
          e.bus + ': ' + e.devices.join(', '),
          e.devices.length + ' devices' + (e.max_age_ms != null ? ' · ' + ms(e.max_age_ms) : ''),
        ];
      case 'episode-start':
        return [verb, whose(e), [String(e.level).toUpperCase(), ...episodeFacts(e)].join(' · ')];
      case 'episode-escalate':
        return [verb, whose(e), episodeFacts(e).join(' · ')];
      case 'episode-end':
        return [
          verb,
          whose(e),
          [e.level, FP.fmt(e.duration_s, 1) + ' s', ...episodeFacts(e)].join(' · '),
        ];
      case 'reboot':
        return [verb, who(e) + ' on ' + e.bus, '×' + e.count];
      case 'fault':
        return [verb, who(e) + ' on ' + e.bus, e.fault];
      case 'disconnected':
        return [verb, who(e) + ' on ' + e.bus, 'not heard'];
      case 'reconnected':
        return [verb, who(e) + ' on ' + e.bus, 'heard again'];
      case 'bus-errors':
        return [
          verb,
          e.bus,
          Object.entries(e.counts || {})
            .map(([k, v]) => '+' + v + ' ' + (BUS_COUNTS.find(([n]) => n === k) || [k, k])[1])
            .join(', '),
        ];
      case 'restart':
        return [verb, 'robot code restarted', 'totals start again'];
      default:
        return [verb, e.bus || '', ''];
    }
  }

  /* ---------- mount ---------- */
  function mount(el) {
    const mine = {
      el,
      source: null,
      mark: '',
      // Per bus: its log element and events, and its panel. Both outlive snapshots, so a log
      // keeps its lines, scroll position and focus while the cards re-render (design D-b).
      logs: new Map(),
      panels: new Map(),
      snapshot: null,
      seq: 0,
    };
    ui = mine;
    FP.docs().then(() => {
      if (ui !== mine) return;
      renderExperimental();
      if (mine.snapshot) render();
    });
    const markInput = h('input', {
      class: 'input',
      id: 'live-mark-input',
      type: 'text',
      maxlength: String(MAX_MARK),
      placeholder: 'now wiggling: FL module',
      'aria-label': 'Mark',
      autocomplete: 'off',
      on: {
        keydown: (ev) => {
          if (ev.key === 'Enter') {
            ev.preventDefault();
            setMark(markInput.value);
          }
        },
      },
    });
    const band = h(
      'section',
      { class: 'band', 'aria-label': 'Live CAN' },
      h(
        'div',
        { class: 'group' },
        h('span', { class: 'group__label' }, 'LIVE CAN'),
        h('span', { class: 'badge badge--beta', id: 'live-experimental-tag' }, 'EXPERIMENTAL'),
        h('span', { class: 'pill', id: 'live-connection', role: 'status' }, 'CONNECTING'),
        h('span', { class: 'pill', id: 'live-enabled' }, '—'),
      ),
      h('span', { class: 'meta', id: 'live-robot' }),
      h('div', { class: 'band__spacer' }),
      h(
        'div',
        { class: 'group', role: 'group', 'aria-label': 'Mark' },
        h('label', { class: 'group__label', htmlFor: 'live-mark-input' }, 'MARK'),
        markInput,
        h(
          'button',
          {
            type: 'button',
            class: 'btn btn--sm',
            id: 'live-mark-set',
            on: { click: () => setMark(markInput.value) },
          },
          'SET',
        ),
        h(
          'button',
          {
            type: 'button',
            class: 'btn btn--sm btn--ghost',
            id: 'live-mark-clear',
            on: {
              click: () => {
                markInput.value = '';
                setMark('');
              },
            },
          },
          'CLEAR',
        ),
        h('span', { class: 'meta', id: 'live-mark-current', 'aria-live': 'polite' }),
      ),
      // Shown in every state, connected or not, beside any message below (public-release).
      h('p', { class: 'meta live-experimental', id: 'live-experimental-note' }),
    );
    FP.fill(
      el,
      band,
      h('div', { class: 'pad', id: 'live-message', 'aria-live': 'polite' }),
      h('div', { class: 'pad', id: 'live-buses' }),
    );
    renderMark();
    renderExperimental();
    const source = new EventSource(STREAM);
    mine.source = source;
    source.addEventListener('snapshot', (ev) => {
      if (ui === mine) {
        mine.snapshot = JSON.parse(ev.data);
        render();
      }
    });
    source.addEventListener('event', (ev) => {
      if (ui === mine) addEvent(JSON.parse(ev.data));
    });
    source.addEventListener('error', () => {
      if (ui === mine && source.readyState !== EventSource.OPEN) showConnection('connecting');
    });
  }

  function unmount() {
    if (ui?.source) ui.source.close();
    ui = null;
  }

  /* ---------- experimental label: until the pit check on a real robot passes ---------- */
  function renderExperimental() {
    const note = document.getElementById('live-experimental-note');
    if (!note) return;
    FP.fill(
      note,
      'Needs robot code that publishes CAN health, and can report false dropouts on fast buses. ',
      FP.docLink('live-can-health', 'Live CAN health guide', { id: 'live-experimental-guide' }),
    );
  }

  /* ---------- marks ---------- */
  function setMark(text) {
    ui.mark = String(text || '')
      .trim()
      .slice(0, MAX_MARK);
    renderMark();
  }
  function renderMark() {
    const current = document.getElementById('live-mark-current');
    if (current) current.textContent = ui.mark ? 'marking: ' + ui.mark : 'no mark';
  }

  /* ---------- events: one log per bus (design D-b to D-d) ---------- */
  // A bus's log, made the first time the bus shows up in a snapshot or an event. Found by its
  // attribute, not an id: bus names come from robot code.
  function logFor(bus) {
    let log = ui.logs.get(bus);
    if (!log) {
      const el = h(
        'div',
        {
          class: 'log live-bus__log',
          role: 'log',
          tabIndex: 0,
          'aria-label': bus + ' events, newest first',
          'aria-live': 'polite',
          dataset: { busLog: bus },
        },
        h('p', { class: 'muted live-bus__empty' }, EMPTY_LOG),
      );
      log = { el, events: [] };
      ui.logs.set(bus, log);
    }
    return log;
  }

  // An event goes to its bus's log; a robot code restart has no bus, so it goes to every log.
  function addEvent(e) {
    ui.seq += 1;
    const entry = { ...e, mark: ui.mark, n: ui.seq };
    const logs = e.bus ? [logFor(e.bus)] : [...ui.logs.values()];
    for (const log of logs) {
      log.events.unshift(entry);
      if (log.events.length > MAX_LOG) log.events.length = MAX_LOG;
      log.el.querySelector('.live-bus__empty')?.remove();
      log.el.insertBefore(eventLine(entry), log.el.firstChild);
      while (log.el.childElementCount > MAX_LOG) log.el.removeChild(log.el.lastChild);
    }
  }

  function eventLine(e) {
    const [verb, obj, result] = describe(e);
    const enabled = e.enabled === true ? 'ENABLED' : e.enabled === false ? 'DISABLED' : '?';
    const bad = e.kind !== 'reconnected' && e.kind !== 'episode-end';
    return h(
      'div',
      {
        class: 'live-event',
        dataset: { event: e.kind, device: e.device || '', slot: e.slot || '', bus: e.bus || '' },
      },
      h(
        'div',
        { class: 'live-event__head' },
        h('span', { class: 'log__n' }, clock(e.at)),
        h(
          'span',
          {
            class: 'live-event__tag' + (e.enabled ? ' hot' : ''),
            dataset: { enabled: String(e.enabled) },
          },
          enabled,
        ),
        h('span', { class: 'live-event__verb' + (bad ? ' hot' : '') }, verb),
        e.mark ? h('span', { class: 'chip', dataset: { mark: e.mark } }, e.mark) : null,
      ),
      h(
        'div',
        { class: 'live-event__body' },
        h('span', { class: 'log__obj' }, obj),
        h('span', { class: 'log__res' }, result),
      ),
    );
  }

  /* ---------- snapshot ---------- */
  function showConnection(connection, status) {
    const pill = document.getElementById('live-connection');
    if (!pill) return;
    let text = CONNECTION[connection] || String(connection).toUpperCase();
    if (connection === 'connected' && status === 'not-publishing') text = 'NOT PUBLISHING';
    if (connection === 'connected' && status === 'unsupported') text = 'UNSUPPORTED VERSION';
    if (connection === 'connected' && status === 'waiting') text = 'WAITING FOR DATA';
    pill.textContent = text;
    pill.dataset.connection = connection;
    pill.dataset.status = status || '';
  }

  function render() {
    const s = ui.snapshot;
    showConnection(s.connection, s.status);
    const enabled = document.getElementById('live-enabled');
    enabled.textContent = s.enabled === true ? 'ENABLED' : s.enabled === false ? 'DISABLED' : '—';
    enabled.dataset.enabled = String(s.enabled);
    enabled.classList.toggle('pill--rec', s.enabled === true);
    const robot = document.getElementById('live-robot');
    robot.textContent = [
      s.robot_host
        ? 'robot ' + s.robot_host
        : s.hosts?.length
          ? 'trying ' + s.hosts.join(', ')
          : '',
      s.project ? 'project ' + s.project : '',
      s.robot ? 'config ' + s.robot : '',
    ]
      .filter(Boolean)
      .join(' · ');
    const box = document.getElementById('live-message');
    const said = message(s);
    FP.fill(box, said);
    box.hidden = !box.childElementCount;
    renderBuses(s.status === 'ok' ? s.buses : []);
  }

  // Each bus keeps one panel holding its log. A snapshot replaces the panel's other parts and
  // leaves the log where it is: moving a node in the DOM drops its focus and scroll position.
  function renderBuses(buses) {
    const box = document.getElementById('live-buses');
    const wanted = buses.map((bus) => {
      const log = logFor(bus.name);
      let panel = ui.panels.get(bus.name);
      if (!panel) {
        panel = h(
          'section',
          { class: 'live-bus mb-3', dataset: { bus: bus.name }, 'aria-label': 'Bus ' + bus.name },
          log.el,
        );
        ui.panels.set(bus.name, panel);
      }
      for (const part of [...panel.children]) if (part !== log.el) part.remove();
      for (const part of busParts(bus)) if (part) panel.insertBefore(part, log.el);
      return panel;
    });
    // Only panels out of place move: a new bus, or one that stopped or started reporting.
    for (const extra of [...box.children]) if (!wanted.includes(extra)) extra.remove();
    wanted.forEach((panel, i) => {
      if (box.children[i] !== panel) box.insertBefore(panel, box.children[i] || null);
    });
  }

  function message(s) {
    if (s.connection !== 'connected' && s.hosts && s.hosts.length === 0) {
      return h(
        'div',
        { class: 'callout', id: 'live-no-host' },
        'No robot address. Run ',
        h('code', { class: 'code' }, 'flashpoint init --team <number>'),
        ', or start the server with ',
        h('code', { class: 'code' }, 'flashpoint serve --robot-host <address>'),
        '.',
      );
    }
    if (s.connection === 'connecting' || s.connection === 'closed') {
      return h(
        'p',
        { class: 'muted', id: 'live-connecting' },
        'Looking for the robot. Turn it on and join its network; this keeps trying.',
      );
    }
    if (s.status === 'not-publishing') {
      return h(
        'div',
        { class: 'callout', id: 'live-not-publishing' },
        'The robot is connected, but its code is not publishing live CAN health under ',
        h('code', { class: 'code' }, '/Flashpoint/Live/CANHealth/'),
        '. ',
        'To add it to robot code, see the ',
        FP.docLink(GUIDE[0], GUIDE[1], { id: 'live-guide' }),
        '.',
      );
    }
    if (s.status === 'unsupported') {
      return h(
        'div',
        { class: 'callout', id: 'live-unsupported' },
        'The robot publishes live CAN health version ' +
          s.version +
          '; this Flashpoint supports version ' +
          s.supported_version +
          '. ',
        'Update Flashpoint or the robot code so they match.',
      );
    }
    const notes = [];
    if (s.project && s.project_found === false) {
      notes.push(
        h(
          'div',
          { class: 'callout callout--quiet', id: 'live-unknown-project' },
          'No robot configuration has project ' +
            s.project +
            ', so every device shows unmapped. Add or fix a robot file in Setup.',
        ),
      );
    }
    if (s.notes && Object.keys(s.notes).length) {
      notes.push(
        h(
          'p',
          { class: 'muted' },
          'Ignored: ' +
            Object.entries(s.notes)
              .map(([k, v]) => k + ' (' + v + ')')
              .join(', '),
        ),
      );
    }
    return notes;
  }

  // A bus panel's parts other than its log: heading, counts, notes, device cards.
  function busParts(bus) {
    const devices = bus.devices
      .slice()
      .sort(
        (a, b) =>
          (a.slot == null) - (b.slot == null) ||
          String(a.slot || a.name).localeCompare(String(b.slot || b.name)),
      );
    const counts = BUS_COUNTS.map(([key, label]) =>
      h(
        'div',
        { class: 'fact' },
        h('div', { class: 'fact__k' }, label),
        h(
          'div',
          { class: 'fact__v', dataset: { count: key } },
          bus.counts[key] == null ? '—' : String(bus.counts[key]),
        ),
      ),
    );
    return [
      h(
        'div',
        { class: 'title-row live-bus__head' },
        h('h2', { class: 'h-section' }, bus.name),
        busPill(bus),
        h(
          'span',
          { class: 'meta' },
          bus.devices.length +
            ' reporting' +
            (bus.missing.length ? ' · ' + bus.missing.length + ' missing' : ''),
        ),
      ),
      h(
        'div',
        { class: 'facts mb-3 live-bus__facts' },
        h(
          'div',
          { class: 'fact' },
          h('div', { class: 'fact__k' }, 'utilisation'),
          h('div', { class: 'fact__v', dataset: { utilization: '' } }, pct(bus.utilization)),
        ),
        counts,
        h(
          'div',
          { class: 'fact' },
          h('div', { class: 'fact__k' }, 'bus-wide drops'),
          h('div', { class: 'fact__v', dataset: { busDrops: '' } }, String(bus.bus_dropouts)),
        ),
        h(
          'div',
          { class: 'fact', title: 'Share of the last few seconds the bus was silent' },
          h('div', { class: 'fact__k' }, 'dropped now'),
          h('div', { class: 'fact__v', dataset: { busShare: '' } }, pct(bus.share_window)),
        ),
      ),
      Object.keys(bus.notes || {}).length
        ? h(
            'p',
            { class: 'muted live-bus__notes' },
            'Ignored: ' +
              Object.entries(bus.notes)
                .map(([k, v]) => k + ' (' + v + ')')
                .join(', '),
          )
        : null,
      h(
        'div',
        { class: 'mechs live-bus__mechs' },
        devices.map(deviceCard),
        bus.missing.map(missingCard),
      ),
    ];
  }

  function busPill(bus) {
    const pill = BUS_PILLS[bus.episode] || (bus.dropped ? BUS_PILLS.dropped : null);
    if (!pill) return null;
    const tag = FP.status(...pill);
    tag.dataset.busPill = bus.episode || 'dropped';
    return tag;
  }

  function deviceCard(d) {
    const [level, word] = STATES[d.state] || STATES.ok;
    const notes = Object.entries(d.notes || {});
    // Cards never move: re-sorting during a shake test would move the card being watched.
    return h(
      'div',
      {
        class: 'mech' + (d.episode ? ' mech--episode' : ''),
        dataset: { device: d.name, slot: d.slot || '', state: d.state },
        'data-dropped-since': d.dropped_since_connect,
      },
      h(
        'div',
        { class: 'mech__top' },
        h('span', { class: 'mech__name' }, d.slot || 'unmapped'),
        FP.status(level, word),
      ),
      h(
        'div',
        { class: 'mech__top' },
        h('span', { class: 'meta' }, d.role || ''),
        h('span', { class: 'mech__can' }, d.name),
      ),
      h(
        'div',
        { class: 'mech__nums' },
        h(
          'span',
          null,
          h(
            'b',
            { class: d.dropped_since_connect ? 'hot' : null, dataset: { total: 'dropouts' } },
            String(d.dropouts),
          ),
          ' drops',
        ),
        h('span', null, h('b', { dataset: { total: 'resets' } }, String(d.resets)), ' resets'),
        h('span', { dataset: { supply: '' } }, volts(d.min_supply_v)),
      ),
      h(
        'div',
        { class: 'mech__stats' },
        h(
          'span',
          { dataset: { stat: 'share-window' }, title: 'Share of the last few seconds dropped' },
          'now ' + pct(d.share_window),
        ),
        h(
          'span',
          { dataset: { stat: 'share-total' }, title: 'Share of time dropped since connecting' },
          'since connect ' + pct(d.share_total),
        ),
        h(
          'span',
          { dataset: { stat: 'worst-age' }, title: 'Oldest signal age in a dropout' },
          'worst ' + ms(d.worst_age_ms),
        ),
        h('span', { dataset: { stat: 'last-dropout' } }, 'last ' + ago(d.last_dropout_s)),
      ),
      d.faults?.length ? h('div', { class: 'small hot' }, d.faults.join(', ')) : null,
      notes.length
        ? h(
            'div',
            { class: 'small hot', dataset: { notes: notes.map(([k]) => k).join(' ') } },
            'Ignored ' + notes.map(([k, v]) => k + ': ' + v).join('; '),
          )
        : null,
    );
  }

  function missingCard(m) {
    const [level, word] = STATES.missing;
    return h(
      'div',
      {
        class: 'mech',
        dataset: { device: m.model + '-' + m.can_id, slot: m.id, state: 'missing' },
      },
      h(
        'div',
        { class: 'mech__top' },
        h('span', { class: 'mech__name' }, m.id),
        FP.status(level, word),
      ),
      h(
        'div',
        { class: 'mech__top' },
        h('span', { class: 'meta' }, m.role),
        h('span', { class: 'mech__can' }, m.model + '-' + m.can_id),
      ),
      h('div', { class: 'mech__nums' }, 'configured, not reported'),
    );
  }

  FP.view({ id: 'live', label: 'Live CAN', needsApi: true, mount, unmount });
})();
