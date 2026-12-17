# 0020. Static exports carry History and Anomalies

- Status: Proposed
- Date: 2026-12-14
- Amends: [0013](0013-views-one-local-app.md) ("the static export carries Replay only and hides History"), D7
- Refs: change `docs-refresh-full-demo` (design D1–D4); issue #164

## Context
ADR-0013 made History served-only: it queries the lake through DuckDB, so a static export carried Replay alone. The hosted demo and a USB-stick export therefore never showed History or Anomalies, the views that make a lake worth keeping. A static export opens from `file://`, where `fetch` is blocked, so its data has to arrive as scripts, and nothing runs DuckDB.

## Decision
`flashpoint report --static` also writes `data/history.js` and `data/anomalies.js`, a snapshot of the lake when the export ran:
- `history.js`: the rows History's queries read (gold match features, CAN health and usage, each joined to its match time and event), column-wise with dictionary-coded strings; plus the answers that take no filter, computed by the served queries themselves (filter values, each unit's detail and its totals per season and robot, each match's raw logs);
- `anomalies.js`: every anomaly with its triage state, each one's detail and evidence, and the detection summary.

`web/static/static-api.js` answers `FP.api` in static mode from those rows, with the same filters, aggregation, health and competition boundaries as `web/api.py` and `views/queries.py`. The views keep one code path. In static mode they offer no triage, no AdvantageScope launch and no windowed detail, and their headers say "snapshot · <export date>". Setup and Live CAN stay served-only.

Python and JavaScript now compute the same answers, so a Chromium parity test holds them together: it serves and exports the same lakes (the corpus Q7 + E10 lake and two synthetic ones) and compares a fixed matrix of calls, floats to 3 significant figures. Its metric list comes from the server's catalogue, so a metric added in Python alone fails it.

## Consequences
- The hosted demo and USB exports show all three read-only views; served History is unchanged.
- History's "Filters run as queries" now applies to served mode; static mode filters the exported rows in the browser (a season is about 4,100 rows and under 1 MB).
- A static export now carries triage notes and the anomaly list. The people who would open the stick already see them on a shared serve; the USB-stick how-to says so.
- Two implementations to keep in step; the parity test is what makes that safe. Endpoints outside History and Anomalies are not answered in static mode.
- Budgets: the History and Anomalies data for the synthetic season is at most 5 MB, and writing it takes at most 5 s and 1 GB.

## Alternatives considered
- **Pre-render every API response for each reachable filter combination:** the combinations multiply (filter values × metric × grouping × unit); a small lake already passes the demo's 15 MB budget.
- **DuckDB-WASM in the page:** its bundle alone is over the 15 MB budget, and it adds a large vendored binary to a front end ADR-0013 keeps small.
- **Static History with only the "all" filter:** filters are most of what History does.
