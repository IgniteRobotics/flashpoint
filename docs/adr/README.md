# Architecture Decision Records

These record the rewrite's key decisions (D1–D11 in [05-target-architecture.md §6](../rewrite/05-target-architecture.md#6-key-decisions)). To change a decision, write a new ADR that supersedes the old one. Never edit an Accepted ADR's decision in place.

**Status:** `Proposed` (awaiting team review) → `Accepted` → (`Superseded by NNNN` | `Deprecated`)

**To accept:** open a PR that changes `Status: Proposed` to `Status: Accepted (YYYY-MM-DD)`. The PR review is the decision record.

| # | Decision | Status |
|---|---|---|
| [0001](0001-storage-parquet-lake-duckdb.md) | Storage: Parquet lake + DuckDB | Proposed |
| [0002](0002-transforms-polars.md) | Transform engine: Polars | Proposed |
| [0003](0003-wpilog-reader-robotpy-wpiutil.md) | wpilog reader: robotpy-wpiutil | Proposed |
| [0004](0004-owlet-registry-by-compliancy.md) | owlet: fetched registry chosen by hoot compliancy | Proposed |
| [0005](0005-temperature-source.md) | Temperature source: hoot DeviceTemp (logs are Pro) | Proposed |
| [0006](0006-per-match-ui-static-site.md) | Per-match UI: static site (amended: Replay static export) | Proposed |
| [0007](0007-lifetime-ui-marimo.md) | Lifetime UI: marimo | Superseded by 0013 |
| [0008](0008-deep-dive-link-advantagescope.md) | Deep dive: link to AdvantageScope | Proposed |
| [0009](0009-deploy-pipx-single-container.md) | Deploy: pipx + per-user services (container deferred) | Proposed (amended by 0018) |
| [0010](0010-anomaly-v1-rules-baselines.md) | Anomaly v1: rules + baselines + residuals | Accepted with amendments (P5) |
| [0011](0011-device-identity-ctre-serials.md) | Device identity: CTRE serial numbers | **Accepted** |
| [0012](0012-clock-alignment-shared-payload.md) | Hoot-to-wpilog clock alignment by shared payload | Proposed |
| [0013](0013-views-one-local-app.md) | Views: one local app in the canvas shell | Proposed (amended by 0014, 0015, 0016, 0017, 0020) |
| [0014](0014-guarded-advantagescope-launch.md) | Guarded local AdvantageScope launch | Proposed (amended by 0015) |
| [0015](0015-anomaly-triage-writes.md) | Anomaly triage writes | Proposed (amended by 0017) |
| [0016](0016-live-view-robot-connection.md) | Live view: an outbound robot connection from `serve` | Proposed |
| [0017](0017-config-writes-and-setup-actions.md) | Configuration writes and setup actions | Proposed |
| [0018](0018-install-uv-primary.md) | Install: `uv tool install` primary, pipx the alternative | Proposed |
| [0019](0019-docs-site-toolchain.md) | Docs site: Zensical, versioned with the Zensical mike fork | Proposed |
| [0020](0020-static-history-and-anomalies.md) | Static exports carry History and Anomalies | Proposed |

## Template

```markdown
# NNNN. Title

- Status: Proposed
- Date: YYYY-MM-DD
- Deciders: …
- Refs: docs/rewrite/…, pitfalls #N

## Context
## Decision
## Consequences
## Alternatives considered
```
