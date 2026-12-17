## MODIFIED Requirements

### Requirement: The required check covers every blocking job
The single required check SHALL pass only when, for a change that touches code, the Python lint, type, and unit job, the golden-corpus job, the browser job, and the clean-install job on Linux, macOS, and Windows all passed. A docs-only change SHALL still pass after only the docs job. The Windows unit job and the perf job SHALL stay outside the required check. The perf job SHALL run on every pull request and every push to the integration branch that touches code, so a missed budget shows on the pull request that caused it; a failed perf job SHALL NOT fail the pull request.

#### Scenario: Browser failure blocks
- **WHEN** a code change passes every job except the browser job
- **THEN** the required check fails

#### Scenario: Clean-install failure blocks
- **WHEN** a code change passes every job except the clean install on one operating system
- **THEN** the required check fails

#### Scenario: Docs-only change
- **WHEN** a change touches only documentation
- **THEN** the code jobs are skipped and the required check passes once the docs job passes

#### Scenario: Perf runs on a code pull request
- **WHEN** a pull request changes a file under `src/`
- **THEN** the perf job runs on that pull request and its result shows on it

#### Scenario: Missed budget doesn't block
- **WHEN** a code pull request passes every blocking job and the perf job fails a budget
- **THEN** the required check passes

#### Scenario: Docs-only pull request skips perf
- **WHEN** a pull request touches only documentation
- **THEN** the perf job is skipped
