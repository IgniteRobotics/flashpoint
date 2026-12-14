## MODIFIED Requirements

### Requirement: Filters run as queries
In served mode, filters SHALL be applied in the query that reads the lake:
- range: a season, or all time;
- robot, event, and match type;
- phase;
- subsystem, slot, and unit.

In served mode, the app SHALL NOT load the full feature or usage table into the browser or into memory and filter it afterwards. A refreshed view SHALL return in under 2 seconds on the reference laptop for a full season of gold.

In static mode there is no query service. History SHALL apply the same filters, in the browser, to the rows the export wrote. It SHALL give the same result as served mode for the same lake and filters, under "Static History and Anomalies" in match reports. A refreshed static view SHALL return in under 2 seconds on the reference laptop for a static export of a full season.

#### Scenario: Event filter reads less
- **WHEN** the user filters to one event in served mode
- **THEN** the issued query contains the event predicate, and the rows returned equal the rows for that event only

#### Scenario: Season-scale refresh
- **WHEN** a synthetic gold table of one season (60 matches × 3 phases × 23 slots) is filtered by subsystem in served mode
- **THEN** the view refreshes in under 2 seconds

#### Scenario: Static season-scale refresh
- **WHEN** a static export of the same synthetic season is opened from disk and filtered by subsystem
- **THEN** the view refreshes in under 2 seconds, and shows the same rows as served mode
