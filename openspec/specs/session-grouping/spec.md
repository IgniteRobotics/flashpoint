# session-grouping Specification

## Purpose
Group the logs one robot produced during one power-on (a wpilog plus one hoot per CAN bus) and place every sample on a single clock. Without this, signals from different files cannot be compared.

## Requirements

### Requirement: Session grouping
A session SHALL be one wpilog plus every hoot group that overlaps it in wall-clock time from the same robot. A hoot group is the set of hoots, one per bus, started together (same filename timestamp). A file SHALL belong to at most one session. Hoots that overlap no wpilog SHALL form a hoot-only session.

#### Scenario: Qualification match session
- **WHEN** corpus `2026-gacmp-q7` is grouped
- **THEN** one session contains its wpilog, CANivore hoot, and rio hoot

#### Scenario: Hoot logger restart after the wpilog ended
- **WHEN** corpus `2026-gacmp-e10` is grouped (its wpilog ends at 19:28:10 UTC, and its second hoot group starts at 19:29:15)
- **THEN** the wpilog and the first hoot group form one session, and the second hoot group forms a hoot-only session with the same match key from its filename

#### Scenario: Restart within the wpilog
- **WHEN** a second hoot group starts while the wpilog is still recording
- **THEN** both hoot groups join the wpilog's session, each with its own clock offset

### Requirement: Clock alignment with confidence
Each hoot in a session SHALL get an offset onto the wpilog clock, with a method and a confidence:
1. **`payload-match` (high):** identical payloads of a signal logged to both files (for example the drivetrain pose). Spread must be under 5 ms.
2. **`enable-edges` (low):** matching robot-enable transitions. Accepted only with at least 2 paired edges, a spread under 1 s, and agreement with the wall-clock estimate within 10 s.
3. **`wall-clock` (very low):** filename and anchor times.

The method, offset, spread, and number of matched points SHALL be recorded.

#### Scenario: High-confidence alignment
- **WHEN** corpus `2026-gacmp-q7` is aligned
- **THEN** both hoots align by `payload-match`, the offset is about 19.56 s, and the spread is under 5 ms

#### Scenario: No shared payload
- **WHEN** a session's hoot shares no payload signal with its wpilog
- **THEN** alignment falls back to `enable-edges` and is recorded as low confidence

#### Scenario: Buses share a clock
- **WHEN** a session's rio and CANivore hoots are aligned
- **THEN** their offsets differ by less than 1 ms

### Requirement: Hoot-only sessions are reported
A hoot-only session (see "Session grouping") has no wpilog to align its hoots to, so its motors get no history: no aligned samples, usage or match features. Flashpoint SHALL say so where a team will see it, and SHALL NOT change any exit code for it.
- **Derive:** when a derive run processes hoot-only sessions, it SHALL print one warning giving how many, up to three of their match keys or start times, that their motors get no history, and that motor history needs the robot to write a wpilog (WPILib data logging). Ingest runs derive, so the warning SHALL appear in ingest's output. A re-run that derives nothing new SHALL NOT repeat it.
- **Setup checks:** a hoot-only check SHALL look at the latest season that has sessions with hoots. It SHALL be a warning when every session with hoots in that season is hoot-only, naming the season and that the robot needs to write a wpilog. When only some are, it SHALL be ok and give their count. With no hoot-only session it SHALL be ok.

A hoot file that was quarantined forms no session and SHALL NOT be counted.

#### Scenario: Hoot logger restart
- **WHEN** every corpus `2026-gacmp-e10` file is ingested into an empty lake
- **THEN** the ingest output carries one warning naming 1 session with hoots but no wpilog and its match key `2026gacmp_e10`, ingest exits 0, and the hoot-only check is ok with a count of 1

#### Scenario: Hoots only
- **WHEN** only corpus `2025-gacmp-q19` (hoots, no wpilog) is ingested into an empty lake
- **THEN** the ingest output warns that 1 session has hoots but no wpilog, and the hoot-only check is a warning naming season 2025 and WPILib data logging

#### Scenario: Re-run with nothing new
- **WHEN** `flashpoint derive` runs again on the lake from "Hoots only" with nothing changed
- **THEN** it prints no hoot-only warning

#### Scenario: Quarantined hoot
- **WHEN** corpus `2026-gadal-q11-empty` (a zero-byte hoot) is ingested into an empty lake
- **THEN** the file is quarantined, no hoot-only warning is printed, and the hoot-only check is ok with nothing to report
