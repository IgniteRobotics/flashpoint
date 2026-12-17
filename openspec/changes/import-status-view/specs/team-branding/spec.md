## MODIFIED Requirements

### Requirement: Team display name
A theme configuration SHALL hold an optional team display name and an optional team number for display. The app header SHALL show "FLASHPOINT" with "// robot telemetry" under it, then the name and number (such as "Ignite Robotics · 6829") as text, in every view, and the page title SHALL show them too. On a window too narrow for the whole name, the name SHALL stay visible, clipped with an ellipsis, with the whole name on hover. A name SHALL be at most 40 characters, and longer names SHALL be refused when saved. With neither set, the header SHALL read "// robot telemetry" under "FLASHPOINT" and name no team. When no display number is set, the team number from the acquire configuration SHALL be shown.

#### Scenario: Name and number
- **WHEN** the theme names "Ignite Robotics" and the acquire configuration names team 6829
- **THEN** every view's header shows "Ignite Robotics · 6829", and the page title contains it

#### Scenario: No name
- **WHEN** no theme configuration exists and no team is set
- **THEN** the header reads "// robot telemetry" under "FLASHPOINT", and names no team

#### Scenario: Markup in the name
- **WHEN** the display name is `<b>Team</b>`
- **THEN** the header shows the literal text `<b>Team</b>`

#### Scenario: Laptop-width window
- **WHEN** the theme names "Ignite Robotics", the acquire configuration names team 6829, and the window is 1280 px wide
- **THEN** every view's header shows the start of "Ignite Robotics · 6829", clipped with an ellipsis if it doesn't fit, with the whole name on hover
