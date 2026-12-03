## 1. Tests first

- [x] 1.1 Add robot-config tests for "Window declared" and "Bad window" (zero, negative, string); verify they fail before 2.1
- [x] 1.2 Add can-health tests for "Jitter under the bus window", "Gap over the bus window" and "Slow device on a windowed bus", plus a trailing gap under the window, and "Short whole-bus stall on a windowed bus" (added 2026-12-02); verify they fail before 2.2
- [x] 1.3 Add live detector tests for "Jitter under the bus window", "Dropout over the bus window", "Bus without a window", a missing `MaxAgeMs` (kept), "Short silences make a long one bus-wide" and "Whole-bus jitter under the window" (bus-wide first, then the window; changed 2026-12-02, design "Bus-wide first"); verify they fail before 2.3

## 2. Implementation

- [x] 2.1 Add `dropout_window_ms` (optional float > 0) to `Bus` in `semantics/robot_config.py`, plus a lookup from robot-code bus name and from hoot bus; set DriveTrain to 35 ms in `config/robots/2026-comp.toml`; verify 1.1 passes and the "Valid 2026 configuration" test still passes
- [x] 2.2 Apply the window in `semantics/can_health.py`'s gap rule (interval and trailing gaps) per hoot bus, after the bus-wide check; verify 1.2 and the existing can-health tests pass, and the Q7 budget test stays under 3 s
- [x] 2.3 Pass the window through `live/slots.py` to `live/detector.py`, and filter dropout rises after the bus-wide check (a bus-wide group is recorded only when one of its rises reaches the window); verify 1.3 and the existing live tests pass

## 3. Docs and wrap-up

- [x] 3.1 Document `dropout_window_ms` in the robot-file section of the user guide and in `live-can-health.md` (what it hides, live on `serve` restart, gold on re-derive); verify `pytest tests/test_docs.py` passes
- [x] 3.2 Run the full suite (`PYENV_VERSION=flashpoint poetry run pytest`, `-m browser`), `ruff check .`, `mypy`, and `openspec validate can-dropout-window --strict`; verify all pass
- [x] 3.4 After this PR merges into `development`, replace the `samples-v1` release asset with the rebuilt bundle (it packs `config/robots/2026-comp.toml`, so the window changed it): `python tools/build-sample-bundle.py --out flashpoint-sample-1.zip`, check its sha256 is `e6e623a225c24f841279e858b6ab97e6119bbf647a3e70819d510948e1bfdd5a` (the quickstart's new pin), then `gh release upload samples-v1 flashpoint-sample-1.zip --clobber`; verify `gh release view samples-v1 --json assets` shows that digest. Decided 2026-12-02 (Josh): republish rather than freeze the bundle's robot file. Until a docs deploy, published docs still pin the old checksum
  Done 2026-12-02: `samples-v1` `flashpoint-sample-1.zip` replaced; `gh release view samples-v1 --json assets` shows sha256 `e6e623a2…dfdd5a` (rechecked 2026-12-03).
- [ ] 3.3 [HUMAN] With Robot-2026 counting at the plain 2.5× rule, repeat the disabled, untouched minute on the robot with DriveTrain at 35 ms and check LIVE CAN stays quiet; then re-derive one session and check Replay's DriveTrain gaps agree. Record on #66
  Open at archive (2026-12-03): tracked on #13, "At the robot".
