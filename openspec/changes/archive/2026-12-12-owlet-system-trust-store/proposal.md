## Why

On some computers the first hoot import can't download owlet, because Python can't verify CTRE's HTTPS certificate (#160). The owlet download uses plain `urllib`, which trusts only the CA bundle that the interpreter's OpenSSL was built with. MacPorts Python has none unless the `curl-ca-bundle` port is installed. The python.org installer on macOS has none until the user runs "Install Certificates.command". Neither reads the macOS Keychain. `pipx install flashpoint` still succeeds on those machines because pip handles certificates itself, so the failure shows up later, as `owlet-download-failed` with a raw `CERTIFICATE_VERIFY_FAILED` error and no advice. Seen 2026-12-12 on a second Mac running MacPorts Python 3.13. Outside teams, mostly students on python.org Python, will hit it on their first hoot.

Roadmap phase: follow-up to P1 (Core readers & lake), `docs/rewrite/06-roadmap.md` § P1 "owlet registry". Milestone M3 of the MVP release (#68). It continues pitfall #5 (owlet must work on macOS and Linux, not just Windows); no pitfall covers TLS trust.

## What Changes

- The owlet download verifies CTRE's certificate against the operating system's trust store: the Keychain on macOS, the certificate store on Windows, and OpenSSL's default paths on Linux (unchanged there). This adds the `truststore` package (MIT, Python ≥ 3.10) as a runtime dependency. The trust store is used only for this download; Flashpoint doesn't change `ssl` defaults for the whole process.
- Proxy variables (`HTTPS_PROXY` and the rest) keep working, and the SHA-256 check is unchanged.
- When certificate verification still fails (for example, a school network's TLS-inspection CA that isn't in the OS store), the `owlet-download-failed` detail says in plain words that the certificate couldn't be verified and names the troubleshooting entry. The reason code stays `owlet-download-failed`, so the ledger and retry rules don't change.
- The troubleshooting guide gets an entry: "Python can't verify CTRE's HTTPS certificate".

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `hoot-conversion`: the "Verified converter binaries" requirement says the download trusts the OS certificate store and explains a certificate failure in plain words.

## Impact

- Code: `src/flashpoint/readers/hoot.py` (`OwletRegistry._download`).
- Dependency: `truststore (>=0.10,<1)` in `pyproject.toml` and `poetry.lock`. It's a pure-Python wheel, so the offline install's `pip download --only-binary=:all:` still works; the wheel count in `install-offline.md` grows by one.
- Docs: `docs/guide/troubleshooting.md`.
- Tests: `tests/readers/test_hoot.py`.
- The Setup view's "download owlet" fix and `flashpoint ingest` both go through `OwletRegistry`, so both get the fix and the message with no change of their own.
- No change to the ledger, reason codes, the owlet manifest, or the cache.

## Non-goals

- A `doctor` check that makes a test HTTPS request. `doctor` must work offline in the pits, and an offline machine would warn every time. The existing owlet check already says when owlet isn't downloaded.
- Other network fetches. Dev tools (`tools/update-owlet-manifest.py`, `tools/fetch-corpus.py`) run on mentor machines and stay as they are.
- An option to turn off certificate verification. A download that skips verification could be swapped in transit; the SHA-256 check would catch a changed binary, but the option would teach the wrong habit.
- Fixing the user's Python install (`curl-ca-bundle`, "Install Certificates"). The troubleshooting entry mentions both for anyone who needs them for other tools.
