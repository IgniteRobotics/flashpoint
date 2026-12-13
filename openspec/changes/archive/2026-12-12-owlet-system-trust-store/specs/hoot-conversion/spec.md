## MODIFIED Requirements

### Requirement: Verified converter binaries
Converter binaries SHALL be obtained from a pinned manifest of version, platform, architecture, URL, and SHA-256. They SHALL be verified before use and cached locally, so later runs work offline. Binaries SHALL NOT be stored in the repository.

The download SHALL verify the server's HTTPS certificate against the operating system's trust store (the Keychain on macOS, the certificate store on Windows, the system CA paths on Linux), so it works on Python installs that ship no CA bundle of their own. It SHALL NOT turn off certificate verification, and it SHALL NOT change certificate settings for anything else in the process. It SHALL honour the standard proxy environment variables. When the certificate can't be verified, the hoot SHALL fail with reason `owlet-download-failed` (an environment failure, retried on every later run), and the detail SHALL say in plain words that the server's certificate couldn't be verified, name the URL's host, and point to the troubleshooting guide's entry for it. A partial download SHALL leave nothing in the cache.

#### Scenario: Offline after first use
- **WHEN** the converter cache was populated on a previous run, and the network is unavailable
- **THEN** conversion still succeeds

#### Scenario: Tampered binary
- **WHEN** a cached converter's hash does not match the manifest
- **THEN** it is not executed, and the user is told to re-fetch it

#### Scenario: Python with no CA bundle of its own
- **WHEN** a hoot is ingested with an empty converter cache, on a Python whose own CA bundle is missing, and the operating system's trust store trusts the download server's certificate
- **THEN** the converter downloads, its checksum is verified, and the hoot converts

#### Scenario: Certificate can't be verified
- **WHEN** a hoot is ingested with an empty converter cache, and the download server presents a certificate that the operating system's trust store doesn't trust
- **THEN** the hoot ends `failed` with reason `owlet-download-failed`; the printed detail says the certificate for the server's host couldn't be verified and names the troubleshooting entry, with no raw exception text; nothing is left in the converter cache; and the next ingest tries the download again

#### Scenario: Download through a proxy
- **WHEN** `HTTPS_PROXY` names a proxy and a hoot is ingested with an empty converter cache
- **THEN** the converter is downloaded through that proxy, with the certificate checked against the operating system's trust store

#### Scenario: Setup view fix explains a certificate failure
- **WHEN** the Setup view's "download owlet" fix runs and the certificate can't be verified
- **THEN** the fix fails with the same plain-words message, and the owlet check still reports owlet as not downloaded
