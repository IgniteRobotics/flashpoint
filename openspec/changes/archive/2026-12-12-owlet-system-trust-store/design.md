## Context

`OwletRegistry._download` (`src/flashpoint/readers/hoot.py`) calls `urllib.request.urlopen(url, timeout=60)` with the default SSL context. That context trusts only the CA file and directory the interpreter's OpenSSL was compiled with (`ssl.get_default_verify_paths()`). On MacPorts Python the file is `/opt/local/etc/openssl/cert.pem`, which exists only with the `curl-ca-bundle` port. On python.org macOS Python it's empty until "Install Certificates.command" runs. Homebrew and pyenv builds work because Homebrew ships a bundle, which is why no dev machine has hit this. See proposal.md, Why.

Two callers reach the download: ingest (`Ingest` through `binary_for`), and the Setup view's owlet fix (`setup/fixes.py: fix_owlet`), which turns `HootError` into a `FixError` with `str(exc)`. Ingest prints `failed <name>: <reason>: <detail> (attempt n, will retry)` through `log=print`. So the `HootError` detail is the one place the user sees the message, in both callers.

This follows D4 (fetch + checksum manifest, cached under `~/.cache/flashpoint/owlet/`). The source of trust changes; the manifest, checksum and cache don't. No ADR is needed.

## Goals / Non-Goals

**Goals:**
- The download verifies certificates against the OS trust store, only for this one call.
- A certificate failure reads as a plain sentence with a working docs link.

**Non-Goals:**
- Changing `ssl` defaults for the process (`truststore.inject_into_ssl()`). Other code (pyntcore, paramiko, the web server) shouldn't change behaviour as a side effect of importing the hoot reader.
- Retrying a certificate failure in the same run. It won't fix itself; the next ingest retries anyway.

## Decisions

### 1. `truststore` over `certifi` or the default context

Build a `truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)` and pass it as `context=` to `urlopen`.

- **`certifi`** would fix MacPorts and python.org Python, but it's Mozilla's root list frozen into the wheel. It ignores the OS store, so a school or event network that inspects TLS with its own CA (installed by IT into the Keychain or Windows store) still fails. Teams on school laptops are exactly the outside users the MVP targets.
- **Default context plus a fallback** (try the default first, then `certifi` or truststore) adds a second path to test and explain, and buys nothing over using the OS store directly.
- **`truststore`** uses the Keychain (macOS), CryptoAPI (Windows), and OpenSSL's default paths on Linux. That's the same behaviour as today on Linux, which already works. pip has used it by default since 24.2, so it gets well exercised. It needs Python ≥ 3.10 (we support 3.11 to 3.14), it's pure Python, and it has no dependencies of its own.

Pin it as `truststore (>=0.10,<1)`, matching the capped-range style from `dependency-update-safety`.

`urlopen(..., context=ctx)` builds an opener with `HTTPSHandler(context=ctx)` plus the default handlers, including `ProxyHandler`, which reads `HTTPS_PROXY` and the other proxy variables. Proxy support doesn't change. `file://` URLs (the unit tests' fake manifest) ignore the context, so the existing registry tests keep working.

Build the context per download, not once at import time. A download happens at most once per owlet version per machine, so the cost doesn't matter, and the reader module doesn't touch the trust store when nothing needs downloading.

### 2. Recognising a certificate failure

During the handshake, `urlopen` wraps the error as `URLError(reason=ssl.SSLCertVerificationError(...))`. Treat the failure as a certificate failure when the exception or its `reason` is an `ssl.SSLCertVerificationError`. Every other `OSError` keeps today's detail (`<url>: <exc>`).

For a certificate failure the detail is:

```
couldn't verify the HTTPS certificate for <host>, so owlet wasn't downloaded; see <docs_url("troubleshooting", "python-cant-verify-ctres-https-certificate")>
```

`<host>` comes from `urlsplit(url).hostname`. The reason code stays `owlet-download-failed` (an environment failure in the ledger), so retries, the ledger and the reason list are unchanged. The `.part` file is removed on this path, as on every other failure.

### 3. Docs link

Add `"troubleshooting": Page("troubleshooting", "Troubleshooting")` to `docs_links.PAGES`, and build the link with `docs_url(...)`. `tests/test_docs_links.py` already scans `src/` for `docs_url("<page>", "<anchor>")` calls and fails if the page or heading is missing, so a renamed heading breaks the build. The troubleshooting drift test (`tests/test_docs_troubleshooting.py`) checks that the entry's `**Message:**` text is still in the source.

### 4. Tests without a real CA

A test can't add a CA to the developer's Keychain. Unit tests replace `urllib.request.urlopen` in `flashpoint.readers.hoot` with a fake that:

- records the `context` it was given and asserts it's a `truststore.SSLContext` (the OS-store path is taken), and
- raises `URLError(ssl.SSLCertVerificationError(...))` to drive the failure path. The test asserts the `HootError` reason, that the detail contains the host and the docs link and no `CERTIFICATE_VERIFY_FAILED` text, and that the cache folder holds no file.

The fix path gets one test: `fix_owlet` with a registry whose download raises the certificate `HootError` returns a `FixError` carrying the same sentence.

The "Python with no CA bundle" scenario is checked by hand on the MacPorts Mac that found the bug (task 5.2), with `curl-ca-bundle` not installed. That machine is the real-world case, and CI runners all ship CA bundles.

## Risks / Trade-offs

- [A new runtime dependency to keep up to date] → It's small, pure Python, and pip vendors it. The capped range and Dependabot's split major updates cover upgrades.
- [Linux behaviour unchanged, so a Linux Python with no CA bundle still fails] → Rare (distro Pythons depend on `ca-certificates`), and the new message plus the troubleshooting entry explain it.
- [A TLS-inspection CA that's in neither the OS store nor the bundle] → The message says what happened. The entry suggests another network or the offline install, which brings owlet along.
- [Memory and time] → No effect on log processing. The context build is a one-off, measured in milliseconds, on a download that takes seconds.

## Migration Plan

None. Installs pick up `truststore` on upgrade. The cache, manifest and ledger formats are unchanged. Rolling back is a revert; anything already in the cache stays valid.
