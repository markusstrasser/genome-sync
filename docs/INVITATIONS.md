# Personal invitations

**Pilot status** — Rehearsal only. A real handoff needs a configured private B2 invitation bucket and an approved immutable release for the recipient’s platform. The Mac installer also needs signing and notarization.

## What to email

Send personally. Confirm the person, address and computer first. Replace all brackets, including the link to the guide at the exact release commit. Use the correct command for their computer. Omit the Apple signer on Linux. Leave out storage keys, delivery IDs, screenshots and findings.

> Hi [name],
>
> Your genome files are ready. If you use an agent, copy just the next paragraph to it. If you’re doing this yourself, follow the same setup guide.
>
> **Setup** — Please install Genome Sync on my computer using [https://github.com/markusstrasser/genome-sync/blob/COMMIT/AGENT_SETUP.md]. Verify [asset filename] from [exact GitHub release URL], commit [full SHA], SHA-256 [digest], [Apple Developer ID and Team ID]. Run its offline check and give me the command to run privately. Stop before activation.
>
> **Keep this part private.** Open [Terminal or Ubuntu], type `[command]` and press Return. At **Activation code (hidden)** paste the entire line below and press Return. Nothing will appear as you paste.
>
> [code]
>
> Anyone with this code can use it until [time and time zone], even after you use it. Keep it out of chat and don’t send it back to me.
>
> Choose a new private folder and check the size. Press Return for everything, including your original reads, or **R** for results only. When it finishes, open the report it shows you. Run the same command to resume or get updates.
>
> We and our storage provider can access the hosted copy. Talk to me if you want it removed after checking your download. If you lose your computer or think someone else saw this code, call me at [known contact].
>
> [name]

## Prepare a release

Use a clean build machine matching the target and a reviewed commit. Use Apple silicon for Mac, Ubuntu 24.04 x86-64 or ARM64 for Linux. WSL2 uses the matching Linux archive. Populate the local uv cache for managed CPython 3.13.15, the locked dependencies and the wheel build tools. From the checkout run the offline rehearsal.

```sh
uv sync --offline --locked --python 3.13.15
uv run --offline --no-sync python3 scripts/build_package.py
```

The builder makes a production-only environment and bundles Python, native dependencies and the pinned B2 library. It expands the package and checks the launcher, reader, imports, `doctor` and invitation command under a system-only PATH. Never distribute the unsigned rehearsal.

Before release run `bash scripts/test_platform.sh` on each target. It prepares locked dependencies and then runs the offline package and synthetic sync checks. Use `UV_OFFLINE=1` with a populated cache. [CI](../.github/workflows/platforms.yml) checks both Linux architectures, Apple silicon, native Windows x86-64 and a real WSL2 kernel. Support for native Windows and WSL2 is provisional until those jobs pass. The workflow never publishes packages.

For an approved release, bump the version and lock together. On Linux pass `--release` to the builder in a clean checkout. Every release build also needs `--pubkeys /path/to/operator-keys.json`. The builder checks these public keys and pins them in the package. Verify a fresh install and [`genome-sync doctor`](../AGENT_SETUP.md#hand-the-terminal-back) under the intended Linux account. Test separately inside WSL2 before offering it to a Windows recipient.

Keep the signing identities on the Mac. Pass `--application "$APP_ID" --installer "$INSTALLER_ID"` to the builder only for a signed release. Follow [Apple’s notarization and stapling procedure](https://developer.apple.com/documentation/security/notarizing-macos-software-before-distribution). Recompute SHA-256 after stapling. Check a clean install, upgrades, the identity and an invited test account before inviting anyone. The rehearsal cannot test those operations.

Publish the tag, source commit, final SHA-256 for each asset, Mac Developer ID and packages together in an [immutable release](https://docs.github.com/en/code-security/concepts/supply-chain-security/immutable-releases). Give the recipient the exact values and link. For independent Mac checks use the following commands with the actual installer and tag. Linux installation and verification are in the [agent guide](../AGENT_SETUP.md).

```sh
pkgutil --check-signature "$INSTALLER"
gh release verify-asset "$TAG" "$INSTALLER" -R markusstrasser/genome-sync
command -v genome-sync
/usr/local/bin/genome-sync --version
```

The installed Mac launcher lives at `/usr/local/bin/genome-sync`. If an older command wins, use the full path and resolve the PATH conflict before activation. The package never replaces itself from a branch. Ask users to install subsequent client releases the same way. Data updates use the installed client.

## Set up B2 once

Use a separate **private** B2 bucket exclusively for encrypted invitations. Keep it private for its entire lifetime. Keep the delivery bucket and its verification rules unchanged. No activation service, public URL, open port or always-on Mac is needed.

Create a dedicated issuer application key restricted to the invitation bucket, the literal prefix `invitations/` and exactly `listBuckets`, `writeFiles` and `shareFiles`. Keep it with the operator. Use B2's [application key settings](https://www.backblaze.com/apidocs/b2-create-key) for exact capabilities. Never use a master key.

Configure [lifecycle rules](https://www.backblaze.com/docs/cloud-storage-lifecycle-rules) to hide and then delete old invitation versions. Allow more than the longest activation period. For example, hide after seven days and delete one day after hiding. A token expiring does not delete the object. The issuer command cannot change bucket policies or delete files.

## Issue one invitation on your Mac

1. Confirm the person, delivery ID and published inventory, including expected lab assays. Start the pilot with a fresh folder after the new publication is complete.
2. Prepare a fresh data application key per intended computer. Restrict it to the delivery bucket, the exact delivery ID followed by `/` and only `listBuckets`, `listFiles` and `readFiles`. Allow enough time for future syncs. Record the key ID and intended recipient privately.
3. In a private Terminal run **`genome-sync invite --pubkeys @/path/to/operator-keys.json`** for 72 hours (`--hours 24` for one day or `--hours 120` for five days; `--pubkeys` may be omitted only when pinned operator keys are already configured via `GENOME_SYNC_OPERATOR_KEYS` or `~/.config/genome-sync/operator-keys.json`). Enter the confirmed delivery ID, data key ID and key, then the issuer key ID and key at the hidden prompts. Never pass secrets as arguments or through chat.
4. Copy the one-line code from `GS1.` through `.END` and its UTC deadline into the email. Keep it on a single logical line without spaces or manual breaks. Visual wrapping is fine. The Mac can go offline after sending. Confirm receipt with the person yourself.

The command checks both B2 permissions and the private bucket type. It reserves the data key ID locally, encrypts the grant with a fresh Fernet key and uploads only the sealed bytes under an opaque name. It requests a [B2 download token](https://www.backblaze.com/apidocs/b2-get-download-authorization) limited to that full filename as a prefix. It checks the returned scope and downloads the sealed bytes with that token before showing the code. The CLI uses the printed deadline, calculated before upload. B2 starts its own timer when it issues the token, so the two deadlines can differ slightly.

The code carries the decryption key, B2 cluster number, invitation bucket name and temporary token. **Anyone with the email can activate until expiry, including after the donor activates.** The client sends the token in a request header and decrypts locally. The client saves data access for later syncs as plain text in `~/.config/genome-sync/config.json`, readable only by the donor’s account. Neither a saved credential nor a copy of the encrypted grant plus the code can be recalled by letting the invitation expire.

## Support and revocation

- Keep the same private operator state across issuances. `~/.local/state/genome-sync/issued/` (or `$XDG_STATE_HOME/genome-sync/issued/`) holds a reservation with the data key ID, object name and deadline in Unix seconds. The record prevents local key reuse even after a failed upload. It proves neither successful delivery nor activation. Keep a separate personal record if you work across Macs.
- After a failed issuance, resolve any uncertain key status before retrying. Revoke abandoned keys and issue a fresh one. Never infer an invitation was unused from its expiry.
- If interrupted, rerun `genome-sync` to resume. If prompted again, the same code works during the window. After expiry a new setup needs a fresh invitation. Use `genome-sync activate` to replace access on a configured computer. Their folder and selection stay.
- A donor who activated with a client that used the OS credential store needs a fresh invitation once. `genome-sync` tells them so. Their folder and selection carry over.
- For a suspected compromise, contact the person through a trusted channel and revoke the affected data key in B2. Every activation from that email shares it. Separate keys can be revoked independently. Existing sessions and downloaded files may persist. Verify the person before reissuing.
- Handle freeze and deletion personally. Confirm independent local copies and explain the impact before removal. Follow the publisher’s separate withdrawal, approval and deletion procedure. A withdrawal can make a local report unavailable. Once hosting ends, automatic corrections stop. A changelog cannot establish that local results are current.

## Source checkout and offline rehearsal

For internal credential-based rehearsals, `uv run genome-sync sync --dest "$DEST" "$DELIVERY_ID"` takes the separately scoped credentials from `B2_APPLICATION_KEY_ID` and `B2_APPLICATION_KEY` and saves nothing. Keep this separate from recipient onboarding. Run `uv run --offline --no-sync python3 -m pytest tests/test_invites.py tests/test_sync.py tests/test_delivery_wire_v1.py tests/test_flat_store_and_query.py` for fake B2 issuance, activation, cancellation, signed-wire verification, corrections and flat-store query checks. `test_sync.py` also runs the pinned B2 library against its own simulator. The tests use synthetic credentials and files.
