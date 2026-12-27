# Personal invitations for the Mac pilot

**Rollout status** — Rehearsal only. No production responder, signed release or public invitation is implied by this checkout. Keep pilot onboarding manual. Establish the first release in a fresh folder after the publisher has finished and the operator has checked the complete delivery. No older copy is required.

## What to email

Fill in all brackets and send personally. Confirm the address and the person separately first. Include the exact GitHub release and the expected signer. Leave out storage keys, delivery IDs, screenshots and findings.

> Hi [name],
>
> Your genome files are ready. On your Mac, download [installer name] from [GitHub release link]. Check that it’s from [expected publisher] before installing.
>
> Open Terminal, type `genome-sync` and press Return. Paste this one-time code when it asks and press Return again. You won’t see it as you paste.
>
> [code]
>
> The code works once until [time and time zone]. Keep it private. Please don’t paste it into chat or send it back to me.
>
> Choose a new private folder. You’ll see how much space you need. Press Return for all your files, including your original reads. You can choose results only if you’re short on space. Open the report it shows when it finishes.
>
> Run `genome-sync` again to resume or get updates. Your Mac remembers access. We and our storage provider can access the hosted copy. Talk to me if you’d like it removed after you’ve checked your download.
>
> If something looks wrong, you lose your Mac or you think someone else read this invitation, call me at [known contact].
>
> [name]

## Prepare a release

Use a clean, dedicated Apple silicon build environment and a reviewed commit. Populate the local uv cache for managed CPython 3.13.15, the locked dependencies and the wheel build tools. From the checkout run the offline rehearsal.

```sh
uv sync --offline --locked --python 3.13.15
uv run --no-sync python3 scripts/build_macos.py
```

The builder makes a production-only environment and bundles Python, native dependencies and the pinned B2 CLI. It expands the package and checks the launcher, reader, imports, B2 version and activation host under a system-only PATH. The unsigned rehearsal uses `activate.invalid`. Never distribute it.

For an approved release, bump the version and lock together. Set `HOST` to the verified DNS name of your responder without a scheme or path. Keep the signing identities on the Mac. Pass `--host "$HOST" --application "$APP_ID" --installer "$INSTALLER_ID"` to the builder only for a signed release. Follow [Apple’s notarization and stapling procedure](https://developer.apple.com/documentation/security/notarizing-macos-software-before-distribution). Recompute SHA-256 after stapling. Check a clean install, upgrades, the identity, Keychain access and an invited test account before inviting anyone. The rehearsal cannot test those operations.

Publish the tag, source commit, final SHA-256, expected Developer ID and installer together in an [immutable release](https://docs.github.com/en/code-security/concepts/supply-chain-security/immutable-releases). Give the recipient the exact values and link. For independent checks use the following commands with the actual installer and tag.

```sh
pkgutil --check-signature "$INSTALLER"
gh release verify-asset "$TAG" "$INSTALLER" -R markusstrasser/genome-sync
command -v genome-sync
/usr/local/bin/genome-sync --version
```

The installed launcher lives at `/usr/local/bin/genome-sync`. If an older command wins, use the full path and resolve the PATH conflict before activation. The package pins the responder and never replaces itself from a branch. Ask users to install subsequent client releases the same way. Data updates use the installed client.

## Run one responder

Use a trusted machine with private persistent local disk. Install the reviewed wheel and dependencies in a dedicated environment. Set `GENOME_SYNC_INVITE_DIR` to the same absolute, owner-only directory for the issuer and the WSGI process. Run them as the same unprivileged user. Keep the parent directory private, exclude the database from backups and replication, and never restore an old database. Start empty after loss and reconcile outstanding keys in B2.

Serve `genome_sync.invites:application` through a production WSGI server behind HTTPS at the hostname compiled into the installer. Expose only `POST /v1/redeem` without a query. Require `Content-Type: text/plain` and a 64-byte body. Disable caching, redirects, automatic retries and request or response body logging. Set timeouts and rate limits at the proxy. The request carries the lookup digest. The responder commits consumption before returning a sealed grant. Decryption happens locally. The operator issues codes in a private terminal on the host. There is no online issuance or reset route.

## Issue after checking the delivery

1. Check the person, prefix, active results and expected lab assays against the approved publication. The client can list available reads but cannot infer an absent assay.
2. Create a fresh, revocable B2 application key per computer. Restrict it to the delivery bucket and the exact delivery ID followed by `/`. Allow only `listBuckets`, `listFiles` and `readFiles`. Keep a private record of which key belongs to which computer. Keep account-wide credentials off the responder.
3. In the responder environment run `genome-sync invite`. Enter the confirmed delivery ID, key ID and application key at the hidden prompts. Both issuance and activation check the granted scope against B2. Send the resulting code and expiry by personal email. The code grants access to whoever uses it first.
4. Use `genome-sync invite --list` to reconcile key IDs and status. Expiry disables redemption only. Manually revoke unused expired keys and keys left over after failed issuance. If the response is lost after redemption and before Keychain saves it, revoke the key, verify the person and issue a **new** key and code.

## Support

If the mailbox or computer may be compromised, verify the person through an existing trusted channel, revoke the affected keys in B2 and stop issuing invitations until the problem is resolved. A used code cannot be replayed. A compromised mailbox can expose an unused code. Revocation cannot recall downloaded data. A replacement computer gets its own invitation. On the same computer, run `genome-sync activate` and decline resuming the earlier setup when replacing a stale invitation.

Handle freeze and deletion requests personally. Verify independent local copies and explain the impact before any removal. Follow the publisher’s separate withdrawal, approval and deletion procedure. A withdrawal can make the local report unavailable. Once hosting ends, automatic corrections stop. Contact the person separately for later updates. A changelog cannot establish that local results are current.

## Source checkout and rehearsal

For a trusted source install, set `GENOME_SYNC_ACTIVATION_HOST` to the responder hostname. For internal credential-based rehearsals, `uv run genome-sync setup --dest "$DEST" "$DELIVERY_ID"` takes the separately scoped credentials from the B2 environment. Never send that command or credentials to recipients. The recipient B2 pin remains 4.7.1. Run `uv run --no-sync python3 -m pytest tests/test_invites.py tests/test_large_listing.py` for offline issuance, activation, cancellation, corrections and large-object verification. The storage doubles create sparse files. No real invitation or object transfer is needed.
