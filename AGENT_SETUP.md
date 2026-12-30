# Install Genome Sync for someone who received an invitation

**For the person installing it** — Give your agent only the setup paragraph. Reading the whole email gives the agent access to a working invitation. Paste the code yourself in a private terminal after setup.

**For the agent** — Your job ends when the verified client is ready to run. Stay on the recipient’s computer. Do not open their mailbox, request the code, inspect saved credentials, start a transfer or read genome files. If the code was already shared, do not repeat it or put it in a tool. Tell the recipient that anyone with the code can activate until expiry and that the sender can revoke access.

## Choose the package

Check the system and architecture with `uname -sm` in the intended terminal. The packages include Python and everything needed to download. No uv, Python installation or B2 account is needed.

| Recipient | Asset suffix | Local requirements |
| --- | --- | --- |
| Apple silicon Mac | `-arm64.pkg` | Terminal |
| Ubuntu 24.04 on x86-64 or ARM64 | `-linux-x86_64.tar.gz` or `-linux-aarch64.tar.gz` | A shell and standard system utilities |
| Windows with Ubuntu 24.04 on WSL2 | Matching Linux archive | Run all Linux steps inside Ubuntu. Verify version 2 with `wsl.exe -l -v` in PowerShell. Use the Linux home directory. |

These are pilot targets. Continue only if the sender has published a matching immutable release. There are no installers for native Windows, Git Bash, WSL1 or Intel Macs. The [source installation](README.md#install--first-run) runs on native Windows, but it has no release to verify. Use it only if the sender asked for it. If WSL2 is missing, explain the [Microsoft setup](https://learn.microsoft.com/en-us/windows/wsl/install) and get the owner’s agreement before changing Windows. Installation may require a restart.

## Verify before installing

1. Open [markusstrasser/genome-sync releases](https://github.com/markusstrasser/genome-sync/releases) independently. Match the exact tag, full source commit, asset filename and SHA-256 in the setup paragraph. Use the published asset for this platform. Stop for any discrepancy, a rehearsal, a missing release or a request to disable system protections.
2. Verify that the release is immutable and that the local file matches the asset. With GitHub CLI, use [`gh release verify-asset`](https://cli.github.com/manual/gh_release_verify-asset) as below. Without it, check the immutable release and asset digest on GitHub. Compute the local SHA-256 using `shasum -a 256` on Mac or `sha256sum` on Linux. If verification fails, contact the sender through a known channel.
3. On Mac also run `pkgutil --check-signature "$ASSET"` and `spctl --assess --type install --verbose "$ASSET"`. Verify the expected Developer ID and Team ID. Let the owner approve the installer. The command should be `/usr/local/bin/genome-sync`.

```sh
gh release verify-asset "$TAG" "$ASSET" -R markusstrasser/genome-sync
```

On Linux or WSL2, set `ASSET` to the verified local archive path. Install as the recipient in a fresh directory. Stop if the command already exists and resolve the conflict with the owner.

```sh
(
  set -eu
  umask 077
  mkdir -p "$HOME/.local/bin" "$HOME/.local/opt"
  dir=$(mktemp -d "$HOME/.local/opt/genome-sync.XXXXXXXX")
  tar --no-same-owner -xzf "$ASSET" -C "$dir"
  ln -sT "$dir/genome-sync/bin/genome-sync" "$HOME/.local/bin/genome-sync"
)
```

## Hand the terminal back

Check `command -v genome-sync` and run the newly installed command by absolute path with `--version`. Its full revision must match the release. If the PATH points elsewhere, give the recipient the absolute path. Confirm they have a private local destination. On WSL2 use `~/Genome` inside Ubuntu and check space on both the Linux filesystem and the backing Windows drive. Avoid [Windows-mounted drives](https://learn.microsoft.com/en-us/windows/wsl/filesystems).

Run `genome-sync doctor` by verified path. This offline check looks at the configuration, folder permissions, DuckDB and the download library. It needs no code and prints no saved access. Every line should start with `ok`. Then give the owner the command `genome-sync` for their own unrecorded terminal. If a line says `FAILED`, resolve that message with the owner first.

Activation saves a B2 key that can only read this person's delivery. It is plain text in `~/.config/genome-sync/config.json`, readable only by their account. Do not open or print that file. If `~/.config` is a symlink into a dotfiles repository, tell the owner to keep `genome-sync/config.json` out of version control.

Tell the owner to paste the entire `GS1.` through `.END` line only at **Activation code (hidden)**. They review the destination, space and transfer size before confirming. Return selects everything when space permits. **R** selects results only. **N** cancels. Rerun the same command to resume or update. Access to the report is a separate decision for the owner.
