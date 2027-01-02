# Share a Debian project with Pi Managed Agents

This foreground client connects **outbound** and shares one project folder. It never opens a listener. Pairing identifies the device. Grant the agent family access and enable environment selection for this Session in 设备与审批. Coding Sessions start with selection disabled. Selection resets to cloud on a new Turn. The Agent's normal cloud workspace stays in place.

## Requirements

Use an unprivileged account on Debian 13 amd64, Node.js 24 on PATH and Bubblewrap 0.12.0 with unprivileged user namespaces enabled. The client uses the Debian system Bash, GNU ls and their shared libraries. If isolation is unavailable, the client exits. Use a private, dedicated project directory with no secrets, mounts or sensitive files. Its contents may be sent to the model and retained in cloud history. **Allowing writes can affect files you open or execute later.** Only share a folder where you trust those changes.

## Pair

1. Open the Agent and choose **设备与审批** in the web app. Create a pairing invitation. Keep the one-time ticket out of chats, shell history and command arguments.
2. Unpack the companion archive into a trusted location outside the shared project, then run the following from the unpacked `pma-device` directory. Replace the endpoint and device ID with the values from your invitation. For a quick test, put a small plain text file in the directory.

```sh
sha256sum -c SHA256SUMS
mkdir -m 700 "$HOME/pma-share"
./pma-device pair --url wss://example.org/v1/device-link --id DEVICE_UUID --directory "$HOME/pma-share"
```

3. Paste the ticket at the terminal prompt. Wait for the client to report a connection. Grant access from the web app. Keep the process in the foreground. Ctrl+C disconnects the device. To reconnect later run `./pma-device run`. Revoking the device or replacing the connection ends this process. After network loss it reconnects automatically with backoff. It never resubmits pending actions.

By default the folder is mounted read-only. To enable edits, append `--writable` at pairing and grant the required access in the web app. A cloud grant cannot override a local read-only mount. For local development only, an endpoint at `ws://127.0.0.1:PORT/v1/device-link` or IPv6 loopback can use cleartext. All other endpoints require WSS. Redirects are disabled.

The device credential is stored in `~/.config/pi-managed-agents/device.json` (0600). Use `--config /absolute/path` on both commands for another file in an owner-controlled directory. Never place it under a shared project. The enrolled endpoint, device, directory identity and write setting are bound together. Changing them requires revoking the old device and pairing again with a new configuration file. The client never overwrites an existing enrollment.

## Optional development mode

Add `--development` when **pairing a new dedicated project** to allow isolated commands, device Skill summaries and binary copies. Combine it with `--writable` for changes. Existing pairings keep their original restrictions. The companion checks the directory owner, permissions and nested mounts again on reconnect and before new mounts. Use a fresh config path for another pairing. Running the client cannot upgrade an enrollment.

This mode also needs Debian system Python 3. Commands can **read every file in the project, including hidden files**, even if the grant is Read Only. Use a clean project without credentials, sockets, external hard links, mount points or sensitive files. A writable command can change any project file, including scripts and Git metadata. Do not execute unreviewed changes on the host. Commands see read-only system binaries and libraries, the client's Node executable, a private temporary directory and the shared project at `/device`. They have no host home, host network, SSH session, admin rights or cloud credentials. This is a shared-kernel boundary with no dedicated CPU, memory or disk quota. Use managed VMs for untrusted tenants.

- Each general `bash` on a selected development device starts a disposable Guest with `access` set to `read` or `write`. The local mount and the current agent grant must both allow writes. Commands have 20 seconds, up to 32 KiB of terminal text, no shared working directory changes or persistent background process. Project files persist.
- To advertise a Skill, put `SKILL.md` under `skills/<name>/` in this project. Use a short lowercase ASCII slug with digits or hyphens, matching a literal `name` and a one-line `description` between frontmatter delimiters. On connection the helper examines up to 128 children, without following links. It advertises up to 12 summaries of at most 160 characters from ordinary single-link files up to 32 KiB. No scripts run during discovery. Reconnect after changing the list.
- `transfer_file` copies between two selected targets, including directly between development devices. Specify both environment IDs and relative paths, including filenames. Parent directories must exist. No overwrite, links on the device or partial publication. A file must fit within 256 MiB and finish within five minutes. The device filesystem must support Linux anonymous temporary files for downloads. Files in use can change as they are read. Use stable sources.
- On a brief network interruption the same running client can deliver an outstanding result to the same gateway. A restart loses that opportunity. Check an unknown outcome before acting again.

## What agents can access

The folder is mounted at `/device` inside a private Bubblewrap namespace running the Rust Guest. It must be owned by your account and not writable by group or others. Choose a nonhidden subdirectory under your home directory, `/tmp` or `/var/tmp`. Symlinked roots, nested mounts, the client installation and the config file cannot be shared. No host home, host network, management socket or platform credentials are mounted. Bubblewrap shares the Linux kernel.

The following fixed tools are available for both kinds of enrollment. Their path checks do not restrict commands in development mode.

- On an ordinary export `bash` accepts only `pwd` and `ls -la` at the root. The listing can show hidden file names.
- Device `read` accepts ordinary UTF-8 files by relative path. The client rejects hidden path components, symbolic links, hard-linked files and common key file names. This is not a content filter. Do not share secrets.
- Device `write` and `edit` need local write access. The first can replace an existing file. The second replaces a single exact text match. Requests and returned text are bounded to 32 KiB.
- Lost replies can mean an unknown outcome. Inspect the file before repeating a mutation. Revocation does not remove prior tool output or undo a completed write.

## Build from source

Run `npm ci` in the repository. With Rust 1.85 or newer, Cargo and Python 3.11+, use `python3 scripts/build-device.py /tmp/pma-device.tar.gz`. The archive includes the locked Guest build, the bundled Node client and dependency notices. Use a new output file for each build. To run without an archive, build `cargo build --release --locked --manifest-path guest/Cargo.toml` and substitute `node src/device-client.ts` for `./pma-device` in the commands above.
