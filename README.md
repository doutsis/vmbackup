# vmbackup and vmrestore — KVM/libvirt Backup and Restore Manager

[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Version](https://img.shields.io/github/v/release/doutsis/vmbackup)](https://github.com/doutsis/vmbackup/releases)

Automated backup and restore for KVM/libvirt virtual machines, built on [virtnbdbackup](https://github.com/abbbi/virtnbdbackup) / [virtnbdrestore](https://github.com/abbbi/virtnbdbackup?tab=readme-ov-file#restore-examples). `vmbackup` automates virtnbdbackup — scheduling, rotation, retention, backup validation, replication and reporting. `vmrestore` automates virtnbdrestore — disaster recovery, clone restores and point-in-time recovery. Both are in this one package.

## One package, two commands

vmbackup and vmrestore are one package with two commands. They install and upgrade together, and never drift out of step. If you installed vmrestore separately before, this package replaces it with no configuration changes and no migration steps. Every existing flag, configuration file and systemd unit keeps working as before, and so does every script or runbook that runs the `vmrestore` command; one that calls it by its old path under `/opt/vmrestore/` must call `vmrestore` instead.

- **One install gives vmbackup *and* vmrestore.** No second download to remember, no version mismatch to chase.
- **vmrestore knows about your backups.** It reads the same catalogue vmbackup writes, so `vmrestore --list` shows chain health and last-backup time alongside what's available to restore — and it falls back to walking the disk if the catalogue isn't there, so disaster recovery on a fresh host still works as it always has.
- **Restore history is queryable.** Every restore is recorded where `vmbackup --status --restores` shows it — what was restored, when, and whether it succeeded — except one given the path of an archived chain or of a dated folder (see Known Issues).
- **Backup and restore share a per-VM lock.** A restore of a VM that's mid-backup is refused with a clear lock error, and a scheduled backup that finds a restore in progress skips that VM — reported once as skipped, not as a failure. Three cases are exceptions: a restore given the path of an archived chain or of a dated folder, a restore still running when a backup run starts, and a restore started while a backup run is going (see Known Issues).

See [CHANGELOG.md](CHANGELOG.md) for the full list of changes.

## Quick Start

**Prerequisite:** vmbackup requires [virtnbdbackup](https://github.com/abbbi/virtnbdbackup) (>= 2.28) — install it first: **[installation instructions](https://github.com/abbbi/virtnbdbackup?tab=readme-ov-file#installation)**

**Upgrading from 0.6.2?** This release deletes some backups that 0.6.2 kept. Read [Upgrading from 0.6.2](CHANGELOG.md#upgrading-from-062) before you install it: it says what goes, and how to see what a first run would remove before it runs.

**Debian / Ubuntu:**

Download the latest `.deb` from [Releases](https://github.com/doutsis/vmbackup/releases) and install:

```bash
sudo apt install ./vmbackup_*_all.deb
```

This installs both `vmbackup` (backup) and `vmrestore` (restore). If you have the old standalone `vmrestore` package installed, `apt` removes it automatically.

**Any distro (Arch, Fedora, openSUSE, etc.):**

```bash
git clone https://github.com/doutsis/vmbackup.git
cd vmbackup
sudo make install
```

Then edit `/opt/vmbackup/config/default/vmbackup.conf` to set your backup path (`BACKUP_PATH`) and preferences. Do this before the host next starts up: the install has already enabled the nightly timer (01:00), which starts at the next boot, and the shipped `BACKUP_PATH` is a placeholder, `/path/to/backups/`, that a run would create on the system disk and back up every VM into.

```bash
sudo vmbackup --run                        # run a backup now
sudo systemctl start vmbackup.timer        # start the nightly schedule now, not at the next boot

sudo vmrestore --list                      # see what's available to restore
sudo vmrestore --vm web --restore-path /var/lib/libvirt/images --force   # restore in place (--force overwrites the existing VM)
```

For the full step-by-step walkthrough — backup path setup, per-VM overrides, email, replication and more — see the [Quick Setup Guide](vmbackup.md#quick-setup-guide).

## Why vmbackup + vmrestore

`virtnbdbackup` and `virtnbdrestore` handle the hard part: getting consistent block-level data in and out of a running VM. They operate on one VM at a time and leave everything around them to you — scheduling, rotation, retention, replication, alerting, identity handling on restore, NVRAM and TPM, collision detection, integrity checks. If you run more than a couple of VMs you end up writing wrapper scripts.

This is that wrapper, for both directions.

- **vmbackup** runs `virtnbdbackup` for all your VMs automatically — discovers every VM, manages full and incremental chains, rotates by period, enforces retention, replicates to local and cloud destinations, emails you a summary and keeps a queryable history of everything that's happened.
- **vmrestore** runs `virtnbdrestore` — single-command disaster recovery, clone restores with new identity, point-in-time recovery to any checkpoint, single-disk restores, and pre-flight safety checks at every step.

Both commands are built, tested and released together.

## Features

### vmbackup

- **Every VM, automatically** — discovers and backs up every VM on the host. No manifest to maintain — new VMs are picked up on the next run.
- **Targeted backup** — back up one or more specific VMs on demand with `--vm`, without waiting for the scheduled run.
- **Full and incremental backups** — the first backup is a full, each one after it an incremental, and a new period starts a fresh full automatically.
- **Self-healing** — failed incrementals convert to fulls, broken chains are archived and restarted, interrupted runs clean up after themselves.
- **Multi-destination replication** — rsync to any mounted filesystem, rclone to cloud. Failed replication can be re-run independently without repeating a backup.
- **TPM and BitLocker handled** — TPM state and BitLocker recovery keys are extracted and stored alongside each VM backup.
- **FSTRIM optimisation** — trims guest filesystems via the QEMU agent before backup so qcow2 images compress better and incrementals are smaller.
- **Slack notifications** — optional run notifications to a Slack webhook. Disabled by default, needs nothing beyond `curl`, and `SLACK_ON_SUCCESS` / `SLACK_ON_FAILURE` filters control which runs get posted.
- **Status reports** — query backup sessions, VM history, failures, replication, chain health, storage, retention policies and restore history from the command line with `--status`. Human-readable tables by default, `--csv` for export.

### vmrestore

- **Disaster recovery** — rebuild a destroyed VM from any backup chain.
- **Clone restores** — stand up an isolated copy with a new name, no identity conflicts.
- **Point-in-time recovery** — roll back to any incremental checkpoint in the chain.
- **Single-disk restore** — restore one disk without touching the rest.
- **Identity preserved correctly** — original UUID, MAC addresses, TPM state (with the BitLocker keys it seals) and NVRAM are restored to the right places. Clones get fresh identity, isolated NVRAM and no UEFI key collisions.
- **NVRAM and disk stay in sync** — restores pair the per-checkpoint NVRAM with the matching disk state so the VM boots into the firmware view it had at that point in time.
- **Catalogue-aware listing** — `vmrestore --list` reads chain health from the same database vmbackup populates, and `vmrestore --list-restore-points` marks a broken or incomplete chain before you commit to a restore (except a half-finished offline copy: see Known Issues).
- **Pre-flight safety** — dry-run mode, collision detection, backup-path overlap guards, and detailed logging at every step.
- **Post-restore verification** — for a disaster-recovery, clone or point-in-time restore, and an in-place disk replacement, every expected disk image must exist and pass an integrity check before the restore is reported as successful. A disk extracted to another path with `--disk` is checked too, but a failed check there is only logged. (If a backup's configuration is too damaged to know what to expect — a rare disaster-recovery corner — the restore warns in its log that the safety checks were skipped.)

### Both

- **One install, one version.** Same package, same configuration directory, same catalogue, and per-VM locks shared by backup and restore.
- **Lightweight** — pure Bash, SQLite and minimal dependencies. No extra runtimes, frameworks or services: a host that runs libvirt needs only virtnbdbackup and the few tools listed under [Prerequisites](#prerequisites).

## How It Works

### Backup lifecycle

vmbackup wraps `virtnbdbackup` and manages the backup lifecycle:

1. **Discovery** — queries libvirt for every VM on the host and applies your exclusion rules. New VMs are picked up automatically.
2. **Backup** — runs full or incremental backups per VM based on what already exists on disk. Per-VM overrides let you set different policies or exclude individual VMs.
3. **Rotation** — organises backups into period-based directories. Daily, weekly and monthly policies archive the previous period and start a fresh full automatically. The accumulate policy runs incrementals indefinitely until a configurable limit is reached.
4. **Retention** — removes expired archives based on configurable age and count limits per policy. Runs after every backup so storage stays predictable without manual cleanup.
5. **Replication** — copies the backup tree to local and cloud destinations so backups exist in more than one place. Local targets use rsync, cloud targets use rclone, both can run in parallel.
6. **Reporting** — sends an email summary with per-VM status, duration, errors and replication results — and, if enabled, a Slack notification. Between runs, `--status` gives you instant read-only access to the same data.

### Restore lifecycle

vmrestore wraps `virtnbdrestore`:

1. **Discovery** — `--list` walks the backup tree and, if available, consults the catalogue to surface chain health, last-backup timestamp and broken-chain warnings.
2. **Pre-flight** — checks the restore path against every configured `BACKUP_PATH` (refuses overlap), validates the target chain is complete, and previews the action under `--dry-run`.
3. **Restore** — reconstructs disk state across full and incremental chains via `virtnbdrestore`, pairs the disks with the matching per-checkpoint NVRAM, restores TPM state with the right ownership, and refreshes the libvirt storage pool.
4. **Identity** — preserves original UUID and MAC for in-place restores; assigns fresh UUID and MAC for `--name` clones, with isolated NVRAM so UEFI keys don't collide.
5. **Verify** — before reporting success, confirms every expected disk image exists and passes an integrity check.
6. **Audit** — records the restore in the catalogue so `vmbackup --status --restores` can show you it happened.

## Installation

**Upgrading from 0.6.2:** read [Upgrading from 0.6.2](CHANGELOG.md#upgrading-from-062) first.

### Prerequisites

vmbackup is a wrapper around [virtnbdbackup](https://github.com/abbbi/virtnbdbackup) — it **will not function without it**. Install virtnbdbackup first:

> **[virtnbdbackup installation instructions](https://github.com/abbbi/virtnbdbackup?tab=readme-ov-file#installation)**

vmbackup requires virtnbdbackup **>= 2.28**. The `.deb` package enforces this as a dependency; if you install from source, check `virtnbdbackup --version` yourself.

Also requires `bash >= 5.0`, `libvirt-daemon-system`, `qemu-utils`, `sqlite3` and `jq`. The TPM backup also uses `sudo`, which the `.deb` does not install: on a host without it, a VM's TPM state is not backed up, and the log says so in a WARN line. Optionally `msmtp` for email reports, `rsync` for local replication, `rclone` for cloud replication and `curl` for Slack notifications.

### From .deb Package (Debian / Ubuntu)

Download the latest `.deb` and its `.sha256` file from [Releases](https://github.com/doutsis/vmbackup/releases), check the download, and install it:

```bash
sha256sum -c vmbackup_*_all.deb.sha256
sudo apt install ./vmbackup_*_all.deb
```

The wildcard expects one vmbackup `.deb` in the folder; with older ones beside it, name the version instead, for example `./vmbackup_0.6.3_all.deb`.

If you have the old standalone `vmrestore` package installed, `apt` removes it automatically — no manual intervention required.

### From Source (any distro)

```bash
git clone https://github.com/doutsis/vmbackup.git
cd vmbackup
sudo make install
```

Both methods install to `/opt/vmbackup/` and set up:
- `vmbackup` and `vmrestore` commands in PATH
- `root:backup` ownership with restricted permissions
- systemd service and timer units (`vmbackup.service`, `vmbackup.timer`)
- an AppArmor rule that lets libvirt's QEMU use the backup engine's NBD sockets

### Uninstall

**Debian / Ubuntu (.deb install):**

```bash
sudo apt remove vmbackup    # remove but keep config
sudo apt purge vmbackup     # remove shipped config and logs too
```

**From source (make install):**

```bash
sudo make uninstall
```

Remove keeps your configuration under `/opt/vmbackup/config/` so you can reinstall later without reconfiguring. Purge deletes the shipped config files, vmrestore's log folder and the AppArmor rule — config instances you created yourself (e.g. `config/prod/`) are left in place, and so are vmbackup's own logs, which it keeps under the backup path. `make uninstall` goes further: it removes the whole `/opt/vmbackup/` tree, including any config instances you created. Backup data is never touched — it lives wherever you configured `BACKUP_PATH`.

## Configuration

All configuration lives in `/opt/vmbackup/config/`. Each config directory is a named instance containing:

| File | Purpose |
|------|---------|
| `vmbackup.conf` | Backup path, rotation and retention policy, compression and the other run settings |
| `email.conf` | Email reporting (SMTP via msmtp) |
| `slack.conf` | Slack notifications (webhook; disabled by default) |
| `replication_local.conf` | Local replication destinations (rsync) |
| `replication_cloud.conf` | Cloud replication destinations (rclone) |
| `vm_overrides.conf` | Per-VM rotation policy and exclusion overrides |
| `exclude_patterns.conf` | Wildcard rules to exclude VMs by name (e.g. `test-*`) |
| `fstrim_exclude.conf` | VM name patterns to exclude from pre-backup FSTRIM |

`vmrestore` reads the same instance configuration — `--config-instance prod` works the same way it does for `vmbackup`, and pulls `BACKUP_PATH` from the same `vmbackup.conf`.

The `default/` instance is used when no `--config-instance` is given. The `template/` directory holds documented reference configs — copy it to create a new instance:

```bash
sudo cp -r /opt/vmbackup/config/template /opt/vmbackup/config/prod
sudoedit /opt/vmbackup/config/prod/vmbackup.conf    # give this instance its own BACKUP_PATH
sudo vmbackup --run --config-instance prod
sudo vmrestore --list --config-instance prod
```

### VM discovery and exclusion

vmbackup discovers and backs up every VM on the host automatically. To give a specific VM a different rotation policy or exclude it, add an entry to `vm_overrides.conf`. To exclude VMs by naming convention, add wildcard rules to `exclude_patterns.conf`. Excluding a VM does not keep the backups it already has: they are deleted once they are `RETENTION_ORPHAN_MAX_AGE_DAYS` (default 90) days old (see [Rotation & Retention](#rotation--retention)).

### Self-healing

vmbackup checks each VM's backup state before backing it up, and clears stale locks at the start of every run. If an incremental backup fails it converts to a full and retries. If the backup sequence is broken, it archives what's there and starts fresh (with the shipped `ENABLE_AUTO_RECOVERY_ON_CHECKPOINT_CORRUPTION="yes"`). If a previous run was interrupted, stale locks and partial files are cleaned up automatically.

### Usage

Once configured, vmbackup runs unattended via the systemd timer. For manual runs and operational tasks:

```bash
# Backup
sudo vmbackup --run                                  # default instance
sudo vmbackup --run --config-instance prod           # named instance
sudo vmbackup --run --dry-run                        # preview only
sudo vmbackup --run --vm web,db                      # specific VMs
sudo vmbackup --replicate-only                       # re-run replication
sudo vmbackup --prune list                           # what prune can remove (read-only)

# Status (read-only, no locks, no session)
sudo vmbackup --status                               # sessions of the last 24 hours
sudo vmbackup --status --failures --days 7           # recent failures
sudo vmbackup --status --chains                      # chain health
sudo vmbackup --status --restores                    # restore history
sudo vmbackup --status --storage --csv               # storage as CSV

# Restore
sudo vmrestore --list                                # what's available
sudo vmrestore --vm web --restore-path /var/lib/libvirt/images --force # in-place
sudo vmrestore --vm web --name web-clone --restore-path /scratch/     # clone
sudo vmrestore --vm web --name web-pit --restore-point 7 --restore-path /scratch/ # point-in-time clone
sudo vmrestore --vm web --disk vda --restore-path /scratch/           # single disk
sudo vmrestore --vm web --restore-path /scratch/ --dry-run            # preview
```

In-place restores over a VM that is still defined, or whose disk files still exist, require `--force` — vmrestore refuses to overwrite silently. On a bare host `--force` is not needed. A single-disk replace with `--disk` needs no `--force`, only a shut-off VM. Shut the VM down before a `--force` restore: vmrestore undefines the existing VM before it checks the disks, and its check then refuses the disks of a running VM, so a running VM would be left without its libvirt definition. See [vmrestore.md](vmrestore.md#99-overwriting-an-existing-vm---force) for details.

All commands accept `--config-instance`; `--dry-run` applies to `--run`, `--prune`, `--replicate-only` and every vmrestore restore mode. See [vmbackup.md](vmbackup.md) and [vmrestore.md](vmrestore.md) for the full CLI reference.

## VM State Handling

vmbackup handles VMs in any power state:

| State | Backup Method | Consistency |
|-------|---------------|-------------|
| **Running** (with QEMU agent) | FSFREEZE + incremental | Application-consistent |
| **Running** (no agent) | Pause + incremental | Crash-consistent |
| **Shut off** | Copy backup (if disk changed) | Clean |
| **Paused** | Treated as running | Crash-consistent |

Shut off VMs are only backed up when their disk has changed since the last backup. Unchanged VMs are skipped to avoid wasting storage.

## Rotation & Retention

| Policy | Behaviour |
|--------|-----------|
| `daily` | Archives existing backups when the date changes and starts a fresh full. Keeps 7 daily folders by default. |
| `weekly` | Archives existing backups at the start of a new ISO week. Keeps 4 weekly folders by default. |
| `monthly` | Archives existing backups at the start of a new month. Keeps 3 monthly folders by default. This is the default policy. |
| `accumulate` | Backups accumulate in one live chain. When the chain reaches the hard limit (default 365 restore points: the full backup and each incremental count one each) it is automatically archived and a fresh full starts. Archived chains are kept indefinitely unless `ACCUMULATE_RETAIN_POINTS` is set, which caps the VM's total restore points by removing its oldest archived chains. Switching a VM away from `accumulate` no longer strands its chain: the live and archived chains it leaves are reclaimed `RETENTION_ORPHAN_MAX_AGE_DAYS` (default 90) days after the change, or kept and reported each night when the backup catalogue cannot establish the change (see [vmbackup.md](vmbackup.md#stranded-accumulate-chains)). |
| `never` | The VM is not backed up. The backups it already has are deleted once they reach `RETENTION_ORPHAN_MAX_AGE_DAYS` (below), the last one included. A VM matched by an `EXCLUDE_PATTERNS` entry is treated as `never`, whatever policy it is otherwise given. |

**Backups made under a former policy are deleted after `RETENTION_ORPHAN_MAX_AGE_DAYS`.** The folder counts above cover only a VM's current policy. Folders written under an earlier one — after a change of policy, or once a VM is set to `never` or excluded — are removed by an age-based sweep once they are `RETENTION_ORPHAN_MAX_AGE_DAYS` (default 90) days old, counted from their last successful backup (from the date in the folder's name when the backup catalogue records none). This applies whatever the VM's current policy, `accumulate` and `never` included; a former `accumulate` chain is aged from the change instead (see the `accumulate` row). To keep old backups, copy them outside `BACKUP_PATH` before then, or raise `RETENTION_ORPHAN_MAX_AGE_DAYS`. See [vmbackup.md](vmbackup.md#tier-2-orphaned-policy-retention-age-based).

The default rotation policy is set in `vmbackup.conf` and applies to all VMs. Individual VMs can be assigned a different policy in `vm_overrides.conf`.

A backup directory whose VM is no longer in libvirt (renamed or deleted) is reported by every full run, in the log and the email report, with a countdown. Once `RETENTION_ORPHAN_DIR_GRACE_DAYS` (default 7) days have passed, its period folders are reclaimed, whatever their age, unless the safety check holds one back. What vmbackup itself wrote at the top of the directory goes with them — for a VM on `accumulate`, its whole backup chain and its `.archives/` — and the directory itself is removed once it is empty. What vmbackup did not write is kept, and a directory that holds any such entry stays and keeps being reported. `BACKUP_PATH` belongs to vmbackup: a copy or a rename of a VM's backup directory left there is counted down and reclaimed the same way, so keep such copies elsewhere. `RETENTION_ORPHAN_ENABLED="false"` turns this off. See [vmbackup.md](vmbackup.md#backup-directories-whose-vm-is-not-in-libvirt) and the Known Issues below.

### Manual cleanup

`vmbackup --prune <target>` removes archived chains or period folders on demand, up to every period of a decommissioned VM. All operations support `--dry-run` to preview and `--yes` to skip confirmation. The `period:` target refuses to delete a VM's last remaining period; `all` removes every period, the last one included, and then the VM's directory if nothing else is left in it. For a VM on `accumulate`, whose chain and `.archives/` lie at the top of its directory, `all` removes only its `checkpoints/`, `config/` and `tpm-state/` folders and keeps the chain and the archives, and the `archives` and `chain:` targets do not reach its `.archives/` (the `ACCUMULATE_RETAIN_POINTS` cap does). Prune also takes the same per-VM lock as backup and restore: pruning a named VM that's busy is refused (reporting the process that holds the lock), and the all-VMs sweep skips busy VMs. See [vmbackup.md](vmbackup.md#on-demand-cleanup---prune) for the full target reference.

## TPM & BitLocker Support

For VMs with emulated TPM (Windows BitLocker, Linux Secure Boot), vmbackup backs up TPM state from `/var/lib/libvirt/swtpm/` alongside each VM backup.

For Windows VMs with BitLocker, vmbackup uses the QEMU guest agent to extract recovery keys from the running guest automatically. The keys are stored alongside the TPM state so they're available if the TPM becomes unusable after restore.

On the restore side, vmrestore restores TPM state with correct ownership and mode isolation, pairs the per-checkpoint NVRAM with the matching disk state, and says in its summary whether the TPM state was restored.

## Security

vmbackup enforces `root:backup` ownership across everything it touches — the install tree, backup data, logs and lock files. This is not configurable.

### The backup group

The `backup` group is a standard system group (GID 34 on Debian/Ubuntu, where it exists out of the box). Both the `.deb` package and `make install` create it as a system group if it doesn't already exist; on other distros it gets a distro-assigned system GID. All vmbackup files are owned `root:backup` so that root can write backups and members of the `backup` group can read them.

To browse backups or read vmbackup's logs, add your user to the group (vmrestore's own logs, and `vmbackup --status`, still need root):

```bash
sudo usermod -aG backup myuser
# Log out and back in for group membership to take effect
```

A group member can query the backup catalogue with `sqlite3` only by opening it read-only, between runs: `sqlite3 'file:/path/to/backups/_state/vmbackup.db?immutable=1'`. Opened the usual way, it fails with "attempt to write a readonly database", because the group cannot write in `_state/`; and a read made while a run is writing can come back incomplete.

If you also want non-root access to `virsh list` and other libvirt commands, add the `libvirt` group too:

```bash
sudo usermod -aG backup,libvirt myuser
```

### Privilege model

`vmbackup` requires root for the whole run — it needs `virsh`, qemu sockets, write access to backup data, catalogue writes and per-VM locks.

`vmrestore` is intentionally asymmetric. `--list` and `--dump` work for a regular user in the `backup` group (the install tree is closed to everyone else) against a readable backup tree. Every restore, a disk extraction and a dry run included, first takes the per-VM lock in the backup tree's `_state/locks/`, so a user who cannot write there is refused as "already running" unless `STATE_DIR` points at a writable folder (see Known Issues). Defining the restored VM with `virsh define` needs root, and fails with a clear libvirt error if invoked unprivileged.

### SGID and permissions

Backup directories use the SGID bit (mode `2750`). When SGID is set on a directory, every new file and subdirectory automatically inherits the `backup` group. Combined with `umask 027`, the result is files at `640` and directories at `2750` with `root:backup` ownership throughout.

| Layer | Mechanism |
|-------|-----------|
| Script | `umask 027` in vmbackup — files `640`, dirs `750` |
| Directories | SGID bit (`2750`) — group inheritance propagates to all new files and subdirectories |
| systemd | `UMask=0027` — the same umask again, at the unit level |
| Package | `install -m 750/640`, and the install tree made `o=` — nothing under `/opt/vmbackup` is world-accessible |
| AppArmor | A rule for libvirt's QEMU profile: access to the NBD sockets under `/var/tmp` |

### Sensitive material

TPM private keys and BitLocker recovery keys are isolated from the backup group. The `tpm-state/` directory has SGID stripped and its contents are owned `root:root`; the BitLocker recovery-key file is mode `600`. A user in the `backup` group can browse the backup tree and read VM configs and logs but cannot read TPM keys or BitLocker recovery keys.

## SQLite Catalogue

All backup and restore activity is logged to a SQLite database at `$BACKUP_PATH/_state/vmbackup.db`. The database tracks sessions, per-VM results, replication runs, retention actions, backup health events and restore sessions. Both `vmbackup` and `vmrestore` read and write through the same catalogue, so the whole backup and restore history can be queried in one place, without parsing log files.

`vmbackup --status` covers eight report modes: sessions, VM history, failures, replication, chains, storage, policies and restores.

The catalogue is an **observability layer, not a restore dependency**. `vmrestore` reconstructs from the backup tree itself and falls back to walking the disk when no catalogue is present, so disaster recovery on a fresh host works with the backup data alone. Replication reflects this: it copies completed catalogue snapshots rather than the live database — see [Replication Architecture](vmbackup.md#what-is-replicated).

## Replication

Replication runs after backup completes. Local and cloud replication operate independently and can run in parallel or sequentially.

**Local replication** uses rsync to any locally accessible path — local disks, NFS mounts, virtiofs shares, pre-mounted CIFS, or anything else that appears as a local directory. Configurable bandwidth limits and post-sync verification (size or checksum).

**Cloud replication** uses rclone. This release ships one transport, for SharePoint; transports for other rclone backends, such as Backblaze B2 or S3, are not implemented yet.

Both systems use a pluggable transport architecture — new transports are added by implementing a small function contract. See [vmbackup.md](vmbackup.md#transport-function-contract).

Replication normally runs at the end of each backup session, but `--replicate-only` lets you trigger it independently. Useful when pre-seeding a new destination, adding a destination to an existing setup, or re-running replication that was interrupted.

## Tested

vmbackup and vmrestore are tested end-to-end against a fleet of real Linux and Windows guests. The harness builds and installs the package, then drives the public CLI of both commands through a matrix of backup, restore and failure scenarios — the same paths a real operator would take.

### Checking the restored data

The main check is not whether a command returned zero but whether the right data came back. Before each backup, the harness plants a unique witness file inside every guest. After restoring, it boots the restored clone and reads that file back through the QEMU guest agent. A point-in-time restore passes only if the guest holds the witness content that existed at that point in the backup history, so a passing restore has the right data, boots and keeps the right identity, and is not merely present on disk.

### Test Fleet

| VM | Disks | TPM | Boot |
|----|-------|-----|------|
| Linux base | 1× VirtIO | No | BIOS |
| Linux multi-disk | 2× VirtIO + 1× SATA | No | BIOS |
| Windows base | 1× VirtIO | Yes | UEFI |
| Windows multi-disk | 2× VirtIO + 1× SATA | Yes | UEFI |
| Linux spaced-name | 2 disks (spaced paths) | No | BIOS |
| Windows spaced-name | 2 disks (spaced paths) | Yes | UEFI |

The spaced-name VMs — whose libvirt names *and* disk paths both contain spaces — go through every standard backup and restore scenario like the rest of the fleet, spaced clone names included.

### Scenarios

The harness covers seventeen scenarios across six categories:

- **Smoke** — online-state checks and the guest-agent quiesce path.
- **Read-only** — verify, status, list and prune against live data.
- **Clone-restore** — full restore, restore-latest from a chain, point-in-time restore to a chain midpoint, offline-mode restore, Windows TPM round-trip, multi-disk restore, and NVRAM/disk coherency under source-VM drift — each proven with the witness file.
- **Negative** — a corrupt TPM reported as it is (disk recovered, manual-unlock notice shown) and a missing-dependency gate.
- **Invariant** — VMs with spaces in their names and disk paths, driven end-to-end through backup and restore.
- **Disaster recovery** — destructive scenarios, run opt-in: in-place restore with `--force`, bare-metal rebuild, and single-disk restore.

Every restore that defines a VM verifies disk integrity (`qemu-img check`), identity against pre-test baselines, and successful boot via automated guest-agent polling; the offline-mode restore, which extracts the disks without defining a VM, is checked by mounting each extracted disk and reading the witness file. The last full run, on 0.6.3 itself on 30 November 2026, recorded 64 results: 63 passed, none failed, and one was skipped, a single-disk replace on a test VM whose disks the harness could not tell apart.

## Documentation

- [vmbackup.md](vmbackup.md) — backup architecture, configuration reference, rotation, retention, replication, SQLite schema, security model.
- [vmrestore.md](vmrestore.md) — restore architecture, CLI reference, identity handling, TPM/BitLocker, NVRAM/disk coherency model.
- [CHANGELOG.md](CHANGELOG.md) — release-by-release history.

The two manuals are installed to `/opt/vmbackup/` alongside the binaries.

## Known Issues

### Windows VMs: slow FSTRIM with VirtIO disks

QEMU's default `discard_granularity` for VirtIO block devices causes Windows to issue millions of tiny 512-byte TRIM operations instead of coalescing them. A 20 GB disk can take 10+ minutes to trim — versus 1–2 seconds with the fix applied.

Linux guests are unaffected. SATA guests also work fine.

**Fix:** Add a `discard_granularity` override (32 MiB recommended) to each VirtIO disk in the VM's libvirt XML. vmbackup detects missing overrides automatically at backup time and logs the exact XML to add.

Full details, performance benchmarks and step-by-step XML instructions: [VirtIO discard_granularity & Windows TRIM Performance](vmbackup.md#virtio-discard_granularity--windows-trim-performance).

### Large backup sets: nightly stopped at 12 hours

The shipped systemd unit allows a backup run 12 hours. That budget covers the replication upload as well as the backups, so on a large backup set — most often the night a new backup period starts, when every VM takes a full backup and the previous period's chain is re-uploaded — the run can legitimately exceed it. systemd then stops it, and the session is reported as `killed`.

Nothing is lost: the backups already written are on disk and restorable, and the next run reconciles the offsite copy. What is lost is the remainder of that night's upload, and the run reports as killed rather than as having run out of time.

A run of the service you start yourself at another time of day (`sudo systemctl start vmbackup.service`) can still be uploading when the nightly is due. systemd then skips that nightly, with no report: a timer does not start a unit that is still running (systemd.timer(5)). End such a run's upload before the nightly's time with `sudo vmbackup --cancel-replication`; the next run carries the upload on.

**Fix:** raise the limit with a drop-in, keeping it below your backup interval so a long run always releases its lock before the next run starts:

```bash
sudo systemctl edit vmbackup.service
```
```ini
[Service]
TimeoutStartSec=23h
```

### Cloud replication: rclone settings made outside vmbackup can leave the replica incomplete

rclone also takes settings from its environment (`RCLONE_*` variables, for example set in a systemd drop-in or exported from a sourced config file) and from `rclone.conf`. vmbackup neither sets nor checks for filtering options in either. A filtering setting made there — a maximum file age, an exclude list, one-file-system — can make rclone copy less than vmbackup asked for and still exit successfully, so a cloud replication run can be reported as successful while the replica is incomplete.

**Fix:** make every filtering choice through vmbackup's own replication settings, and keep filter options out of rclone's environment and out of `rclone.conf` for the remote vmbackup uses.

### Cloud replication to SharePoint or OneDrive for Business: deleted backups keep using the storage quota

On SharePoint and OneDrive for Business, a file that rclone deletes goes to the site's recycle bin. SharePoint keeps it there for 93 days, and the space the recycle bin uses counts against your storage limit. In `mirror` sync mode the replica follows the backup path: each backup that retention deletes is deleted from the replica on the next run, and a chain that is archived is uploaded again under its new path while its old copy is deleted. The recycle bin can therefore grow until the quota is full. Uploads then fail (`quotaLimitReached`), and rclone skips its deletions on a run with upload errors, so the replica does not recover until space is freed.

**Fix:** add `hard_delete = true` to the section of the remote vmbackup uses in root's rclone config (`/root/.config/rclone/rclone.conf` unless you chose another file; `sharepoint_auth.sh` writes it there). rclone then deletes files for good instead of sending them to the recycle bin. The setting needs rclone 1.67 or later. Check that your rclone knows it: `rclone help flags | grep onedrive-hard-delete` must print the option. An older rclone, such as Debian 13's own package (1.60.1), ignores the line without a warning, and `rclone config show` lists it either way. The setting frees nothing already in the recycle bin: if the quota is already full, empty the site's recycle bin, then the site collection recycle bin, on the SharePoint website. Files rclone deletes can then no longer be restored from the recycle bin. It is a storage setting, not a filter, so the entry above does not apply to it.

### Per-VM mounts under the backup path: a missing mount is removed from a mirror replica

If a VM's backup folder (or a folder inside it) is its own mount and that mount is missing while vmbackup runs, a replication destination in `mirror` sync mode makes the replica match what is there and so removes what the missing mount held. Where the missing mount is the VM's folder or its current period's folder, vmbackup also writes the VM's new backups into that folder on the filesystem underneath, creating it if needed.

**Fix:** keep the whole backup path on one filesystem, or make sure every per-VM mount is present before vmbackup starts, for example with `RequiresMountsFor=` in a drop-in for the vmbackup unit:

```bash
sudo systemctl edit vmbackup.service
```
```ini
[Unit]
RequiresMountsFor=/path/to/backups/my-vm
```

### Software that adds its own `<uuid>` to a VM's XML metadata: that VM's chains are never marked as from a different machine

`vmrestore --list-restore-points` marks a chain that was backed up from a different machine with the same VM name by reading the `<uuid>` in the chain's stored domain XML. vmbackup neither writes nor checks for other `<uuid>` elements there. Software that stores one of its own in a domain's `<metadata>`, without a namespace prefix and holding a value other than the domain's UUID, gives that VM's stored XML two UUIDs. vmrestore then reads the chain's machine as unknown, and unknown is never "different": the chain carries no mark and a restore from it logs no warning. When the VM's newest backup has the extra element, nothing in the VM's backup folder is marked.

**What to do:** for such a VM, check which machine an older chain came from yourself before restoring it in place of the current VM: compare the domain's own `<uuid>` (the one directly under `<domain>`) in the chain's `vmconfig.virtnbdbackup.*.xml` with `sudo virsh domuuid <vm>`.

### VM names that look like backup period ids: different-machine marks can be wrong

vmrestore tells which VM a chain belongs to partly from its path, and takes a folder named like a backup period — 8 digits (`YYYYMMDD`), 6 digits (`YYYYMM`) or `YYYY-Www` — for a period folder. A VM whose name has that shape and whose backups are kept in the `accumulate` layout (directly in the VM's folder and its `.archives/`) is therefore taken for a period of the backup path itself. With two or more such VMs in one backup path, vmrestore judges their chains against whichever of those VMs holds the newest backup, so `--list-restore-points` can mark some of a VM's own chains `⚠ DIFFERENT MACHINE` (and a restore from one logs the matching warning), and can miss a genuine mark. Nothing is blocked: the marks and the warning are informational only.

**What to do:** keep at most one such VM per backup path, or name new VMs so their names are not period-shaped; otherwise check a marked chain's `<uuid>` by hand, as the entry above describes, before relying on the mark.

### A VM folder that is a symbolic link: a chain left by a change away from `accumulate` is never reclaimed

If a VM's folder under the backup path is itself a symbolic link — a storage layout vmbackup never creates — and the VM's rotation policy is changed away from `accumulate`, the chain the change leaves in that folder (the backup files directly in it, and its `.archives/`) is never reclaimed, and nothing reports it. vmbackup does not follow the link when it looks for such a chain.

**Fix:** keep each VM's folder a real directory (a separate filesystem can be mounted there instead, with the care the entry above describes), or check the old chain and remove it by hand.

### Accumulate archives: a mount at or inside an archived chain is refused, or deleted with the chain

With `ACCUMULATE_RETAIN_POINTS` set, vmbackup removes an `accumulate` VM's oldest archived chains by first renaming each whole within `<vm>/.archives/`, then deleting it. A mount at or inside an archived chain (`<vm>/.archives/chain-*`) is outside what that removal is built to handle safely. A chain that is itself a mount point cannot be renamed, so its removal is refused on every pass (an ERROR, recorded as `safety_check_failed` or, for a bind mount of the same filesystem, `move_failed`) and removal for that VM stops there — while `--dry-run`, which never attempts the rename, still lists it under "Would remove". A mount inside a chain moves with the chain when it is renamed aside, and the removal then deletes the mounted filesystem's contents along with the chain.

**Fix:** mount nothing at or inside `<vm>/.archives/`.

### `accumulate` VMs: `--prune archives` and `--prune chain:` do not reach the archived chains

An `accumulate` VM keeps its archived chains at the top of its own folder, in `<vm>/.archives/`, not inside a period folder. `vmbackup --prune archives` and `vmbackup --prune chain:<name>` look only inside period folders, so for such a VM they remove nothing: `chain:` stops with "Archive chain not found", and `archives` finds none to remove. `--prune all` keeps its chain and archives too (see [Manual cleanup](#manual-cleanup)). Only the `ACCUMULATE_RETAIN_POINTS` cap removes an `accumulate` VM's archived chains.

**What to do:** to limit what an `accumulate` VM keeps, set `ACCUMULATE_RETAIN_POINTS` in the instance's vmbackup.conf. It caps every `accumulate` VM of that instance, removing whole archived chains, oldest first.

### sqlite3 settings in root's `~/.sqliterc` can make vmbackup misread its catalogue

The `sqlite3` command-line tool reads a per-user configuration file, `~/.sqliterc` (for vmbackup, root's). vmbackup neither creates nor configures it. Settings there that change sqlite3's output — headers, output modes, echo, timers, separators — can make vmbackup misread its own catalogue queries. The effect seen with this release: with `ACCUMULATE_RETAIN_POINTS` set, vmbackup reads the VM's protection flag as unreadable, so it keeps the VM's archived chains. For the cap that is the fail-closed direction — nothing is lost, but their space is not reclaimed. Other catalogue reads can be misread too, and not always in the safe direction: with `.headers on`, for example, the protection check retention makes before removing a period folder reads a protected period (one whose chain has `purge_eligible=0`, a flag no vmbackup command sets, so this matters only for one set by hand in the catalogue) as unprotected, so retention can remove a period folder its protection flag should keep.

**Fix:** keep output-changing settings out of root's `~/.sqliterc`, or don't have one.

### One backup path shared by two hosts: each host deletes the other's backups

Every full run checks the backup directories under `BACKUP_PATH` against the host's own libvirt. On a `BACKUP_PATH` shared by two hosts, each host's VMs are not in the other's libvirt, so each host reports the other's backup directories every night and reclaims their backups once `RETENTION_ORPHAN_DIR_GRACE_DAYS` runs out: their period folders and, for a VM on `accumulate`, its whole chain. Sharing one `BACKUP_PATH` between hosts is not supported.

**Fix:** give each host its own `BACKUP_PATH`.

### A VM libvirt cannot list is treated as deleted

A VM that libvirt itself fails to list — for example one whose definition it can no longer load after an upgrade — is treated as not in libvirt. Its backup directory is reported every night, and its backups are reclaimed once the grace period runs out: its period folders and, for a VM on `accumulate`, its whole chain.

**Fix:** repair the VM's definition before the countdown ends, or set `RETENTION_ORPHAN_ENABLED="false"` while repairing it.

### Email off, or success emails off on a successful run: the countdown is only in the log

With email off — `EMAIL_ENABLED="no"`, as shipped — no run emails the countdown before a directory's backups are reclaimed: only the WARN lines in the log carry it, and Slack carries none. With success reports off (`EMAIL_ON_SUCCESS="no"`), a successful run sends no email at all, so its countdown too is in the log only: those WARN lines do not make a run partial or failed. A partial run still emails the countdown, and so does a failed run unless `EMAIL_ON_FAILURE="no"`.

**Fix:** turn email on (`EMAIL_ENABLED="yes"` in email.conf, with msmtp set up: see [Configure email.conf](vmbackup.md#step-4-configure-emailconf-optional)) and keep `EMAIL_ON_SUCCESS="yes"`, or watch the log for `belongs to a VM that is not in libvirt`.

### A rebuilt or disaster-recovery host: the backups of VMs not yet restored count down

On a rebuilt or disaster-recovery host, each backup directory whose VM is not yet restored there counts down from vmbackup's first full run on that host (or from earlier, if a restored catalogue already holds its countdown), and its backups are reclaimed once the grace period runs out: its period folders and, for a VM on `accumulate`, its whole chain. `BACKUP_PATH` belongs to vmbackup: every directory in it is treated as a VM's backup directory.

**Fix:** restore the VMs before the countdown runs out, or set `RETENTION_ORPHAN_ENABLED="false"` or a longer `RETENTION_ORPHAN_DIR_GRACE_DAYS` before vmbackup's first run there. Keep anything that is not a VM's backups outside `BACKUP_PATH`.

### A copy or a rename of a VM's backup directory left in the backup path is deleted

`BACKUP_PATH` belongs to vmbackup: a directory in it that is not the folder of a VM in libvirt is treated as the backup directory of a VM that has been deleted. A copy or a rename of a VM's backup directory made by hand and left there — `myvm.bak`, say — is therefore reported every night with a countdown, as the directory of a VM named `myvm.bak`, and once the grace period has run out its period folders are reclaimed, and with them everything at its top level that carries one of vmbackup's file or folder names, a copied `accumulate` chain and its `.archives/` included. A file of your own added to the directory keeps only that file and the directory, not the backups.

**Fix:** keep such copies outside `BACKUP_PATH`. One that is already counting down can be moved out at any time before its date.

### Case-insensitive storage: renaming a VM by letter case alone can delete its backups

On case-insensitive storage — a CIFS/SMB mount, or an ext4 directory with casefold enabled — a VM renamed in libvirt only by letter case keeps writing into its old folder. The nightly check compares names exactly, so it treats that folder as belonging to a VM that is no longer in libvirt, and reclaims the live VM's backups once the grace period runs out.

**Fix:** keep `BACKUP_PATH` on case-sensitive storage. Otherwise never rename a VM by case alone, or set `RETENTION_ORPHAN_ENABLED="false"`.

### Config instances sharing one backup path share each countdown

Each config instance needs its own `BACKUP_PATH`. Config instances that do share one also share the countdown of each directory whose VM has left libvirt, and each instance counts with its own settings. An instance with orphan retention off, or with a rotation policy it does not recognise for that VM name, does not count the directory, and each of its runs starts the others' countdowns over: nothing is reclaimed, although their reports show a countdown. With different grace periods, the instance with the shortest reclaims first, while the others still report their own, longer counts.

**Fix:** give each instance its own `BACKUP_PATH`. To keep them in one location such as `/mnt/backup`, give each its own folder under it: `/mnt/backup/prod/` and `/mnt/backup/dev/`, say.

### Restoring a backup from an ended period: an ERROR line, no restore record, no lock against the nightly backup

When a backup period ends, its backups are moved into the period folder's `.archives/` folder, and the way to restore one is to give vmrestore the archived chain's path (`--vm <backup path>/<vm>/<period>/.archives/chain-<date>`; see [vmrestore.md](vmrestore.md#96-restore-from-an-archived-chain)). The restored data is correct, but:

- vmrestore logs an ERROR ("refusing to initialise state dir inside .archives") and "restore will not be recorded": the restore does not appear in vmbackup's restore history.
- Its lock is taken under the chain folder's name, not the VM's, so a backup of that VM that starts during the restore is not held off.
- A small `_state/` folder is left inside `.archives/` (a dry run leaves it too).
- Giving a dated folder's path instead (`--vm <backup path>/<vm>/<period>`) logs no such ERROR, but has the same two gaps: the restore is recorded in a separate database, in a `_state/` folder it leaves inside the VM's folder, which `vmbackup --status --restores` does not read; and its lock is taken under the dated folder's name, so it does not hold off a backup of that VM either.
- If the VM's folder holds a backup at its top level as well as dated folders (for a while after the VM's rotation policy is changed to or from `accumulate`), giving a dated folder's path restores the top-level backup instead, and the log says "Using direct backup path:" followed by the VM's folder rather than the folder you named.

**What to do:** treat the ERROR line as harmless; run such a restore when no backup of that VM will start during it; afterwards, remove a leftover `_state/` folder inside `.archives/` or inside a VM's folder by hand (never the backup path's own top-level `_state/`). In the mixed layout, restore a dated folder's backup by its archived chain's path, and check that the "Using direct backup path:" line names the folder you meant.

### A backup run's start ends the disk server of a restore, or of another instance's backup, that is still running

Each time a vmbackup run starts (a `--prune` run included; not a dry run or a replicate-only run), it ends every `qemu-nbd` process the backup engine started on the host, to clear away any left behind by a crashed earlier run. It does not check which VM a process serves, which configuration instance started it, or whether the restore or backup using it is still running, so it ends them even for VMs its own configuration excludes. vmrestore uses such a process for every restore, and vmbackup for every backup of a shut-off VM. So:

- a restore that is running when a backup run starts (for example from the nightly timer) fails;
- on a host with more than one configuration instance, a run of one instance that starts while another instance is backing up a shut-off VM makes that backup attempt fail. The backup is retried in the same run, but for a VM with several disks the failed attempt can be kept as an archived restore point that is missing one or more disks (see the next entry).

The log of the run that started says "Found stale qemu-nbd processes from previous run - cleaning up" and names each process it ended. Nothing already on disk is lost: run the restore again.

**What to do:** do not leave a restore running across the start time of a scheduled backup (or a `vmbackup --prune`), and schedule configuration instances so that their runs do not overlap.

### A half-finished offline backup can be listed as a normal restore point

A shut-off VM is backed up by copying its disks whole (an offline copy). If that copy fails part-way through a VM with more than one disk — because another instance's start ended its disk server (the entry above), or on a disk read error, for example — vmbackup retries it in the same run, and before retrying it keeps the failed attempt's files as an archived chain. That chain is missing the disks the failed attempt had not finished. `vmrestore --list-restore-points` lists it as an ordinary `COPY (offline)` restore point with no `⚠ INCOMPLETE` mark: vmrestore's completeness check does not cover offline copies. A restore that names no restore point uses the newest backup, the complete copy the retry made, provided the retry succeeded. A restore from the half-finished point cannot bring back the missing disks.

**What to do:** before restoring an older `COPY (offline)` point, check that its line names every disk the VM has (`sudo virsh domblklist <vm>` lists them), and do not restore from one that names fewer.

### A restore started during a backup run: the run can move the backups it is reading

A backup run checks each VM's lock just before it backs that VM up, and skips a VM whose restore is in progress. Before that check, though, it does the VM's start-of-backup step: at the VM's first backup of a new period it moves the ended period's backups into that period's `.archives/` folder, and for an `accumulate` VM that has reached `ACCUMULATE_HARD_LIMIT` it archives the whole chain. A restore of the VM's latest backups that was started after the run began, and is still going when the run reaches that VM on such a night, can then fail partway, because the files it is reading have moved. Nothing is lost: the backups are in the `.archives/` folder, and the skipped VM is backed up on the next run.

**What to do:** do not start a restore while a backup run is going. If such a restore fails, run it again from the archived chain's path (see [vmrestore.md](vmrestore.md#96-restore-from-an-archived-chain)).

### Restoring from a location that cannot be written to: refused as "already running"

A restore takes a per-VM lock, whose file goes in the backup location's `_state/locks/` folder. When vmrestore cannot write there — a read-only mount or snapshot, or a full disk — it cannot create the lock file, and the restore is refused with "Another vmbackup or vmrestore is already running on VM '<vm>' (lock held)" (exit status 3), although nothing else is running.

Separately, an archived chain of a VM that was shut off when it was backed up cannot be restored from such a location at all: vmrestore first copies the VM's definition into the chain's folder, the copy fails unnoticed, and the restore engine stops with "No domain config file found".

**What to do:** point `STATE_DIR` at a writable folder for the restore; the lock, and a catalogue that records the restore, then go there:

```bash
sudo env STATE_DIR=/root/vmrestore-state vmrestore --vm my-vm --restore-path /var/lib/libvirt/images
```

For an archived chain of a VM that was shut off, copy the chain's folder to a writable disk and restore from the copy, giving its path to `--vm`.

### A guest left frozen by a stopped backup

To back up a running VM consistently, the backup engine has the guest agent freeze the guest's filesystems, and thaws them a moment later. If the run is stopped in that moment — by the service's time limit, `systemctl stop`, a host shutdown, an out-of-memory kill or `kill -9` — the guest stays frozen: inside it, every program that writes to disk hangs, and so does a clean shutdown. A Linux guest stays frozen until it is thawed; on Windows the frozen state is limited to 10 seconds by VSS. vmbackup does not check for a frozen guest: its agent still answers vmbackup's check, and the next night's backup can report success while the guest stays frozen. No backup is at risk, since a frozen filesystem is consistent; what is lost is the guest's use until someone notices.

**What to do:** after a run that was stopped, check each running VM's freeze state, and thaw a frozen one:

```bash
sudo virsh qemu-agent-command <vm> '{"execute":"guest-fsfreeze-status"}'   # {"return":"frozen"} or {"return":"thawed"}
sudo virsh domfsthaw <vm>
```

### Unusual storage: a deliberate fresh start can still be reported as a broken checkpoint chain

vmbackup starts a new chain on purpose at a VM's first backup of a new period, when a shut-off VM's disks have changed, and whenever the VM's backup folder is missing or empty when the run reaches it; since 0.6.3 it no longer reports that as a broken checkpoint chain. To tell an empty folder, it compares the folder with the VM's lock file in `_state/locks/`. Where the storage misreports modification times (attribute caching) or puts hidden entries into every new folder, or where a VM's folder is on another filesystem or clock than `_state/locks/`, a new period's folder reads as not empty, and the run logs the old ERROR, `BROKEN CHECKPOINT CHAIN`, as every release before 0.6.3 did. With `ENABLE_AUTO_RECOVERY_ON_CHECKPOINT_CORRUPTION="yes"`, the shipped value, the run then recovers by itself and nothing is lost; with `warn` or `no`, that VM's backup is refused. A system clock set back between two runs can do the opposite: a folder that holds only an earlier run's status file can read as empty, and the run starts a new chain where it should have reported an error. No backup is lost.

**What to do:** on such storage, keep `ENABLE_AUTO_RECOVERY_ON_CHECKPOINT_CORRUPTION="yes"`, and keep each VM's folder on the same filesystem as the backup path.

### Backup store not mounted: every VM starts a new chain on the disk underneath, and mirror replicas are emptied

If the backup store is not mounted when a run starts — a mount that failed, or a disk that did not come up after a reboot — vmbackup does not notice. It creates the backup path if it is missing, so a backup path below the mount point is no protection, and it finds every VM's folder missing or empty, which counts as a normal start: it clears each VM's QEMU checkpoints and writes a full backup onto the disk under the mount point. With replication switched on and a destination in `mirror` sync mode (the default, for local and cloud replication alike), that night's replication then makes the replica match the near-empty folder, which removes the replica's copy of every VM's history.

**Fix:** make the vmbackup unit require the mount, with `RequiresMountsFor=` for the backup path in a drop-in (and in the unit of any other config instance you run on a schedule). If the store cannot be mounted, that night's run does not start, and vmbackup sends no report:

```bash
sudo systemctl edit vmbackup.service
```
```ini
[Unit]
RequiresMountsFor=/path/to/backups
```

## Issues

To report a bug or suggest an idea, [open an issue](https://github.com/doutsis/vmbackup/issues). Full disclosure: I have no idea how to use GitHub, so if someone opens *anything* — good luck to us all.

## License

MIT

---

<p align="center">
  <img src="docs/vibe-coded.png" alt="100% Vibe Coded" width="300">
</p>
